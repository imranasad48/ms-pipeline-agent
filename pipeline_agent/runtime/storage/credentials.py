"""How a process obtains the right to use BigQuery, without the key ever being written down.

THE KEY (a service-account key file's contents) lives in one place only: the macOS Keychain, as a
generic password (service "pipeline-agent-bigquery", account = the project id). `pa secrets set
bigquery-key --from-file <path>` reads the file and stores it there through the standard input of
the `security` tool, so the key is never a command-line argument, never in a file of this system,
never in the workspace, never in a Docker image and never in a log. Nothing here prints it, and no
error message contains it.

  on the host      (the service, the CLI, test runs) the key is read from the Keychain into the
                   memory of the process that needs it and used to sign requests.
  in a container   (an Airflow task) there is no Keychain and the key is not passed in. The task
                   asks the host service's internal API (pipeline_agent/internal_api.py, local
                   only, token-protected) for a SHORT-LIVED ACCESS TOKEN. The service signs for
                   one with the key and returns only the token, which BigQuery accepts for about
                   an hour and which is kept in memory. The key itself never leaves the host.

If the service is not running a task cannot get a token: its load fails with that sentence, and
Airflow retries it.
"""
from __future__ import annotations

import base64
import datetime as dt
import json
import os
import re
import shutil
import subprocess
import sys

from . import StorageUnavailable

SERVICE = "pipeline-agent-bigquery"
SCOPE = "https://www.googleapis.com/auth/bigquery"
NEEDED = ("type", "project_id", "private_key", "client_email")
PROJECT_RE = re.compile(r"^[a-z][a-z0-9\-]{4,61}[a-z0-9]$")
HOW_TO_STORE = "store one with `pa secrets set bigquery-key --from-file <path to the key file>`"


def _security() -> str | None:
    if os.environ.get("PA_IN_CONTAINER") == "1" or sys.platform != "darwin":
        return None
    return shutil.which("security")


def check_key_text(text: str) -> dict:
    """The parsed key if the text is a service-account key; ValueError says what is wrong without
    quoting the text."""
    try:
        doc = json.loads(text)
    except ValueError:
        raise ValueError("the file is not JSON: a service-account key file is a JSON document") from None
    if not isinstance(doc, dict) or doc.get("type") != "service_account":
        raise ValueError('the file is not a service-account key (its "type" is not "service_account")')
    missing = [k for k in NEEDED if not doc.get(k)]
    if missing:
        raise ValueError(f"the key file lacks: {', '.join(missing)}")
    return doc


def keychain_set(project: str, key_text: str) -> None:
    """Store (or replace) the key. It travels on the standard input of `security -i`, as one
    base64 word, so it is not an argument any other process can see."""
    exe = _security()
    if not exe:
        raise StorageUnavailable("the macOS Keychain is not available here, so the key cannot be stored")
    if not PROJECT_RE.match(project or ""):
        raise ValueError(f"not a project id: {project!r}")
    word = base64.b64encode(key_text.encode("utf-8")).decode("ascii")
    p = subprocess.run([exe, "-i"], input=f"add-generic-password -U -s {SERVICE} -a {project} -w {word}\n",
                       capture_output=True, text=True, timeout=30)
    if p.returncode != 0 or keychain_get(project) is None:
        raise StorageUnavailable("the Keychain did not accept the key (the `security` tool reported an error)")


def keychain_get(project: str) -> dict | None:
    """The key as a dict, or None when the Keychain holds none for this project."""
    exe = _security()
    if not exe or not PROJECT_RE.match(project or ""):
        return None
    try:
        p = subprocess.run([exe, "find-generic-password", "-s", SERVICE, "-a", project, "-w"],
                           capture_output=True, text=True, timeout=20, stdin=subprocess.DEVNULL)
    except (OSError, subprocess.TimeoutExpired):
        return None
    if p.returncode != 0 or not p.stdout.strip():
        return None
    try:
        return check_key_text(base64.b64decode(p.stdout.strip()).decode("utf-8"))
    except (ValueError, UnicodeDecodeError):
        return None


def keychain_delete(project: str) -> bool:
    exe = _security()
    if not exe:
        return False
    p = subprocess.run([exe, "delete-generic-password", "-s", SERVICE, "-a", project],
                       capture_output=True, text=True, timeout=20, stdin=subprocess.DEVNULL)
    return p.returncode == 0


def key_summary(project: str) -> dict | None:
    """What may be shown about the stored key: who it is, never what it is."""
    doc = keychain_get(project)
    if doc is None:
        return None
    return {"client_email": doc["client_email"], "project_id": doc["project_id"]}


def _from_key(doc: dict):
    from google.oauth2 import service_account
    return service_account.Credentials.from_service_account_info(doc, scopes=[SCOPE])


def access_token(project: str) -> dict:
    """{"token", "expires_at" (UTC ISO)}: a short-lived token signed for with the key in the
    Keychain. Host only: this is what the internal API hands an Airflow task."""
    doc = keychain_get(project)
    if doc is None:
        raise StorageUnavailable(f"there is no BigQuery key for project {project} in the Keychain: {HOW_TO_STORE}")
    import google.auth.transport.requests
    creds = _from_key(doc)
    try:
        creds.refresh(google.auth.transport.requests.Request())
    except Exception as e:                                    # noqa: BLE001
        from .bigquery import plain_error
        raise StorageUnavailable(f"BigQuery did not give a token for the stored key: {plain_error(e)}") from None
    exp = creds.expiry.replace(tzinfo=dt.timezone.utc) if creds.expiry else None
    return {"token": creds.token, "expires_at": exp.isoformat() if exp else None}


def _broker_credentials(project: str, ws):
    """Credentials that hold only a short-lived token and ask the host service for the next one."""
    from google.auth import credentials as ga

    from ... import internal_api as IA

    class Brokered(ga.Credentials):
        def __init__(self):
            super().__init__()
            self.token, self.expiry = None, None

        def refresh(self, request):
            try:
                doc = IA.Client.for_workspace(ws, timeout=60).post("/internal/storage/token", {"project": project})
            except IA.ApiError as e:
                raise StorageUnavailable(
                    "this task cannot reach BigQuery: it gets its access from the pipeline-agent service on the "
                    f"host, which did not answer ({str(e)[:200]})") from None
            if not doc.get("token"):
                raise StorageUnavailable(f"the service has no BigQuery access to give: {doc.get('error') or 'no key'}")
            self.token = doc["token"]
            exp = doc.get("expires_at")
            self.expiry = (dt.datetime.fromisoformat(exp).astimezone(dt.timezone.utc).replace(tzinfo=None)
                           if exp else None)
    return Brokered()


def current_token(project: str) -> str:
    """A short-lived token for this process to hand a program it starts (dbt), in that program's
    environment only: signed for with the Keychain's key on the host, asked of the host service in
    a container. Never written to a file or a log by this system."""
    import google.auth.transport.requests
    creds = for_project(project)
    try:
        creds.refresh(google.auth.transport.requests.Request())
    except StorageUnavailable:
        raise
    except Exception as e:                                    # noqa: BLE001
        from .bigquery import plain_error
        raise StorageUnavailable(f"BigQuery did not give a token: {plain_error(e)}") from None
    return creds.token


def for_project(project: str):
    """Google credentials for this process: from the Keychain on the host, else through the host
    service (a container). StorageUnavailable, in plain words, when neither works."""
    doc = keychain_get(project)
    if doc is not None:
        return _from_key(doc)
    from ... import workspace as W
    ws = W.resolve_or_none()
    if ws is not None and os.environ.get("PA_IN_CONTAINER") == "1":
        return _broker_credentials(project, ws)
    raise StorageUnavailable(f"there is no BigQuery key for project {project} in the Keychain: {HOW_TO_STORE}")
