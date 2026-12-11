"""Who writes a storage's record file: exactly one process.

A storage keeps a file on this machine: the local backend's warehouse file (tables and run record),
or a remote backend's companion (run record and read copy). Each such file has ONE writer:

  the live area of a workspace whose service is running
                     the service. Every other process (a pipeline task in the Airflow containers,
                     a command run on this machine) sends what it would write to the service's
                     internal API (/internal/storage/...), and the service applies it.
  inside the Airflow containers
                     never a writer, whatever the file: the warehouse folder is mounted read-only
                     there. A try in the test area that runs through Airflow is written by the
                     service too.
  anything else      (a scope of the test area made by a try on this machine, a scratch workspace,
                     a workspace whose service is not running, a test) the one process using it.

So no two processes on two sides of the Docker file share ever write the same file, and no lock or
turn file is needed across it. A remote warehouse itself (BigQuery) is written by whichever
process runs the load; what the load did reaches the record file through its writer.

What is sent is data, never code: SQL statements on the ``_pa_`` tables of the record, and "what
a load did" documents (``Storage.land``).
"""
from __future__ import annotations

import os
import threading
import time
from pathlib import Path

SERVICE_ROOT: Path | None = None               # set by the service: the workspace whose live area it writes
_LIVE_CACHE: dict = {}                         # workspace root -> (checked at, service running)
_LOCK = threading.Lock()
CHECK_EVERY_S = 2.0


class Reported(RuntimeError):
    """The service refused or could not apply what was sent (the message says why)."""


def in_container() -> bool:
    return os.environ.get("PA_IN_CONTAINER") == "1"


def i_am_the_service(ws_root) -> None:
    global SERVICE_ROOT
    SERVICE_ROOT = Path(ws_root).resolve()


def workspace_root(record_file) -> Path | None:
    """The workspace whose warehouse folder holds this file (``<ws>/warehouse/<file>`` or
    ``<ws>/warehouse/test/<file>``), if there is one."""
    p = Path(record_file).resolve()
    for up in (p.parent.parent, p.parent.parent.parent):
        if (up / "workspace.yaml").is_file():
            return up
    return None


def relative(record_file) -> str:
    """The file as the service finds it: its path inside the workspace's warehouse folder."""
    p = Path(record_file)
    parts = p.parts
    if len(parts) >= 2 and parts[-2] == "test":
        return f"test/{parts[-1]}"
    return parts[-1]


def _service_running(root: Path) -> bool:
    now = time.monotonic()
    with _LOCK:
        hit = _LIVE_CACHE.get(root)
        if hit and now - hit[0] < CHECK_EVERY_S:
            return hit[1]
    from ... import workspace as W
    from ...service import service_state
    try:
        running = service_state(W.load(root)) is not None
    except Exception:                                         # noqa: BLE001  (no workspace there: nobody serves it)
        running = False
    with _LOCK:
        _LIVE_CACHE[root] = (now, running)
    return running


def is_live_file(root: Path, record_file) -> bool:
    from ... import workspace as W
    from . import workspace as SW
    try:
        ws = W.load(root)
        files = [Path(SW.live(ws, layer).record_file).resolve() for layer in SW.LAYERS]
    except Exception:                                         # noqa: BLE001
        return False
    return Path(record_file).resolve() in files


def writes_here(storage) -> bool:
    """Does THIS process write the storage's record file (else it reports to the service)?"""
    if in_container():
        return False
    f = storage.record_file
    root = workspace_root(f)
    if root is None:
        return True
    if SERVICE_ROOT is not None and root == SERVICE_ROOT:
        return True
    if not is_live_file(root, f):
        return True                                           # a try's own scope: the process making it
    return not _service_running(root)


def _client(storage):
    from ... import internal_api as IA
    from ... import workspace as W
    if in_container():
        ws = W.resolve()
    else:
        root = workspace_root(storage.record_file)
        if root is None:
            raise Reported("this file belongs to no workspace, and this process may not write it")
        ws = W.load(root)
    return IA.Client.for_workspace(ws, timeout=900)


def send(storage, what: str, body: dict):
    """Ask the service to apply ``what`` (write | land | refresh) to the storage's record file."""
    from ... import internal_api as IA
    from . import Changed
    body = {**body, "file": relative(storage.record_file)}
    try:
        out = _client(storage).post(f"/internal/storage/{what}", body)
    except IA.ApiError as e:
        raise Reported(str(e)) from None
    if out.get("changed"):
        raise Changed(out["changed"])
    if out.get("error"):
        raise Reported(out["error"])
    return out.get("result")


def look_before_load(storage, table: str, log=print) -> None:
    """Before a load of a live table: the service's warehouse checks look at the table first
    (storage/watch.py), so a load never builds on, or quietly replaces, a table that was changed
    outside a load: what they find holds the load. Nothing to do where no service watches this
    storage (a test scope, a workspace whose service is not running)."""
    if writes_here(storage):
        return
    from ... import internal_api as IA
    try:
        out = _client(storage).post("/internal/warehouse/look", {"file": relative(storage.record_file),
                                                                 "table": table})
    except (IA.ApiError, Reported, OSError) as e:
        log(f"[extract] the warehouse checks could not look at {table} first ({str(e)[:200]}); they look at it "
            "at their next pass")
        return
    if out.get("findings"):
        log(f"[extract] the warehouse checks found {out['findings']} thing(s) wrong with {table}")
