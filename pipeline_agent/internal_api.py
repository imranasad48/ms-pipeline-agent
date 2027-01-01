"""The service's internal API: how work that does not own state reports to the process that does.

Only the host service writes the workspace state (pipeline_agent/state.py). The detection task in
the Airflow container, and host commands run while the service is up, talk to it here:

    GET  /internal/status              parts of the service, queue, clock, last detection pass
    GET  /internal/detect/plan         the clock and the detection ledger (file hashes, unit signatures)
    POST /internal/detect/report       a detection pass result (detection/watch.py); applied in one transaction
    POST /internal/pipelines/submit    {action: generate|replace|remove|orchestrate, pipeline_id, sources, prompt}
    POST /internal/proposals/apply     {proposal_id, confirm_redefined: [...], force_drift, unproven}
    POST /internal/proposals/reject    {proposal_id, reason}
    POST /internal/incidents/load-anyway  {incident_id}: release the hold this incident puts on a load
    POST /internal/storage/token       {project}: a short-lived BigQuery access token for the workspace's own
                                       project (runtime/storage/credentials.py). The key never leaves the host
                                       and the token is never logged
    POST /internal/storage/write       {file, ddl, statements}: statements on a record file's _pa_ tables
    POST /internal/storage/land        {file, doc}: what a load did, into the record file (Storage.land)
    POST /internal/storage/refresh     {file, tables, max_age}: bring a read copy in step with its warehouse
    POST /internal/warehouse/look      {file, table, full}: the warehouse checks look at one live table now
                                       (a load asks before it starts: what they find holds it; ``full``:
                                       every row read back, as an evaluation asks after a case)
                                       The service is the one process that writes a workspace's record
                                       files (runtime/storage/owner.py); ``file`` names one inside the
                                       workspace's warehouse folder (the live area's, or a test scope's)

Local only: the server listens on 127.0.0.1, and every call must carry the token generated into
<workspace>/state/internal/api.json (mode 0600), which the compose file mounts read-only into the
container. A wrong or missing token is refused with 403. If the service is down, the caller's
request fails; the Airflow task then fails and is retried, and nothing is lost: the ledger only
moves when a report has been applied.
"""
from __future__ import annotations

import hmac
import json
import os
import secrets
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path

HEADER = "X-PA-Token"
MAX_BODY = 256 * 1024 * 1024
CONTAINER_HOST = "host.docker.internal"


def storage_token(ws, project: str) -> dict:
    """A short-lived access token for the project this workspace is connected to, and for no other.
    {"token", "expires_at"} or {"error"}; the key itself is never returned."""
    from . import workspace as W
    from .runtime.storage import StorageUnavailable
    from .runtime.storage import credentials as CR
    from .runtime.storage import workspace as SW
    try:
        want = SW.config(W.load(ws.root))["bigquery"].get("project")
    except (ValueError, W.WorkspaceError) as ex:
        return {"error": str(ex)}
    if not want or project != want:
        return {"error": "this workspace is not connected to that BigQuery project"}
    try:
        return CR.access_token(want)
    except StorageUnavailable as ex:
        return {"error": str(ex)}


def storage_for(ws, rel: str):
    """The storage of this workspace whose record file is ``rel`` (inside its warehouse folder):
    the live area's, or a scope of the test area. Anything else is refused."""
    from .runtime.storage import workspace as SW
    rel = str(rel or "")
    for layer in SW.LAYERS:
        live = SW.live(ws, layer)
        if rel == live.record_file.name:
            return live
    if rel.startswith("test/") and "/" not in rel[5:] and ".." not in rel:
        name = rel[5:]
        scope, layer = SW._scope_file(name)
        if scope:
            st = SW.test(ws, scope, layer)
            if st.record_file.name == name:
                return st
    raise ValueError(f"{rel!r} is not a record file of this workspace")


def storage_call(ws, what: str, body: dict) -> dict:
    """Apply what a process that does not write the record file sent (runtime/storage/owner.py)."""
    from .runtime.storage import Changed
    st = storage_for(ws, body.get("file"))
    try:
        if what == "write":
            st.execute(list(body.get("statements") or []), ddl=str(body.get("ddl") or ""))
            return {"result": None}
        if what == "land":
            doc = body.get("doc") or {}
            if doc.get("op") in ("rows", "deliveries"):                      # its rows are in files the load handed over
                from .runtime.storage import changes as CH
                doc = CH.received(doc, ws.state / "runtime" / CH.SENT)
            return {"result": st.land(doc)}
        if what == "refresh":
            tables = body.get("tables")
            return {"result": st.refresh(tables if tables not in (None, "*") else "*", body.get("max_age"))}
    except Changed as e:
        return {"changed": str(e)}
    raise ValueError(f"no such storage call: {what}")


def api_file(ws) -> Path:
    return ws.state / "internal" / "api.json"


def ensure(ws, port: int | None = None) -> dict:
    """Create (once) the token and record where the service listens. Returns the document."""
    f = api_file(ws)
    f.parent.mkdir(parents=True, exist_ok=True)
    try:
        doc = json.loads(f.read_text())
    except (OSError, ValueError):
        doc = {}
    port = int(port or ws.dashboard_port)
    new = {"token": doc.get("token") or secrets.token_urlsafe(32), "port": port,
           "host_url": f"http://127.0.0.1:{port}", "container_url": f"http://{CONTAINER_HOST}:{port}"}
    if new != doc:
        tmp = f.with_suffix(".tmp")
        tmp.write_text(json.dumps(new, indent=1))
        os.chmod(tmp, 0o600)
        os.replace(tmp, f)
    from . import clock as CK
    CK.share(ws.root)                                   # a load in Airflow counts from the same day
    from .workspace import share_thresholds
    share_thresholds(ws.root)                           # and works with the same numbers
    return new


class ApiError(RuntimeError):
    pass


class TooLarge(ApiError):
    """A message larger than the service takes: a limit of this system, never told as an unreachable service."""


class Client:
    def __init__(self, url: str, token: str, timeout: float = 600):
        self.url, self.token, self.timeout = url.rstrip("/"), token, timeout

    @classmethod
    def for_workspace(cls, ws, timeout: float = 600) -> "Client":
        try:
            doc = json.loads(api_file(ws).read_text())
        except (OSError, ValueError):
            raise ApiError(f"no internal API file at {api_file(ws)}: start the service with `pa up`") from None
        in_container = os.environ.get("PA_IN_CONTAINER") == "1"
        return cls(doc["container_url" if in_container else "host_url"], doc["token"], timeout)

    def call(self, method: str, path: str, body=None):
        data = None if body is None else json.dumps(body, default=str).encode()
        size = len(data or b"")
        if size > MAX_BODY:                    # said as what it is, and never sent (brief AC, stage 1)
            raise TooLarge(f"the message for {path} is {size / 1048576:,.0f} MB, and one message holds at most "
                           f"{MAX_BODY / 1048576:,.0f} MB: this load moves more rows at once than this system can send")
        req = urllib.request.Request(self.url + path, data=data, method=method,
                                     headers={HEADER: self.token, "Content-Type": "application/json"})
        try:
            with urllib.request.urlopen(req, timeout=self.timeout) as r:
                return json.loads(r.read().decode() or "{}")
        except urllib.error.HTTPError as ex:
            text = ex.read().decode(errors="replace")[:500]
            raise ApiError(f"the service refused {method} {path}: HTTP {ex.code} {text}") from None
        except (urllib.error.URLError, OSError) as ex:
            cut = getattr(ex, "reason", ex)
            if isinstance(cut, (BrokenPipeError, ConnectionResetError)):
                raise ApiError(f"the connection to the service ended while {method} {path} ({size / 1048576:,.1f} MB) was being "
                               f"sent ({cut}): it was stopped, or it did not take the message") from None
            if isinstance(cut, TimeoutError):
                raise ApiError(f"the service did not answer {method} {path} within {self.timeout:,.0f} seconds") from None
            raise ApiError(f"the service is not reachable at {self.url} ({ex}); it is started by `pa up`") from None

    def get(self, path: str):
        return self.call("GET", path)

    def post(self, path: str, body: dict):
        return self.call("POST", path, body)


class Api:
    """The handlers. `service` is the running Service (pipeline_agent/service.py)."""

    def __init__(self, service, token: str):
        self.svc, self.token = service, token

    def authorised(self, headers) -> bool:
        return hmac.compare_digest(str(headers.get(HEADER) or ""), self.token)

    def handle(self, method: str, path: str, body: dict | None) -> tuple[int, dict]:
        svc = self.svc
        try:
            if (method, path) == ("GET", "/internal/status"):
                return 200, svc.status()
            if method == "GET" and (path == "/internal/detect/plan" or path.startswith("/internal/detect/plan/")):
                svc.note_run(urllib.parse.unquote(path.rsplit("/", 1)[1]) if path.count("/") > 3 else None, "plan_at")
                from . import ledger
                return 200, {"clock": svc.clock().to_doc(), "ledger": svc.store.ledger(), "coming": ledger.coming(svc.ws)}
            if (method, path) == ("POST", "/internal/detect/report"):
                # from before the pass is applied until the loads of its files are started (or found
                # not to be needed), the pass is "being decided": whoever reads what the pass
                # recorded and then sees nothing being decided knows its loads have been started
                with svc.deciding_arrivals():
                    doc = svc.apply_pass(body or {})
                    svc.note_run((body or {}).get("run_id"), "report_at", summary=doc,
                                 pass_started_at=(body or {}).get("started_at"))
                    try:                               # the pass is applied; starting loads never fails it
                        svc.load_arrivals(body or {})
                    except Exception as ex:            # noqa: BLE001
                        svc.log(f"loads: {type(ex).__name__}: {ex}")
                    svc.follow_waiting(body or {})
                return 200, doc
            if (method, path) == ("POST", "/internal/pipelines/submit"):
                return 200, svc.submit_pipeline_job(body or {})
            if (method, path) == ("POST", "/internal/proposals/apply"):
                return 200, svc.apply_proposal(str((body or {}).get("proposal_id") or ""),
                                               list((body or {}).get("confirm_redefined") or []),
                                               bool((body or {}).get("force_drift")), channel="cli",
                                               unproven=str((body or {}).get("unproven") or ""))
            if (method, path) == ("POST", "/internal/proposals/reject"):
                return 200, svc.reject_proposal(str((body or {}).get("proposal_id") or ""),
                                                str((body or {}).get("reason") or ""), channel="cli")
            if (method, path) == ("POST", "/internal/storage/token"):
                return 200, storage_token(svc.ws, str((body or {}).get("project") or ""))
            if method == "POST" and path in ("/internal/storage/write", "/internal/storage/land",
                                             "/internal/storage/refresh"):
                return 200, storage_call(svc.ws, path.rsplit("/", 1)[1], body or {})
            if (method, path) == ("POST", "/internal/warehouse/look"):
                b = body or {}
                from .runtime.storage import workspace as SW
                layer = next((ly for ly in SW.LAYERS
                              if str(b.get("file") or "") == SW.live(svc.ws, ly).record_file.name), None)
                if layer is None:
                    return 200, {"findings": 0, "looked": False}          # only the live area is watched
                from .runtime.storage import watch as WC
                t = WC.key_of(layer, str(b.get("table") or ""))
                doc = svc.warehouse_tick(only=[t], interval=False, full_now=[t] if b.get("full") else ())
                return 200, {"looked": True, "findings": sum(len(p["findings"]) for p in doc["pipelines"].values())}
            if (method, path) == ("POST", "/internal/incidents/load-anyway"):
                return 200, svc.load_anyway(str((body or {}).get("incident_id") or ""), channel="cli")
            if (method, path) == ("POST", "/internal/incidents/action"):
                b = body or {}
                return 200, svc.incident_action(str(b.get("action") or ""), str(b.get("incident_id") or ""),
                                                str(b.get("note") or ""), channel="cli",
                                                tables=[str(t) for t in b["tables"]] if isinstance(b.get("tables"), list) else None,
                                                file=str(b.get("file") or ""), rows=str(b.get("rows") or ""),
                                                like=bool(b.get("like")))
            if (method, path) == ("POST", "/internal/files/take-back"):
                return 200, svc.files_taken_back(str((body or {}).get("key") or ""), channel="cli")
            if (method, path) == ("POST", "/internal/digest/send"):
                return 200, svc.send_digest()
            if (method, path) == ("POST", "/internal/business/close"):
                b = body or {}
                return 200, {"closed": svc.close_business_alerts(list(b.get("alert_ids") or []), str(b.get("rule_id") or ""),
                                                                 str(b.get("note") or ""), channel="cli")}
            if (method, path) == ("POST", "/internal/business/evaluate"):
                out = svc.business_tick(force=True) or {"raised": [], "existing": 0, "errors": {}}
                return 200, {"raised": len(out["raised"]), "existing": out["existing"], "errors": out.get("errors") or {}}
            if (method, path) == ("POST", "/internal/set-aside"):
                b = body or {}
                return 200, svc.set_aside_action(str(b.get("action") or ""), str(b.get("pipeline_id") or ""),
                                                 str(b.get("rule_id") or ""), str(b.get("note") or ""), channel="cli")
            if (method, path) == ("POST", "/internal/feed/ack"):
                return 200, svc.acknowledge(list((body or {}).get("keys") or []), channel="cli")
            if (method, path) == ("POST", "/internal/feed/treat"):
                b = body or {}
                return 200, svc.treat_differently(str(b.get("incident_id") or ""), str(b.get("instruction") or ""),
                                                  channel="cli")
            if (method, path) == ("POST", "/internal/incidents/report"):
                b = body or {}
                return 200, svc.report_incident(str(b.get("pipeline_id") or ""), str(b.get("source_id") or ""),
                                                str(b.get("period") or ""), str(b.get("text") or ""), channel="cli")
        except SystemExit as ex:                       # healing signals refusals this way
            return 409, {"refused": [str(ex)]}
        except Exception as ex:                        # noqa: BLE001
            return 500, {"error": f"{type(ex).__name__}: {ex}"}
        return 404, {"error": "no such internal endpoint"}
