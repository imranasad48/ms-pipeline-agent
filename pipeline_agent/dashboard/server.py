"""Live dashboard server (stdlib only, localhost): rebuild per request + approve/reject POSTs.

GET  /  /pipelines  /pipeline/<id>  /incidents  /proposals  /governance   (see pages.route)
POST /approve  proposal_id, confirm=apply [, confirm_check=<name> ...] -> healing.proposals.apply_proposal
               (== `pa heal apply`); refused while a pipeline-generation job is active. A proposal that
               redefines checks is applied only if every redefined check is named in confirm_check
               (the second confirmation). The incidents become `applied` and a verify job is queued.
POST /load-anyway  incident_id, confirm=load -> release the hold an open incident puts on a load
POST /reject   proposal_id, reason        -> healing.proposals.reject_proposal  (== `pa heal reject`)
GET  /health  /health/ingestion|storage|quality|querying   the Health area (health.py)
GET  /health/files|runs|incidents|checks|quarantine         the rows behind a number on those pages
POST /health/query  sql [, output=csv]    -> one read-only statement against the warehouse (query.py);
                                             logged in state/query_log.db, answered as a page or as CSV
Both redirect (303) back to a page that shows the result once; the message is kept here and never
travels in the web address (flash.py). An approve
without confirm=apply (i.e. not sent from the "Confirm apply to production" step) is refused.

/internal/...  the service's internal API (pipeline_agent/internal_api.py): token, JSON, no browser.

Pipeline generation (live only; see jobs.py):
GET  /new                      source catalog + form
POST /generate                 sources, pipeline_id, prompt -> 303 /jobs/<id> (or the form again with errors)
GET  /jobs  /jobs/<id>         job list / live job page
GET  /jobs/<id>/poll?offset=N  JSON: status, new log text, head html (the job page polls this every 2 s)
POST /jobs/<id>/cancel         stop the job's whole process group
POST /pipeline/<id>/orchestrate  "Enable schedule and run now" for an existing pipeline -> 303 /jobs/<id>
POST /pipeline/<id>/replace    prompt, confirm=replace -> a replace job (staged, validated, then installed)
POST /rebuild-table            the same, from the page of the table (pipeline_id, prompt, confirm=replace)
POST /pipeline/<id>/remove     confirm_id=<id> -> a remove job (DAG, files, table; recorded in the history)
                                 (refused while a job is active)
Every POST gets the same same-origin check.

Airflow status on pages comes from StatusCache (refreshed in a background thread): no page request
ever waits for the airflow CLI.
"""
from __future__ import annotations

from ..dashboard.ui.words import count as _count

import http.server
import json
from pathlib import Path
import re
import sys
import urllib.parse

from pipeline_agent.healing.proposals import apply_proposal, decision_record, reject_proposal
from pipeline_agent.healing.settings import Settings

from .airflow import StatusCache
from .. import typed
from . import flash as FL
from .data import Paths
from .genpages import poll_json, render_job, render_jobs, render_new
from .jobs import GENERATING_REFUSAL, GenConfig, JobManager, Refused, active_job_on_disk
from .layout import Links, not_found
from .pages import route

MAX_BODY = 64 * 1024
CONNECTION_TIMEOUT_S = 120
STATIC_TYPES = {".css": "text/css; charset=utf-8", ".js": "text/javascript; charset=utf-8", ".svg": "image/svg+xml",
                ".woff2": "font/woff2", ".txt": "text/plain; charset=utf-8", ".png": "image/png"}


class Server(http.server.ThreadingHTTPServer):
    """One thread per request, so one slow page never holds up another; a deeper queue of
    connections waiting to be accepted than the standard 5."""
    request_queue_size = 128
    daemon_threads = True
_JOB = re.compile(r"^/jobs/([^/]+)(/poll|/cancel|/approve|/decline|/again)?$")
_ORCH = re.compile(r"^/pipeline/([a-z][a-z0-9_]{1,47})/(orchestrate|replace|remove)$")


# the commands a person types words into, as the service hears them
BY_A_PERSON = ("/internal/incidents/", "/internal/proposals/", "/internal/feed/", "/internal/set-aside")
# what a person reads when a button failed in a way nobody foresaw; the error itself is in the service's log
NOT_DONE = ("That did not work, because of an error on the system's side. What it was is written in the service's log. "
            "Please try once more.")

def _case_closed(out: dict) -> str:
    n, left = len(out.get("closed") or []), out.get("left") or {}
    return (f"{n} finding{'' if n == 1 else 's'} of the case closed with your note; nothing was changed."
            + (f" {len(left)} stay{'s' if len(left) == 1 else ''} open: {'; '.join(sorted(set(left.values())))}." if left else ""))


def _pipeline_ids(paths: Paths) -> set:
    import yaml
    out = set()
    for p in sorted(paths.manifests.glob("*.yaml")):
        try:
            out.add(str((yaml.safe_load(p.read_text()) or {}).get("pipeline_id", p.stem)))
        except Exception:
            continue
    return out


def make_handler(paths: Paths, settings: Settings, jobs: JobManager | None = None,
                 airflow_status: StatusCache | None = None, service=None, lifecycle=None):
    if airflow_status is None and jobs is not None:
        airflow_status = StatusCache(jobs.airflow)
    if lifecycle is None and service is not None:
        lifecycle = service.life

    _setup_box: dict = {}


    def _reporting_context(own_gathering: bool = False):
        """(workspace root, live ready storage, chart catalog). The catalog is worked out again when a
        table is loaded or built again (dashboards/catalog.py for_world). ``own_gathering``: read the
        records into a World of its own instead of the pages' shared one, which is reused for a few
        seconds whatever changes (model.KEEP_S) and must not be filled by anyone but a reader."""
        from .. import workspace as W
        from ..dashboards import catalog as DC
        from ..runtime.storage import workspace as SW
        from .ui import model as M
        ws = service.ws if service is not None else W.load(paths.root)
        w = M.World(paths) if own_gathering else M.world(paths)
        live, catalog = DC.for_world(w, lambda: SW.live(ws))
        return Path(ws.root), live, catalog

    def _warm():
        """The catalog worked out once the service is up, so the first look at the ask page or the
        first Grafana panel does not wait for it (on BigQuery: calls per table). Its gathering stays
        its own: put in the pages' shared one, a page read just after a load showed the records from
        before it."""
        try:
            _reporting_context(own_gathering=True)
        except Exception:                                            # noqa: BLE001  (the page works it out itself)
            pass
    if service is not None:
        import threading
        threading.Thread(target=_warm, name="dashboards-catalog", daemon=True).start()

    class Handler(http.server.BaseHTTPRequestHandler):
        server_version = "DatautonomicDashboard"
        timeout = CONNECTION_TIMEOUT_S       # a client that stops sending or reading frees its thread

        def log_message(self, fmt, *args):          # quiet: only a person's POSTs are logged
            if self.command == "POST" and not self.path.startswith("/internal/"):
                super().log_message(fmt, *args)

        def log_error(self, fmt, *args):            # what went wrong is always written, whoever asked and however: a page that
            import traceback                        # sends a person to this log must find it there, with the place in the code
            super().log_message(fmt, *args)
            if sys.exc_info()[0] is not None:
                sys.stderr.write(traceback.format_exc())
                sys.stderr.flush()

        def _send(self, code: int, body: bytes, ctype="text/html; charset=utf-8", headers=()):
            self.send_response(code)
            self.send_header("Content-Type", ctype)
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Cache-Control", "no-store")
            for k, v in headers:
                self.send_header(k, v)
            self.end_headers()
            self.wfile.write(body)

        def _static(self, name: str):
            """A file of dashboard/static: no folder outside it, kept by the browser for an hour."""
            base = (Path(__file__).parent / "static").resolve()
            f = (base / name).resolve()
            if base not in f.parents or not f.is_file():
                return self._send(404, b"not found", "text/plain")
            kind = STATIC_TYPES.get(f.suffix.lower(), "application/octet-stream")
            body = f.read_bytes()
            self.send_response(200)
            self.send_header("Content-Type", kind)
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Cache-Control", "public, max-age=3600")
            self.end_headers()
            self.wfile.write(body)

        _back = None            # set per POST: the everyday page (dashboard/ui) whose button was used
        _form: dict = {}

        def _redirect(self, msg: str, err: bool = False, to: str = "/"):
            words, self._typed = getattr(self, "_typed", ""), ""
            typed.ended(paths.root, words, msg if err else "")   # how the form that carried a person's words ended
            if self._back:      # a button of an everyday page: back to that page, told in plain words
                from .ui import serve as UI
                to, msg = self._back, UI.said(urllib.parse.urlparse(self.path).path, self._form, msg, err)
            if err and words:
                msg += " What you typed is kept."
            self._send(303, b"", headers=[("Location", to), ("Set-Cookie", FL.put(msg, err))])

        def _generating(self) -> dict | None:
            """The active generation job (this server's, or one recorded on disk by another process)."""
            if jobs is None:
                return None
            return jobs.active() or active_job_on_disk(jobs.cfg.jobs_dir)

        def _gen_get(self, path: str, q: dict):
            """(code, body, ctype) for /new and /jobs*, or None when the path is not one of them."""
            if jobs is None or not (path == "/new" or path.startswith("/jobs/")):     # /jobs: System › Jobs
                return None
            pipes = _pipeline_ids(paths)
            if path == "/new":                                     # D21: three steps, in the one layout
                from .ui import engineer as E
                return 200, E.new_pipeline(paths, jobs, q if (q.get("source") or q.get("pipeline_id")) else None), \
                    "text/html; charset=utf-8"
            if path == "/jobs":
                return 200, render_jobs(jobs, pipes), None
            m = _JOB.match(path)
            if m and m.group(2) == "/poll":
                try:
                    off = max(0, int((q.get("offset") or ["0"])[0]))
                except ValueError:
                    off = 0
                body = poll_json(jobs, m.group(1), off, pipes)
                if body is not None:
                    return 200, body, "application/json; charset=utf-8"
            elif m and not m.group(2):
                html = render_job(jobs, m.group(1), pipes)
                if html is not None:
                    return 200, html, None
            return 404, not_found("No such generation job.", Links(True)), None

        def _internal(self, method: str):
            """The internal API: token required, JSON in and out."""
            import json
            from ..internal_api import MAX_BODY as API_MAX
            if service is None or not service.api.authorised(self.headers):
                return self._send(403, b'{"error": "forbidden"}', "application/json")
            body = None
            if method == "POST":
                try:
                    n = int(self.headers.get("Content-Length") or 0)
                except ValueError:
                    n = -1
                if not 0 <= n <= API_MAX:
                    return self._send(413, json.dumps({"error": f"the message is {max(n, 0) / 1048576:,.0f} MB; one message holds at "
                                                       f"most {API_MAX / 1048576:,.0f} MB"}).encode(), "application/json")
                try:
                    body = json.loads(self.rfile.read(n).decode("utf-8") or "{}")
                except ValueError:
                    return self._send(400, b'{"error": "not JSON"}', "application/json")
            path = urllib.parse.urlparse(self.path).path
            words = typed.keep(paths.root, path, body, service.settings.actor or "", "cli") if (
                isinstance(body, dict) and path.startswith(BY_A_PERSON)) else ""
            code, doc = service.api.handle(method, path, body)
            typed.ended(paths.root, words, "" if code == 200 else str(doc.get("refused") or doc.get("error") or code))
            self._send(code, json.dumps(doc, default=str).encode(), "application/json")

        def do_GET(self):
            url = urllib.parse.urlparse(self.path)
            if url.path == "/__alive":           # the service's watchdog: answered before any page work
                return self._send(200, b"ok", "text/plain")
            from .ui import kit as _K
            _K.CURRENT.set(paths)                # the frame of every page names this workspace
            _K.SAID.set(("", False))
            if url.path.startswith("/internal/"):
                return self._internal("GET")
            if url.path == "/said":                      # what the last button said, for a program that pressed it
                kept = FL.take(self.headers.get("Cookie")) or ("", False)
                return self._send(200, json.dumps({"msg": kept[0], "err": kept[1]}).encode(), "application/json; charset=utf-8")
            if url.path == "/fresh":                     # brief X7: is what a page shows still what is on record?
                from .ui import kit as _K2, model as _M, words as _W
                det = (service.checked() if service is not None else {}).get("detection") or {}
                return self._json(200, {"v": _M.version_now(paths), "checked": _K2.checked_words(_W.parse_time(det.get("last_pass_at")))})
            if url.path.startswith("/static/"):          # the design system, the font, Chart.js: files of the package
                return self._static(url.path[len("/static/"):])
            q = urllib.parse.parse_qs(url.query)
            q.pop("msg", None)                           # a message is never taken from the address
            q.pop("err", None)
            if url.path.startswith("/reporting/"):       # brief X3: one chart's rows, as JSON; never SQL
                return self._reporting(url.path, q)
            if url.path == "/view":                      # Everyday | Engineer, remembered by this browser (D10)
                from .ui import frame as UF, serve as UI
                on = (q.get("mode") or [""])[0] == "engineer"
                back = UI.view_back((q.get("back") or ["/"])[0], on)
                return self._send(303, b"", headers=[("Location", back), ("Set-Cookie", UF.cookie_for(on))])
            from .ui import frame as UF, serve as UI
            eng = UF.engineer_on(self.headers.get("Cookie"))
            quiet = url.path.endswith(("/poll", "/status", "/body")) or self.headers.get("X-Refresh")   # a page asking for itself
            kept = FL.take(self.headers.get("Cookie")) if not quiet else None
            if kept:                                     # what the button just pressed did: shown once
                q["msg"] = [kept[0]]
                if kept[1]:
                    q["err"] = ["1"]
            if url.path in ("/switching", "/switch/status", "/workspaces/add"):    # D11
                return self._switch_get(url.path, q, eng)
            if url.path == "/fresh/frame":
                return self._send(200, UI.frame_page(paths, eng, service.checked() if service is not None else None).encode())
            if url.path in ("/assistant", "/assistant/body"):                 # brief X2, stage 3
                return self._asst_get(url.path, q, eng)
            if url.path.startswith("/classic/"):     # the older technical pages, unlinked, as tools read them
                url = url._replace(path=url.path[len("/classic"):])     # (the demo sweep: evaluation/sweep.py)
            try:
                first = None if self.path.startswith("/classic/") else self._setup_get(url.path.rstrip("/") or "/", q, eng)
                if first is not None:
                    return first
                gen = None if self.path.startswith("/classic/") else self._gen_get(url.path.rstrip("/") or "/", q)
                if gen is not None:
                    code, page, ctype = gen
                    if not ctype:
                        page = UI.dress(page, eng, self.path)
                    return self._send(code, page.encode(), *( [ctype] if ctype else []))
                new = None if self.path.startswith("/classic/") else UI.get(paths, url.path, q, eng,  # dashboard/ui
                             generating=self._generating() if url.path.startswith("/review/") else None,
                             runtime=(service.status() if (url.path.rstrip("/") in ("", "/health", "/overview", "/system")
                                                            or url.path.startswith("/health/")) else service.checked())
                             if service is not None else None,
                             jobs=jobs, airflow=airflow_status.get() if airflow_status is not None
                             and url.path.rstrip("/") == "/pipelines" else None)
                if new is not None and new[2] == "redirect":          # an old address: its new place (brief X1)
                    return self._send(303, b"", headers=[("Location", new[1])])
                if new is not None:
                    return self._send(new[0], new[1].encode(), new[2])
                rpath = UI.MOVED.get(url.path.rstrip("/"), url.path)  # the technical pages, at their addresses
                code, page = route(paths, rpath, q, live=True, flash=(q.get("msg") or [""])[0],
                                   flash_error="err" in q,
                                   generating=self._generating() if (rpath in ("/", "/index.html")
                                                                      or rpath.startswith("/pipeline/")) else None,
                                   airflow=airflow_status.get() if airflow_status is not None else None,
                                   runtime=service.status() if service is not None else None)
                msg = (q.get("msg") or [""])[0]
                if msg and rpath.rstrip("/") not in ("", "/index.html"):   # the overview shows its own
                    from html import escape
                    page = page.replace("<main>", f'<main><section class="card notice{" err" if "err" in q else ""}">'
                                                  f'{escape(msg)}</section>', 1)
                page = UI.dress(page, eng, self.path)
            except Exception as ex:                # never a traceback in the browser
                self.log_error("GET %s failed: %s: %s", url.path, type(ex).__name__, ex)
                code, page = 500, not_found("This page could not be rendered; see the server log.", Links(True))
            self._send(code, page.encode())

        def do_POST(self):
            self._typed, why = "", "it was cut off"
            try:
                self._post()
                why = ""
            finally:                                           # a form that ends without leading to another page
                typed.ended(paths.root, self._typed, why)

        def _post(self):
            if self.path.startswith("/internal/"):
                return self._internal("POST")
            from .ui import kit as _K
            _K.CURRENT.set(paths)
            origin = self.headers.get("Origin")
            if origin and urllib.parse.urlparse(origin).netloc != self.headers.get("Host"):
                return self._send(403, b"cross-origin POST refused", "text/plain")
            try:
                n = int(self.headers.get("Content-Length") or 0)
            except ValueError:
                n = -1
            if not 0 <= n <= MAX_BODY:
                return self._send(413, b"request body too large", "text/plain")
            form = urllib.parse.parse_qs(self.rfile.read(n).decode("utf-8", errors="replace"),
                                         keep_blank_values=True)
            from .ui import frame as UF, serve as UI
            self._form, self._back = form, UI.back_of(form)
            self._typed = typed.keep(paths.root, self.path, form, (service.settings.actor if service is not None else
                                     getattr(settings, "actor", "")) or "")       # before anything else is done with it
            from . import health_data as _HD
            _HD.clear_cache()                                  # the page shown next says what is true after this
            if self.path == "/engineer-view":                  # remembered by this browser, in a cookie
                on = (form.get("on") or [""])[0] == "1"
                return self._send(303, b"", headers=[("Location", UI.safe_back(form)), ("Set-Cookie", UF.cookie_for(on))])
            if self.path == "/settings/notify":
                return self._notify_post(form)
            if self.path == "/settings/people":
                return self._people_post(form)
            if self.path == "/settings/timezone":
                return self._timezone_post(form)
            if self.path == "/dashboards/ask" or re.fullmatch(r"/dashboards/[a-z0-9-]{1,60}/(accept|discard|remove|change)", self.path):
                return self._dashboards_post(form)
            if self.path.startswith("/setup/"):
                return self._setup_post(form)
            if jobs is not None and (self.path in ("/generate", "/rebuild-table") or _JOB.match(self.path) or _ORCH.match(self.path)):
                return self._gen_post(form)
            if self.path == "/health/query":
                return self._query(form)
            if self.path in ("/switch", "/switch/cancel", "/workspaces/add"):
                return self._switch_post(form)
            if self.path in ("/assistant/ask", "/assistant/confirm"):
                return self._asst_post(form)
            if self.path == "/load-anyway":
                iid = (form.get("incident_id") or [""])[0].strip()
                if (form.get("confirm") or [""])[0] != "load":
                    return self._redirect("Load anyway needs its confirmation ticked. Nothing changed.", True)
                try:
                    if service is not None:
                        out = service.load_anyway(iid, channel="dashboard")
                    elif lifecycle is not None:
                        out = {"pipeline_id": lifecycle.load_anyway(iid, decision_record("dashboard", settings.actor))["pipeline_id"]}
                    else:
                        return self._redirect("No life cycle in this process: use `pa heal load-anyway`.", True)
                    return self._redirect(out.get("text") or f"Hold released: the next run of {out['pipeline_id']} loads. "
                                          f"Incident {iid} stays open; the decision is recorded.")
                except (SystemExit, KeyError, ValueError) as ex:
                    return self._redirect(f"Refused: {ex}", True)
            if self.path == "/source-says":
                return self._source_says(form)
            if self.path == "/rule-says":                     # the owner's word on a rule that was assumed (assumed.py)
                f = {k: (v or [""])[0].strip() for k, v in form.items()}
                if service is None:
                    return self._redirect("This needs the running service (`pa up`).", True)
                try:
                    out = service.rule_says(f.get("pipeline_id", ""), f.get("rule", ""), f.get("what", ""))
                except (SystemExit, KeyError, ValueError) as ex:
                    return self._redirect(f"Nothing was changed: {ex}", True)
                return self._redirect(f"“{out['rule'][:1].upper()}{out['rule'][1:]}”: " + ("confirmed. From the next load on, a load that breaks it stops."
                                      if out["answer"] == "right" else "taken away. No row is held against it any more."))
            if self.path in ("/incident-action", "/report-incident"):
                return self._incident_post(form)
            if self.path == "/files/take-back":
                if service is None:
                    return self._redirect("This needs the running service (`pa up`).", True)
                try:
                    service.files_taken_back((form.get("key") or [""])[0])
                except (SystemExit, KeyError, ValueError) as ex:
                    return self._redirect(f"Refused: {ex}", True)
                return self._redirect("Taken back: the next check looks at these files again.")
            if self.path == "/tables/leave-out":              # a table that could not be built and is no longer wanted
                from .. import ledger
                from .business import root_of
                tid, root = (form.get("table") or [""])[0].strip(), root_of(paths)
                gone = next((t for t in ledger.missing(root, paths.manifests) if t["table"] == tid and t["state"] == ledger.MISSING), None)
                if gone is None:
                    return self._redirect("That table does not wait for an answer any more.", True)
                flow = self._setup()
                if flow is not None and tid in ((flow.doc().get("build") or {}).get("tables") or {}):
                    flow.leave_table(tid)
                else:
                    ledger.table_says(root, ledger.LEFT_OUT, tid, by=settings.actor)
                return self._redirect(f"“{gone['name']}” is left out. Recorded with your name.")
            if self.path in ("/feed/ack", "/feed/treat"):
                return self._feed_post(form)
            if self.path in ("/policy/set", "/policy/unset", "/policy/rows", "/policy/save", "/policy/normal-undo", "/policy/worth"):
                return self._policy_post(form)
            if self.path in ("/business/rule", "/business/remove", "/business/close", "/business/take", "/business/leave"):
                return self._business_post(form)
            if self.path == "/set-aside":
                def f(k):
                    return (form.get(k) or [""])[0].strip()
                back = f"/quarantine/{f('pipeline_id')}"
                if service is None:
                    return self._redirect("This needs the running service (`pa up`), or `pa heal set-aside`.", True, to=back)
                try:
                    out = service.set_aside_action(f("action"), f("pipeline_id"), f("rule_id"), f("note"), "dashboard")
                except (SystemExit, KeyError, ValueError) as ex:
                    return self._redirect(f"Not done: {ex}", True, to=back)
                return self._redirect(
                    "Recorded with your name: the rows stay out of the table." if out.get("decision") == "bad" else
                    "The rule was removed; the rows are loaded with the pipeline's next run. Recorded with your name.",
                    to=back)
            if self.path not in ("/approve", "/reject"):
                return self._send(404, b"not found", "text/plain")
            pid = (form.get("proposal_id") or [""])[0].strip()
            if not pid:
                return self._redirect("missing proposal_id", True)
            try:
                if self.path == "/approve":
                    if (form.get("confirm") or [""])[0] != "apply":
                        return self._redirect("Approve needs the explicit confirm step "
                                              "(\u201cConfirm apply to production\u201d). Nothing was applied.", True)
                    if self._generating():
                        return self._redirect(GENERATING_REFUSAL + " Nothing was applied.", True)
                    named = [c for c in (form.get("confirm_check") or []) if c]
                    from .ui import frame as _UF          # approving in spite of an objection exists in the Engineer view only
                    words = (form.get("unproven") or [""])[0] if _UF.engineer_on(self.headers.get("Cookie")) else ""
                    from ..healing import approving as APR
                    table = self._table_of(pid)
                    end = APR.start(pid, lambda: apply_proposal(settings, pid, channel="dashboard", confirm_redefined=named,
                                                                lifecycle=lifecycle, unproven=words))
                    from .health_data import clear_cache
                    clear_cache()                                 # the next page shows what is so now
                    if end["state"] == "running":
                        self._back = None                         # not the page it was pressed on: this one shows how it ends
                        return self._redirect(f"Approved. Something came since the change was tested, so every table it touches is loaded with it "
                                              f"once more in the test area first. {table} is changed when that passes, and this page says how it "
                                              "ended. You need not wait here.", to=f"/review/{pid}")
                    if end["state"] == "refused":
                        raise end["error"]
                    return self._redirect(f"Approved. The change to {table} is installed and the table is being loaded with it now. "
                                          "It is closed when that load shows that what was seen is gone. "
                                          "Recorded with your name.")
                reason = (form.get("reason") or [""])[0].strip()
                if not reason:
                    return self._redirect("A rejection reason is required.", True)
                reject_proposal(settings, pid, reason, channel="dashboard", lifecycle=lifecycle)
                self._redirect("Rejected. Nothing was changed. What was seen stays open: say what should happen instead, "
                               "or close it. Recorded with your name.")
            except SystemExit as ex:               # healing code signals refusals this way
                self._redirect(f"Refused: {ex}", True)
            except Exception as ex:
                self.log_error("POST %s failed: %s: %s", self.path, type(ex).__name__, ex)
                self._redirect(NOT_DONE, True)

        # ---------------------------------------------------------- the assistant (brief X2, stage 3)
        def _asst_get(self, path: str, q: dict, eng: bool):
            from . import asstroutes as AR
            from .ui import kit as _K
            if paths.root is None:
                return self._send(404, b"no workspace", "text/plain")
            try:
                _K.RUNTIME.set(service.checked() if service is not None else None)
                if path == "/assistant/body":
                    conv = AR.conv_of((q.get("c") or [""])[0])
                    return self._send(200, AR.as_json({"c": conv, "html": AR.body(paths, conv)}), "application/json; charset=utf-8")
                return self._send(200, AR.page(paths, q, eng).encode())
            except Exception as ex:                                        # noqa: BLE001
                self.log_error("GET %s failed: %s: %s", path, type(ex).__name__, ex)
                return self._send(500, b"the assistant could not be shown", "text/plain")

        def _asst_post(self, form: dict):
            from . import asstroutes as AR
            if paths.root is None:
                return self._send(404, b"no workspace", "text/plain")
            who = (service.settings.actor if service is not None else settings.actor) or "unknown"
            try:
                if self.path == "/assistant/ask":
                    out = AR.ask(paths, form, who, jobs)
                else:
                    out = AR.confirm(paths, form, who, service=service, jobs=jobs)
            except Exception as ex:                                        # noqa: BLE001
                self.log_error("POST %s failed: %s: %s", self.path, type(ex).__name__, ex)
                out = {"c": AR.conv_of((form.get("c") or [""])[0]), "error": NOT_DONE}
            if "application/json" in (self.headers.get("Accept") or ""):
                if out.get("error") and "html" not in out:
                    out["html"] = AR.body(paths, out["c"])
                return self._send(200, AR.as_json(out), "application/json; charset=utf-8")
            if out.get("go"):
                return self._send(303, b"", headers=[("Location", out["go"])])
            back = urllib.parse.quote((form.get("back") or ["/"])[0], safe="/")
            to = f"/assistant?c={out['c']}&back={back}"
            return self._send(303, b"", headers=[("Location", to)]
                              + ([("Set-Cookie", FL.put(out["error"], True))] if out.get("error") else []))

        # ---------------------------------------------------------- the setup conversation (setup/)
        def _setup(self):
            """The setup conversation of this workspace (None: this server shows no workspace)."""
            if service is not None:
                return service.setup_flow()
            if "flow" not in _setup_box:
                _setup_box["flow"] = None
                root = paths.root
                if root is not None and (Path(root) / "workspace.yaml").is_file():
                    from .. import workspace as WS
                    from ..setup.flow import Setup
                    _setup_box["flow"] = Setup(WS.load(root), jobs=jobs)
            return _setup_box["flow"]

        def _switch_get(self, path: str, q: dict, eng: bool):
            """D11: the switching progress (this service answers until it is stopped), Add workspace."""
            from .. import switcher as SW
            from .ui import switchpage
            if path == "/switch/status":
                body = json.dumps(switchpage.status(SW.read(), "service", str(paths.root.resolve()) if paths.root else ""))
                return self._send(200, body.encode(), "application/json; charset=utf-8")
            if path == "/switching":
                doc = SW.read()
                if not doc:
                    return self._send(303, b"", headers=[("Location", "/")])
                return self._send(200, switchpage.render(doc).encode())
            from .ui import serve as UI
            page = UI.add_workspace_page(paths, eng, (q.get("msg") or [""])[0], "err" in q)
            return self._send(200, page.encode())

        def _switch_post(self, form: dict):
            """Switch to a workspace on the list, or make a new one and switch to it (its Home is the
            setup conversation). Only the running service switches: it is the one being stopped."""
            from .. import switcher as SW, workspaces as WL, workspace as WS

            def f(k):
                return (form.get(k) or [""])[0].strip()
            back = "/workspaces/add" if self.path == "/workspaces/add" else "/"

            def refuse(msg):
                return self._send(303, b"", headers=[("Location", back), ("Set-Cookie", FL.put(msg, True))])
            if self.path == "/switch/cancel":
                why = SW.cancel()
                return self._send(303, b"", headers=[("Location", "/switching"), *([("Set-Cookie", FL.put(why, True))] if why else [])])
            if service is None or paths.root is None:
                return refuse("Switching needs the running service (pa up). From a terminal: pa down here, "
                              "then pa up --detach in the other workspace's folder.")
            if SW.busy():
                return self._send(303, b"", headers=[("Location", "/switching")])
            from ..setup import flow as SF
            left = f("leave")                              # brief X7: what becomes of a setup that is not finished
            if SF.unfinished(WS.load(paths.root)) and left not in ("keep", "discard"):
                from .ui import frame as UF, serve as UI
                hidden = {k: f(k) for k in ("to", "name", "folder") if f(k)}
                return self._send(200, UI.leave_setup_page(paths, UF.engineer_on(self.headers.get("Cookie")), self.path, hidden).encode())
            if self.path == "/switch":
                entry = WL.find(f("to"))
                if entry is None:
                    return refuse("That workspace is not on the list (pa workspaces list).")
                target = entry["root"]
            else:
                name = f("name")
                slug = re.sub(r"[^a-z0-9]+", "_", name.lower()).strip("_")[:40]
                if not slug or not slug[0].isalpha():
                    return refuse("Give the workspace a name that starts with a letter.")
                folder = Path(f("folder")).expanduser() if f("folder") else paths.root.resolve().parent / slug
                if not folder.is_absolute():
                    return refuse("The folder must be a full path, like /Users/you/workspaces/sales.")
                if folder.exists() and any(folder.iterdir()):
                    return refuse(f"{folder} already exists and is not empty. Choose another folder.")
                try:
                    cur = WS.load(paths.root)
                    data = folder / "data"
                    data.mkdir(parents=True, exist_ok=True)
                    ws = WS.init(folder, data, name=slug, timezone=None, user=cur.user,     # this computer's zone
                                 extra={"setup": {"pending": True}})
                except (Exception, SystemExit) as ex:                 # noqa: BLE001
                    return refuse(f"The workspace was not made: {ex}")
                WL.add(ws.root, ws.name)
                target = str(ws.root)
            try:
                SW.start(paths.root, target, self.server.server_address[1], discard=left == "discard")
            except (Exception, SystemExit) as ex:                     # noqa: BLE001
                return refuse(f"Not switched: {ex}")
            return self._send(303, b"", headers=[("Location", "/switching")])

        def _setup_get(self, path: str, q: dict, eng: bool):
            """The setup page; and Home of a workspace with no pipelines is the setup conversation."""
            if path not in ("/", "/index.html", "/setup"):
                return None
            flow = self._setup()
            if flow is None:
                return None
            from ..setup import flow as SF
            if path != "/setup":
                if SF.wanted(flow.ws) and "home" not in q:
                    return self._send(303, b"", headers=[("Location", "/setup")])
                return None
            from .ui import setuppage, words as UW
            doc = flow.open(add="add" in q)
            if "add" in q:
                return self._send(303, b"", headers=[("Location", "/setup")])
            if flow.look_again():
                doc = flow.doc()
            page = setuppage.render(doc, flow.ws, eng, UW.scrub((q.get("msg") or [""])[0]), "err" in q,
                                    has_pipelines=SF.has_pipelines(flow.ws), source=(q.get("source") or [""])[0])
            return self._send(200, page.encode())

        def _setup_post(self, form: dict):
            """A button or a message of the setup conversation (setup/flow.py does it)."""
            from ..setup.flow import Refused as SetupRefused
            from .ui import setuppage
            flow = self._setup()
            if flow is None:
                return self._send(404, b"not found", "text/plain")
            def f(k):
                return (form.get(k) or [""])[0].strip()
            action = self.path[len("/setup/"):].strip("/")
            if action == "draft":                              # a field changed: kept as it stands, nothing else
                flow.draft(f("_form"), form)
                return self._send(204, b"")
            to = "/setup"
            said, restarts = "", []
            flow.restart = (lambda: restarts.append(1)) if service is not None else None
            try:
                if action == "open":
                    flow.open(add=True)
                elif action == "data":
                    said = flow.connect_data(f("path"))
                elif action == "storage":
                    said = flow.choose_storage(f("backend"), f("project"), f("location"), f("key_file"))
                elif action == "say":
                    text = f("text")
                    doc = flow.doc()
                    if text[:1] in ("/", "~") and "\n" not in text and not doc.get("understood_at") and not flow.has_pipelines():
                        said = flow.connect_data(text)           # a path typed into the conversation
                    else:
                        flow.describe(text)
                elif action == "folders":
                    flow.folders(f("key"), f("together") == "1")
                elif action == "new":
                    flow.read_new()
                elif action in ("correct", "repeats", "identifier", "undo", "zone", "rhythm"):
                    to = "/setup?" + urllib.parse.urlencode({"source": f("key")}) if action != "undo" else to   # its panel stays open
                    if action == "correct":
                        flow.correct(f("key"), f("text"))
                    elif action == "repeats":
                        flow.answer_repeats(f("key"), f("answer"))
                    elif action == "zone":
                        flow.set_zone(f("key"), f("zone"), bool(f("everywhere")))
                    elif action == "rhythm":
                        flow.set_rhythm(f("key"), f("comes"), bool(f("everywhere")))
                    elif action == "identifier":
                        flow.keep_identifier(f("key"), bool(f("everywhere")))
                    else:
                        flow.undo(f("key"))
                elif action == "connected":
                    flow.to_explain()
                elif action == "confirm":
                    flow.confirm_explain()
                elif action == "go":
                    flow.go(int(f("step") or 0))
                elif action == "plan":
                    flow.plan_again(f("text"), f("source"))
                    flow.sent("missing")
                elif action in ("decide", "table", "build"):
                    if "decisions" in form:                    # whatever happens next, nothing typed is lost
                        flow.draft("dec", form)
                    if "alerts_shown" in form:
                        flow.draft("pre", form)
                    given = setuppage.given(form, flow.doc())
                    if action == "table":
                        if "decisions" in form:
                            flow.keep_draft(given)
                        if f("rename"):
                            flow.edit_table(f("rename"), name=f("name_" + f("rename")))
                        elif f("drop") or f("keep"):
                            flow.edit_table(f("drop") or f("keep"), keep=bool(f("keep")))
                    else:
                        if "decisions" in form:
                            flow.decide(given)
                        if action == "build":
                            if "alerts_shown" in form:
                                flow.choose_alerts(given["alerts"])
                            for t in (flow.doc().get("plan") or {}).get("tables") or []:   # a new name typed and not saved yet
                                if t.get("kept") and f("name_" + t["id"]) not in ("", t["name"]):
                                    flow.edit_table(t["id"], name=f("name_" + t["id"]))
                            flow.confirm_build()
                elif action == "retry":
                    flow.retry(f("id"))
                elif action == "leave":
                    flow.leave_table(f("id"))
                else:
                    return self._send(404, b"not found", "text/plain")
            except SetupRefused as ex:
                flow.refused(action, form)
                return self._redirect(str(ex), True, to=to)
            except (ValueError, OSError) as ex:
                self.log_error("POST %s failed: %s: %s", self.path, type(ex).__name__, ex)
                flow.refused(action, form)
                return self._redirect("That did not work, and nothing was changed.", True, to="/setup")
            if restarts:                                       # a new folder or storage: a fresh service reads it
                self._send(200, setuppage.wait_page().encode())
                return service.request_restart()
            return self._redirect(said, to=to) if said else self._send(303, b"", headers=[("Location", to)])

        def _business_post(self, form: dict):
            """A person adds, changes or removes a business rule, or closes business alerts."""
            from .. import business as B
            from .. import clock as CK
            from .business import root_of, rule_from_form
            def f(k):
                return (form.get(k) or [""])[0].strip()
            decided = decision_record("dashboard", settings.actor)
            root = root_of(paths)
            try:
                if self.path == "/business/rule":
                    out = B.add_or_ask(root, rule_from_form(f), paths.warehouse, CK.load(root).now(), decided)
                    if out["asked"]:
                        return self._redirect(
                            f"“{out['rule']['name']}” is not switched on yet: in the data loaded now it would raise "
                            f"{_count(out['groups'], 'alert')}. Below you switch it on or leave it out.", to="/business")
                    if service is not None:
                        service.business_tick(force=True)
                    return self._redirect(
                        f"Saved rule “{out['rule']['name']}”. In the data loaded now it matches {_count(out['rows'], 'row')} "
                        f"in {_count(out['groups'], 'alert')}; those are listed as already in the data. Logged with your name.",
                        to="/business")
                if self.path in ("/business/take", "/business/leave"):
                    now = B.load(root)
                    was = next((o for o in now["offered"] + (now["waiting"] if self.path == "/business/leave" else []) if o["rule"]["id"] == f("id")), None)
                    if was is None:
                        return self._redirect("That rule no longer waits for an answer.", True, to="/business")
                    if self.path == "/business/leave":
                        B.leave(root, f("id"), decided)
                        return self._redirect(f"“{was['rule']['name']}” is left out. Logged with your name.", to="/business")
                    out = B.add_rule(root, was["rule"], paths.warehouse, CK.load(root).now(), decided,
                                     replace=any(r["id"] == f("id") for r in B.load(root)["rules"]))
                    if service is not None:
                        service.business_tick(force=True)
                    return self._redirect(f"“{was['rule']['name']}” is switched on: {_count(out['groups'], 'alert')} already in the "
                                          "data. Logged with your name.", to="/business")
                if self.path == "/business/remove":
                    B.remove_rule(root, f("id"), decided)
                    return self._redirect("Rule removed; its alerts stay on record. Logged with your name.", to="/business")
                if service is None:
                    return self._redirect("Closing needs the running service (`pa up`), or `pa business close`.", True,
                                          to="/business")
                ticked = [x.strip() for x in form.get("alert_id") or [] if x.strip()]   # one, or several ticked
                if not ticked and not f("rule_id"):
                    return self._redirect("Tick at least one alert to close.", True, to="/business")
                n = service.close_business_alerts(ticked, f("rule_id"), f("note"), "dashboard")
                return self._redirect(f"{_count(n, 'business alert')} closed. Recorded with your name.", to="/business")
            except (B.RuleError, ValueError, SystemExit) as ex:
                return self._redirect(f"Not saved: {ex}", True, to="/business")

        def _reporting(self, path: str, q: dict):
            """GET /reporting/dashboards/<id>/charts/<id>[?from=&to=]: the rows of one chart of a live
            dashboard or a draft (dashboards/serve.py). No SQL is accepted; any other parameter is ignored."""
            m = re.fullmatch(r"/reporting/dashboards/([a-z0-9-]{1,60})/charts/([A-Za-z0-9_-]{1,40})/?", path)
            if not m:
                return self._json(404, {"error": "no such address: /reporting/dashboards/<dashboard>/charts/<chart>"})
            from ..dashboards import serve as DS
            try:
                rng = DS.day_range((q.get("from") or [""])[0], (q.get("to") or [""])[0])
            except ValueError as ex:
                return self._json(400, {"error": str(ex)})
            try:
                root, live, catalog = _reporting_context()
                from .. import workspace as W_
                tz = (service.ws if service is not None else W_.load(paths.root)).timezone
                out = DS.chart_rows(root, live, catalog, m.group(1), m.group(2), rng, log_db=paths.query_log_db, tz=tz)
            except DS.NotServed as ex:
                return self._json(404, {"error": str(ex)})
            except Exception as ex:                                  # noqa: BLE001
                return self._json(503, {"error": f"{type(ex).__name__}: {str(ex)[:300]}"})
            return self._json(200, out)

        def _json(self, code: int, doc: dict):
            return self._send(code, json.dumps(doc, default=str).encode(), "application/json")

        def _dashboards_post(self, form: dict):
            """Dashboards (brief X3): ask for one (the agent drafts it in the background), or a person's
            decision on one: accept, discard, remove. Each decision is recorded under the person's name."""
            from ..dashboards import agent as DA
            root = Path(paths.root or Path(paths.manifests).parent)
            who = settings.actor or (service.ws.user if service is not None else "")
            if self.path == "/dashboards/ask":
                q = " ".join((self._form.get("q") or [""])[0].split())
                change = (self._form.get("change") or [""])[0].strip() or None
                why = (DA.request_change(root, change, q, who) if change else
                       DA.start_draft(root, q, who, origin="page"))
                if why:
                    back = "/dashboards/ask" + (f"?change={urllib.parse.quote(change)}" if change else "")
                    return self._redirect(why, True, to=back)
                return self._redirect("Your dashboard is being drafted. It appears here in a few minutes; "
                                      "nothing is shown in Grafana until you accept it.", to="/dashboards")
            did, action = self.path.split("/")[2], self.path.split("/")[3]
            if action == "change":                      # the draft page's (or a live dashboard's) Change box
                q = " ".join((self._form.get("q") or [""])[0].split())
                why = DA.request_change(root, did, q, who)
                if why:
                    return self._redirect(why, True, to=f"/dashboards/{did}?change=1#change")
                return self._redirect("Your change is being made. The version you see stays until the new one is "
                                      "ready; nothing is shown in Grafana until you accept it.", to=f"/dashboards/{did}")
            try:
                if action == "accept":
                    doc = DA.accept(root, did, who)
                    return self._redirect(f"“{doc['title']}” is live. It appears in Grafana within a few seconds.",
                                          to=f"/dashboards/{doc['id']}")
                if action == "discard":
                    DA.discard(root, did, who)
                    return self._redirect("The draft is discarded. Nothing was shown in Grafana.", to="/dashboards")
                DA.remove(root, did, who)
                return self._redirect("The dashboard is removed from Grafana. Copies you saved there yourself stay.",
                                      to="/dashboards")
            except DA.DraftError as ex:
                return self._redirect(str(ex), True, to="/dashboards")
            except Exception as ex:                                   # noqa: BLE001
                self.log_error("POST %s failed: %s: %s", self.path, type(ex).__name__, ex)
                return self._redirect(NOT_DONE, True, to="/dashboards")

        def _timezone_post(self, form: dict):
            """The workspace's time zone (Settings > People, brief X4, 3.5): checked, written to
            workspace.yaml, logged, and used at once by this service for every time it shows."""
            from .. import notify_settings as NS
            tz = (form.get("timezone") or [""])[0]
            to = "/settings?s=people"
            try:
                out = NS.change_timezone(paths.root or Path(paths.manifests).parent, tz,
                                         decision_record("dashboard", settings.actor))
            except (NS.SettingError, OSError, ValueError) as ex:
                return self._redirect(f"Not saved: {ex}", True, to=to)
            if service is not None:
                service.ws.cfg["timezone"] = out["value"]
                service.ws.apply_timezone()
            return self._redirect(out["said"] + " Airflow's schedules follow it after the next restart (pa down, then "
                                  "pa up). The change is logged.", to=to)

        def _people_post(self, form: dict):
            """The owner's name (Settings > People, brief X3, 1.5): validated, written to workspace.yaml,
            logged, and used at once for every decision recorded from here on."""
            from .. import notify_settings as NS
            name = (form.get("name") or [""])[0]
            to = "/settings?s=people"
            try:
                out = NS.change_owner(paths.root or Path(paths.manifests).parent, name,
                                      decision_record("dashboard", settings.actor))
            except (NS.SettingError, OSError, ValueError) as ex:
                return self._redirect(f"Not saved: {ex}", True, to=to)
            settings.actor = out["value"]
            if service is not None:
                service.ws.cfg["user"] = out["value"]
            return self._redirect(out["said"] + " The change is logged.", to=to)

        def _notify_post(self, form: dict):
            """A person changes how they are told (notify_settings.py): validated, written, logged."""
            from .. import notify_settings as NS
            def f(k):
                return (form.get(k) or [""])[0].strip()
            key, value = f("key"), f("value")
            to = "/settings"
            try:
                if key == "enabled":
                    if value not in ("on", "off"):
                        raise NS.SettingError("emails are either on or off")
                    value = value == "on"
                elif key == "digest":                          # the switch: off, or on again at the usual time
                    from .. import digest as D
                    key, value = "digest_time", ("off" if value == "off" else D.DEFAULT_TIME)
                elif key != "digest_time":
                    raise NS.SettingError("this is not a setting that can be changed here")
                if service is not None:
                    out = service.set_notification(key, value, channel="dashboard")
                else:
                    out = NS.change(paths.root or Path(paths.manifests).parent, key, value,
                                    decision_record("dashboard", settings.actor))
                return self._redirect(out["said"] + " The change is logged with your name.", to=to)
            except (NS.SettingError, OSError, ValueError) as ex:
                return self._redirect(f"Not saved: {ex}", True, to=to)

        def _policy_post(self, form: dict):
            """A person changes the treatment policy (treatment.py): validated, versioned, logged."""
            from .. import treatment as T
            def f(k):
                return (form.get(k) or [""])[0].strip()
            decided = decision_record("dashboard", settings.actor)
            _root = paths.root or Path(paths.manifests).parent
            try:
                if self.path == "/policy/save":
                    # D19: every rule changed on the page, saved at once: resets, then the choices that
                    # differ from what is in force (validated one by one by treatment.py)
                    back = f("back") if f("back") in ("/rules", "/governance?tab=rules", "/policy") else "/policy"
                    pol = T.load(_root)
                    from .policy import informational                 # as the page shows it
                    now_ = {r["kind"]: r["treatment"] for r in pol.table(informational(paths))}
                    resets = [k for k in form.get("reset") or [] if k]
                    done = []
                    for k in dict.fromkeys(resets):
                        T.unset(_root, k, decided, contracts_dir=paths.manifests)
                        done.append(T.describe(k, T.default_for(k)) + " (the default)")
                    for key, vals in form.items():
                        if not key.startswith("t:") or key[2:] in resets:
                            continue
                        kind, val = key[2:], (vals or [""])[0]
                        if kind in now_ and val and val != now_[kind]:
                            T.set_treatment(_root, kind, val, decided, contracts_dir=paths.manifests)
                            done.append(T.describe(kind, val))
                    if not done:
                        return self._redirect("Nothing to save: no rule was changed.", to=back)
                    return self._redirect(f"Saved {len(done)} change{'s' if len(done) > 1 else ''}: " + "; ".join(done)
                                          + ". The change is logged with your name.", to=back)
                if self.path == "/policy/normal-undo":
                    from .. import normal
                    who = decided.get("decided_by") or "unknown"
                    rec = service.life.not_normal(f("key"), who) if service is not None else normal.undo(_root, f("key"), who)
                    return self._redirect(f"Taken back: the delivery of {rec['period']} no longer counts as normal for this "
                                          "check. Logged with your name.", to=f("back") if f("back").startswith("/") else "/rules")
                if self.path == "/policy/worth":
                    from .. import worth
                    tell = f("told") == "1"
                    worth.switch(_root, f("kind"), tell, decided.get("decided_by") or "unknown")
                    return self._redirect(f"“{worth.KINDS[f('kind')]}” is {'told again' if tell else 'no longer told; it is still recorded'}. "
                                          "Logged with your name.", to=f("back") if f("back").startswith("/") else "/rules")
                if self.path == "/policy/rows":
                    pol = T.set_notify_rows(_root, int(f("rows") or 0), decided)
                    said = f"You are told when one load sets aside {pol.quarantine_notify_rows:,} rows or more."
                elif self.path == "/policy/unset":
                    T.unset(_root, f("kind"), decided, f("source"), f("column"), contracts_dir=paths.manifests)
                    said = "Removed."
                else:
                    pct = f("max_percent")
                    frac = (float(pct) / 100) if pct else None
                    T.set_treatment(_root, f("kind"), f("treatment"), decided, f("source"), f("column"), frac,
                                    contracts_dir=paths.manifests)
                    said = "Saved: " + T.describe(f("kind"), f("treatment"), f("source"), f("column"), frac) + "."
                return self._redirect(said + " The change is logged with your name.", to="/policy")
            except (T.PolicyError, ValueError) as ex:
                return self._redirect(f"Not saved: {ex}", True, to="/policy")

        def _feed_post(self, form: dict):
            """The "handled automatically" feed: a person has seen an entry, or wants another treatment."""
            def f(k):
                return (form.get(k) or [""])[0].strip()
            back = f("back") if f("back") in ("/", "/handled") else "/handled"
            if service is None:
                return self._redirect("This needs the running service (`pa up`), or `pa heal ack` / `pa heal treat`.",
                                      True, to=back)
            try:
                if self.path == "/feed/ack":
                    n = service.acknowledge([k for k in form.get("key") or [] if k], channel="dashboard")["acknowledged"]
                    return self._redirect(f"Noted: {n} entr{'y' if n == 1 else 'ies'} marked as seen by you.", to=back)
                out = service.treat_differently(f("incident_id"), f("instruction"), channel="dashboard")
                return self._redirect("Sent back with your instruction. The system is looking at it again and will "
                                      "come back with a proposal, or tell you why it cannot be done. "
                                      f"({out['incident_id']})", to=back)
            except (SystemExit, KeyError, ValueError) as ex:
                return self._redirect(f"Not done: {ex}", True, to=back)

        def _table_of(self, proposal_id: str) -> str:
            """The friendly name of the table a proposal is about ("the table" when it is not known)."""
            try:
                from ..healing.proposals import _read_index
                from .ui import model as UM
                w = UM.world(paths)
                return w.table_name(w.pipeline_table(str((_read_index(settings).get(proposal_id) or {})["pipeline_id"])))
            except Exception:                                          # noqa: BLE001
                return "the table"

        def _source_says(self, form: dict):
            """What the owner says about how a source is delivered (healing/owner_says.py)."""
            f = {k: (v or [""])[0].strip() for k, v in form.items()}
            if service is None:
                return self._redirect("This needs the running service (`pa up`).", True)
            try:
                out = service.source_says(f.get("source_id", ""), f)
            except (ValueError, KeyError) as ex:
                return self._redirect(f"Nothing was changed: {ex.args[0] if ex.args else ex}.", True)
            return self._redirect(f"Written down: {out['said']}. I am trying it on all the files now; the change will be shown to you for approval.")

        def _incident_post(self, form: dict):
            """A person's decision about an incident, or a report of one (lifecycle.py)."""
            def f(k):
                return (form.get(k) or [""])[0].strip()
            try:
                if self.path == "/report-incident":
                    if service is None:
                        return self._redirect("Reporting needs the running service (`pa up`), or `pa heal report`.",
                                              True)
                    out = service.report_incident(f("pipeline_id"), f("source_id"), f("period"), f("text"),
                                                  channel="dashboard", day=f("day"))
                    return self._redirect(f"Reported as {out['incident_id']}: the healing agent will diagnose it; "
                                          "only a person closes it.")
                action, iid = f("action"), f("incident_id")
                # the values the owner ticked as fine, where the page lists them (acts.py: values_asked)
                fine = [v for v in form.get("fine") or [] if v] if f("fine_asked") else None
                if fine is not None and f("fine_rest"):
                    from .ui.acts import values_not_listed
                    fine += values_not_listed((lifecycle or service.life).store.incident(iid) or {})
                if service is not None:
                    out = service.incident_action(action, iid, note=f("note"), channel="dashboard", tables=form.get("table") or [],
                                                  file=f("file"), rows=",".join([*(form.get("row") or []), f("rows")]),
                                                  like=bool(f("like")), only=fine)
                elif lifecycle is not None:
                    from ..service import incident_action
                    out = incident_action(settings, lifecycle, action, iid, note=f("note"), channel="dashboard",
                                          tables=form.get("table") or [], file=f("file"),
                                          rows=",".join([*(form.get("row") or []), f("rows")]), like=bool(f("like")), only=fine)
                else:
                    return self._redirect("No life cycle in this process: use `pa heal`.", True)
                said = {"heal_this": "The system is looking into it. You are asked before anything is changed.",
                        "confirm": "The rows stay out of the table and this is closed.",
                        "release": "The rule was removed: the rows load with the table's next load.",
                        "load_column": "The system is working out how to add the column; the change will be shown "
                                       "to you for approval.",
                        "ignore_column": f"The column {out.get('column', '')} is recorded as known and not loaded; "
                                         "it will not be raised again.",
                        "ignore_columns": f"{len(out.get('columns') or [])} new columns are recorded as known and not loaded; "
                                          "they will not be raised again.",
                        "rebuild_table": f"{out.get('table', '')} is loaded again from its sources"
                                         + (f" (run {out['run_id']})." if out.get("run_id") else " at the pipeline's next run."),
                        "meant_table": f"Recorded as made on purpose. The next full load of {out.get('pipeline_id', '')} "
                                       "replaces the change with what its sources give.",
                        "resolve": "It is closed.",
                        "leave_out": f"Leaving out {out.get('left_out', 'the rows')} is being prepared and tried; the change "
                                     "will be shown to you for approval.",
                        "reopen": "It is open again and waits for you.",
                        "rule_gone": "The rule is taken away.",
                        "rule_right": "The rule is confirmed: from the next load on, a load that breaks it stops.",
                        "load_again": "The table is being loaded again now. This closes by itself when that load succeeds.",
                        "set_files_aside": f"{len(out.get('files') or [])} file(s) set aside: they are in no table, and are listed "
                                           "on the page of the source, where you can take this back.",
                        "fine": "Written down: the same in a later delivery is no finding any more. The Rules page lists it.",
                        "close_case": _case_closed(out),
                        "close": "It is closed with your note; nothing was changed."}.get(action, f"{iid}: {out.get('status', 'done')}")
                return self._redirect(said + " The decision is recorded.")
            except (SystemExit, KeyError, ValueError) as ex:
                return self._redirect(f"Refused: {ex}", True)
            except Exception as ex:                                   # noqa: BLE001
                self.log_error("POST %s failed: %s: %s", self.path, type(ex).__name__, ex)
                return self._redirect(NOT_DONE, True)

        def _query(self, form: dict):
            """The read-only query box (dashboard/query.py): run, log, answer as a page or as CSV."""
            from . import query as Q
            from .health import route_health
            sql = (form.get("sql") or [""])[0]
            as_csv = (form.get("output") or ["page"])[0] == "csv"
            res = Q.run(paths.warehouse, sql, row_limit=Q.CSV_ROW_LIMIT if as_csv else Q.ROW_LIMIT)
            asked_by = (self.headers.get(Q.ASKED_BY_HEADER) or "").strip().lower()
            Q.record(paths.query_log_db, sql, res, actor=Q.SYSTEM_ACTOR if asked_by == "system" else (settings.actor or ""),
                     output="csv" if as_csv else "page")
            if as_csv and res.ok:
                return self._send(200, Q.to_csv(res).encode("utf-8"), "text/csv; charset=utf-8",
                                  headers=[("Content-Disposition", 'attachment; filename="query_result.csv"')])
            try:
                from .ui import healthpage as HP, model as UM, frame as UF
                html = HP.render(UM.world(paths), UF.engineer_on(self.headers.get("Cookie")), None, "querying", {},
                                 sql=sql, result=res)
            except Exception as ex:
                self.log_error("POST /health/query failed: %s: %s", type(ex).__name__, ex)
                return self._send(500, not_found("This page could not be rendered; see the server log.", Links(True)).encode())
            self._send(200 if res.ok else 400, html.encode())

        def _gen_post(self, form: dict):
            o = _ORCH.match(self.path)
            one = lambda k: (form.get(k) or [""])[0]                           # noqa: E731
            if o or self.path == "/rebuild-table":             # the same request, from the table's own page
                pid, action = (o.group(1), o.group(2)) if o else (one("pipeline_id"), "replace")
                try:
                    if action == "replace":
                        if one("confirm") != "replace":
                            return self._redirect("Not started: confirm the replacement in its box first.", True)
                        job_id = jobs.submit({"pipeline_id": [pid], "prompt": [one("prompt")]}, kind="replace")
                    elif action == "remove":
                        if one("confirm_id").strip() != pid:
                            return self._redirect(f"Not removed: type the pipeline id “{pid}” to confirm.", True)
                        job_id = jobs.submit_remove(pid)
                    else:
                        job_id = jobs.submit_orchestrate(pid)
                except Refused as ex:
                    return self._redirect("Not started: " + " ".join(ex.args[0]), True)
                if airflow_status is not None:
                    airflow_status.invalidate()
                return self._send(303, b"", headers=[("Location", f"/jobs/{job_id}")])
            if self.path == "/generate":
                try:
                    job_id = jobs.submit(form)
                except Refused as ex:
                    busy = jobs.active() is not None
                    from .ui import engineer as E
                    page = E.new_pipeline(paths, jobs, form, ex.args[0])
                    return self._send(409 if busy else 400, page.encode())
                return self._send(303, b"", headers=[("Location", f"/jobs/{job_id}")])
            m = _JOB.match(self.path)
            if m and m.group(2) == "/again":
                try:
                    job_id = jobs.submit_again(m.group(1))
                except Refused as ex:
                    return self._redirect("Not started: " + " ".join(ex.args[0]), True)
                return self._send(303, b"", headers=[("Location", f"/jobs/{job_id}")])
            if m and m.group(2) in ("/approve", "/decline"):
                try:
                    if m.group(2) == "/decline":
                        jobs.decline(m.group(1))
                        return self._redirect("The table stays as it is. The new version is put away.")
                    job_id = jobs.submit_approved(m.group(1))
                except Refused as ex:
                    return self._redirect("Not done: " + " ".join(ex.args[0]), True)
                return self._send(303, b"", headers=[("Location", f"/jobs/{job_id}")])
            if m and m.group(2) == "/cancel":
                try:
                    jobs.cancel(m.group(1))
                except KeyError:
                    return self._send(404, b"no such job", "text/plain")
                return self._send(303, b"", headers=[("Location", f"/jobs/{m.group(1)}")])
            return self._send(404, b"not found", "text/plain")

    return Handler


def make_server(paths: Paths, settings: Settings, port: int = 8099,
                jobs: JobManager | None = None,
                airflow_status: StatusCache | None = None, service=None,
                lifecycle=None) -> http.server.ThreadingHTTPServer:
    """Threading server: pages stay responsive while a generation job runs in the background.
    `jobs` defaults to a JobManager on the real repo, writing into the dashboard's warehouse."""
    if jobs is None:
        jobs = JobManager(GenConfig(warehouse=paths.warehouse))
    return Server(("127.0.0.1", port), make_handler(paths, settings, jobs, airflow_status, service, lifecycle))
