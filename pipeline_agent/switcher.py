"""Switching workspaces (brief X1, D11): stop the running system, start another, on the same address.

One workspace runs at a time on this computer. The dashboard's "switch" button calls start():
it records the switch in ~/.datautonomic/switch.json and starts this module as its own process
(python -m pipeline_agent.switcher), which outlives the service it stops. The steps:

  1. stop the current workspace: wait for the loads that are running to finish (the page names each,
     how long it has run and what such a load usually takes, and the person can cancel the switch
     while nothing is stopped yet: cancel()), then stop its
     Airflow, then its service (the service answers for as long as its Airflow runs: a load
     writes through the service, and a load that cannot reach it fails);
  2. start the other's checks and alerts (its service, in the background, on the same port);
  3. start its scheduler (Airflow), unless it is not set up yet;
  4. open Home: the page the person is looking at moves there by itself.

The progress page polls /switch/status. While the old service still runs it answers; in the
few seconds when no service runs, this process answers on the same address (and shows the
progress page for any address); then the new service answers. All three read the same record.

Why this order (found on 18 Dec 2026, the first real switch): with Airflow started first, the
daily load Airflow catches up at start-up ran before the service answered, failed, and was
recorded as a failed load. The service now always comes first and goes last.

If the other workspace does not start, its parts are stopped and the first one is started
again; the page says what happened. Nothing in either workspace's data is changed by a switch.
"""
from __future__ import annotations

from .dashboard.ui.words import count as _count, counted as _counted

import datetime as dt
import http.server
import json
import os
import subprocess
import sys
import tempfile
import threading
import time
from pathlib import Path

from . import workspaces as WL

EXPECT = {"stop": 15, "service": 15, "scheduler": 45, "home": 3}      # seconds, for the progress bar
# (measured on this computer, Dec 2026: stop 4 s, scheduler 30-35 s, service 1-10 s)


TIMES_KEPT = 8


def times_file() -> Path:
    return WL.home() / "switch_times.json"


def _times() -> dict:
    try:
        return json.loads(times_file().read_text())
    except (OSError, ValueError):
        return {}


def usual(key: str, root: str = "") -> float:
    """How long a step usually takes on this computer for this workspace: the middle of its last times, else
    what was measured in general."""
    import statistics
    got = (_times().get(str(root)) or {}).get(key) or []
    return float(statistics.median(got)) if got else float(EXPECT.get(key, 10))


def _remember(root: str, key: str, seconds: float) -> None:
    doc = _times()
    mine = doc.setdefault(str(root), {})
    mine[key] = [*(mine.get(key) or []), round(seconds, 1)][-TIMES_KEPT:]
    times_file().write_text(json.dumps(doc))


def cancel_file() -> Path:
    return WL.home() / "switch.cancel"


def cancel() -> str:
    """The person cancels the switch: "" when it will stop, else why it cannot any more. Only while it waits
    for loads: nothing has been stopped yet."""
    doc = busy()
    if doc is None:
        return "No switch is in progress."
    if not doc.get("can_cancel"):
        return f"{doc.get('from')} is being stopped already; the switch goes on."
    cancel_file().write_text(str(doc.get("pid")))
    return ""


def state_file() -> Path:
    return WL.home() / "switch.json"


def log_file() -> Path:
    return WL.home() / "switch.log"


def read() -> dict | None:
    try:
        return json.loads(state_file().read_text())
    except (OSError, ValueError):
        return None


def write(doc: dict) -> None:
    f = state_file()
    f.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp = tempfile.mkstemp(dir=f.parent, prefix=".switch.")
    with os.fdopen(fd, "w") as out:
        json.dump(doc, out, indent=2)
    os.replace(tmp, f)


def _alive(pid) -> bool:
    try:
        os.kill(int(pid), 0)
        return True
    except (OSError, ValueError, TypeError):
        return False


def busy() -> dict | None:
    """The switch in progress, if one is (its process is alive and it is not finished)."""
    doc = read()
    if doc and not doc.get("done") and _alive(doc.get("pid")):
        return doc
    return None


def _now() -> str:
    return dt.datetime.now().isoformat(timespec="seconds")


def _steps(from_name: str, to_name: str, scheduler: bool, discard: bool = False) -> list:
    gone = [{"key": "discard", "label": f"Discarding {from_name}", "done_label": f"Discarded {from_name}; its data folder is untouched"}]
    return [{"key": "stop", "label": f"Stopping {from_name}", "done_label": f"Stopped {from_name}"},
            {"key": "service", "label": f"Starting checks and alerts for {to_name}",
             "done_label": f"Started checks and alerts for {to_name}"},
            {"key": "scheduler", "label": f"Starting the scheduler for {to_name}",
             "done_label": f"Started the scheduler for {to_name}" if scheduler else
             f"{to_name} is not set up yet: its scheduler starts after setup", "skip": not scheduler},
            *(gone if discard else []),                   # last: until the other one runs, this one can still be gone back to
            {"key": "home", "label": "Opening Home", "done_label": "Opening Home"}]


def start(from_root, to_root, port: int, discard: bool = False) -> dict:
    """Begin a switch (the dashboard's button). Raises ValueError when one cannot begin. ``discard``: the setup
    that is left was not finished and the person discards it: it is removed once the other workspace runs."""
    from . import workspace as W
    from .setup.flow import before_build
    if busy():
        raise ValueError("A switch is already in progress.")
    a, b = W.load(from_root), W.load(to_root)
    if a.root == b.root:
        raise ValueError("That workspace is the one running.")
    if discard:
        from .remove import RemoveRefused, discard_plan
        try:
            discard_plan(a.root, running_ok=True)                 # stopped by the switch, before it is removed
        except RemoveRefused as ex:
            raise ValueError(str(ex)) from None
    from .dashboard.ui import words as WD
    doc = {"pid": None, "started": _now(), "port": int(port), "from_root": str(a.root), "to_root": str(b.root),
           "from": WD.name(a.name), "to": WD.name(b.name), "steps": _steps(WD.name(a.name), WD.name(b.name), not before_build(b), discard),
           "discard": bool(discard),
           "error": "", "done": False, "reverted": False, "home": str(b.root)}
    for s in doc["steps"]:
        s.update(state="todo", started=None, ended=None, usual_s=usual(s["key"], a.root if s["key"] == "stop" else b.root))
    cancel_file().unlink(missing_ok=True)
    write(doc)
    env = {**os.environ, "PYTHONUNBUFFERED": "1",
           "PYTHONPATH": str(Path(__file__).resolve().parent.parent)
                         + (os.pathsep + os.environ["PYTHONPATH"] if os.environ.get("PYTHONPATH") else "")}
    env.pop("PA_WORKSPACE", None)
    log_file().parent.mkdir(parents=True, exist_ok=True)
    with open(log_file(), "a") as out:
        proc = subprocess.Popen([sys.executable, "-m", "pipeline_agent.switcher"], cwd=str(WL.home()),
                                stdin=subprocess.DEVNULL, stdout=out, stderr=subprocess.STDOUT, env=env,
                                start_new_session=True)       # outlives the service it is about to stop
    doc["pid"] = proc.pid
    write(doc)
    return doc


# ------------------------------------------------------------------ the process
class _Holder:
    """Answers on the dashboard's address while no service does: the progress page and its status."""

    def __init__(self, port: int):
        self.port, self.srv, self.stop = port, None, threading.Event()

    def run(self):
        from .dashboard.ui import switchpage
        static = Path(__file__).resolve().parent / "dashboard" / "static"

        class H(http.server.BaseHTTPRequestHandler):
            def log_message(self, *a):
                pass

            def _send(self, code, body: bytes, ctype="text/html; charset=utf-8", extra=()):
                self.send_response(code)
                self.send_header("Content-Type", ctype)
                self.send_header("Content-Length", str(len(body)))
                self.send_header("Cache-Control", "no-store")
                for k, v in extra:
                    self.send_header(k, v)
                self.end_headers()
                self.wfile.write(body)

            def do_GET(self):
                path = self.path.split("?")[0]
                if path == "/switch/status":
                    return self._send(200, json.dumps(switchpage.status(read(), "switcher")).encode(),
                                      "application/json; charset=utf-8")
                if path.startswith("/static/"):
                    f = (static / path[len("/static/"):]).resolve()
                    if static in f.parents and f.is_file():
                        ctype = {".css": "text/css", ".js": "text/javascript", ".svg": "image/svg+xml",
                                 ".woff2": "font/woff2"}.get(f.suffix, "application/octet-stream")
                        return self._send(200, f.read_bytes(), ctype)
                    return self._send(404, b"not found", "text/plain")
                if path == "/__alive":
                    return self._send(503, b"switching", "text/plain")
                return self._send(200, switchpage.render(read() or {}).encode())   # every page: the progress

            def do_POST(self):
                self._send(503, "A workspace is being switched; try again in a minute.".encode(), "text/plain")

        while not self.stop.is_set():                      # the address frees once the old service has stopped
            try:
                self.srv = http.server.ThreadingHTTPServer(("127.0.0.1", self.port), H)
                break
            except OSError:
                time.sleep(0.3)
        if self.srv is not None:
            self.srv.daemon_threads = True
            self.srv.serve_forever(poll_interval=0.2)

    def start(self):
        threading.Thread(target=self.run, name="switch-holder", daemon=True).start()

    def release(self, wait_s: float = 5):
        """Let go of the address (the new service takes it next)."""
        self.stop.set()
        if self.srv is not None:
            self.srv.shutdown()
            self.srv.server_close()
            self.srv = None


def _say(*parts):
    print(f"{dt.datetime.now():%Y-%m-%d %H:%M:%S}  " + " ".join(str(p) for p in parts), flush=True)


def _step(doc: dict, key: str, state: str, **kw) -> None:
    for s in doc["steps"]:
        if s["key"] == key:
            s["state"] = state
            if state == "run":
                s["started"] = _now()
            if state in ("done", "fail", "skip"):
                s["ended"] = _now()
            s.update(kw)
    write(doc)


def running_loads(ws) -> list:
    """The pipelines whose last run Airflow reports as running or queued (from the service's own
    status); [] when the service does not answer."""
    return [x["pipeline"] for x in loads_now(ws)]


def loads_now(ws) -> list:
    """The loads that are running or queued: [{"pipeline", "started" (ISO, or None while queued)}]."""
    from .internal_api import ApiError, Client
    try:
        dags = Client.for_workspace(ws, timeout=10).get("/internal/status").get("dags") or {}
    except (ApiError, OSError, ValueError):
        return []
    return [{"pipeline": d, "started": i.get("last_run_start")} for d, i in sorted(dags.items())
            if isinstance(i, dict) and str(i.get("last_run_state")) in ("running", "queued")]


def usual_load(ws, pid: str) -> float | None:
    """What a load of this pipeline usually takes: the middle of its last ten that succeeded, in seconds."""
    import statistics

    from .runtime import metadata as M
    try:
        took = M.run_times(ws.warehouse, pid)
    except Exception:                                    # noqa: BLE001  (an estimate, never a reason to fail)
        return None
    return float(statistics.median(took)) if took else None


def waiting_for(ws, loads: list, now: dt.datetime | None = None) -> list:
    """What the page says of each load the switch waits for: its name, how long it has run, and how long is
    left when such a load takes as long as usual (None: not known; below zero: longer than usual)."""
    from .names import table_called
    now = now or dt.datetime.now(dt.timezone.utc)
    out = []
    for x in loads:
        since = None
        try:
            t = dt.datetime.fromisoformat(str(x["started"]))
            since = max(0.0, (now - (t if t.tzinfo else t.replace(tzinfo=dt.timezone.utc))).total_seconds())
        except (TypeError, ValueError):
            pass
        u = x["usual"] if "usual" in x else usual_load(ws, x["pipeline"])
        out.append({"name": table_called(ws, x["pipeline"]), "for_s": since, "usual_s": u, "left_s": None if u is None else u - (since or 0)})
    return out


CANCELLED = "cancelled"


def _stop(root: str, doc: dict | None = None, wait_s: float = 600) -> str:
    """Stop a workspace: its running loads finish, then Airflow stops, then the service. "" when it
    stopped, else why not (and then nothing was stopped, unless the reason says so)."""
    from . import workspace as W
    from .airflow import compose
    from .cli import stop_service
    from .service import service_state
    ws = W.load(root)
    end = time.monotonic() + wait_s
    known: dict = {}
    while wait_s > 0:                                   # 0: stop now (undoing a switch that failed)
        if doc is not None and cancel_file().exists():
            return CANCELLED
        loads = loads_now(ws)
        busy_ = [x["pipeline"] for x in loads]
        if not busy_:
            break
        if time.monotonic() > end:
            from .names import table_called
            return f"{_counted(len(busy_), 'load', 'is', 'are')} still running after {_count(round(wait_s / 60), 'minute')} ({', '.join(table_called(ws, x) for x in busy_)}); nothing was stopped"
        if doc is not None:
            for x in loads:
                if x["pipeline"] not in known:
                    known[x["pipeline"]] = usual_load(ws, x["pipeline"])
                x["usual"] = known[x["pipeline"]]
            wait = waiting_for(ws, loads)
            doc["can_cancel"] = True
            me = next(s for s in doc["steps"] if s["key"] == "stop")
            _step(doc, "stop", "run", waiting=wait, started=me.get("started") or _now(),
                  label=f"Waiting for {_count(len(wait), 'load')} of {doc['from']} to finish")
        for _ in range(5):                              # a cancel is seen within a second
            if doc is not None and cancel_file().exists():
                return CANCELLED
            time.sleep(1)
    if doc is not None:
        doc["can_cancel"] = False
        me = next(s for s in doc["steps"] if s["key"] == "stop")
        _step(doc, "stop", "run", waiting=None, waited=bool(me.get("waiting")), label=f"Stopping {doc['from']}")
        if cancel_file().exists():                      # pressed in the last moment: still nothing was stopped
            return CANCELLED
    if not compose.stop(ws, log=_say):
        return "its scheduler (Airflow) did not stop"
    svc = service_state(ws)
    if svc and not stop_service(ws, svc):
        return "its service did not stop (its scheduler is stopped)"
    _say("stopped", root)
    return ""


def _start_service(root: str, port: int) -> str:
    """The service first: it answers before Airflow can start a load that writes through it."""
    from . import internal_api, workspace as W
    from .cli import start_service_detached
    ws = W.load(root)
    ws.ensure_dirs()
    internal_api.ensure(ws, port)                       # the container mounts it: before Airflow starts
    WL.add(ws.root, ws.name)
    _, st = start_service_detached(ws, port, timeout=150)
    return "" if st is not None else f"its service did not answer; see {ws.service_log}"


def _start_scheduler(root: str) -> str:
    from . import workspace as W
    from .airflow import compose
    from .cli import _enable_system_dag
    from .setup.flow import before_build
    ws = W.load(root)
    if before_build(ws):
        return ""
    if not compose.up(ws, log=_say):
        return "Airflow did not start"
    _enable_system_dag(ws)
    _seen(ws)
    return ""


SEEN_S, LOOK_S = 45, 1.0


def _seen(ws) -> bool:
    """Wait until the service has reached its scheduler: opened before that, Home said "The system has stopped
    checking" until the next look. Not reached in time: the switch still ends, and Home says what is wrong."""
    from .bringup import _status
    end = time.monotonic() + SEEN_S
    while time.monotonic() < end:
        ap = ((_status(ws) or {}).get("parts") or {}).get("airflow_poller") or {}
        if ap.get("last_ok_at") and not ap.get("error"):
            return True
        time.sleep(LOOK_S)
    return False


def _start(root: str, port: int, holder: "_Holder", doc: dict | None = None) -> tuple[str, str]:
    """Start a workspace: its service (the holder lets go of the address just before), then its
    Airflow. ("", "") when it runs, else (the step that failed, why)."""
    if doc is not None:
        _step(doc, "service", "run")
    holder.release()
    try:
        why = _start_service(root, port)
    except (Exception, SystemExit) as ex:                # noqa: BLE001
        why = f"{type(ex).__name__}: {ex}"
    if why:
        return "service", why
    if doc is not None:
        _step(doc, "service", "done")
        _step(doc, "scheduler", "run")
    try:
        why = _start_scheduler(root)
    except (Exception, SystemExit) as ex:                # noqa: BLE001
        why = f"{type(ex).__name__}: {ex}"
    return ("scheduler", why) if why else ("", "")


def _discard(root: str, doc: dict) -> None:
    """The setup the person chose to discard is removed; the switch itself has worked whatever happens here."""
    from . import remove as RM
    _step(doc, "discard", "run")
    try:
        out = RM.discard(root, log=_say)
        bad = [f"{w} ({y})" for _, w, y in out["failed"]]
        if out["left"]:
            _say("left in its folder, not the system's:", ", ".join(out["left"]))
    except (Exception, SystemExit) as ex:                # noqa: BLE001
        bad = [f"{type(ex).__name__}: {ex}"]
    _step(doc, "discard", "fail" if bad else "done")
    if bad:
        _say("not discarded whole:", "; ".join(bad))
        doc["error"] = f"{doc['from']} was not removed whole: {'; '.join(bad)}. {doc['to']} is running."


def main() -> int:
    doc = read()
    if not doc:
        return 1
    doc["pid"] = os.getpid()
    write(doc)
    port, a, b = int(doc["port"]), doc["from_root"], doc["to_root"]
    holder = _Holder(port)
    holder.start()                                       # takes the address once the old service lets go
    _say("switching", a, "->", b, "on port", port)

    _step(doc, "stop", "run")
    why = _stop(a, doc)
    if why == CANCELLED:                                 # nothing was stopped: the workspace goes on as it was
        doc.update(done=True, cancelled=True, can_cancel=False, home=a)
        _step(doc, "stop", "skip", waiting=None, done_label=f"You cancelled the switch: nothing was stopped, {doc['from']} goes on")
        cancel_file().unlink(missing_ok=True)
        holder.release()
        _say("cancelled")
        return 0
    if why:
        _step(doc, "stop", "fail")
        doc["error"], doc["done"] = f"{doc['from']} was not stopped: {why}.", True
        write(doc)
        holder.release()
        return 1
    _step(doc, "stop", "done", label=f"Stopping {doc['from']}")
    end = time.monotonic() + 60
    while holder.srv is None and time.monotonic() < end:
        time.sleep(0.2)
    step, why = _start(b, port, holder, doc)
    if not why:
        sched = next(s for s in doc["steps"] if s["key"] == "scheduler")
        _step(doc, "scheduler", "skip" if sched.get("skip") else "done")
        if doc.get("discard"):
            _discard(a, doc)
        _step(doc, "home", "done")
        for s in doc["steps"]:                           # what each step took here: the next estimate
            if s["state"] == "done" and s["key"] in EXPECT and s["key"] != "home" and not s.get("waited"):
                took = (dt.datetime.fromisoformat(s["ended"]) - dt.datetime.fromisoformat(s["started"])).total_seconds()
                _remember(a if s["key"] == "stop" else b, s["key"], took)
        doc["done"], doc["finished"] = True, _now()
        write(doc)
        _say("done")
        return 0
    # the other workspace did not start: stop what of it started, start the first one again
    _say(f"failed at {step}:", why)
    _step(doc, step, "fail")
    doc["error"] = f"{doc['to']} did not start: {why}"
    write(doc)
    _stop(b, None, wait_s=0)
    if holder.srv is None:
        holder.stop.clear()
        holder.start()
    doc["reverted"], doc["home"] = True, a
    doc["steps"].append({"key": "back", "label": f"Starting {doc['from']} again", "done_label": f"Started {doc['from']} again",
                         "state": "run", "started": _now(), "ended": None})
    write(doc)
    step2, why2 = _start(a, port, holder)
    _step(doc, "back", "fail" if why2 else "done")
    if why2:
        doc["error"] += f". {doc['from']} did not start again either: {why2}. Run pa up --detach in its folder."
    doc["done"] = True
    write(doc)
    holder.release()
    return 1


if __name__ == "__main__":
    sys.exit(main())
