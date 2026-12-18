"""Switching workspaces (brief X1, D11): stop the running system, start another, on the same address.

One workspace runs at a time on this computer. The dashboard's "switch" button calls start():
it records the switch in ~/.datautonomic/switch.json and starts this module as its own process
(python -m pipeline_agent.switcher), which outlives the service it stops. The steps:

  1. stop the current workspace (`pa down`: its service, then its Airflow);
  2. start the scheduler of the other (Airflow), unless it is not set up yet;
  3. start its checks and alerts (the service, in the background, on the same port);
  4. open Home: the page the person is looking at moves there by itself.

The progress page polls /switch/status. While the old service still runs it answers; while
neither runs, this process answers on the same address (and shows the progress page for any
address); once the new service runs, it answers. All three read the same record. This process
lets go of the address just before the new service takes it.

If the other workspace does not start, its parts are stopped and the first one is started
again; the page says what happened. Nothing in either workspace's data is changed by a switch.
"""
from __future__ import annotations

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

EXPECT = {"stop": 10, "scheduler": 45, "service": 15, "home": 3}      # seconds, for the progress bar
# (measured on this computer, Dec 2026: stop 4 s, scheduler 30-35 s, service 1-10 s)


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


def _steps(from_name: str, to_name: str, scheduler: bool) -> list:
    return [{"key": "stop", "label": f"Stopping {from_name}", "done_label": f"Stopped {from_name}"},
            {"key": "scheduler", "label": f"Starting the scheduler for {to_name}",
             "done_label": f"Started the scheduler for {to_name}" if scheduler else
             f"{to_name} is not set up yet: its scheduler starts after setup", "skip": not scheduler},
            {"key": "service", "label": "Starting checks and alerts", "done_label": "Started checks and alerts"},
            {"key": "home", "label": "Opening Home", "done_label": "Opening Home"}]


def start(from_root, to_root, port: int) -> dict:
    """Begin a switch (the dashboard's button). Raises ValueError when one cannot begin."""
    from . import workspace as W
    from .setup.flow import pending
    if busy():
        raise ValueError("A switch is already in progress.")
    a, b = W.load(from_root), W.load(to_root)
    if a.root == b.root:
        raise ValueError("That workspace is the one running.")
    from .dashboard.ui import words as WD
    doc = {"pid": None, "started": _now(), "port": int(port), "from_root": str(a.root), "to_root": str(b.root),
           "from": WD.name(a.name), "to": WD.name(b.name), "steps": _steps(WD.name(a.name), WD.name(b.name), not pending(b)),
           "error": "", "done": False, "reverted": False, "home": str(b.root)}
    for s in doc["steps"]:
        s.update(state="todo", started=None, ended=None)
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


def _pa(root: str, *args, timeout: float = 600) -> tuple[int, str]:
    env = {**os.environ}
    env.pop("PA_WORKSPACE", None)
    r = subprocess.run([sys.executable, "-m", "pipeline_agent", "--workspace", root, *args], capture_output=True,
                       text=True, timeout=timeout, env=env, cwd=root)
    return r.returncode, (r.stdout + r.stderr).strip()


def _stop(root: str) -> str:
    """`pa down` of a workspace: "" when it stopped, else why not."""
    try:
        rc, out = _pa(root, "down")
    except subprocess.TimeoutExpired:
        return "it did not stop within 10 minutes"
    _say("down", root, rc, out.replace("\n", " | "))
    return "" if rc == 0 else (out.splitlines()[-1] if out else f"pa down ended with {rc}")


def _start_scheduler(root: str, port: int) -> str:
    from . import internal_api, workspace as W
    from .airflow import compose
    from .cli import _enable_system_dag
    from .setup.flow import pending
    ws = W.load(root)
    ws.ensure_dirs()
    internal_api.ensure(ws, port)                       # the container mounts it: before Airflow starts
    if pending(ws):
        return ""
    if not compose.up(ws):
        return "Airflow did not start"
    _enable_system_dag(ws)
    return ""


def _start_service(root: str, port: int) -> str:
    from . import workspace as W
    from .cli import start_service_detached
    ws = W.load(root)
    WL.add(ws.root, ws.name)
    _, st = start_service_detached(ws, port, timeout=150)
    return "" if st is not None else f"its service did not answer; see {ws.service_log}"


def main() -> int:
    doc = read()
    if not doc:
        return 1
    doc["pid"] = os.getpid()
    write(doc)
    port, a, b = int(doc["port"]), doc["from_root"], doc["to_root"]
    holder = _Holder(port)
    holder.start()
    _say("switching", a, "->", b, "on port", port)

    def fail(why: str):
        """The other workspace did not start: stop what of it started, start the first again."""
        _say("failed:", why)
        doc["error"] = why
        write(doc)
        _stop(b)
        if holder.srv is None:
            holder.stop.clear()
            holder.start()
        doc["reverted"] = True
        doc["home"] = a
        doc["steps"].append({"key": "back", "label": f"Starting {doc['from']} again", "done_label": f"Started {doc['from']} again",
                             "state": "run", "started": _now(), "ended": None})
        write(doc)
        why2 = _start_scheduler(a, port)
        if not why2:
            holder.release()
            why2 = _start_service(a, port)
        _step(doc, "back", "fail" if why2 else "done")
        if why2:
            doc["error"] += f". {doc['from']} did not start again either: {why2}. Run pa up --detach in its folder."
        doc["done"] = True
        write(doc)
        holder.release()
        return 1

    _step(doc, "stop", "run")
    why = _stop(a)
    if why:
        _step(doc, "stop", "fail")
        doc["error"], doc["done"] = f"{doc['from']} did not stop: {why}. Nothing else was started.", True
        write(doc)
        holder.release()
        return 1
    end = time.monotonic() + 60                          # the address is ours before anything new starts
    while holder.srv is None and time.monotonic() < end:
        time.sleep(0.2)
    _step(doc, "stop", "done")
    sched = next(s for s in doc["steps"] if s["key"] == "scheduler")
    _step(doc, "scheduler", "run")
    try:
        why = _start_scheduler(b, port)
    except (Exception, SystemExit) as ex:                # noqa: BLE001
        why = f"{type(ex).__name__}: {ex}"
    if why:
        _step(doc, "scheduler", "fail")
        return fail(why)
    _step(doc, "scheduler", "skip" if sched.get("skip") else "done")
    _step(doc, "service", "run")
    holder.release()
    try:
        why = _start_service(b, port)
    except (Exception, SystemExit) as ex:                # noqa: BLE001
        why = f"{type(ex).__name__}: {ex}"
    if why:
        _step(doc, "service", "fail")
        return fail(why)
    _step(doc, "service", "done")
    _step(doc, "home", "done")
    doc["done"] = True
    doc["finished"] = _now()
    write(doc)
    _say("done")
    return 0


if __name__ == "__main__":
    sys.exit(main())
