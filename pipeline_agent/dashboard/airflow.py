"""Airflow adapter for the dashboard: switch a pipeline's DAG on and run it through Airflow.

`AirflowCLI` talks to the docker-compose Airflow with the airflow CLI / a short Python snippet run
via ``docker compose exec -T airflow-scheduler ...`` (always an argument list, never a shell).
The REST API on :8080 is not used: this deployment only accepts browser sessions there.

The CLI takes ~2 s per call, so pages never call it: they read `StatusCache`, which refreshes in a
background thread. Only jobs (background threads) call the adapter directly.

`orchestrate()` is the one sequence used by both generation jobs and "Enable schedule and run now":
wait until Airflow has parsed the DAG (import errors fail it) -> refuse catchup=True -> unpause ->
trigger one run -> poll it to success/failed. Any unsuccessful end pauses the DAG again.

Tests use a fake with the same methods (tests/dashboard/fake_airflow.py).
"""
from __future__ import annotations

import datetime as dt
import json
import hashlib
import os
import subprocess
import threading
import time
import urllib.request
from pathlib import Path

PKG = Path(__file__).resolve().parent.parent
SYSTEM_DAGS_DIR = PKG / "airflow" / "dags"           # ship with the package, mounted read-only
CONTAINER_DAGS = "/opt/airflow/dags"
CONTAINER_PIPELINES = CONTAINER_DAGS + "/pipelines"   # the workspace's pipelines/
CONTAINER_DATA = "/opt/pa/data"                       # the workspace's data_root (read-only)
CONTAINER_CONTRACTS = "/opt/pa/workspace/contracts"
SEEN_WITHIN_S = 180.0         # how long a container may take to see files as they are on this computer: it is seconds,
#                               at worst about a minute; three times that, and something else is wrong
NOT_RUNNING = "Airflow is not running; start it with: pa up"


def manageable(pipelines_dir, dag_id: str) -> bool:
    """The dashboard may pause, unpause or trigger a DAG only if it is a workspace pipeline
    (pipelines/<id>_dag.py exists). System DAGs live in the package, so they never qualify."""
    if pipelines_dir is None or not dag_id or "/" in dag_id or dag_id.startswith("."):
        return False
    return (Path(pipelines_dir) / f"{dag_id}_dag.py").is_file()


DETECTION_DAG = "detection_watch"


def system_dag_ids() -> set:
    """DAG ids shipped with the package (pipeline_agent/airflow/dags/<id>.py, dag_id == file stem)."""
    return {p.stem for p in SYSTEM_DAGS_DIR.glob("*.py") if not p.name.startswith("_")}


def not_manageable_msg(dag_id: str) -> str:
    if dag_id in system_dag_ids():
        return f"'{dag_id}' is a system DAG; the dashboard never changes it."
    return f"'{dag_id}' is not a workspace pipeline (system DAG or unknown); the dashboard never changes it."
TERMINAL_RUN = ("success", "failed")

_SEEN = r'''
import hashlib, json, sys
out = {}
for p in sys.argv[1:]:
    try:
        with open(p, "rb") as f:
            out[p] = hashlib.sha256(f.read()).hexdigest()
    except OSError:
        out[p] = None
print("@@" + json.dumps(out))
'''

_PARSE = r'''
import json, sys
from airflow.models.dagbag import DagBag
b = DagBag(sys.argv[1], include_examples=False, safe_mode=False)
d = b.dags.get(sys.argv[2])
if d is not None and not b.import_errors and sys.argv[3] == "sync":
    b.sync_to_db()
print("@@" + json.dumps({"errors": {k: str(v)[-3000:] for k, v in b.import_errors.items()},
    "found": d is not None, "catchup": getattr(d, "catchup", None),
    "schedule": getattr(getattr(d, "timetable", None), "summary", None)}))
'''

_STATUS = r'''
import json, sys
from airflow.models import DagModel, DagRun, TaskInstance
from airflow.utils.session import create_session
iso = lambda t: t.isoformat() if t else None
out = {}
with create_session() as s:
    q = s.query(DagModel)
    if len(sys.argv) > 1:
        q = q.filter(DagModel.dag_id == sys.argv[1])
    for d in q.all():
        r = s.query(DagRun).filter(DagRun.dag_id == d.dag_id).order_by(DagRun.id.desc()).first()
        failed = sorted(t.task_id for t in s.query(TaskInstance).filter(
            TaskInstance.dag_id == d.dag_id, TaskInstance.run_id == r.run_id,
            TaskInstance.state == "failed")) if r else []
        out[d.dag_id] = {"paused": bool(d.is_paused), "active": bool(d.is_active),
            "schedule": d.timetable_description, "has_import_errors": bool(d.has_import_errors),
            "last_run_id": r.run_id if r else None, "last_run_state": str(r.state) if r and r.state else None,
            "last_run_time": iso(r.end_date or r.start_date or r.execution_date) if r else None,
            "last_run_logical_date": iso(r.execution_date) if r else None,
            "last_run_start": iso(r.start_date) if r else None, "last_run_end": iso(r.end_date) if r else None,
            "last_run_failed_tasks": failed}
print("@@" + json.dumps(out))
'''

_RUN = r'''
import json, sys
from airflow.models import DagRun, TaskInstance
from airflow.utils.session import create_session
with create_session() as s:
    r = s.query(DagRun).filter(DagRun.dag_id == sys.argv[1], DagRun.run_id == sys.argv[2]).first()
    tis = s.query(TaskInstance).filter(TaskInstance.dag_id == sys.argv[1], TaskInstance.run_id == sys.argv[2]).all()
    print("@@" + json.dumps({"state": str(r.state) if r and r.state else None,
        "tasks": [{"task_id": t.task_id, "state": str(t.state) if t.state else None,
                   "start": t.start_date.isoformat() if t.start_date else ""} for t in tis]}))
'''


def _withhold(line: str, patterns=()) -> str:
    from ..workspace import mentions_restricted
    return "[line withheld: mentions a restricted file]" if mentions_restricted(line, patterns) else line


class AirflowError(Exception):
    pass


class AirflowREST:
    """Airflow's own REST API (/api/v1), reached the way a person's browser reaches it: a session
    opened by logging in with the workspace's Airflow user. Nothing in Airflow's configuration is
    changed for it (the API keeps its default session authentication). A call costs milliseconds
    where `docker compose exec airflow ...` costs seconds. Only the standard library is used."""

    def __init__(self, base: str, user: str, password: str, timeout: float = 10.0):
        self.base, self.user, self.password, self.timeout = base.rstrip("/"), user, password, timeout
        self._opener = None
        self._lock = threading.Lock()

    def _login(self):
        import http.cookiejar
        import re
        import urllib.parse
        op = urllib.request.build_opener(urllib.request.HTTPCookieProcessor(http.cookiejar.CookieJar()))
        html = op.open(self.base + "/login/", timeout=self.timeout).read().decode("utf-8", "replace")
        m = re.search(r'name="csrf_token"[^>]*value="([^"]+)"', html)
        if not m:
            raise AirflowError("Airflow's login page has no form token")
        form = urllib.parse.urlencode({"csrf_token": m.group(1), "username": self.user, "password": self.password})
        op.open(urllib.request.Request(self.base + "/login/", data=form.encode()), timeout=self.timeout).read()
        self._opener = op

    def call(self, method: str, path: str, body: dict | None = None) -> dict:
        import urllib.error
        with self._lock:
            for attempt in (1, 2):
                try:
                    if self._opener is None:
                        self._login()
                    req = urllib.request.Request(
                        self.base + "/api/v1" + path, method=method,
                        data=json.dumps(body).encode() if body is not None else None,
                        headers={"Accept": "application/json",
                                 **({"Content-Type": "application/json"} if body is not None else {})})
                    with self._opener.open(req, timeout=self.timeout) as r:
                        return json.loads(r.read().decode() or "{}")
                except urllib.error.HTTPError as ex:
                    if ex.code in (401, 403) and attempt == 1:
                        self._opener = None                  # the session ended: log in again, once
                        continue
                    detail = ex.read().decode("utf-8", "replace")[:300]
                    raise AirflowError(f"Airflow API {method} {path}: {ex.code} {detail}") from None
                except (OSError, ValueError) as ex:
                    self._opener = None
                    raise AirflowError(f"Airflow API {method} {path}: {type(ex).__name__}: {ex}") from None
        raise AirflowError(f"Airflow API {method} {path}: not authorised")

    def trigger(self, dag_id: str, run_id: str) -> dict:
        return self.call("POST", f"/dags/{dag_id}/dagRuns", {"dag_run_id": run_id})

    def dag(self, dag_id: str) -> dict:
        return self.call("GET", f"/dags/{dag_id}")

    def runs(self, dag_id: str, states=("queued", "running")) -> list:
        q = "&".join(f"state={s}" for s in states)
        return self.call("GET", f"/dags/{dag_id}/dagRuns?limit=20&{q}").get("dag_runs") or []

    def tasks(self, dag_id: str, run_id: str) -> list:
        import urllib.parse
        return self.call("GET", f"/dags/{dag_id}/dagRuns/{urllib.parse.quote(run_id, safe='')}/taskInstances"
                         ).get("task_instances") or []


class AirflowCLI:
    data_dir_container = CONTAINER_DATA
    rest: AirflowREST | None = None          # the fast path; every operation it serves falls back to the command line

    def __init__(self, compose_dir: Path, pipelines_dir: Path | None = None, service: str = "airflow-scheduler",
                 health_url: str = "http://localhost:8080/health", logs_dir: Path | None = None,
                 timeout: float = 90, restricted: tuple = ()):
        self.compose_dir, self.service, self.health_url = Path(compose_dir), service, health_url
        self.restricted = tuple(restricted)
        self.pipelines_dir = Path(pipelines_dir) if pipelines_dir else None
        self.logs_dir = Path(logs_dir or Path(compose_dir) / "logs")
        self.timeout = timeout

    @classmethod
    def for_workspace(cls, ws) -> "AirflowCLI":
        port = int(ws.airflow.get("webserver_port", 8080))
        af = cls(ws.airflow_dir, ws.pipelines, health_url=f"http://localhost:{port}/health",
                 logs_dir=ws.logs / "airflow", restricted=ws.restricted_files)
        af.rest = AirflowREST(f"http://localhost:{port}", str(ws.airflow.get("admin_user", "admin")),
                              str(ws.airflow.get("admin_password", "admin")))
        return af

    def _trigger(self, dag_id: str, run_id: str, timeout: float | None = None) -> str:
        """Ask Airflow for a run: through its REST API, else through its command line. Returns how."""
        if self.rest is not None:
            try:
                self.rest.trigger(dag_id, run_id)
                return "api"
            except AirflowError as ex:
                if " 409 " in str(ex):                      # the run exists already: it was asked for
                    return "api"
                self.rest_error = str(ex)
        try:
            self._exec(["airflow", "dags", "trigger", dag_id, "--run-id", run_id], timeout=timeout)
        except AirflowError as ex:
            if "DagRunAlreadyExists" not in str(ex):
                raise
            # the run exists already: an earlier ask (an API call that timed out after Airflow had
            # made the run) was answered
        return "command line"

    def quick_info(self, dag_id: str) -> dict | None:
        """{"paused": bool} of one DAG, or None when Airflow does not know it."""
        if self.rest is not None:
            try:
                return {"paused": bool(self.rest.dag(dag_id).get("is_paused"))}
            except AirflowError as ex:
                if " 404 " in str(ex):
                    return None
        return self.dag_info(dag_id)

    def active_runs(self, dag_id: str) -> list:
        """[{"run_id", "state"}] of the DAG's queued and running runs ([] when that cannot be told)."""
        if self.rest is None:
            return []
        try:
            return [{"run_id": r.get("dag_run_id"), "state": r.get("state")} for r in self.rest.runs(dag_id)]
        except AirflowError:
            return []

    def manageable(self, dag_id: str) -> bool:
        return manageable(self.pipelines_dir, dag_id)

    # ------------------------------------------------------------ plumbing
    def _exec(self, args: list, timeout: float | None = None) -> str:
        argv = ["docker", "compose", "exec", "-T", self.service, *args]
        try:
            p = subprocess.run(argv, cwd=str(self.compose_dir), stdin=subprocess.DEVNULL, capture_output=True,
                               text=True, timeout=timeout or self.timeout)
        except (OSError, subprocess.TimeoutExpired) as ex:
            raise AirflowError(f"{' '.join(args[:3])}: {type(ex).__name__}: {ex}") from None
        if p.returncode != 0:
            err = [ln for ln in (p.stderr or p.stdout).splitlines() if ln.strip()][-3:]
            raise AirflowError(f"{' '.join(args[:3])} exited {p.returncode}: {' | '.join(err)}")
        return p.stdout

    def _py(self, script: str, *args: str) -> dict:
        out = self._exec(["python", "-c", script, *args])
        for ln in reversed(out.splitlines()):
            if ln.startswith("@@"):
                return json.loads(ln[2:])
        raise AirflowError("no result from the Airflow helper")

    # ------------------------------------------------------------ operations
    def is_available(self, patience_s: float = 90.0) -> tuple[bool, str]:
        """Is Airflow up and healthy? An Airflow that is busy (a slow answer, a scheduler whose
        heartbeat is late while tasks run) is asked again for up to ``patience_s``; one that refuses
        the connection is down, and that is said at once (brief T2: busy is not down)."""
        until = time.monotonic() + patience_s
        while True:
            try:
                with urllib.request.urlopen(self.health_url, timeout=10) as r:
                    h = json.loads(r.read().decode())
            except Exception as ex:                                 # noqa: BLE001
                refused = isinstance(getattr(ex, "reason", ex), ConnectionRefusedError) or isinstance(ex, ConnectionRefusedError)
                if refused or time.monotonic() + 5 > until:
                    return False, NOT_RUNNING
                time.sleep(5)
                continue
            bad = [k for k in ("metadatabase", "scheduler") if (h.get(k) or {}).get("status") != "healthy"]
            if not bad:
                return True, ""
            if time.monotonic() + 5 > until:
                return False, f"Airflow is up but its {' and '.join(bad)} is not healthy. {NOT_RUNNING}"
            time.sleep(5)

    def parse(self, dag_id: str, sync: bool = False) -> dict:
        """Parse pipelines/<dag_id>_dag.py with Airflow's own DagBag in the container (import errors,
        catchup, schedule). With sync, register just this DAG in Airflow's database."""
        return self._py(_PARSE, f"{CONTAINER_PIPELINES}/{dag_id}_dag.py", dag_id, "sync" if sync else "-")

    def unseen(self, dag_id: str) -> list:
        """The files of this pipeline (its DAG file, its code, its contract) that the container does not see as they
        are on this computer. A folder shared with a container can show an older state of itself for a while: a file
        just written is not there yet, or still says what it said before."""
        if self.pipelines_dir is None:
            return []
        here = {f"{CONTAINER_PIPELINES}/{p.relative_to(self.pipelines_dir)}": p for p in
                [self.pipelines_dir / f"{dag_id}_dag.py", *sorted((self.pipelines_dir / dag_id).rglob("*"))]
                if p.is_file() and "__pycache__" not in p.parts and not p.name.startswith(".")}
        contract = self.pipelines_dir.parent / "contracts" / f"{dag_id}.yaml"
        if contract.is_file():
            here[f"{CONTAINER_CONTRACTS}/{contract.name}"] = contract
        there = self._py(_SEEN, *here) if here else {}
        return [p.name for k, p in here.items() if there.get(k) != hashlib.sha256(p.read_bytes()).hexdigest()]

    def status_all(self) -> dict:
        return self._py(_STATUS)

    def dag_info(self, dag_id: str) -> dict | None:
        return self._py(_STATUS, dag_id).get(dag_id)

    def unpause(self, dag_id: str) -> None:
        self._guard(dag_id)
        self._exec(["airflow", "dags", "unpause", dag_id])

    def pause(self, dag_id: str) -> None:
        self._guard(dag_id)
        self._exec(["airflow", "dags", "pause", dag_id])

    def schedule_detection(self) -> None:
        """Unpause the detection DAG: the one system DAG the platform itself keeps scheduled (people
        and jobs can never pause, trigger or delete a system DAG through this class)."""
        self._exec(["airflow", "dags", "unpause", DETECTION_DAG])

    def trigger_detection(self, run_id: str) -> None:
        """Ask Airflow to run the detection pass now (a file became ready). Airflow still schedules
        and runs it; with max_active_runs=1 a run asked for while one is running waits its turn."""
        self.last_trigger_via = self._trigger(DETECTION_DAG, run_id, timeout=120)

    def delete(self, dag_id: str) -> None:
        """Remove the DAG's records (runs, task instances) from Airflow's database."""
        self._guard(dag_id)
        self._exec(["airflow", "dags", "delete", dag_id, "--yes"])

    def trigger(self, dag_id: str, run_id: str) -> None:
        self._guard(dag_id)
        self.last_trigger_via = self._trigger(dag_id, run_id)

    def run(self, dag_id: str, run_id: str) -> dict:
        """{"state": queued|running|success|failed|None, "tasks": [{task_id, state, start}]}"""
        return self._py(_RUN, dag_id, run_id)

    def task_log_tail(self, dag_id: str, run_id: str, task_id: str, lines: int = 40) -> str:
        d = self.logs_dir / f"dag_id={dag_id}" / f"run_id={run_id}" / f"task_id={task_id}"
        def attempt(p: Path) -> int:
            n = p.stem.split("=", 1)[-1]
            return int(n) if n.isdigit() else 0
        logs = sorted(d.glob("attempt=*.log"), key=attempt)
        if not logs:
            return f"(no task log found under logs/dag_id={dag_id}/run_id={run_id}/task_id={task_id}/)"
        text = logs[-1].read_text(errors="replace").splitlines()[-lines:]
        return "\n".join(_withhold(ln, self.restricted) for ln in text)

    def _guard(self, dag_id: str) -> None:
        if not self.manageable(dag_id):
            raise AirflowError(not_manageable_msg(dag_id))


# ---------------------------------------------------------------- the sequence
def failed_task(af, dag_id: str, run_id: str, info: dict | None = None) -> tuple[str | None, str]:
    try:
        info = info or af.run(dag_id, run_id)
        tasks = sorted(info.get("tasks") or [], key=lambda t: t.get("start") or "~")
        bad = next((t for t in tasks if t.get("state") == "failed"), None) or next(
            (t for t in tasks if t.get("state") in ("upstream_failed", "up_for_retry")), None)
        if not bad:
            return None, ""
        return bad["task_id"], af.task_log_tail(dag_id, run_id, bad["task_id"])
    except Exception as ex:
        return None, f"(could not read the task log: {ex})"


BUSY_WAIT_S = 15.0                     # between two questions to an Airflow that did not answer


def patient(call, deadline: float, log=print, what: str = "Airflow", wait_s: float | None = None):
    """``call()``, asked again while Airflow does not answer (busy, a timeout, its database locked)
    until the deadline; the last error is raised then. An answer that is an error is not retried:
    only a call that raised."""
    wait_s = BUSY_WAIT_S if wait_s is None else wait_s
    n = 0
    while True:
        try:
            return call()
        except Exception as ex:                                       # noqa: BLE001
            n += 1
            if time.monotonic() + wait_s > deadline:
                raise
            first = (str(ex).strip().splitlines() or [type(ex).__name__])[-1][:160]
            log(f"airflow: {what} did not answer ({first}); asking again in {wait_s:.0f}s (attempt {n + 1})")
            time.sleep(wait_s)


def orchestrate(af, dag_id: str, run_id: str, deadline: float, log=print, cancelled=lambda: False,
                poll_s: float = 5.0, on_unpaused=lambda: None, leave_running: bool = False) -> dict:
    """wait parsed -> catchup check -> unpause -> trigger -> poll. Returns
    {ok, outcome: success|failed|cancelled|timeout, error, state, failed_task, log_tail, schedule, catchup,
     unpaused}. On any unsuccessful end the DAG is paused again, but only if this call unpaused it:
    a pipeline that was already active stays active when a run started by hand fails. With
    leave_running (enabling a pipeline that stays installed), a run still queued or running at the
    time limit is left for Airflow to finish rather than stranded by a pause; a job that rolls its
    files back pauses, as before."""
    res = {"ok": False, "outcome": "failed", "error": "", "state": None, "failed_task": None, "log_tail": "",
           "schedule": None, "catchup": None, "unpaused": False}

    def stop(outcome, error):
        res.update(outcome=outcome, error=error)
        if leave_running and res["unpaused"] and outcome == "timeout" and res.get("state") in ("queued", "running"):
            # pausing now would strand the run it started (a paused DAG's tasks are not scheduled)
            log(f"airflow: DAG '{dag_id}' left active: its run is still {res['state']} and Airflow will finish it")
            res["left_active"] = True
            return res
        if res["unpaused"]:
            try:
                patient(lambda: af.pause(dag_id), max(deadline, time.monotonic() + 120), log, "pausing")
                log(f"airflow: DAG '{dag_id}' paused again")
            except Exception as ex:
                res["error"] += f" | could not pause the DAG: {ex}"
                log(f"airflow: could not pause DAG '{dag_id}': {ex}")
        return res

    def interrupted():
        if cancelled():
            return "cancelled", "Cancelled by the user."
        if time.monotonic() > deadline:
            return "timeout", "Time limit reached while waiting for Airflow."
        return None

    if not af.manageable(dag_id):
        return stop("failed", not_manageable_msg(dag_id))
    try:
        # 0. the container sees the pipeline as it was installed: nothing is parsed or run from an older state of it
        waited, told = time.monotonic(), False
        while hasattr(af, "unseen") and (missing := patient(lambda: af.unseen(dag_id), deadline, log, "the pipeline's files")):
            if time.monotonic() - waited > SEEN_WITHIN_S:
                return stop("failed", f"StorageUnavailable: the container does not see the newest state of {', '.join(missing[:5])} "
                                      f"after {SEEN_WITHIN_S / 60:g} minutes. Restart Docker and try again.")
            if not told:
                log(f"airflow: waiting until the container sees the newest state of {', '.join(missing[:5])}")
                told = True
            x = interrupted()
            if x:
                return stop(*x)
            time.sleep(min(poll_s, 2.0))
        # 1. parsed by Airflow (and registered in its database)
        log(f"airflow: parsing pipelines/{dag_id}_dag.py with Airflow")
        while True:
            p = af.parse(dag_id)
            if p.get("errors"):
                msg = "; ".join(f"{Path(k).name}: {v.strip().splitlines()[-1] if v.strip() else v}"
                                for k, v in p["errors"].items())
                res["log_tail"] = "\n".join(_withhold(ln, getattr(af, "restricted", ())) for ln in "\n\n".join(p["errors"].values()).splitlines()[-40:])
                return stop("failed", f"Airflow cannot import the DAG: {msg}")
            if not p.get("found"):
                return stop("failed", f"dags/{dag_id}_dag.py parses but defines no DAG with dag_id '{dag_id}'.")
            res["catchup"], res["schedule"] = p.get("catchup"), p.get("schedule")
            # registered = Airflow has it AND holds it as active: after a DAG file was removed (a failed
            # job's undo) Airflow keeps an inactive record that cannot be triggered ("Dag id not found")
            def registered() -> bool:
                info = af.dag_info(dag_id)
                return info is not None and bool(info.get("active", True))
            if registered():
                break
            log("airflow: DAG not registered yet; registering this one DAG file")
            af.parse(dag_id, sync=True)
            if registered():
                break
            x = interrupted()
            if x:
                return stop(*x)
            time.sleep(poll_s)
        log(f"airflow: DAG '{dag_id}' parsed (schedule {res['schedule']}, catchup {res['catchup']})")
        # 2. catchup must be off, or unpausing would backfill every interval since start_date
        if res["catchup"]:
            return stop("failed", f"DAG '{dag_id}' has catchup=True; unpausing it would backfill every "
                                  "interval since its start_date. It was left paused.")
        x = interrupted()
        if x:
            return stop(*x)
        # 3. unpause, 4. trigger
        was_paused = bool((patient(lambda: af.dag_info(dag_id), deadline, log, "the DAG's state") or {}).get("paused", True))
        if was_paused:
            patient(lambda: af.unpause(dag_id), deadline, log, "unpausing")
            res["unpaused"] = True         # only then is it paused again when the run does not succeed
            on_unpaused()
            log(f"airflow: DAG '{dag_id}' unpaused (it now runs on its schedule)")
        else:
            log(f"airflow: DAG '{dag_id}' is already active (it stays on its schedule whatever this run does)")
        def trigger():
            try:
                af.trigger(dag_id, run_id)
            except Exception:
                # a trigger that timed out may still have made the run: asking again would be refused
                if (af.run(dag_id, run_id) or {}).get("state"):
                    return
                raise
        patient(trigger, deadline, log, "the trigger")
        log(f"airflow: triggered run {run_id}")
        # 5. poll
        last = None
        while True:
            info = patient(lambda: af.run(dag_id, run_id), deadline, log, "the run's state")
            st = info.get("state")
            if st != last:
                log(f"airflow: run {run_id} is {st or 'not created yet'}")
                last = st
            res["state"] = st
            if st == "success":
                res.update(ok=True, outcome="success")
                return res
            if st == "failed":
                task, tail = failed_task(af, dag_id, run_id, info)
                res.update(failed_task=task, log_tail=tail)
                return stop("failed", f"The Airflow run failed" + (f" at task '{task}'." if task else "."))
            x = interrupted()
            if x:
                task, tail = failed_task(af, dag_id, run_id, info)
                res.update(failed_task=task, log_tail=tail)
                return stop(*x)
            time.sleep(poll_s)
    except Exception as ex:
        return stop("failed", f"Airflow error: {ex}")


def enable_all(af, targets: list, stamp: str, deadline: float, parallel: int = 4, log=lambda p, t: None,
               say=print, poll_s: float = 5.0) -> dict:
    """Unpause and first-run every pipeline (``parallel`` at a time); then a first run that failed
    for want of room (Airflow busy, a task killed beside the others) is tried again, one pipeline at
    a time, while time is left. A pipeline that fails on its own data or code fails again and says
    why. {pipeline: orchestrate's result, with "run_id"}."""
    from concurrent.futures import ThreadPoolExecutor

    def one(pid, run_id):
        res = orchestrate(af, pid, run_id, deadline, log=lambda t, p=pid: log(p, t), poll_s=poll_s,
                          leave_running=True)
        res["run_id"] = run_id
        return pid, res

    results = {}
    with ThreadPoolExecutor(max_workers=max(1, parallel)) as ex:
        for pid, res in ex.map(lambda p: one(p, f"pa_enable__{stamp}"), targets):
            results[pid] = res
    again = [p for p in targets if retry_worth(results[p])]
    if again and time.monotonic() < deadline:
        say(f"\ntrying again, one at a time: {', '.join(again)}")
        for n, pid in enumerate(again):
            if time.monotonic() >= deadline:
                break
            results[pid] = one(pid, f"pa_enable__{stamp}_again")[1]
            results[pid]["tried"] = 2
    return results


def retry_worth(res: dict) -> bool:
    """A first run worth one more try: Airflow did not answer, or a task was killed from outside
    (the machine was short of memory while other pipelines ran) rather than failing on its own."""
    if res.get("ok") or res.get("left_active"):
        return False
    text = f"{res.get('error', '')}\n{res.get('log_tail', '')}"
    return (str(res.get("error", "")).startswith("Airflow error") or "return code -9" in text
            or "exited with return code -" in text or "killed" in text.lower())


def not_enabled_words(res: dict) -> str:
    """Why a pipeline is not enabled, plainly."""
    if res.get("left_active"):
        return ("it IS active, but its first run had not finished when the time ran out; Airflow will finish it "
                "(see `pa pipelines list` later)")
    if str(res.get("error", "")).startswith("nothing was loaded"):
        return f"its first run ended but {res['error'][:300]}; the DAG stays active"
    tail = str(res.get("log_tail", ""))
    if "return code -9" in tail:
        return (f"its first run was killed at task '{res.get('failed_task')}' (signal 9: usually out of memory), "
                + ("also when tried alone; " if res.get("tried") == 2 else "") + "it was paused again")
    if res.get("outcome") == "timeout":
        return "the time limit was reached before its first run started; it was paused again"
    return f"{res.get('error', 'its first run failed')[:300]}; it was paused again"



# ---------------------------------------------------------------- run-state snapshot
def snapshot_doc(dags: dict, now: dt.datetime | None = None) -> dict:
    """The run-state snapshot (state/airflow_runs.json; replay tools read it): one entry per DAG with its
    paused flag and latest run (run id, logical date, state, start/end, failed tasks)."""
    out = {}
    for dag_id, i in sorted(dags.items()):
        run = None
        if i.get("last_run_id"):
            run = {"run_id": i["last_run_id"], "logical_date": i.get("last_run_logical_date"),
                   "state": i.get("last_run_state"), "start": i.get("last_run_start"),
                   "end": i.get("last_run_end"), "failed_tasks": list(i.get("last_run_failed_tasks") or [])}
        out[dag_id] = {"paused": bool(i.get("paused")), "latest_run": run}
    return {"written_at": (now or dt.datetime.now(dt.timezone.utc)).isoformat(timespec="seconds"),
            "source": "airflow", "dags": out}


def write_snapshot(dags: dict, path: Path, now: dt.datetime | None = None) -> Path:
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    # each writer its own temporary file: two writing at once shared one, and the slower found it gone
    tmp = path.with_suffix(f"{path.suffix}.{os.getpid()}.{threading.get_ident()}.tmp")
    tmp.write_text(json.dumps(snapshot_doc(dags, now), indent=1, sort_keys=True))
    os.replace(tmp, path)                     # readers never see a half-written file
    return path


def export_snapshot(af, path: Path) -> Path:
    """On demand (`pa airflow snapshot`): query Airflow once and write the file."""
    ok, msg = af.is_available()
    if not ok:
        raise AirflowError(msg)
    return write_snapshot(af.status_all(), path)


# ---------------------------------------------------------------- page cache
class StatusCache:
    """Last known Airflow status for all DAGs; get() never blocks (refreshes in a background thread).
    With snapshot_path, every successful refresh also writes the run-state snapshot for detection."""

    def __init__(self, af, ttl: float = 30.0, snapshot_path: Path | None = None):
        self.af, self.ttl, self.snapshot_path = af, ttl, snapshot_path
        self._data: dict | None = None
        self._at = 0.0
        self._error = ""
        self._busy = False
        self._lock = threading.Lock()

    def get(self) -> dict:
        """{"dags": {...} | None, "age_s": float | None, "error": str}"""
        with self._lock:
            stale = time.monotonic() - self._at > self.ttl
            if stale and not self._busy and self.af is not None:
                self._busy = True
                threading.Thread(target=self._refresh, daemon=True, name="airflow-status").start()
            return {"dags": self._data, "age_s": (time.monotonic() - self._at) if self._data is not None else None,
                    "error": self._error}

    def invalidate(self) -> None:
        with self._lock:
            self._at = 0.0

    def put(self, data: dict) -> None:
        """A status the service's poller just fetched."""
        with self._lock:
            self._data, self._error, self._at = data, "", time.monotonic()

    def _refresh(self) -> None:
        try:
            ok, msg = self.af.is_available()
            data, err = (self.af.status_all(), "") if ok else (None, msg)
            if data is not None and self.snapshot_path is not None:
                write_snapshot(data, self.snapshot_path)
        except Exception as ex:
            data, err = None, f"{type(ex).__name__}: {ex}"
        with self._lock:
            if data is not None:
                self._data = data
            self._error = err
            self._at = time.monotonic()
            self._busy = False
