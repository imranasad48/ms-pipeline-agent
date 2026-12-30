"""`pa up`: one command that brings the whole system to working order from any starting state (brief X5).

It looks at every part, starts or repairs what is down, waits until each part really works, and prints
one plain line per part: what it found and what it did. The parts, in order:

    the service       its process is alive and answers (a record of a process that is gone, or whose
                      number another program has now, is no service)
    the containers    the scheduler's database, web server and scheduler, and the dashboards' server
                      (airflow/compose.py: repair)
    the scheduler     Airflow answers and says its database and scheduler are healthy
    the checking      the detection job is scheduled and one pass of it has reached the service
    its watch         the service has seen the scheduler answer

The service starts first: a load Airflow runs as soon as it is up writes through it (brief X1).
Docker itself is never started here: when it does not run, that is said and nothing else is done.
"""
from __future__ import annotations

import datetime as dt
import time

NO_DOCKER = "Docker is not running. Open Docker Desktop, then run pa up again."
PASS_WAIT_S = 600            # one checking pass: Airflow starts the task, it reads the files, it reports
STALE_PART_S = 3600          # a background part of the service that finished no round for this long has stalled


def _line(name: str, found: str, did: str = "", ok: bool = True, why: str = "") -> str:
    text = f"  {name:<36} {found}" + (f"; {did}" if did else "")
    return text + ("; working" if ok and did else "" if ok else f"; NOT WORKING: {why}")


def _status(ws, timeout: float = 20) -> dict | None:
    from .internal_api import ApiError, Client
    try:
        return Client.for_workspace(ws, timeout=timeout).get("/internal/status")
    except ApiError:
        return None


def _age_s(at) -> float | None:
    try:
        return (dt.datetime.now() - dt.datetime.fromisoformat(str(at)).replace(tzinfo=None)).total_seconds()
    except ValueError:
        return None


# ------------------------------------------------------------------ the service
def is_our_service(ws, pid: int) -> bool:
    """Is this process the service of this workspace (not another program)? Told by its command line."""
    import subprocess
    try:
        p = subprocess.run(["ps", "-ww", "-o", "command=", "-p", str(pid)], capture_output=True, text=True, timeout=10)
    except (OSError, subprocess.TimeoutExpired):
        return False
    return "pipeline_agent" in p.stdout and str(ws.root) in p.stdout


def service(ws, port=None, restart: bool = False, say=print, ask=lambda q: False) -> bool:
    """The service runs and answers. One that hangs is stopped and started again when its process is
    known to be this workspace's service; else a person is asked."""
    from . import cli
    from .service import service_state
    info, did = service_state(ws), ""
    if info:
        why = cli.service_unanswered(ws)
        for _ in range(2):                               # busy is not hung: asked again before it is stopped
            if not why or not is_our_service(ws, info["pid"]):
                break
            why = cli.service_unanswered(ws)
        if not why:
            say(_line("the service", f"running (pid {info['pid']}, http://localhost:{info['port']})"))
            return True
        say(f"the service's process (pid {info['pid']}) is alive but does not answer: {why}")
        if not (restart or is_our_service(ws, info["pid"]) or ask("Stop it and start it again? [y/N] ")):
            say("nothing was changed (pa up --restart stops it and starts it again)")
            return False
        if not cli.stop_service(ws, info):
            say(f"pid {info['pid']} did not stop; nothing else was started")
            return False
        found, did = "not answering", f"stopped its old process (pid {info['pid']}) and started it"
    elif ws.service_file.exists():
        found, did = "not running (its record names a process that is gone)", "started it"
        ws.service_file.unlink(missing_ok=True)
    else:
        found, did = "not running", "started it"
    proc, st = cli.start_service_detached(ws, port)
    if st is None:
        say(_line("the service", found, did, False, f"it does not answer; see {ws.service_log}"))
        return False
    say(_line("the service", found, f"{did} (pid {proc.pid}, http://localhost:{st['port']}, log {ws.service_log})"))
    return True


# ------------------------------------------------------------------ the checking
def checking(ws, all_was_well: bool, say=print, wait_s: float = PASS_WAIT_S) -> bool:
    """One pass of the detection job has reached the service: a recent one when nothing was down, else
    one asked for now."""
    from . import cli
    from .dashboard import airflow as afl
    st = _status(ws) or {}
    det = st.get("detection") or {}
    last, every = det.get("last_pass_at"), float(det.get("interval_minutes") or 15)
    age = _age_s(last) if last else None
    if not cli._enable_system_dag(ws):
        say(_line("the checking job", "unknown to the scheduler", "", False, "Airflow does not list its DAG "
                  f"{cli.SYSTEM_DAG} yet; run pa up again in a minute"))
        return False
    if all_was_well and age is not None and age < every * 60 * 1.5:
        say(_line("the checking job", f"passing (last pass {max(0, round(age / 60))} min ago)"))
        return True
    found = "no pass yet" if age is None else f"last pass {_ago(age)} ago"
    run_id = f"up__{dt.datetime.now():%Y%m%dT%H%M%S}"
    af = afl.AirflowCLI.for_workspace(ws)
    why = ""
    try:
        af.trigger_detection(run_id)
    except afl.AirflowError as ex:                       # its schedule may still bring a pass
        why = str(ex)
    end = time.monotonic() + wait_s
    while time.monotonic() < end:
        now = ((_status(ws) or {}).get("detection") or {}).get("last_pass_at")
        if now and now != last:
            say(_line("the checking job", found, "asked for a pass and waited until it was done"))
            return True
        time.sleep(3)
    say(_line("the checking job", found, "asked for a pass", False, why or
              f"no pass was done within {round(wait_s / 60)} minutes; see logs/airflow/dag_id={cli.SYSTEM_DAG}"))
    return False


def _ago(age_s: float) -> str:
    return f"{age_s / 3600:.1f} h" if age_s >= 5400 else f"{max(0, round(age_s / 60))} min"


def stalled(st: dict) -> list:
    """The background parts of a service that finished no round for an hour."""
    return sorted(k for k, at in (st.get("beats") or {}).items() if (_age_s(at) or 0) > STALE_PART_S)


def watching(ws, port=None, say=print, wait_s: float = 150) -> bool:
    """The service sees the scheduler again (it looks every half minute) and none of its parts stands
    still; a service whose parts stay still is started again."""
    from . import cli
    from .service import service_state
    did = ""
    for turn in (0, 1):
        end = time.monotonic() + wait_s
        while time.monotonic() < end:
            st = _status(ws) or {}
            ap = (st.get("parts") or {}).get("airflow_poller") or {}
            age = _age_s(ap.get("last_ok_at")) if ap.get("last_ok_at") else None
            if st and not ap.get("error") and age is not None and age < 300 and not stalled(st):
                say(_line("the service's watch on it", "seeing the scheduler" if not did else "standing still", did))
                return True
            time.sleep(3)
        if turn == 0:
            info = service_state(ws)
            if info and not cli.stop_service(ws, info):
                break
            if cli.start_service_detached(ws, port or (info or {}).get("port"))[1] is None:
                break
            did = "started the service again"
    say(_line("the service's watch on it", "standing still", did, False, f"see {ws.service_log}"))
    return False


# ------------------------------------------------------------------ all of it
def containers(ws, say=print) -> tuple:
    """(everything works, everything worked already). One line per container and one for Airflow."""
    from .airflow import compose
    compose.write(ws)
    before = compose.looks(ws)                                # what was found, before anything is touched
    why = compose.prepare(ws, log=say)
    if why:
        say(_line("the scheduler", "not set up", "", False, why))
        return False, False
    parts = compose.repair(ws, log=say, before=before)
    for p in parts:
        say(_line(compose.PART_NAMES[p["part"]], p["found"], p["did"], p["ok"], p["why"]))
    ok = compose.healthy(ws)
    say(_line("Airflow", "answering, its database and scheduler healthy" if ok else "not answering as it should", "", ok,
              "see the lines above") + (f"  http://localhost:{int(ws.airflow.get('webserver_port', 8080))}" if ok else ""))
    for pid, bad in (compose.enable_again(ws, say) if ok else {}).items():
        say(_line(f"pipeline {pid}", "switched off in the new scheduler", "switched it on again, as it was", not bad, bad))
        ok = ok and not bad
    return ok and all(p["ok"] for p in parts), not any(p["did"] or p["found"] != "running" for p in parts)


def no_longer_used(ws) -> list:
    """One line about the numbers this workspace still names and this version reads no more (detection/config.py)."""
    from .detection import config as C
    gone = C.retired(C._yaml(ws.thresholds))
    if not gone:
        return []
    return [f"  {ws.thresholds.name} names {len(gone)} {'limit' if len(gone) == 1 else 'limits'} this version no longer uses, and "
            f"{'it has' if len(gone) == 1 else 'they have'} no effect: {', '.join(gone)} ({'; '.join(dict.fromkeys(gone.values()))})"]


def limits_wrong(ws) -> str:
    """What is wrong with the workspace's own limits: no check runs with them, so nothing is started ("" when nothing is)."""
    from .detection import config as C
    try:
        C.load_config(workspace=ws)
    except C.ThresholdsError as ex:
        return str(ex)
    return ""


def bring_up(ws, port=None, restart: bool = False, say=print, ask=lambda q: False) -> int:
    """The whole system, in the background. 0 when every part works, else 1 (each line says why)."""
    from . import cli, internal_api
    from .airflow import compose
    from .service import service_state
    from .setup import flow as setup_flow
    t0 = time.monotonic()
    pending = setup_flow.before_build(ws)                     # no data yet: there is no scheduler to look at
    if not pending and not compose.docker_ready():
        say(NO_DOCKER)
        return 1
    if wrong := limits_wrong(ws):
        say(f"nothing was started: the limits of this workspace cannot be read, so no check could run. Correct them and run "
            f"pa up again.\n{wrong}")
        return 1
    ws.ensure_dirs()
    was = service_state(ws)
    internal_api.ensure(ws, port or (was or {}).get("port"))    # the containers mount it
    if not service(ws, port, restart, say, ask):
        return 1
    if pending:
        say(f"setup: this workspace has no tables yet. Open http://localhost:{port or ws.dashboard_port}/ and tell it "
            "about your data; Airflow is started when you confirm what to build.")
        return 0
    ok, was_well = containers(ws, say)
    say(f"  {'the pipelines':<36} {len(cli._pipeline_ids(ws))} in {ws.pipelines}  (enable with: pa pipelines enable --all)")
    if ok:
        ok = checking(ws, was_well and was is not None, say)
        ok = watching(ws, port, say) and ok
    for said in no_longer_used(ws):
        say(said)
    say(f"everything works ({round(time.monotonic() - t0)} s). `pa status` shows each part; `pa down` stops everything"
        if ok else f"NOT everything works ({round(time.monotonic() - t0)} s): the lines above say what does not, and why")
    return 0 if ok else 1
