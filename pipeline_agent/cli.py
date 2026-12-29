"""`pa`: the one command of datAutonomic, for the whole system. Run `bin/pa` (no install needed) or `python -m pipeline_agent`.

    pa init PATH [--data-root DIR] [--name N] [--timezone TZ] [--user U] [--restricted GLOB ...]
    pa up [--detach] [--port N]      the one command: start Airflow, then the service (dashboard, internal
                                     API, worker, alerting, Airflow poller). Nothing else is started by hand.
    pa down                          stop the service and Airflow (docker compose stop; nothing removed)
    pa status                        each part, the job queue, the clock, the DAGs
    pa clock show | set TIME | advance DURATION | live     the time schedule checks judge against
    pa pipelines list
    pa pipelines enable --all | ID ...   unpause + trigger a first run (waits for each), report rows
    pa pipelines generate --id ID --sources KEY ... --prompt TEXT   generation job (staged, validated, installed, run)
    pa pipelines replace ID [--prompt TEXT] [--sources KEY ...]     the same; the old version serves until it passed
    pa pipelines remove ID --yes                                    DAG, files, table; recorded in the history
    pa pipelines load-mode ID incremental|full   switch to incremental only if the independence test passes
    pa pipelines load-mode --all                 the independence test of every pipeline (changes nothing)
    pa pipelines compare ID ... | --all          each table against a full rebuild made in the test area
    pa pipelines backfill ID [--periods P ...]   reprocess periods (default: all) in the pipeline's next run, now
    pa contracts validate [--all | ID]       contracts against the schema and the data; exit 1 on errors
    pa contracts migrate [--dry-run]         rewrite contracts of an older format (deterministic, validated, logged)
    pa learn [--source ID ...]               learn every value detection needs from the data history
    pa profile SOURCE ... [--json] | --list  a deterministic profile of sources (catalog keys or source ids)
    pa check calibration [--from D --to D]   detection over the data history; exit 1 on any incident
    pa secrets set smtp-password     hidden prompt -> macOS Keychain
    pa secrets set bigquery-key --from-file <path>   a service-account key file -> macOS Keychain
    pa storage show                  which storage is in use, its two areas, its limits
    pa storage connect bigquery --project <id> --location <loc>   record where BigQuery is (no key)
    pa storage test                  try, in the test area, everything a load depends on
    pa storage use local|bigquery    switch the workspace's storage (the service must be stopped)
    pa alerts test|list
    pa detect ...  pa heal ...  pa dashboard ...  pa evaluation ...

Workspace: --workspace PATH, else $PA_WORKSPACE, else the nearest workspace.yaml above the current
directory. Once resolved it is exported as PA_WORKSPACE so every child process uses the same one.
"""
from __future__ import annotations

import argparse
import datetime as dt
import getpass
import os
import sqlite3
import sys
import time

from pathlib import Path

from . import workspace as W

DELEGATE = {
    "detect": "pipeline_agent.detection.__main__",
    "heal": "pipeline_agent.healing.__main__",
    "dashboard": "pipeline_agent.dashboard.__main__",
    "alerts": "pipeline_agent.alerts.__main__",
    "evaluation": "pipeline_agent.evaluation.__main__",
}


def _ws(args) -> W.Workspace:
    ws = W.resolve(getattr(args, "workspace", None))
    os.environ[W.ENV_VAR] = str(ws.root)
    ws.apply_timezone()
    return ws


# ------------------------------------------------------------------ init
def cmd_init(a) -> int:
    extra, data = None, a.data_root
    if data is None:                               # the folder is named in the setup conversation
        data = Path(a.path).expanduser().resolve() / "data"
        data.mkdir(parents=True, exist_ok=True)
        extra = {"setup": {"pending": True}}
    ws = W.init(a.path, data, name=a.name, timezone=a.timezone, user=a.user,
                restricted_files=a.restricted or [], extra=extra)
    from . import workspaces as WL
    WL.add(ws.root, ws.name)                       # the workspace menu offers it (D11)
    print(f"workspace {ws.name} created at {ws.root}  (on the list: pa workspaces list)")
    print(f"  data_root  {ws.data_root}" if extra is None else "  data_root  not set yet: the setup conversation asks for it")
    print(f"  timezone   {ws.timezone}   restricted_files {list(ws.restricted_files) or 'none'}")
    print(f"next: cd {ws.root} && pa up" + ("" if extra is None else f", then open http://localhost:{ws.dashboard_port}/"))
    return 0


# -------------------------------------------------------------------- up/down
SYSTEM_DAG = "detection_watch"


def cmd_up(a) -> int:
    from . import internal_api
    from .airflow import compose
    from .service import run_service, service_state
    ws = _ws(a)
    if getattr(a, "service_only", False):          # the detached child (Airflow starts after it answers)
        return run_service(ws, a.port, log=_stamped)
    print(f"workspace {ws.name}: {ws.root}")
    from . import workspaces as WL
    WL.add(ws.root, ws.name)                       # a workspace made before the list existed joins it
    from . import bringup
    if a.detach or service_state(ws):              # one command, any starting state (brief X5)
        return bringup.bring_up(ws, a.port, getattr(a, "restart", False), say=print, ask=lambda q: _ask(q))
    from .setup import flow as setup_flow
    pending = setup_flow.before_build(ws)
    if not pending and not compose.docker_ready():
        print(bringup.NO_DOCKER)
        return 1
    ws.ensure_dirs()
    internal_api.ensure(ws, a.port)                # the container mounts it: it must exist before Airflow starts
    if pending:                                    # no data yet: the scheduler starts when the first tables are built
        print(f"setup: this workspace has no tables yet. Open http://localhost:{a.port or ws.dashboard_port}/ and tell it "
              "about your data; Airflow is started when you confirm what to build.")
    else:                                          # in the foreground the service holds the terminal: Airflow first
        if not bringup.containers(ws)[0]:
            print("The service was not started.")
            return 1
        _enable_system_dag(ws)
        dags = _pipeline_ids(ws)
        print(f"pipelines: {len(dags)} in {ws.pipelines}  (enable with: pa pipelines enable --all)")
    return run_service(ws, a.port)


def start_service_detached(ws, port: int | None = None, timeout: float = 90):
    """Start the service in the background, as `pa up --detach` does before Airflow (and the
    switcher, before the other workspace's Airflow). (process, its status once it answers, or None)."""
    import subprocess
    from .service import wait_for_service
    ws.service_log.parent.mkdir(parents=True, exist_ok=True)
    argv = [sys.executable, "-m", "pipeline_agent", "--workspace", str(ws.root), "up", "--service-only"]
    if port:
        argv += ["--port", str(port)]
    env = {**os.environ, "PYTHONUNBUFFERED": "1",
           "PYTHONPATH": str(Path(__file__).resolve().parent.parent)
                         + (os.pathsep + os.environ["PYTHONPATH"] if os.environ.get("PYTHONPATH") else "")}
    env.pop("PA_WORKSPACE", None)                  # the workspace is the one named, never an inherited one
    with open(ws.service_log, "a") as out:
        proc = subprocess.Popen(argv, cwd=str(ws.root), stdin=subprocess.DEVNULL, stdout=out,
                                stderr=subprocess.STDOUT, env=env, start_new_session=True)
    return proc, wait_for_service(ws, proc.pid, timeout=timeout)


def cmd_workspaces(a) -> int:
    """The workspaces on this computer (D11): the list the dashboard's workspace menu offers."""
    from . import workspaces as WL
    if a.action == "add":
        if not a.path:
            print("pa workspaces add <folder>")
            return 2
        ws = W.load(a.path)
        WL.add(ws.root, ws.name)
        print(f"added {ws.name}: {ws.root}")
        return 0
    if a.action == "remove":                       # brief X4, stage 6 (pipeline_agent/remove.py)
        from . import remove as RM
        if not a.path:
            print("pa workspaces remove <name> [--delete-files]")
            return 2
        try:
            plan = RM.plan(str(a.path), delete_files=a.delete_files,
                           protected_ok=getattr(a, "yes_even_supply_chain", False))
        except RM.RemoveRefused as ex:
            print(f"refused: {ex}")
            return 1
        print(RM.describe(plan))
        print()
        try:
            typed = input(f"Type the workspace's name ({plan['called']}) to remove it: ")
        except EOFError:
            typed = ""
        if typed.strip().lower() not in {plan["name"].lower(), plan["called"].lower()}:
            print("not removed: the name typed is not the workspace's name")
            return 1
        out = RM.carry_out(plan)
        print("done" if not out["failed"] else "done, except what is listed above as NOT removed")
        return 0 if not out["failed"] else 1
    items = WL.listed()
    print(f"list: {WL.list_file()}")
    if not items:
        print("no workspaces yet: pa init <folder> makes one")
        return 0
    for x in items:
        print(f"  {x['name']:<24} {x['state']:<8} {x['sub']:<32} {x['root']}")
    return 0


def service_unanswered(ws, timeout: float = 10) -> str:
    """Why the running service's process does not answer ("" when it does)."""
    from .internal_api import ApiError, Client
    try:
        Client.for_workspace(ws, timeout=timeout).get("/internal/status")
        return ""
    except ApiError as ex:
        return str(ex) or "no answer"


def stop_service(ws, info: dict, grace_s: float = 45) -> bool:
    """Stop the service's process: its own shutdown path first (SIGTERM), then SIGKILL."""
    import signal
    from .service import service_state
    pid = int(info["pid"])
    for sig, wait_s in ((signal.SIGTERM, grace_s), (signal.SIGKILL, 10)):
        try:
            os.kill(pid, sig)
        except ProcessLookupError:
            return True
        end = time.monotonic() + wait_s
        while time.monotonic() < end:
            try:
                os.kill(pid, 0)
            except ProcessLookupError:
                break
            time.sleep(0.2)
        else:
            continue
        break
    if service_state(ws) is None:
        return True
    try:
        os.kill(pid, 0)
        return False
    except ProcessLookupError:
        ws.service_file.unlink(missing_ok=True)
        return True


def _ask(question: str) -> bool:
    if not sys.stdin.isatty():
        return False
    try:
        return input(question).strip().lower() in ("y", "yes")
    except EOFError:
        return False


def _stamped(*parts) -> None:
    text = " ".join(str(p) for p in parts)
    for ln in text.splitlines() or [""]:
        print(f"{dt.datetime.now():%Y-%m-%d %H:%M:%S}  {ln}" if ln.strip() else ln, flush=True)


def _enable_system_dag(ws, wait_s: float = 120) -> bool:
    """The detection DAG must be scheduled: unpause it (a DAG paused by hand in an earlier session
    would otherwise silently stop detection). Whether Airflow knows it."""
    from .dashboard import airflow as afl
    af = afl.AirflowCLI.for_workspace(ws)
    end = time.monotonic() + wait_s
    while True:
        try:
            info = af.dag_info(SYSTEM_DAG)
            if info is not None:
                if info.get("paused"):
                    af.schedule_detection()
                print(f"detection: DAG {SYSTEM_DAG} is scheduled every {ws.detection.get('interval_minutes', 15):g} min")
                return True
        except afl.AirflowError as ex:
            last = str(ex)
        if time.monotonic() > end:
            print(f"detection: DAG {SYSTEM_DAG} is not known to Airflow yet; it is unpaused when created")
            return False
        time.sleep(5)


def cmd_down(a) -> int:
    from .airflow import compose
    from .service import service_state
    import signal
    ws = _ws(a)
    svc = service_state(ws)
    if svc:
        os.kill(int(svc["pid"]), signal.SIGTERM)     # the service's own shutdown path: jobs stay recoverable
        for _ in range(450):
            if not service_state(ws):
                break
            time.sleep(0.1)
        print(f"service: stopped (pid {svc['pid']})" if not service_state(ws)
              else f"service: pid {svc['pid']} did not stop within 45 s")
    else:
        print("service: not running")
    return 0 if compose.stop(ws) else 1


def poller_stale(last_ok_at, now=None, limit_s: float = 600) -> str:
    """A warning when the Airflow poller has not polled for longer than ``limit_s``: failed loads
    raise no incident while it is stopped (brief T2: it stood still for two days, unseen)."""
    import datetime as dt
    if not last_ok_at:
        return ""
    try:
        age = ((now or dt.datetime.now()) - dt.datetime.fromisoformat(str(last_ok_at))).total_seconds()
    except ValueError:
        return ""
    if age <= limit_s:
        return ""
    return (f"  STALE: no poll for {age / 3600:.1f} h; a failed load raises no incident until it polls again "
            "(run pa up: it finds what is down and repairs it)")


def cmd_status(a) -> int:
    from . import clock as CK
    from .airflow import compose
    from .alerts.secrets import password_source
    from .internal_api import ApiError, Client
    from .service import service_state
    ws = _ws(a)
    print(f"workspace   {ws.name}  {ws.root}")
    print(f"data_root   {ws.data_root}  ({'ok' if ws.data_root.is_dir() else 'MISSING'})")
    st = ws.storage
    print(f"storage     {st.label}: {st.facts()['where']}  ({'in use' if st.exists() else 'nothing loaded yet'})")
    print(f"timezone    {ws.timezone}   user {ws.user}")
    print(f"contracts   {len(list(ws.contracts.glob('*.yaml')))}   pipelines {len(_pipeline_ids(ws))}")
    ctr = compose.ps(ws)
    h = compose.health(ws)
    state = ("healthy" if compose.healthy(ws) else "unhealthy" if h else "down")
    print(f"airflow     {state}  http://localhost:{int(ws.airflow.get('webserver_port', 8080))}"
          + ("".join(f"\n              {c['service']:<20} {c['state']} {c['health']}" for c in ctr)))
    from .dashboards import grafana as GF
    g = GF.state(ws)
    if g["enabled"]:
        print(f"grafana     {'up' if g['up'] else 'down'}  {g['url']}  {g['image']}  {g['plugin']}  "
              f"dashboards {g['dashboards']}  (no sign-in: anyone on this computer can open it)")
    down = [c for c in ctr if c["service"] != "airflow-init" and (c["state"] != "running" or c["health"] == "unhealthy")]
    if service_state(ws) and (down or state != "healthy"):
        print("              run pa up: it starts or repairs what is down and says what it did")
    svc = service_state(ws)
    st = None
    if svc:
        try:
            st = Client.for_workspace(ws, timeout=20).get("/internal/status")
        except ApiError as ex:
            print(f"service     pid {svc['pid']} is alive but does not answer: {ex}")
    if st:
        parts = st["parts"]
        print(f"service     running  pid {st['pid']}  since {st['started_at']}")
        print(f"  dashboard       {parts['dashboard']}")
        print(f"  internal API    {parts['internal_api']}")
        w = parts["worker"]
        print(f"  worker          {w['agent_jobs']} agent job(s) at a time; running: "
              + (", ".join(f"{k} {j}" for j, k in w["running"].items()) or "nothing"))
        print(f"  alerting        {parts['alerts']}")
        ap_ = parts["airflow_poller"]
        print(f"  Airflow poller  " + (f"last poll {ap_['last_ok_at']}" if ap_["last_ok_at"] else "no poll yet")
              + (f"  ({ap_['error']})" if ap_["error"] else "") + poller_stale(ap_.get("last_ok_at")))
        q = st["queue"]
        print("queue       " + (", ".join(f"{k}={v}" for k, v in sorted(q["counts"].items())) or "empty"))
        for j in q["open"]:
            print(f"  {j['status']:<8} {j['kind']:<11} {j['what']:<28} attempt {j['attempts']}  {j['job_id']}")
        det = st["detection"]
        print(f"detection   when a file is ready{'' if det.get('trigger_on_ready', True) else ' (off)'} and every "
              f"{det['interval_minutes']:g} min; last pass "
              + (f"{det['last_pass_at']} (as of {det['last_pass_as_of']}) {det['last_pass']}" if det["last_pass_at"]
                 else "none yet"))
        for t in (det.get("triggered_runs") or [])[-1:]:
            sec = t.get("seconds") or {}
            print(f"  last run started by ready files: {t['run_id']}  {len(t['files'])} file(s)  "
                  + (f"ready to recorded {sec['ready_to_recorded']} s" if sec.get("ready_to_recorded") is not None
                     else (t.get("error") or "not reported yet")))
        if "loads_on_arrival" in det:
            started = [x for x in det.get("loads_started") or [] if x.get("run_id")]
            print("loads       " + ("when a pipeline's files have arrived and passed detection" if det["loads_on_arrival"]
                                    else "on each pipeline's schedule only (loads.on_arrival: false)")
                  + (f"; last started: {started[-1]['pipeline_id']} ({started[-1]['run_id']}, via {started[-1].get('via')})"
                     if started else ""))
        inc = st["incidents"]
        print("incidents   " + (", ".join(f"{k}={v}" for k, v in sorted(inc["by_status"].items())) or "none")
              + f"   needs a human: {inc['needs_human']}   found at first evaluation: {inc['backlog']}")
        if st["dags"]:
            print("dags        (as Airflow reports them)")
            for d, i in st["dags"].items():
                print(f"  {d:<28} {'paused' if i['paused'] else 'active':<7} last run: {i['last_run_state'] or 'none'}")
    elif not svc:
        print("service     not running  (start everything with: pa up)")
        _offline_queue(ws)
    _arriving(ws)
    print(f"clock       {CK.load(ws.root).describe()}")
    al = ws.alerts
    smtp = al.get("smtp") or {}
    backend = al.get("backend", "file")
    print(f"alerts      {'enabled' if al.get('enabled', True) else 'disabled'}  backend {backend}"
          + (f"  {smtp.get('host')}:{smtp.get('port')} -> {smtp.get('to')}  password: {password_source(ws)}"
             if backend == "smtp" else f"  outbox {ws.outbox}"))
    return 0


def _arriving(ws) -> None:
    """Files that are there but not ready to be read (pipeline_agent/readiness.py), judged now."""
    from . import clock as CK
    from . import readiness as R
    from .detection import config as C
    from .detection.manifest import load_manifests, sources_by_id
    try:
        cfg = C.load_config(workspace=ws)
        specs = sources_by_id(load_manifests(ws.contracts, cfg))
        waiting = R.assess_all(specs, R.Gate.for_workspace(ws, cfg, clock_now=CK.load(ws.root).now()),
                               ws.restricted_files)
    except Exception as ex:                                           # noqa: BLE001  (status never fails on this)
        print(f"arriving    not judged ({type(ex).__name__}: {ex})")
        return
    print("arriving    " + (f"{len(waiting)} file(s) not ready to be read" if waiting else "no file is being written"))
    for rel, (sid, r) in sorted(waiting.items())[:20]:
        print(f"  {r.state:<10} {sid:<28} {rel}  ({r.reason})")


def _offline_queue(ws) -> None:
    from .state import read_only
    try:
        rows = read_only(ws.incidents_db, "SELECT status, COUNT(*) n FROM jobs GROUP BY status")
    except sqlite3.Error:
        rows = []
    print("queue       " + (", ".join(f"{r['status']}={r['n']}" for r in rows) or "empty")
          + "   (jobs wait for the service)")


# ---------------------------------------------------------------------- clock
def cmd_clock(a) -> int:
    from . import clock as CK
    ws = _ws(a)
    try:
        if a.action == "set":
            if not a.value:
                print("pa clock set TIME   e.g. 2026-11-28T23:59 or '2026-11-28 23:59'")
                return 2
            ck = CK.set_time(ws.root, CK.parse_time(a.value))
        elif a.action == "advance":
            if not a.value:
                print("pa clock advance DURATION   e.g. 30m, 6h, 1d, 1d12h")
                return 2
            ck = CK.advance(ws.root, CK.parse_duration(a.value))
        elif a.action == "live":
            ck = CK.go_live(ws.root)
        else:
            ck = CK.load(ws.root)
    except CK.ClockError as ex:
        print(ex)
        return 2
    print(f"clock: {ck.describe()}   ({CK.path(ws.root)})")
    if a.action != "show":
        print("the next detection pass judges schedules (missing, late, silent sources) against it")
    return 0


# ------------------------------------------------------------------ pipelines
def _pipeline_ids(ws) -> list:
    return sorted(p.name[:-len("_dag.py")] for p in ws.pipelines.glob("*_dag.py"))


def _destination(ws, pid: str) -> str | None:
    from .dashboard.data import read_manifest
    m = read_manifest(ws.contracts / f"{pid}.yaml")
    d = (m or {}).get("destination")
    return str(d.get("table")) if isinstance(d, dict) and d.get("table") else None


def _rows(ws, table: str | None):
    if not table:
        return None
    try:
        info = ws.storage.info(table)
    except Exception:                                                 # noqa: BLE001  (the storage did not answer)
        return None
    return int(info["rows"]) if info else None


def _pipeline_job(ws, a) -> int:
    """generate / replace / remove through the same job as the dashboard, its log on stdout. With
    the service running the job goes onto its queue (one worker, one queue); with the service down
    the job runs in this process."""
    from .dashboard import airflow as afl
    from .dashboard.jobs import TERMINAL, GenConfig, JobManager, Refused
    from .internal_api import ApiError, Client
    from .service import service_state
    pid = a.id or (a.ids[0] if a.ids else "")
    if not a.id and len(a.ids or []) > 1:
        print(f"one pipeline at a time: `pa pipelines {a.action} {pid}` (also named: {', '.join(a.ids[1:])}). Nothing was done.")
        return 2
    if a.action == "remove" and not a.yes:
        print(f"`pa pipelines remove {pid}` pauses and deletes its DAG in Airflow, moves "
              f"pipelines/{pid}/, pipelines/{pid}_dag.py and contracts/{pid}.yaml out of the workspace "
              "and drops its table. Run it again with --yes to do it.")
        return 2
    m = JobManager(GenConfig.from_workspace(ws, channel="cli"), afl.AirflowCLI.for_workspace(ws))
    via_service = bool(service_state(ws))
    try:
        if via_service:
            res = Client.for_workspace(ws).post("/internal/pipelines/submit", {
                "action": a.action, "pipeline_id": pid, "sources": list(a.sources or []),
                "prompt": a.prompt or "", "channel": "cli", "pipeline_kind": a.kind or "",
                "approve": a.approve or "", "reuse": a.reuse or "", "back": "1" if a.back else ""})
            if res.get("refused"):
                raise Refused(res["refused"])
            jid = res["job_id"]
        elif a.action == "remove":
            jid = m.submit_remove(pid)
        elif a.action == "convert" and a.approve:
            jid = m.submit_switch(a.approve)
        else:
            form = {"pipeline_id": [pid], "source": list(a.sources or []), "prompt": [a.prompt or ""],
                    "pipeline_kind": [a.kind or ""], "convert": ["1" if a.action == "convert" else ""],
                    "reuse": [a.reuse or ""], "back": ["1" if a.back else ""]}
            jid = m.submit(form, kind="replace" if a.action == "convert" else a.action)
    except Refused as ex:
        print("refused:\n  " + "\n  ".join(ex.args[0]))
        return 2
    except ApiError as ex:
        print(ex)
        return 1
    print(f"job {jid} ({a.action} {pid}); folder {m.job_dir(jid)}"
          + ("; queued in the service" if via_service else ""), flush=True)
    off = 0
    while True:
        job = m.get(jid)
        text, off = m.read_log(jid, off, whole_lines=job["status"] not in TERMINAL)
        if text:
            sys.stdout.write(text)
            sys.stdout.flush()
        if job["status"] in TERMINAL:
            if not via_service:
                m.wait(jid, 30)
            text, off = m.read_log(jid, off, whole_lines=False)
            sys.stdout.write(text)
            break
        time.sleep(1)
    job = m.get(jid)
    print(f"\n{a.action} {pid}: {job['status']}" + (f": {job['error']}" if job.get("error") else "")
          + (f"; {job['rows_loaded']} rows in {job['destination_table']}" if job.get("rows_loaded") is not None else ""))
    if job.get("awaiting_approval") and job.get("difference"):
        print(f"Nothing has changed yet: the new version waits for your yes or no, because {job['difference']['text']} "
              f"Decide on Home, or at http://localhost:{ws.dashboard_port}/jobs/{jid}")
    elif job["status"] == "succeeded" and a.action in ("generate", "replace"):
        if via_service:
            print("re-learning its sources is queued in the service")
        else:
            _relearn(ws, pid)
    return 0 if job["status"] == "succeeded" else 1


def _relearn(ws, pid: str) -> None:
    """After generate / replace with the service down: learn the pipeline's sources here."""
    from .detection import __main__ as det
    from .lifecycle import source_pipelines
    sources = sorted(s for s, pids in source_pipelines(ws.contracts).items() if pid in pids)
    if sources:
        print(f"\nre-learning {len(sources)} source(s) of {pid}:")
        argv = ["learn", "--workspace", str(ws.root)]
        for sid in sources:
            argv += ["--source", sid]
        det.main(argv)


def _load_mode(ws, a, ids) -> int:
    from . import loadmode as LM
    quiet = lambda t: None                                   # noqa: E731
    if a.all or not a.ids:
        print(f"{'pipeline':<28} {'mode now':<13} independence test")
        for pid in ids:
            now = _contract_mode(ws, pid)
            try:
                res = LM.prove(ws, pid, quiet)
                verdict = ("passes: " if res["ok"] else "fails: ") + res["message"]
            except Exception as ex:                          # noqa: BLE001
                verdict = f"could not be run: {type(ex).__name__}: {ex}"
            print(f"{pid:<28} {now:<13} {verdict[:400]}")
        return 0
    if len(a.ids) != 2 or a.ids[0] not in ids or a.ids[1] not in LM.MODES:
        print("usage: pa pipelines load-mode ID incremental|full   (or --all to test every pipeline)")
        return 2
    pid, mode = a.ids
    try:
        res = LM.switch(ws, pid, mode, print)
    except Exception as ex:                                  # noqa: BLE001
        print(f"{pid}: {type(ex).__name__}: {ex}")
        return 1
    if not res["ok"]:
        print(f"{pid}: REFUSED, stays on full rebuild. {res['message']}")
        if res["periods"]:
            print(f"  periods that differ: {', '.join(res['periods'])}")
        return 1
    print(f"{pid}: load mode {res['mode']}" + ("" if res["changed"] else " (unchanged)") + f". {res['message']}")
    if res["changed"]:
        print("  the next run rebuilds the table in full" + (
            ", period by period, and proves independence again on the data it reads" if res["mode"] == "incremental" else ""))
    return 0


def _contract_mode(ws, pid) -> str:
    import yaml

    from .contracts import shared as SH
    try:
        raw = SH.load(ws.contracts / f"{pid}.yaml") or {}
    except (OSError, yaml.YAMLError):
        return "?"
    return (raw.get("destination") or {}).get("mode", "full_refresh")


def _backfill(ws, a, ids) -> int:
    from .dashboard import airflow as afl
    from .runtime import incremental as INC
    if len(a.ids) != 1 or a.ids[0] not in ids:
        print("usage: pa pipelines backfill ID [--periods P ...]")
        return 2
    pid = a.ids[0]
    doc = INC.write_request(ws.state / "internal" / "backfill", pid, a.periods or None, by="pa pipelines backfill")
    what = f"period(s) {', '.join(a.periods)}" if a.periods else "every period (a full rebuild)"
    print(f"{pid}: backfill of {what} requested ({doc['id']}); the pipeline's next run does it")
    af = afl.AirflowCLI.for_workspace(ws)
    ok, msg = af.is_available()
    if not ok:
        print(f"  Airflow is not running, so no run was started now. {msg}")
        return 0
    try:
        # (not "backfill__...": Airflow reads a run id's prefix as its type, and its scheduler
        # never starts a run of type backfill)
        af.trigger(pid, f"reprocess__{doc['id']}")
        INC.mark_started(ws.state / "internal" / "backfill", pid, doc["id"], f"reprocess__{doc['id']}")
        print(f"  run reprocess__{doc['id']} started in Airflow")
    except afl.AirflowError as ex:
        print(f"  no run could be started now: {ex}")
        return 1
    return 0


def _compare(ws, a, ids) -> int:
    """The full comparison: each table against a full rebuild made in the test area. 0: every one is equal."""
    from .dbt import compare as CP
    targets = ids if a.all else a.ids
    if not targets or any(p not in ids for p in targets):
        print("usage: pa pipelines compare ID ...   (or --all)")
        return 2
    worst = 0
    for pid in targets:
        try:
            got = CP.full(ws, pid, log=lambda _line: None)
        except Exception as ex:                                  # noqa: BLE001
            got = {"ok": False, "same": None, "text": f"{type(ex).__name__}: {ex}"}
        print(f"{pid}: " + ("EQUAL. " if got["same"] else "DIFFERENT. " if got["ok"] else "NOT COMPARED. ") + got["text"])
        worst = max(worst, 0 if got["same"] else 1)
    return worst


def held_run(warehouse, pid: str, run_id: str) -> str | None:
    """Why the pipeline's run `run_id` was held (the circuit breaker: nothing was loaded), or None
    when it was not. Airflow reports such a run as a success: its task did what it should."""
    from .runtime import metadata as M
    run = M.latest_run(warehouse, pid)
    if run is None or run.get("run_id") != run_id or run.get("status") != "held":
        return None
    return " ".join(str(run.get("error") or "the load is held").split())


def _messy(ws, pids: list, local: bool) -> int:
    """`pa pipelines messy [ID ...]`: every converted pipeline against the Python pipeline it
    replaced, on messy variants of the real deliveries (pipeline_agent/dbt/messy.py)."""
    import tempfile

    from .dbt import messy as MS
    worst, table = 0, []
    with tempfile.TemporaryDirectory(prefix="pa-messy-") as tmp:
        for pid in pids:
            print(f"{pid}:", flush=True)
            got = MS.check_pipeline(ws, pid, Path(tmp) / pid, warehouse=not local,
                                    log=lambda line: print("  " + line, flush=True))
            if isinstance(got, str):
                print(f"  not compared: {got}")
                table.append((pid, "not compared", got))
                continue
            for e in got.errors():
                print("  " + e)
            bad = [r["kind"] for r in got.rows if not r["agree"] and r.get("compared", True)]
            unknown = [r["kind"] for r in got.rows if not r.get("compared", True)]
            refused = [r["kind"] for r in got.rows if r["agree"] and not r["python"].loaded]
            verdict = ("DIFFER: " + ", ".join(bad)) if bad else "agree"
            if unknown:
                verdict += ("; " if bad else " where compared; ") + "NOT COMPARED: " + ", ".join(unknown)
            table.append((pid, verdict,
                          f"{len(got.rows) - len(bad) - len(unknown) - len(refused)} same table, {len(refused)} both refuse"
                          + (f" ({', '.join(refused)})" if refused else "")))
            worst = max(worst, 0 if got.ok else 1)
    print()
    for pid, verdict, detail in table:
        print(f"{pid:<24} {verdict:<40} {detail}")
    return worst


def cmd_pipelines(a) -> int:
    from .dashboard import airflow as afl
    ws = _ws(a)
    if a.action in ("generate", "replace", "remove", "convert"):
        return _pipeline_job(ws, a)
    ids = _pipeline_ids(ws)
    if a.action == "messy":
        return _messy(ws, [p for p in (a.ids or ids)], a.local)
    if a.action == "list":
        for pid in ids:
            print(f"{pid:<28} -> {_destination(ws, pid) or '?':<26} rows={_rows(ws, _destination(ws, pid))}")
        print(f"{len(ids)} pipeline(s) in {ws.pipelines}")
        return 0
    if a.action == "load-mode":
        return _load_mode(ws, a, ids)
    if a.action == "backfill":
        return _backfill(ws, a, ids)
    if a.action == "compare":
        return _compare(ws, a, ids)
    targets = ids if a.all else a.ids
    unknown = [p for p in targets if p not in ids]
    if unknown or not targets:
        print(f"unknown pipeline(s): {', '.join(unknown)}" if unknown else "name pipelines or pass --all")
        return 2
    af = afl.AirflowCLI.for_workspace(ws)
    ok, msg = af.is_available()
    if not ok:
        print(msg)
        return 1
    stamp = dt.datetime.now().strftime("%Y%m%dT%H%M%S")
    deadline = time.monotonic() + a.timeout

    results = afl.enable_all(af, targets, stamp, deadline, a.parallel,
                             log=lambda p, t: print(f"  [{p}] {t}", flush=True), say=lambda t: print(t, flush=True))
    print("\npipeline                     first run   rows      table")
    bad, notes = 0, []
    for pid in targets:
        res = results[pid]
        table = _destination(ws, pid)
        state = res.get("state") or res.get("outcome")
        why = held_run(ws.warehouse, pid, res.get("run_id") or f"pa_enable__{stamp}") if res.get("ok") else None
        if why:                                   # the run ended, but it loaded nothing
            res = {**res, "ok": False, "error": f"nothing was loaded: {why}"}
            state = "held"
        bad += not res.get("ok")
        print(f"{pid:<28} {state:<11} {str(_rows(ws, table)):<9} {table}"
              + ("" if res.get("ok") else f"   ({res.get('error', '')[:200]})"))
        if not res.get("ok"):
            notes.append(f"  {pid}: {afl.not_enabled_words(res)}")
    on = len(targets) - bad
    print(f"\n{on} of {len(targets)} pipeline(s) enabled" + ("." if not bad else "; not enabled:"))
    for n in notes:
        print(n)
    return 1 if bad else 0


# ---------------------------------------------------------------------- check
def cmd_check(a) -> int:
    from .detection import __main__ as det
    ws = _ws(a)
    argv = ["calibrate", "--workspace", str(ws.root)]
    if a.from_:
        argv += ["--from", a.from_]
    if a.to:
        argv += ["--to", a.to]
    print(f"calibration: workspace {ws.name}, data root {ws.data_root}, "
          f"{len(list(ws.contracts.glob('*.yaml')))} contracts\n")
    return det.main(argv)


# ------------------------------------------------------------------ contracts
def _shared_sources(ws) -> int:
    """Report only: the shared sources and who reads them; and sources still declared more than once."""
    import yaml
    from .contracts import shared as SH
    try:
        decls = SH.declarations(ws.contracts)
    except SH.SharedError as e:
        print("\n".join(e.errors))
        return 1
    readers: dict = {sid: [] for sid in decls}
    for p in sorted(ws.contracts.glob("*.yaml")):
        try:
            for sid in SH.references(yaml.safe_load(p.read_text())):
                readers.setdefault(sid, []).append(p.stem)
        except yaml.YAMLError:
            print(f"{p.name}: not valid YAML; skipped")
    print(f"{len(decls)} shared source(s) in {SH.path(ws.contracts)}:")
    for sid in sorted(readers):
        print(f"  {sid:<32} read by {', '.join(readers[sid]) or 'no pipeline'}"
              + ("" if sid in decls else "   NOT DECLARED"))
    from .contracts.schema import shared_sources
    raws = {}
    for p in sorted(ws.contracts.glob("*.yaml")):
        try:
            raws[p.name] = yaml.safe_load(p.read_text())
        except yaml.YAMLError:
            pass
    own = {n: {**r, "sources": [s for s in r.get("sources") or [] if not SH.is_ref(s)]}
           for n, r in raws.items() if isinstance(r, dict)}
    rows = shared_sources(own)
    total = len({s.get("id") for r in own.values() for s in r["sources"] if isinstance(s, dict)} | set(decls))
    print(f"{len(rows)} of {total} source(s) are declared by more than one contract ({ws.contracts})"
          + (": each must be declared once (`pa contracts share` moves the identical ones)" if rows else ""))
    for r in rows:
        print(f"  {r['source']:<32} {', '.join(n[:-5] for n in r['contracts'])}: "
              + ("identical" if r["identical"] else "DISAGREE on " + ", ".join(r["differing_fields"])))
    return 0


def _share(ws, dry_run: bool) -> int:
    """The deterministic converter: a source declared more than once is declared once (contracts/shared.py)."""
    from .contracts import shared as SH
    from .contracts.datacheck import validate_workspace
    out = SH.convert(ws.contracts, dry_run=dry_run)
    for e in out["errors"]:
        print(e)
    if out["errors"]:
        return 1
    if not out["moved"]:
        print("nothing to convert: no source is declared more than once")
        return 0
    for sid, files in out["moved"].items():
        print(f"{sid}: declared once in {SH.DIR}/{SH.FILE}; referenced from {', '.join(f[:-5] for f in files)}")
    if dry_run:
        print("dry run: nothing written")
        return 0
    errors, _, _ = validate_workspace(ws.contracts, None)
    print(f"{len(out['files'])} file(s) written; the contracts " + ("validate" if not errors else "DO NOT validate:"))
    for e in errors:
        print(f"  {e}")
    return 1 if errors else 0


def cmd_contracts(a) -> int:
    from .contracts.datacheck import validate_workspace
    ws = _ws(a)
    if a.action == "shared":
        return _shared_sources(ws)
    if a.action == "share":
        return _share(ws, a.dry_run)
    if a.action == "migrate":
        from .contracts import migrate as MG
        recs = MG.migrate(ws.contracts, ws.root / "history" / "contract_migrations.jsonl", actor=ws.user,
                          check=a.dry_run)
        for r in recs:
            print(f"  {r['file']:<34} " + ("would be rewritten" if a.dry_run and not r["why_not"] else
                                             "rewritten" if r["done"] else f"NOT rewritten: {r['why_not']}"))
        bad = [r for r in recs if r["why_not"]]
        if not recs:
            print("every contract's destination is storage-neutral already: nothing to do")
        else:
            n = sum(1 for r in recs if (r["after"] if a.dry_run else r["done"]))
            print(f"{n} contract(s) {'would be ' if a.dry_run else ''}rewritten: destination.type and destination.path "
                  "removed (the workspace's storage setting decides where a table is kept); nothing else changed."
                  + ("" if a.dry_run else " Recorded in history/contract_migrations.jsonl."))
        return 1 if bad else 0
    if not a.all and not a.id:
        print("name a contract or source id, or pass --all")
        return 2
    errors, warnings, lines = validate_workspace(ws.contracts, ws.data_root, None if a.all else a.id,
                                                 ws.restricted_files)
    print(f"contracts: {ws.contracts}\ndata root: {ws.data_root}\n")
    for ln in lines:
        print(ln)
    for w in warnings:
        print(f"WARNING {w}")
    if a.all:
        from . import names as N
        try:
            import yaml as _yaml
            doc = _yaml.safe_load(N.path(ws.contracts).read_text()) if N.path(ws.contracts).is_file() else None
            bad = N.validate(doc, ws.contracts)
        except Exception as ex:                                # noqa: BLE001
            bad = [f"the file cannot be read ({type(ex).__name__}: {ex})"]
        errors = list(errors) + [f"names: {m}" for m in bad]
        n = N.counts(doc or {})
        print(f"names: {n['sources']} source(s), {n['tables']} table(s), {n['columns']} column(s) have friendly names"
              + ("" if not bad else f"; {len(bad)} problem(s)"))
    for e in errors:
        print(f"ERROR   {e}")
    print(f"\n{'INVALID' if errors else 'VALID'}: {len(errors)} error(s), {len(warnings)} warning(s)")
    return 1 if errors else 0


def cmd_names(a) -> int:
    """Friendly names and meanings (names.py): show them, check them, or apply a file of them."""
    import yaml as _yaml
    from . import names as N
    from .healing.proposals import decision_record
    ws = _ws(a)
    if a.action == "propose":                      # the setup agent proposes; a person reads the file and applies it
        from .setup import words as SW
        if not a.out:
            print("give where to write the proposal: pa names propose --out <names.yaml>")
            return 2
        if a.missing and not SW.unnamed(ws):
            print("every source and table has a name already; nothing to propose, and no session was started")
            return 0
        print("the setup agent is reading the contracts and the sources (one session, a few minutes) ...", flush=True)
        res = SW.propose(ws)
        print(f"session: {res['dir']}  ({res['seconds']:.0f} s)")
        if res["dropped"]:
            print("dropped by the rules:\n  " + "\n  ".join(res["dropped"]))
        if not res["doc"]:
            print(f"no proposal: {res['error']}")
            return 1
        if a.missing:
            res["doc"] = N.only_missing(res["doc"], N.load(ws.contracts).doc())
        Path(a.out).expanduser().write_text(_yaml.safe_dump(res["doc"], sort_keys=False, allow_unicode=True, width=200))
        n = N.counts(res["doc"])
        print(f"proposed: names for {n['sources']} source(s), {n['tables']} table(s), {n['columns']} column(s) -> {a.out}")
        if res["missing"]:
            print(f"without a name yet ({len(res['missing'])}): " + "; ".join(res["missing"][:12])
                  + (" ..." if len(res["missing"]) > 12 else ""))
        if res["error"]:
            print(f"NOT VALID as it is: {res['error']}")
            return 1
        print(f"read it, correct it, then: pa names apply --file {a.out}")
        return 0
    if a.action == "apply":
        if not a.file:
            print("give the file: pa names apply --file <names.yaml>")
            return 2
        try:
            new = _yaml.safe_load(Path(a.file).expanduser().read_text()) or {}
        except (OSError, _yaml.YAMLError) as ex:
            print(f"the file could not be read: {ex}")
            return 1
        doc = new if a.replace else N.merged(N.load(ws.contracts).doc(), new)
        try:
            N.save(ws.contracts, doc, decision_record("cli", ws.user))
        except N.NamesError as ex:
            print("not saved:\n  " + "\n  ".join(ex.errors))
            return 1
        n = N.counts(N.load(ws.contracts).doc())
        print(f"saved: {n['sources']} source(s), {n['tables']} table(s), {n['columns']} column(s) have friendly names "
              f"({N.path(ws.contracts)}). Words only: no table, check or detection result depends on them.")
        from .dbt import workspace as DW
        if DW.pipelines(ws) or DW.folder(ws).exists():
            DW.sync(ws)
        return 0
    try:
        doc = _yaml.safe_load(N.path(ws.contracts).read_text()) if N.path(ws.contracts).is_file() else None
    except _yaml.YAMLError as ex:
        print(f"{N.path(ws.contracts)} cannot be read: {ex}")
        return 1
    if a.action == "validate":
        bad = N.validate(doc, ws.contracts)
        for m in bad:
            print(f"ERROR   {m}")
        print(f"{'INVALID' if bad else 'VALID'}: {len(bad)} problem(s)")
        return 1 if bad else 0
    words, known = N.Names(doc), N.declared(ws.contracts)
    for section, kind in (("sources", "source"), ("tables", "table")):
        print(f"{section}:")
        for ident, cols in sorted(known[section].items()):
            named = sum(1 for c in (cols or ()) if words.column(kind, ident, c))
            print(f"  {ident:<34} {words.name(kind, ident) or '(no name)':<34} "
                  + (f"{named} of {len(cols)} columns named" if cols is not None else "columns not listed by its contract"))
            if a.verbose and words.meaning(kind, ident):
                print(f"      {words.meaning(kind, ident)} {words.row(kind, ident)}")
    return 0


def cmd_learn(a) -> int:
    from .detection import __main__ as det
    ws = _ws(a)
    argv = ["learn", "--workspace", str(ws.root)]
    for sid in a.source or []:
        argv += ["--source", sid]
    if a.dry_run:
        argv.append("--dry-run")
    return det.main(argv)


# -------------------------------------------------------------------- profile
def cmd_profile(a) -> int:
    from .profiling.catalog import build_catalog
    from .profiling.profile import profile_sources, render_markdown
    import json as _json
    ws = _ws(a)
    if a.list:
        for s in build_catalog(ws.data_root, ws.contracts, ws.restricted_files):
            n = f"{s['count']} files" if s["kind"] == "files" else f"table, {s['columns']} columns"
            print(f"{s['key']:<48} {n:<18} {', '.join(s['covered_by']) or '-'}")
        return 0
    if not a.sources:
        print("name sources (catalog keys from `pa profile --list`, or contract source ids)")
        return 2
    try:
        doc = profile_sources(a.sources, ws.data_root, ws.contracts, ws.restricted_files,
                              max_files=a.max_files)
    except ValueError as e:
        print(e)
        return 2
    text = _json.dumps(doc, indent=1, default=str) if a.json else render_markdown(doc)
    if a.out:
        Path(a.out).write_text(text)
        print(f"profile of {len(doc['sources'])} source(s) written to {a.out}")
    else:
        print(text)
    return 0


# -------------------------------------------------------------------- secrets
def _store_bigquery_key(a) -> int:
    """Read a service-account key file and put it in the Keychain. Nothing of it is printed."""
    from .runtime.storage import StorageUnavailable
    from .runtime.storage import credentials as CR
    if not a.from_file:
        print("give the key file: pa secrets set bigquery-key --from-file <path to the key file>")
        return 2
    path = Path(a.from_file).expanduser()
    try:
        text = path.read_text()
    except OSError as ex:
        print(f"the file could not be read: {path} ({type(ex).__name__})")
        return 1
    try:
        doc = CR.check_key_text(text)
        CR.keychain_set(doc["project_id"], text)
    except (ValueError, StorageUnavailable) as ex:
        print(f"nothing stored: {ex}")
        return 1
    print(f"stored in the macOS Keychain (service {CR.SERVICE}, account {doc['project_id']}): "
          f"the key of {doc['client_email']}")
    print(f"The system reads it from the Keychain only. You may now delete the file {path}.")
    ws = W.resolve_or_none(getattr(a, "workspace", None))
    if ws is not None:
        from .runtime.storage import workspace as SW
        have = SW.config(ws)["bigquery"].get("project")
        if have and have != doc["project_id"]:
            print(f"Note: this workspace is connected to project {have}; the key is for {doc['project_id']}.")
        elif not have:
            print(f"Next: pa storage connect bigquery --project {doc['project_id']} --location <location>")
        else:
            print("Next: pa storage test")
    return 0


def cmd_storage(a) -> int:
    from .runtime.storage import connect as CN
    return CN.command(_ws(a), a.action, a.backend, a.project, a.location)


def cmd_dbt(a) -> int:
    from .dbt import workspace as DW
    return DW.command(_ws(a), a.action)


def cmd_secrets(a) -> int:
    from .alerts import secrets as S
    if a.name == "bigquery-key":
        return _store_bigquery_key(a)
    ws = _ws(a)
    if a.name != "smtp-password":
        print("only smtp-password and bigquery-key are supported")
        return 2
    pw = getpass.getpass(f"SMTP password for {ws.name} (input hidden): ")
    if not pw:
        print("empty; nothing stored")
        return 1
    if getpass.getpass("again: ") != pw:
        print("the two entries differ; nothing stored")
        return 1
    S.keychain_set(ws, pw)
    print(f"stored in the macOS Keychain (service {S.SERVICE}, account {S.account(ws)})")
    return 0


def _business_rule(a) -> dict:
    from . import business as B
    rule = {"id": a.id, "name": a.name, "kind": a.kind, "table": a.table, "message": a.message, "treatment": a.treatment}
    if a.per:
        rule["per"] = [x.strip() for x in a.per.split(",") if x.strip()]
    if a.date:
        rule["date"] = a.date
    if a.when:
        rule["when"] = [B.parse_condition(c) for c in a.when]
    other = None
    if a.other_column:
        other = {"column": a.other_column}
        if a.other_table:
            other.update(table=a.other_table,
                         match=dict(tuple(x.strip() for x in pair.split("=", 1)) for pair in (a.match or "").split(",")
                                    if "=" in pair))
    if a.kind == "limit":
        rule.update(column=a.column, direction="below" if a.below else "above",
                    limit={"value": a.value} if a.value is not None else other)
    elif a.kind == "later_than":
        rule.update(time=a.column, reference=other, allowance=a.allowance)
    elif a.kind == "past_date":
        rule.update(column=a.column, relative_to=a.relative_to)
    return rule


def cmd_business(a) -> int:
    """Business rules and alerts (pipeline_agent/business.py)."""
    from . import business as B
    from . import clock as CK
    from .healing.proposals import decision_record
    from .internal_api import ApiError, Client
    ws = _ws(a)
    decided = decision_record("cli", ws.user)
    now = CK.load(ws.root).now()

    def service():
        try:
            c = Client.for_workspace(ws, timeout=120)
            c.get("/internal/status")
            return c
        except (ApiError, OSError):
            return None
    try:
        if a.action == "rules":
            doc = B.load(ws.root)
            print(f"business rules of {ws.name}: version {doc['version']}, {len(doc['rules'])} rule(s)")
            for r in doc["rules"]:
                print(f"\n{r['id']}: {r['name']}\n  alert when {B.describe(r)}\n  then: {B.TREATMENT_LABEL[r['treatment']]}")
        elif a.action == "history":
            for h in B.history(ws.root):
                print(f"v{h.get('version')}  {h.get('at')}  {h.get('by')} via {h.get('via')}: {h.get('change')}")
        elif a.action in ("add", "change", "check"):
            rule = _business_rule(a)
            if a.action == "check":
                out = B.validate(rule, ws.warehouse, now)
            else:
                out = B.add_rule(ws.root, rule, ws.warehouse, now, decided, replace=a.action == "change")
            r = out["rule"]
            print(("checked, not saved" if a.action == "check" else f"rules version {out['version']}: saved")
                  + f" {r['id']}: alert when {B.describe(r)}")
            print(f"in the data loaded now it matches {out['rows']:,} row(s) in {out['groups']:,} alert(s)"
                  + ("" if a.action == "check" else " (listed as already in the data; no email for those)"))
            for m in out["examples"][:3]:
                print("  e.g. " + B.text_for(r, m))
            if a.action != "check" and service() is not None:
                try:
                    service().post("/internal/business/evaluate", {})
                except ApiError:                          # a service that cannot yet: it evaluates on its next tick
                    pass
        elif a.action == "remove":
            for rid in a.ids or ([a.id] if a.id else []):
                out = B.remove_rule(ws.root, rid, decided)
                print(f"rules version {out['version']}: removed {rid}; its alerts stay on record")
        elif a.action == "evaluate":
            c = service()
            if c is None:
                from .state import Store
                out = B.run(Store(ws.incidents_db), ws.root, ws.warehouse, now)
                out = {"raised": len(out["raised"]), "existing": out["existing"], "errors": out["errors"]}
            else:
                out = c.post("/internal/business/evaluate", {})
            print(f"{out['raised']} new alert(s), {out['existing']} already in the data when their rule was added")
            for k, v in (out.get("errors") or {}).items():
                print(f"  {k}: {v}")
        elif a.action == "close":
            c = service()
            if not a.ids and not (a.all and a.rule):
                print("pa business close ALERT_ID...   or   pa business close --rule RULE --all   [--note ...]")
                return 2
            if c is None:
                from .state import Store
                store = Store(ws.incidents_db)
                n = B.close(store, a.ids or B.open_ids(store, a.rule), a.note, decided, "" if a.ids else a.rule)
            else:
                n = c.post("/internal/business/close", {"alert_ids": a.ids, "rule_id": a.rule or "", "note": a.note})["closed"]
            print(f"{n} business alert(s) closed by you")
        else:
            items = B.alerts(ws.incidents_db, status="" if a.all else "open", rule_id=a.rule or "")
            c = B.counts(ws.incidents_db)
            print(f"business alerts of {ws.name}: {c.get('open', 0):,} open, {c.get('closed', 0):,} closed")
            for rid, n in B.beyond(ws.incidents_db).items():
                if not a.rule or a.rule == rid:
                    print(f"{rid}: showing {B.of_all(sum(1 for x in items if x['rule_id'] == rid), n)}")
            for x in items[:200]:
                print(f"{x['alert_id']}  {x['status']:6} {x['day'] or '-':10}  {x['rule_id']}: {x['message']}")
            if len(items) > 200:
                print(f"... {len(items) - 200:,} more (narrow with --rule)")
    except (B.RuleError, ValueError, ApiError) as ex:
        print(f"not done: {ex}")
        return 1
    return 0


def cmd_policy(a) -> int:
    """The treatment policy (pipeline_agent/treatment.py): show it, or change it (validated, logged)."""
    from . import treatment as T
    from .healing.proposals import decision_record
    ws = _ws(a)
    decided = decision_record("cli", ws.user)
    try:
        if a.action == "show":
            pol = T.load(ws.root)
            print(f"treatment policy of {ws.name}: version {pol.version}"
                  + (f", last changed by {pol.changed_by} at {pol.changed_at}" if pol.changed_by else " (defaults)"))
            print(f"\n{'kind':34} {'what is found':36} treatment")
            for r in pol.table():
                print(f"{r['kind']:34} {r['name'][:35]:36} {r['treatment']}{'' if r['set'] else '  (default)'}")
                for o in r["overrides"]:
                    scope = ", ".join(x for x in (o.get("source", ""), o.get("column", "")) if x)
                    print(f"{'':34}   only {scope}: {o['treatment']}"
                          + (f" (at most {o['max_fraction']:.0%} of one file)" if o.get("max_fraction") else ""))
            print(f"\ntold when one load sets aside {pol.quarantine_notify_rows:,} rows or more by one rule; "
                  "an informational finding is recorded unless set otherwise")
            print("treatments: " + "; ".join(f"{t} = {T.LABEL[t]}" for t in T.TREATMENTS))
        elif a.action == "history":
            for h in T.history(ws.root):
                print(f"v{h.get('version')}  {h.get('at')}  {h.get('by')} via {h.get('via')}: {h.get('change')}")
        elif a.action == "notify-rows":
            pol = T.set_notify_rows(ws.root, int(a.kind or 0), decided)
            print(f"policy version {pol.version}: told when one load sets aside {pol.quarantine_notify_rows:,} rows or more")
        elif a.action == "unset":
            pol = T.unset(ws.root, a.kind or "", decided, a.source, a.column, contracts_dir=ws.contracts)
            print(f"policy version {pol.version}: removed")
        else:
            if not a.kind or not a.treatment:
                print("pa policy set KIND TREATMENT [--source S] [--column C] [--max-fraction F]")
                return 2
            pol = T.set_treatment(ws.root, a.kind, a.treatment, decided, a.source, a.column, a.max_fraction,
                                  contracts_dir=ws.contracts)
            print(f"policy version {pol.version}: " + T.describe(a.kind, a.treatment, a.source, a.column, a.max_fraction))
    except (T.PolicyError, ValueError) as ex:
        print(f"not saved: {ex}")
        return 1
    return 0


# ----------------------------------------------------------------------- main
def build_parser() -> argparse.ArgumentParser:
    ap = argparse.ArgumentParser(prog="pa", description="datAutonomic: data pipelines that check and heal themselves. (The command is pa.)")
    ap.add_argument("--workspace", type=Path, help="workspace folder (default: $PA_WORKSPACE, else the "
                                                    "nearest workspace.yaml above the current directory)")
    sub = ap.add_subparsers(dest="cmd", required=True)
    p = sub.add_parser("init", help="create a workspace")
    p.add_argument("path", type=Path)
    p.add_argument("--data-root", type=Path,
                   help="the folder the data lies in (leave out to say it in the setup conversation)")
    p.add_argument("--name")
    p.add_argument("--timezone", help="IANA zone of the data's file times (default: this machine's)")
    p.add_argument("--user", help="actor name for decisions (default: the OS user)")
    p.add_argument("--restricted", action="append", metavar="GLOB",
                   help="file-name pattern no component may read (repeatable), e.g. 'answer_key.*'")
    p.set_defaults(fn=cmd_init)
    p = sub.add_parser("up", help="bring every part to working order: start what is not running, repair "
                                     "what is down (foreground; --detach for the background)")
    p.add_argument("--port", type=int)
    p.add_argument("--detach", "-d", action="store_true",
                   help="run the service in the background (pid file state/service.json, log logs/service.log)")
    p.add_argument("--restart", action="store_true",
                   help="when the service's process is alive but does not answer, stop it and start it again")
    p.add_argument("--service-only", action="store_true", help=argparse.SUPPRESS)
    p.set_defaults(fn=cmd_up)
    sub.add_parser("down", help="stop the service and Airflow").set_defaults(fn=cmd_down)
    p = sub.add_parser("workspaces", help="the workspaces on this computer: list / add / remove (the workspace menu)")
    p.add_argument("action", choices=["list", "add", "remove"], nargs="?", default="list")
    p.add_argument("path", nargs="?", help="add: the workspace folder; remove: its name (or folder)")
    p.add_argument("--delete-files", action="store_true",
                   help="remove: also delete the workspace folder and its data root")
    p.add_argument("--yes-even-supply-chain", action="store_true", help=argparse.SUPPRESS)
    p.set_defaults(fn=cmd_workspaces)
    sub.add_parser("status", help="each part, the job queue, the clock").set_defaults(fn=cmd_status)
    p = sub.add_parser("clock", help="the time schedule checks judge against (wall clock, or a replay time)")
    p.add_argument("action", choices=["show", "set", "advance", "live"], nargs="?", default="show")
    p.add_argument("value", nargs="?", help="set: a time (2026-11-28T23:59); advance: a duration (30m, 6h, 1d)")
    p.set_defaults(fn=cmd_clock)
    p = sub.add_parser("pipelines", help="list / enable / generate / replace / remove workspace pipelines")
    p.add_argument("action", choices=["list", "enable", "generate", "replace", "convert", "remove", "load-mode",
                                      "backfill", "compare", "messy"])
    p.add_argument("--local", action="store_true",
                   help="messy: compare on this machine only (no test load on the warehouse)")
    p.add_argument("--kind", choices=["python", "dbt"], help="generate: the kind of pipeline (default python)")
    p.add_argument("--approve", metavar="JOB", help="convert: approve the switch to the pipeline that conversion "
                                                    "JOB made and validated")
    p.add_argument("--back", action="store_true",
                   help="convert: the way back from dbt: the Python pipeline the switch to dbt replaced, from that "
                        "switch's backup; proven equal to live and approved with --approve, as any conversion")
    p.add_argument("--reuse", metavar="JOB_DIR", help="convert: take the files an earlier conversion's agent wrote "
                                                      "(its job folder), when it converted the same pipeline and "
                                                      "contract; judged, proven and approved as any conversion")
    p.add_argument("--periods", nargs="+", help="backfill: the periods to reprocess (as file names state them)")
    p.add_argument("ids", nargs="*")
    p.add_argument("--id", help="pipeline id (generate)")
    p.add_argument("--sources", nargs="+", help="catalog keys (see `pa profile --list`)")
    p.add_argument("--prompt", help="what the pipeline should produce (replace: default the recorded prompt)")
    p.add_argument("--yes", action="store_true", help="remove: really remove")
    p.add_argument("--all", action="store_true")
    p.add_argument("--parallel", type=int, default=4)
    p.add_argument("--timeout", type=float, default=1800, help="seconds for the whole enable run")
    p.set_defaults(fn=cmd_pipelines)
    p = sub.add_parser("contracts", help="validate contracts against the schema and the data")
    p.add_argument("action", choices=["validate", "shared", "share", "migrate"],
                   help="validate; shared: the shared sources and who reads them (report only); share: "
                        "move every source declared more than once into shared/sources.yaml (deterministic); "
                        "migrate: rewrite contracts of an older format (the destination becomes storage-neutral)")
    p.add_argument("--dry-run", action="store_true", help="share, migrate: show what would change, write nothing")
    p.add_argument("id", nargs="?", help="a pipeline (contract) id or a source id")
    p.add_argument("--all", action="store_true")
    p.set_defaults(fn=cmd_contracts)
    p = sub.add_parser("names", help="friendly names and meanings of sources, tables and columns (words only)")
    p.add_argument("action", choices=["show", "validate", "apply", "propose"], nargs="?", default="show")
    p.add_argument("--out", help="propose: where the setup agent's proposal is written (nothing is applied)")
    p.add_argument("--missing", action="store_true", help="propose: only for what has no name yet")
    p.add_argument("--file", help="apply: a names file (sources/tables: name, meaning, row, columns)")
    p.add_argument("--replace", action="store_true", help="apply: the file is the whole set (default: put over what is there)")
    p.add_argument("--verbose", action="store_true")
    p.set_defaults(fn=cmd_names)
    p = sub.add_parser("learn", help="learn every value detection needs from the workspace's data history")
    p.add_argument("--source", action="append", help="only this source id (repeatable)")
    p.add_argument("--dry-run", action="store_true")
    p.set_defaults(fn=cmd_learn)
    p = sub.add_parser("profile", help="a deterministic profile of selected sources (what generation reads)")
    p.add_argument("sources", nargs="*", help="catalog keys (see --list) or contract source ids")
    p.add_argument("--list", action="store_true", help="list the source catalog")
    p.add_argument("--json", action="store_true")
    p.add_argument("--out", type=Path)
    p.add_argument("--max-files", type=int, default=24, help="files parsed per source (all are listed)")
    p.set_defaults(fn=cmd_profile)
    p = sub.add_parser("check", help="checks against the workspace data")
    p.add_argument("what", choices=["calibration"])
    p.add_argument("--from", dest="from_")
    p.add_argument("--to")
    p.set_defaults(fn=cmd_check)
    p = sub.add_parser("policy", help="how each kind of finding is treated in this workspace (the business's choice)")
    p.add_argument("action", choices=["show", "set", "unset", "history", "notify-rows"], nargs="?", default="show")
    p.add_argument("kind", nargs="?", help="the kind of finding (see `pa policy show`); notify-rows: the number of rows")
    p.add_argument("treatment", nargs="?", help="record | notify | ask | propose | quarantine | block; for the "
                                                "warehouse checks: ask | rebuild")
    p.add_argument("--source", default="", help="only for this source (for the warehouse checks: this table)")
    p.add_argument("--column", default="", help="only for this column")
    p.add_argument("--max-fraction", type=float, help="quarantine: the largest share of one file's rows (0.05 = 5%%)")
    p.set_defaults(fn=cmd_policy)
    p = sub.add_parser("business", help="business rules and alerts: real-world events in correctly loaded data")
    p.add_argument("action", choices=["rules", "add", "change", "remove", "check", "alerts", "close", "evaluate", "history"],
                   nargs="?", default="alerts")
    p.add_argument("ids", nargs="*", help="remove: the rule id; close: alert ids")
    p.add_argument("--id", help="the rule's id (short, no spaces)")
    p.add_argument("--name", help="the rule's name, as a person will read it")
    p.add_argument("--kind", choices=["limit", "later_than", "past_date"])
    p.add_argument("--table", help="the loaded table the rule watches")
    p.add_argument("--column", help="limit: the value; later_than: the time; past_date: the date")
    p.add_argument("--above", action="store_true", help="limit: alert when the value is above the limit")
    p.add_argument("--below", action="store_true", help="limit: alert when the value is below the limit")
    p.add_argument("--value", type=float, help="limit: a fixed limit")
    p.add_argument("--other-column", help="limit: the limit; later_than: the time it is compared with")
    p.add_argument("--other-table", help="the table of --other-column, when it is not the rule's table")
    p.add_argument("--match", help="with --other-table: the columns that match, this=that[,this=that]")
    p.add_argument("--allowance", default="0", help="later_than: how much later is still fine (30m, 6h, 2d)")
    p.add_argument("--relative-to", default="clock", help="past_date: clock (the workspace clock) or a date column")
    p.add_argument("--when", action="append", default=[], metavar="COND",
                   help="only while this holds (repeatable): status=open, qty>0, type in a|b, note empty")
    p.add_argument("--per", help="one alert per these columns (comma separated) and day")
    p.add_argument("--date", help="the column that says which day it happened")
    p.add_argument("--message", help="what a person reads; {rows} {worst} {limit} {day} and the --per columns are filled in")
    p.add_argument("--treatment", choices=["record", "notify"], default="record")
    p.add_argument("--rule", help="alerts/close: only this rule")
    p.add_argument("--all", action="store_true", help="alerts: closed ones too; close: every open alert of --rule")
    p.add_argument("--note", default="", help="close: what was done about it")
    p.set_defaults(fn=cmd_business)
    p = sub.add_parser("secrets", help="store a secret in the macOS Keychain")
    p.add_argument("action", choices=["set"])
    p.add_argument("name", choices=["smtp-password", "bigquery-key"])
    p.add_argument("--from-file", help="bigquery-key: the service-account key file to read (it is not kept)")
    p.set_defaults(fn=cmd_secrets)
    p = sub.add_parser("dbt", help="the workspace's dbt project: show it, write it again from the contracts (sync), or turn dbt on (enable)")
    p.add_argument("action", choices=["show", "sync", "enable"], nargs="?", default="show")
    p.set_defaults(fn=cmd_dbt)
    p = sub.add_parser("storage", help="where the tables are kept: show, connect bigquery, test, use local|bigquery")
    p.add_argument("action", choices=["show", "connect", "test", "use"])
    p.add_argument("backend", nargs="?", choices=["local", "bigquery"])
    p.add_argument("--project", help="connect: the BigQuery project id")
    p.add_argument("--location", help="connect: the BigQuery location, for example EU or US")
    p.set_defaults(fn=cmd_storage)
    for name in DELEGATE:
        sub.add_parser(name, add_help=False, help=f"see `pa {name} --help`")
    return ap


def main(argv=None) -> int:
    argv = list(sys.argv[1:] if argv is None else argv)
    ap = build_parser()
    # Delegated components keep their own argument parsers: split at the component name.
    ws_args, rest = [], argv
    if rest[:1] == ["--workspace"] and len(rest) > 1:
        ws_args, rest = rest[:2], rest[2:]
    elif rest[:1] and rest[0].startswith("--workspace="):
        ws_args, rest = rest[:1], rest[1:]
    if rest and rest[0] in DELEGATE:
        if ws_args:
            os.environ[W.ENV_VAR] = str(Path(ws_args[-1].split("=", 1)[-1]).expanduser().resolve())
        ws = W.resolve_or_none()
        if ws is not None:
            os.environ[W.ENV_VAR] = str(ws.root)
            ws.apply_timezone()
        import importlib
        mod = importlib.import_module(DELEGATE[rest[0]])
        return int(mod.main(rest[1:]) or 0)
    a = ap.parse_args(argv)
    return int(a.fn(a) or 0)


if __name__ == "__main__":
    sys.exit(main())
