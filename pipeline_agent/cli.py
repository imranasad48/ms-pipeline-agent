"""`pa`: the one command for the whole system. Run `bin/pa` (no install needed) or `python -m pipeline_agent`.

    pa init PATH --data-root DIR [--name N] [--timezone TZ] [--user U] [--restricted GLOB ...]
    pa up [--port N]                 generate Airflow files, start Airflow, wait healthy, run the service
    pa down                          stop the service and Airflow (docker compose stop; nothing removed)
    pa status                        workspace, Airflow, service, alerts
    pa pipelines list
    pa pipelines enable --all | ID ...   unpause + trigger a first run (waits for each), report rows
    pa pipelines generate --id ID --sources KEY ... --prompt TEXT   generation job (staged, validated, installed, run)
    pa pipelines replace ID [--prompt TEXT] [--sources KEY ...]     the same; the old version serves until it passed
    pa pipelines remove ID --yes                                    DAG, files, table; recorded in the history
    pa contracts validate [--all | ID]       contracts against the schema and the data; exit 1 on errors
    pa learn [--source ID ...]               learn every value detection needs from the data history
    pa profile SOURCE ... [--json] | --list  a deterministic profile of sources (catalog keys or source ids)
    pa check calibration [--from D --to D]   detection over the data history; exit 1 on any incident
    pa secrets set smtp-password     hidden prompt -> macOS Keychain
    pa alerts test|list
    pa detect ...  pa heal ...  pa orchestrator watch ...  pa dashboard ...  pa evaluation ...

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
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from . import workspace as W

DELEGATE = {
    "detect": "pipeline_agent.detection.__main__",
    "heal": "pipeline_agent.healing.__main__",
    "orchestrator": "pipeline_agent.orchestrator.__main__",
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
    ws = W.init(a.path, a.data_root, name=a.name, timezone=a.timezone, user=a.user,
                restricted_files=a.restricted or [])
    print(f"workspace {ws.name} created at {ws.root}")
    print(f"  data_root  {ws.data_root}")
    print(f"  timezone   {ws.timezone}   restricted_files {list(ws.restricted_files) or 'none'}")
    print(f"next: cd {ws.root} && pa up")
    return 0


# -------------------------------------------------------------------- up/down
def cmd_up(a) -> int:
    from .airflow import compose
    from .service import run_service, service_state
    ws = _ws(a)
    print(f"workspace {ws.name}: {ws.root}")
    running = service_state(ws)
    if running:
        print(f"the service is already running (pid {running['pid']}, http://localhost:{running['port']})")
        return 1
    if not compose.up(ws):
        print("Airflow did not start; the service was not started.")
        return 1
    dags = _pipeline_ids(ws)
    print(f"pipelines: {len(dags)} in {ws.pipelines}  (enable with: pa pipelines enable --all)")
    return run_service(ws, a.port)


def cmd_down(a) -> int:
    from .airflow import compose
    from .service import service_state
    import signal
    ws = _ws(a)
    svc = service_state(ws)
    if svc:
        os.kill(int(svc["pid"]), signal.SIGINT)      # the service's own Ctrl+C path
        for _ in range(50):
            if not service_state(ws):
                break
            time.sleep(0.1)
        print(f"service: stopped (pid {svc['pid']})")
    else:
        print("service: not running")
    return 0 if compose.stop(ws) else 1


def cmd_status(a) -> int:
    from .airflow import compose
    from .alerts.secrets import password_source
    from .service import service_state
    ws = _ws(a)
    print(f"workspace   {ws.name}  {ws.root}")
    print(f"data_root   {ws.data_root}  ({'ok' if ws.data_root.is_dir() else 'MISSING'})")
    print(f"warehouse   {ws.warehouse}  ({'exists' if ws.warehouse.exists() else 'not created yet'})")
    print(f"timezone    {ws.timezone}   user {ws.user}")
    print(f"contracts   {len(list(ws.contracts.glob('*.yaml')))}   pipelines {len(_pipeline_ids(ws))}")
    ctr = compose.ps(ws)
    h = compose.health(ws)
    state = ("healthy" if compose.healthy(ws) else "unhealthy" if h else "down")
    print(f"airflow     {state}  http://localhost:{int(ws.airflow.get('webserver_port', 8080))}"
          + ("".join(f"\n              {c['service']:<20} {c['state']} {c['health']}" for c in ctr)))
    svc = service_state(ws)
    print(f"service     " + (f"running  pid {svc['pid']}  http://localhost:{svc['port']}  since {svc['started_at']}"
                             if svc else "not running  (start with: pa up)"))
    al = ws.alerts
    smtp = al.get("smtp") or {}
    backend = al.get("backend", "file")
    print(f"alerts      {'enabled' if al.get('enabled', True) else 'disabled'}  backend {backend}"
          + (f"  {smtp.get('host')}:{smtp.get('port')} -> {smtp.get('to')}  password: {password_source(ws)}"
             if backend == "smtp" else f"  outbox {ws.outbox}"))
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
    if not table or not ws.warehouse.exists():
        return None
    from . import sqlite_read
    try:
        return int(sqlite_read.read(ws.warehouse, lambda con: con.execute(
            f'SELECT COUNT(*) FROM "{table}"').fetchone()[0], timeout_s=10))
    except (sqlite3.Error, sqlite_read.WarehouseUnavailable):
        return None


def _pipeline_job(ws, a) -> int:
    """generate / replace / remove through the same job as the dashboard, its log on stdout."""
    from .dashboard import airflow as afl
    from .dashboard.jobs import TERMINAL, GenConfig, JobManager, Refused
    m = JobManager(GenConfig.from_workspace(ws, channel="cli"), afl.AirflowCLI.for_workspace(ws))
    pid = a.id or (a.ids[0] if a.ids else "")
    try:
        if a.action == "remove":
            if not a.yes:
                print(f"`pa pipelines remove {pid}` pauses and deletes its DAG in Airflow, moves "
                      f"pipelines/{pid}/, pipelines/{pid}_dag.py and contracts/{pid}.yaml out of the workspace "
                      "and drops its table. Run it again with --yes to do it.")
                return 2
            jid = m.submit_remove(pid)
        else:
            form = {"pipeline_id": [pid], "source": list(a.sources or []), "prompt": [a.prompt or ""]}
            jid = m.submit(form, kind=a.action)
    except Refused as ex:
        print("refused:\n  " + "\n  ".join(ex.args[0]))
        return 2
    print(f"job {jid} ({a.action} {pid}); folder {m.job_dir(jid)}", flush=True)
    off = 0
    while True:
        job = m.get(jid)
        text, off = m.read_log(jid, off, whole_lines=job["status"] not in TERMINAL)
        if text:
            sys.stdout.write(text)
            sys.stdout.flush()
        if job["status"] in TERMINAL:
            m.wait(jid, 30)
            text, off = m.read_log(jid, off, whole_lines=False)
            sys.stdout.write(text)
            break
        time.sleep(1)
    job = m.get(jid)
    print(f"\n{a.action} {pid}: {job['status']}" + (f": {job['error']}" if job.get("error") else "")
          + (f"; {job['rows_loaded']} rows in {job['destination_table']}" if job.get("rows_loaded") is not None else ""))
    return 0 if job["status"] == "succeeded" else 1


def cmd_pipelines(a) -> int:
    from .dashboard import airflow as afl
    ws = _ws(a)
    if a.action in ("generate", "replace", "remove"):
        return _pipeline_job(ws, a)
    ids = _pipeline_ids(ws)
    if a.action == "list":
        for pid in ids:
            print(f"{pid:<28} -> {_destination(ws, pid) or '?':<26} rows={_rows(ws, _destination(ws, pid))}")
        print(f"{len(ids)} pipeline(s) in {ws.pipelines}")
        return 0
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

    def one(pid):
        res = afl.orchestrate(af, pid, f"pa_enable__{stamp}", deadline,
                              log=lambda t, p=pid: print(f"  [{p}] {t}", flush=True), poll_s=5.0)
        return pid, res

    results = {}
    with ThreadPoolExecutor(max_workers=a.parallel) as ex:
        for pid, res in ex.map(one, targets):
            results[pid] = res
    print("\npipeline                     first run   rows      table")
    bad = 0
    for pid in targets:
        res = results[pid]
        table = _destination(ws, pid)
        state = res.get("state") or res.get("outcome")
        bad += not res.get("ok")
        print(f"{pid:<28} {state:<11} {str(_rows(ws, table)):<9} {table}"
              + ("" if res.get("ok") else f"   ({res.get('error', '')[:120]})"))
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
def cmd_contracts(a) -> int:
    from .contracts.datacheck import validate_workspace
    ws = _ws(a)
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
    for e in errors:
        print(f"ERROR   {e}")
    print(f"\n{'INVALID' if errors else 'VALID'}: {len(errors)} error(s), {len(warnings)} warning(s)")
    return 1 if errors else 0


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
def cmd_secrets(a) -> int:
    from .alerts import secrets as S
    ws = _ws(a)
    if a.name != "smtp-password":
        print("only smtp-password is supported")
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


# ----------------------------------------------------------------------- main
def build_parser() -> argparse.ArgumentParser:
    ap = argparse.ArgumentParser(prog="pa", description="pipeline-agent: self-healing data pipelines.")
    ap.add_argument("--workspace", type=Path, help="workspace folder (default: $PA_WORKSPACE, else the "
                                                    "nearest workspace.yaml above the current directory)")
    sub = ap.add_subparsers(dest="cmd", required=True)
    p = sub.add_parser("init", help="create a workspace")
    p.add_argument("path", type=Path)
    p.add_argument("--data-root", required=True, type=Path)
    p.add_argument("--name")
    p.add_argument("--timezone", help="IANA zone of the data's file times (default: this machine's)")
    p.add_argument("--user", help="actor name for decisions (default: the OS user)")
    p.add_argument("--restricted", action="append", metavar="GLOB",
                   help="file-name pattern no component may read (repeatable), e.g. 'error_manifest.*'")
    p.set_defaults(fn=cmd_init)
    p = sub.add_parser("up", help="start Airflow and the service (foreground; Ctrl+C keeps Airflow running)")
    p.add_argument("--port", type=int)
    p.set_defaults(fn=cmd_up)
    sub.add_parser("down", help="stop the service and Airflow").set_defaults(fn=cmd_down)
    sub.add_parser("status", help="report each part").set_defaults(fn=cmd_status)
    p = sub.add_parser("pipelines", help="list / enable / generate / replace / remove workspace pipelines")
    p.add_argument("action", choices=["list", "enable", "generate", "replace", "remove"])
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
    p.add_argument("action", choices=["validate"])
    p.add_argument("id", nargs="?", help="a pipeline (contract) id or a source id")
    p.add_argument("--all", action="store_true")
    p.set_defaults(fn=cmd_contracts)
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
    p = sub.add_parser("secrets", help="store a secret in the macOS Keychain")
    p.add_argument("action", choices=["set"])
    p.add_argument("name", choices=["smtp-password"])
    p.set_defaults(fn=cmd_secrets)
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
