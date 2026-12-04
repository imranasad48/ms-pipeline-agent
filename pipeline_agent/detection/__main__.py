"""CLI:  pa detect {pass,run,calibrate,replay,incidents,learn,status} ...   (alias: python -m pipeline_agent.detection)

`pass` is what the running system does every few minutes (the Airflow DAG detection_watch): one
detection pass over the files that arrived or changed, reported to the service. The others are
offline tools over a day or a range of days; `run` and `replay` keep their incidents in their own
file (<workspace>/state/replay.db), never in the running system's store.

NOTE (research design): detection never reads a file matching the workspace's
`restricted_files` (the evaluation answer key). It reads only the contracts, the values learned
from the workspace's own data history (`pa learn`) and generic thresholds (package defaults,
optionally overridden in <workspace>/thresholds.yaml).
"""
from __future__ import annotations

import argparse
import datetime as dt
import os
import sys
from pathlib import Path

import yaml

from .. import workspace as W
from . import config as C
from .checks.context import Context
from . import learn as L
from .engine import date_range, run_date
from .incidents import IncidentStore
from .manifest import ContractError, load_manifests
from .report import print_incidents, replay_table, table
from .schedule import history_window
from .status import status_table

_date = dt.date.fromisoformat


def _common(p: argparse.ArgumentParser, data_root: bool = True) -> None:
    p.add_argument("--workspace", type=Path, default=None,
                   help="workspace folder (default: $PA_WORKSPACE, else the nearest workspace.yaml above cwd)")
    if data_root:
        p.add_argument("--data-root", type=Path, default=None, help="data root (default: the workspace's)")
    p.add_argument("--manifests", "--contracts", dest="manifests", type=Path, default=None,
                   help="contracts folder (default: <workspace>/contracts)")
    p.add_argument("--config", type=Path, default=None, help="full base config (default: package defaults)")
    p.add_argument("--thresholds", type=Path, default=None,
                   help="threshold overrides (default: <workspace>/thresholds.yaml)")
    p.add_argument("--learned", type=Path, default=None,
                   help="learned values folder (default: <workspace>/learned)")
    p.add_argument("--warehouse", type=Path, default=None)
    p.add_argument("--db", "--incidents-db", dest="db", type=Path, default=None,
                   help="where run/replay keep their incidents (default: <workspace>/state/replay.db)")


def _fill(args) -> None:
    """Fill every path not given on the command line from the workspace."""
    need = [k for k in ("data_root", "manifests", "warehouse", "db") if hasattr(args, k) and getattr(args, k) is None]
    ws = W.resolve(args.workspace) if (need or args.workspace) else W.resolve_or_none()
    args.ws = ws
    if ws is not None:
        ws.apply_timezone()
    for k, v in (("data_root", lambda: ws.data_root), ("manifests", lambda: ws.contracts),
                 ("warehouse", lambda: ws.warehouse), ("db", lambda: ws.replay_db)):
        if hasattr(args, k) and getattr(args, k) is None:
            setattr(args, k, v())


def _setup(args):
    cfg = C.load_config(args.config, learned=args.learned, thresholds=args.thresholds, workspace=args.ws)
    try:
        manifests = load_manifests(args.manifests, cfg)
    except ContractError as e:
        sys.exit(str(e))
    if not manifests:
        sys.exit(f"no manifests in {args.manifests}")
    ctx = Context(Path(args.data_root).resolve() if hasattr(args, "data_root") else Path("."),
                  args.warehouse, cfg)
    return manifests, ctx


def cmd_pass(args) -> int:
    """One detection pass now. With the service running it is reported to it (exactly what the
    Airflow task does); --dry-run evaluates everything and only prints."""
    from .. import clock as CK
    from ..internal_api import ApiError
    from . import watch
    ws = W.resolve(args.workspace)
    ws.apply_timezone()
    if not args.dry_run:
        try:
            out = watch.run_and_report(ws, log=print)
        except ApiError as e:
            sys.exit(f"{e}\n(`pa detect pass --dry-run` evaluates without the service and stores nothing)")
        print(out)
        return 0
    from .. import readiness as R
    cfg = C.load_config(workspace=ws)
    ck = CK.load(ws.root)
    res = watch.run_pass(load_manifests(ws.contracts, cfg), watch.context_for(ws, cfg), None, ck.now(), ck.replay,
                         ws.restricted_files, log=print, gate=R.Gate.for_workspace(ws, cfg))
    n = 0
    for u in res["units"]:
        for f in u["findings"]:
            n += 1
            print(f"  [{f['severity']}] {u['source_id']} {u['period']} {f['check_id']}")
    print(f"{n} finding(s) in {len(res['units'])} source period(s); nothing stored (--dry-run)")
    return 0


def cmd_run(args) -> int:
    manifests, ctx = _setup(args)
    inc = run_date(manifests, _date(args.business_date), ctx)
    store = IncidentStore(args.db)
    store.save(inc)
    print(f"{args.business_date}: {len(inc)} incident(s) -> {args.db}")
    print_incidents(store.for_date(args.business_date))
    store.close()
    return 0


def cmd_replay(args) -> int:
    manifests, ctx = _setup(args)
    store = None if args.no_store else IncidentStore(args.db)
    per_day = {}
    for d in date_range(_date(args.from_), _date(args.to)):
        per_day[d.isoformat()] = run_date(manifests, d, ctx)
        if store:
            store.save(per_day[d.isoformat()])
    print(replay_table(per_day))
    if store:
        print(f"\nincidents stored in {args.db}")
        store.close()
    return 0


def cmd_calibrate(args) -> int:
    manifests, ctx = _setup(args)
    lo, hi = (_date(args.from_) if args.from_ else None, _date(args.to) if args.to else None)
    if lo is None or hi is None:
        try:
            auto_lo, auto_hi = history_window(manifests, ctx.data_root, "complete", ctx.cache)
        except ValueError as e:
            sys.exit(f"{e}; pass --from and --to")
        lo, hi = lo or auto_lo, hi or auto_hi
    total, bad = 0, []
    for d in date_range(lo, hi):
        inc = run_date(manifests, d, ctx)        # never persisted
        total += len(inc)
        bad += inc
    s = ctx.stats
    kinds = sorted(set(s.evaluated) | set(s.fired))
    rows = [[k, s.evaluated[k], s.fired[k]] for k in kinds]
    print(f"calibration over {lo}..{hi} ({(hi - lo).days + 1} days) on {ctx.data_root}\n")
    print(table(["check", "evaluations", "incidents"], rows))
    print("\nthreshold headroom (worst observed value / trip point; must stay < 1.00):")
    print(table(["check", "worst utilisation"],
                [[k, f"{v:.2f}"] for k, v in sorted(s.worst.items())]))
    print(f"\nTOTAL INCIDENTS: {total}")
    for i in bad[:20]:
        print(f"  {i.business_date} {i.pipeline_id}/{i.source_id} {i.check_id} {i.observed_json[:160]}")
    print("CALIBRATED" if total == 0 else "NOT CALIBRATED")
    return 0 if total == 0 else 1


def cmd_incidents(args) -> int:
    store = IncidentStore(args.db)
    print_incidents(store.for_date(args.date))
    store.close()
    return 0


def cmd_learn(args) -> int:
    """Learn every value detection needs from the workspace's own data history."""
    manifests, ctx = _setup(args)
    known = {s.source_id for m in manifests for s in m.sources}
    only = set(args.source or [])
    if only - known:
        sys.exit(f"unknown source(s): {', '.join(sorted(only - known))}")
    from ..lifecycle import confirmed_periods
    exclude = confirmed_periods(args.ws.incidents_db) if args.ws else {}
    docs = L.learn(manifests, ctx, only or None, exclude=exclude)
    out = args.learned or (args.ws.learned if args.ws else None)
    if args.dry_run or out is None:
        print(yaml.safe_dump(docs, sort_keys=False)[:20000])
        if out is None and not args.dry_run:
            sys.exit("nowhere to write: pass --learned DIR or use a workspace")
    else:
        for p in L.write(docs, out):
            print(f"wrote {p}")
    for sid, d in docs.items():
        pv = d["provenance"]
        span = "..".join(pv["date_span"]) if pv["date_span"] else f"static: {pv.get('static_file', '-')}"
        print(f"  {sid:<32} {pv['periods_read']:>5} periods  {span}  values: {', '.join(d['values']) or 'none'}")
    if not args.dry_run and out is not None:
        cfg = C.load_config(args.config, learned=out, thresholds=args.thresholds, workspace=args.ws)
        _print_status(cfg, manifests, only)
    return 0


def _print_status(cfg, manifests, only=None) -> None:
    rows = [r for r in status_table(cfg, manifests) if not only or r[0] in only]
    print("\ncheck families per source (active / warming up / not applicable):")
    print(table(["source", "family", "state", "reason"], [list(r) for r in rows]))


def cmd_status(args) -> int:
    manifests, ctx = _setup(args)
    _print_status(ctx.config, manifests, set(args.source or []))
    return 0


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(prog="pa detect",
                                 description="Deterministic data-pipeline watcher (no LLM).")
    sub = ap.add_subparsers(dest="cmd", required=True)
    p = sub.add_parser("pass", help="one detection pass now, reported to the running service")
    p.add_argument("--workspace", type=Path, default=None)
    p.add_argument("--dry-run", action="store_true", help="evaluate everything, print, store nothing")
    p.set_defaults(fn=cmd_pass)
    p = sub.add_parser("run", help="offline: all checks for one day (kept in state/replay.db)")
    p.add_argument("--business-date", required=True)
    _common(p)
    p.set_defaults(fn=cmd_run)
    p = sub.add_parser("replay", help="day-by-day sweep, prints incident table")
    p.add_argument("--from", dest="from_", required=True)
    p.add_argument("--to", required=True)
    p.add_argument("--no-store", action="store_true")
    _common(p)
    p.set_defaults(fn=cmd_replay)
    p = sub.add_parser("calibrate", help="replay CLEAN data; must yield 0 incidents")
    p.add_argument("--from", dest="from_")
    p.add_argument("--to")
    _common(p)
    p.set_defaults(fn=cmd_calibrate)
    p = sub.add_parser("incidents", help="pretty-print one day's stored incidents")
    p.add_argument("--date", required=True)
    _common(p, data_root=False)
    p.set_defaults(fn=cmd_incidents)
    p = sub.add_parser("learn", help="learn row-count bands, null rates, value ranges, closed sets, "
                                     "series cadence, unchanged runs from the data history")
    p.add_argument("--source", action="append", help="only this source id (repeatable)")
    p.add_argument("--dry-run", action="store_true", help="print, do not write")
    _common(p)
    p.set_defaults(fn=cmd_learn)
    p = sub.add_parser("status", help="per source, each check family: active / warming up / not applicable")
    p.add_argument("--source", action="append")
    _common(p)
    p.set_defaults(fn=cmd_status)
    args = ap.parse_args(argv)
    _fill(args)
    return args.fn(args)


if __name__ == "__main__":
    sys.exit(main())
