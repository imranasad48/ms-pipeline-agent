"""CLI:  pa dashboard {build,serve,dump,airflow-snapshot}   (alias: python -m pipeline_agent.dashboard)

build             -> <workspace>/state/site/*.html: every page that can be static
serve             -> the live service (same as `pa up` without starting Airflow): dashboard on
                     http://localhost:<dashboard.port>, alerting, Airflow status refresh
dump              -> the same data as plain text (what the page shows), for terminals and tests
airflow-snapshot  -> query Airflow once and write <workspace>/state/airflow_runs.json
"""
from __future__ import annotations

import argparse
import sys
from pathlib import Path

from .. import workspace as W
from .data import Paths, assemble
from .pages import build_site


def build(paths: Paths) -> Path:
    """Write every static page; returns the path of index.html."""
    build_site(paths)
    return paths.site / "index.html"


def dump(paths: Paths) -> str:
    d = assemble(paths)
    inc = d["incidents"]
    L = ["== PIPELINES =="]
    for p in d["pipelines"]:
        L.append(f"  {p['pipeline_id']:<22} v{p['version']}  -> {p['destination']:<22} "
                 f"loaded_at={p['last_loaded_at'] or 'n/a':<22} rows={p['rows']}  {p['note']}")
    L += ["", f"== OPEN INCIDENTS: {inc['open']} of {inc['total']} =="
          + (f"  ({inc['date_range'][0]} .. {inc['date_range'][1]})" if inc["date_range"] else ""),
          "  by severity: " + ", ".join(f"{k}={v}" for k, v in inc["by_severity"].items()),
          "  by family:   " + ", ".join(f"{k}={v}" for k, v in inc["by_family"].items()),
          "  by source:"]
    for r in inc["by_source"]:
        L.append(f"    {r['source_id']:<26} critical={r['critical']:<3} warn={r['warn']:<3} "
                 f"info={r['info']:<3} total={r['total']}")
    L.append("  most recent open:")
    for r in inc["recent_open"][:8]:
        L.append(f"    {r['business_date']} {r['severity']:<8} {r['pipeline_id']}/{r['source_id']}  {r['check_id']}")
    L += ["", "== HEALING PROPOSALS ==  " + ", ".join(f"{k}={v}" for k, v in sorted(d["proposal_counts"].items()))]
    for r in d["proposals"]:
        L.append(f"  {r['proposal_id']}  {r['status']:<18} {r['pipeline_id']}  {r['check_id']}  {r['note'][:60]}")
    L += ["", "== LATEST EVALUATION =="]
    ev = d["evaluation"]
    if ev:
        L += ["  " + ln for ln in ev["markdown"].splitlines()
              if ln.startswith(("- generated", "**Aggregate", "| schema_type_change", "| dq_dup", "| iot_flat"))]
    else:
        L.append("  (no summary.md)")
    return "\n".join(L)


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(prog="pa dashboard")
    ap.add_argument("cmd", choices=["build", "serve", "dump", "airflow-snapshot"])
    ap.add_argument("--workspace", type=Path, help="workspace (default: $PA_WORKSPACE / nearest workspace.yaml)")
    ap.add_argument("--port", type=int, default=None, help="serve: port (default: workspace dashboard.port)")
    ap.add_argument("--out", default=None, help="airflow-snapshot: file to write "
                                                 "(default <workspace>/state/airflow_runs.json)")
    a = ap.parse_args(argv)
    ws = W.resolve(a.workspace)
    ws.apply_timezone()
    paths = Paths.from_workspace(ws)
    if a.cmd == "dump":
        print(dump(paths))
        return 0
    if a.cmd == "build":
        out = build(paths)
        print(f"built {out} (+ {len(list(paths.site.glob('*.html'))) - 1} more pages in {paths.site})")
        return 0
    if a.cmd == "airflow-snapshot":
        from .airflow import AirflowCLI, AirflowError, export_snapshot
        try:
            print(f"wrote {export_snapshot(AirflowCLI.for_workspace(ws), a.out or ws.airflow_snapshot)}")
        except AirflowError as ex:
            print(f"airflow-snapshot: {ex}", file=sys.stderr)
            return 1
        return 0
    from ..service import run_service
    return run_service(ws, a.port)


if __name__ == "__main__":
    sys.exit(main())
