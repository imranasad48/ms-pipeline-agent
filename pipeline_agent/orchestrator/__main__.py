"""CLI:  pa orchestrator watch [--detect-every N --business-date D]   (alias: python -m pipeline_agent.orchestrator)

Runs against the workspace (--workspace, $PA_WORKSPACE or the nearest workspace.yaml): its incidents,
proposals, data root, alert settings and status file. Not part of `pa up`; start it separately."""
from __future__ import annotations

import argparse
import sys
from pathlib import Path

from pipeline_agent.healing.settings import Settings

from .watcher import Orchestrator, load_config


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(prog="pa orchestrator")
    sub = ap.add_subparsers(dest="cmd", required=True)
    w = sub.add_parser("watch", help="poll incidents.db and auto-heal eligible incidents")
    w.add_argument("--workspace", type=Path, help="workspace (default: $PA_WORKSPACE / nearest workspace.yaml)")
    w.add_argument("--data-root", type=Path, help="data root override (default: the workspace's)")
    w.add_argument("--incidents-db", type=Path)
    w.add_argument("--config", type=Path)
    w.add_argument("--poll-seconds", type=float, help="default: config / $POLL_SECONDS (5)")
    w.add_argument("--detect-every", type=float, metavar="N",
                   help="demo mode: re-run detection every N seconds (needs --business-date)")
    w.add_argument("--business-date", help="with --detect-every: the date to scan; "
                   "also limits the heal queue to that date")
    w.add_argument("--no-alerts", action="store_true", help="disable email alerts (see pa alerts)")
    w.add_argument("--no-manifest", action="store_true", help="ablation (see healing heal)")
    a = ap.parse_args(argv)
    if a.detect_every and not a.business_date:
        ap.error("--detect-every requires --business-date")

    sys.stdout.reconfigure(line_buffering=True)
    from pipeline_agent import workspace as W
    ws = W.resolve(a.workspace)
    ws.apply_timezone()
    s = Settings.from_workspace(ws)
    if a.data_root:
        s.data_root = a.data_root.resolve()
    if a.incidents_db:
        s.incidents_db = a.incidents_db.resolve()
    s.include_manifest = not a.no_manifest
    cfg = load_config(a.config)
    if not a.poll_seconds and not __import__("os").environ.get("POLL_SECONDS"):
        cfg["poll_seconds"] = float(ws.limits.get("orchestrator_poll_seconds", cfg["poll_seconds"]))
    if a.poll_seconds:
        cfg["poll_seconds"] = a.poll_seconds
    from pipeline_agent.orchestrator.watcher import workspace_prefixes
    cfg["auto_heal_prefixes"] = workspace_prefixes(ws, cfg)

    from pipeline_agent.healing.heal import run_heal

    def detect(date):
        from pipeline_agent.detection.service import run_and_store
        return run_and_store(date, data_root=s.data_root, db=s.incidents_db, workspace=ws)

    alerter = None
    if not a.no_alerts:
        try:
            from pipeline_agent.alerts.alerter import for_workspace
            if not ws.alerts.get("enabled", True):
                raise RuntimeError("alerts.enabled is false in workspace.yaml")
            alerter = for_workspace(ws, s, cfg["auto_heal_prefixes"], business_date=a.business_date)
            print(f"alerts: ON  {alerter.describe()}  (backlog seeded: {alerter.ledger.seeded_count()} incident(s))",
                  flush=True)
        except Exception as e:       # alerting is optional: never block the orchestrator from starting
            print(f"alerts: DISABLED (could not initialise: {type(e).__name__}: {e})", flush=True)
    else:
        print("alerts: OFF (--no-alerts)", flush=True)
    Orchestrator(s, cfg, business_date=a.business_date, detect_every=a.detect_every,
                 detect_fn=detect, heal_fn=run_heal, alerter=alerter, status_path=ws.orchestrator_status).run()
    return 0


if __name__ == "__main__":
    sys.exit(main())
