"""CLI:  pa alerts {test,list}   (alias: python -m pipeline_agent.alerts)"""
from __future__ import annotations

import argparse
import sys
from pathlib import Path

from .. import workspace as W
from .ledger import Ledger
from .mailer import FileMailer, build_message, from_workspace


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(prog="pa alerts")
    ap.add_argument("--workspace", type=Path, help="workspace (default: $PA_WORKSPACE / nearest workspace.yaml)")
    sub = ap.add_subparsers(dest="cmd", required=True)
    sub.add_parser("test", help="send one labelled test message through the configured backend")
    ls = sub.add_parser("list", help="print the alert ledger, newest first")
    ls.add_argument("--all", action="store_true", help="include backlog-guard 'seeded' rows")
    a = ap.parse_args(argv)
    ws = W.resolve(a.workspace)
    if a.cmd == "test":
        mailer = from_workspace(ws)
        smtp = ws.alerts.get("smtp") or {}
        sender = getattr(mailer, "sender", None) or smtp.get("from") or "pipeline-agent@localhost"
        msg = build_message("[pipeline-agent] TEST: alert delivery check",
                            f"This is a TEST message from `pa alerts test` (workspace {ws.name}). "
                            "No incident is involved.\n",
                            getattr(mailer, "recipient", "") if mailer.name == "smtp" else "", sender)
        try:
            where = mailer.send(msg)
            print(f"backend: {mailer.name}\nsent to: {where}")
        except Exception as e:
            where = FileMailer(ws.outbox).send(msg)
            print(f"backend: {mailer.name} FAILED ({type(e).__name__}); fell back to file\nwritten to: {where}")
            return 1
        return 0
    led = Ledger(ws.alerts_db)
    rows = led.rows(include_seeded=a.all)
    for r in rows:
        print(f"{r['sent_at']}  {r['key']}  {r['trigger']:<16} {r['backend'] or '-':<5} "
              f"{r['proposal_id'] or '-'}  {r['recipient'] or '-'}  {r['outcome']}  {r['subject'] or ''}")
    print(f"{len(rows)} alert(s)" + ("" if a.all else f"  ({led.seeded_count()} backlog alerts seeded; --all to show)"))
    return 0


if __name__ == "__main__":
    sys.exit(main())
