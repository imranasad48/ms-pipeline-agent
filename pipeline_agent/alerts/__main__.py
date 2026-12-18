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
    dg = sub.add_parser("digest", help="the daily digest: show what the next one would say, or send one now")
    dg.add_argument("--send", action="store_true", help="send it now (what no digest has carried yet)")
    sub.add_parser("show", help="how email is sent: backend, account, From name and address, recipient (never the password)")
    st = sub.add_parser("set", help="change how email is sent (workspace.yaml, alerts.*); the password: pa secrets set smtp-password")
    st.add_argument("--backend", choices=["smtp", "file"], help="smtp: send; file: write each email to state/outbox")
    st.add_argument("--host", help="SMTP server, e.g. smtp.gmail.com")
    st.add_argument("--port", type=int, help="SMTP port (587 STARTTLS, 465 TLS)")
    st.add_argument("--user", help="the sending account (its login)")
    st.add_argument("--from", dest="from_", metavar="ADDRESS", help="the From address ('' = the account's own)")
    st.add_argument("--from-name", help='the name emails are from (default "datAutonomic")')
    st.add_argument("--to", help="who receives the emails (several: comma-separated)")
    a = ap.parse_args(argv)
    ws = W.resolve(a.workspace)
    if a.cmd in ("show", "set"):
        return _show_or_set(ws, a)
    if a.cmd == "digest":
        from .. import digest as D
        from ..internal_api import ApiError, Client
        from ..state import Store
        t = D.digest_time(ws)
        if not a.send:
            store = Store(ws.incidents_db)
            url = ws.alerts.get("dashboard_url") or f"http://localhost:{ws.dashboard_port}"
            subject, body = D.compose(D.collect(ws, store), url.rstrip("/"), ws.name, "today")
            print(f"the daily digest goes out at {t:%H:%M}" if t else "the daily digest is switched off "
                  "(workspace.yaml, alerts.digest_time)")
            print(f"\nSubject: {subject}\n\n{body}")
            return 0
        try:
            out = Client.for_workspace(ws, timeout=120).post("/internal/digest/send", {})
        except (ApiError, OSError) as ex:
            print(f"not sent: sending needs the running service (pa up): {ex}")
            return 1
        print(f"digest sent: {out.get('subject')}  ({out.get('items')} item(s) listed for the first time)")
        return 0
    if a.cmd == "test":
        mailer = from_workspace(ws)
        smtp = ws.alerts.get("smtp") or {}
        sender = smtp.get("from") or getattr(mailer, "sender", None) or "datautonomic@localhost"
        msg = build_message("[datAutonomic] TEST: alert delivery check",
                            f"This is a TEST message from `pa alerts test` (workspace {ws.name}). "
                            "No incident is involved.\n",
                            getattr(mailer, "recipient", "") if mailer.name == "smtp" else "", sender,
                            smtp.get("from_name"))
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


def _show_or_set(ws, a) -> int:
    from .. import notify_settings as N
    from .mailer import FROM_NAME, sender_of
    from .secrets import password_source
    if a.cmd == "set":
        changes = [(k, v) for k, v in (("backend", a.backend), ("host", a.host), ("port", a.port), ("user", a.user),
                                       ("from", a.from_), ("from_name", a.from_name), ("to", a.to)) if v is not None]
        if not changes:
            print("nothing to change: give one or more of --backend --host --port --user --from --from-name --to")
            return 2
        import getpass
        decided = {"decided_by": ws.user or getpass.getuser(), "decided_via": "cli"}
        for k, v in changes:
            try:
                out = N.change_mail(ws.root, k, v, decided)
            except N.SettingError as ex:
                print(f"not changed: {ex}")
                return 1
            print(out["said"])
        ws = W.load(ws.root)
    al = ws.alerts
    smtp = al.get("smtp") or {}
    addr = smtp.get("from") or smtp.get("user") or "datautonomic@localhost"
    print(f"email        {'on' if al.get('enabled', True) else 'off'}  backend {al.get('backend') or 'file'}")
    print(f"server       {smtp.get('host') or '-'}:{smtp.get('port') or '-'}")
    print(f"account      {smtp.get('user') or '-'}   password: {password_source(ws) or 'not stored'}")
    print(f"from         {sender_of(addr, smtp.get('from_name'))}"
          + ("" if smtp.get("from_name") else f"   (the default name, {FROM_NAME})"))
    print(f"to           {smtp.get('to') or '-'}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
