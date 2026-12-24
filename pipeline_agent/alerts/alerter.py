"""Alert policy: three meanings, one alert per incident group and occurrence.

  PIPELINE BROKE  a group was raised with a critical incident and nothing in it is healed
                  automatically (including a failed Airflow run)
  FIX STAGED      every heal of the group ended READY_FOR_APPROVAL
  NEEDS A HUMAN   a heal of the group ended ESCALATED, FAILED_VALIDATION or FAILED, or crashed its
                  allowed attempts; or an approved fix did not verify

The life cycle decides alerts (pipeline_agent/lifecycle.py records an intent per group, occurrence
and stage); this module only delivers each intent once. Nothing else mails: warn/info-only groups,
backlog incidents, applied or rejected proposals, self-resolved incidents. Backlog guard: on the
ledger's first run every intent already on record is marked 'seeded' and is never sent. No LLM, no
network except the optional SMTP send; a mail failure falls back to the file backend and never
raises into the caller.
"""
from __future__ import annotations

import os
from pathlib import Path

from pipeline_agent.healing.proposals import proposal_dir
from pipeline_agent.healing.settings import Settings
from pipeline_agent.lifecycle import BROKE, HUMAN, STAGED     # noqa: F401  (re-exported)

from .ledger import Ledger, alert_key
from .mailer import FileMailer, build_message, select_backend


def diagnosis_summary(settings: Settings, proposal_id: str, limit: int = 600) -> str:
    """What the agent said it found, as the pages say it (healing/diagnosis.py); "" when it said nothing."""
    from pipeline_agent.dashboard.ui.words import scrub
    from pipeline_agent.healing import diagnosis as D
    try:
        return scrub(D.short(proposal_dir(settings, proposal_id), limit))
    except SystemExit:
        return ""


def for_workspace(ws, settings, store=None, env=None) -> "Alerter":
    """The Alerter wired to a workspace: backend from workspace.yaml (env overrides), ledger and
    outbox in <ws>/state."""
    from ..state import Store
    from .mailer import from_workspace
    a = ws.alerts
    smtp = a.get("smtp") or {}
    mailer = from_workspace(ws, env)
    al = Alerter(settings, store or Store(ws.incidents_db), mailer=mailer, ledger_path=ws.alerts_db,
                 dashboard_url=a.get("dashboard_url"), env=env or {}, fallback_outbox=ws.outbox)
    al.from_name = smtp.get("from_name") or None           # None: mailer.FROM_NAME, "datAutonomic"
    if smtp.get("from") and not (env or os.environ).get("ALERT_FROM"):
        al.sender = str(smtp["from"])
    elif getattr(mailer, "sender", None):
        al.sender = mailer.sender
    return al


class Alerter:
    def __init__(self, settings: Settings, store, mailer=None, ledger_path: Path | None = None,
                 dashboard_url: str | None = None, env=None, fallback_outbox: Path | None = None):
        env = os.environ if env is None else env
        self.s, self.store = settings, store
        self.mailer = mailer or select_backend(env, fallback_outbox)
        self.dashboard = (dashboard_url or env.get("DASHBOARD_URL") or "http://localhost:8099").rstrip("/")
        self.sender = env.get("ALERT_FROM") or env.get("ALERT_SMTP_USER") or "datautonomic@localhost"
        self.from_name = None
        if ledger_path is None:
            raise ValueError("Alerter needs a ledger path (the workspace's state/alerts.db)")
        self.ledger = Ledger(ledger_path)
        self.fallback_outbox = fallback_outbox
        self.warnings: list[str] = []
        if self.ledger.first_run():          # backlog guard: what is on record NOW never alerts
            self.ledger.seed([alert_key(i["group_id"], i["occurrence"], i["stage"])
                              for i in self.store.alert_intents()])

    # ---- helpers ---------------------------------------------------------------
    @property
    def recipient(self) -> str:
        return getattr(self.mailer, "recipient", "") or "(outbox file)"

    def describe(self) -> str:
        return f"{self.mailer.describe()}  recipient={self.recipient}"

    def _send(self, key: str, intent: dict, subject: str, body: str, proposal_id: str | None) -> bool:
        if not self.ledger.claim(key, intent["trigger"], proposal_id, self.recipient, subject,
                                 intent["group_id"], intent["occurrence"], intent["stage"]):
            return False                      # already sent (or seeded): at most once, ever
        msg = build_message(subject, body, getattr(self.mailer, "recipient", ""), self.sender, self.from_name)
        outcome, backend = "sent", self.mailer.name
        try:
            where = self.mailer.send(msg)
        except Exception as e:               # never crash or stall the caller
            fallback = FileMailer(self.fallback_outbox or getattr(self.mailer, "outbox", None))
            try:
                where = fallback.send(msg)
                outcome, backend = f"{self.mailer.name}_failed:{type(e).__name__}; written to file", "file"
                self.warnings.append(f"alert {key}: {self.mailer.name} send failed ({type(e).__name__}); wrote {where}")
            except Exception as e2:
                where, outcome = "", f"failed:{type(e2).__name__}"
        self.ledger.finish(key, backend, outcome)
        print(f"[alerts] {intent['trigger']}: {key} -> {backend} {where}", flush=True)
        if outcome.startswith(f"{self.mailer.name}_failed"):
            print(f"[alerts] WARNING {self.warnings[-1]}", flush=True)
        return True

    @staticmethod
    def _ids(incs: list, heals: list) -> str:
        """The ids behind an email, for whoever looks it up: the last lines, never the message itself."""
        lines = [f"  {i['pipeline_id']} / {i['source_id']}, {i['check_id']} ({i['severity']}), incident {i['incident_id']}" for i in incs]
        lines += [f"  proposal {h['proposal_id']} ({h.get('verdict')})" for h in heals if h.get("proposal_id")]
        return "\nFor engineers:\n" + "\n".join(lines) + "\n"

    def compose(self, intent: dict) -> tuple[str, str, str | None]:
        """(subject, body, first proposal id) for one alert intent."""
        p = intent["payload"]
        if intent["trigger"] == "NOTICE":
            return self.compose_notice(p)
        if intent["trigger"] == "DIGEST":                # the daily digest: its text was fixed when it was decided
            return str(p.get("subject") or "[datAutonomic] Daily digest"), str(p.get("body") or ""), None
        from pipeline_agent import names as N, plain as P
        from pipeline_agent.dashboard.ui import words as W
        trigger, stage, heals = intent["trigger"], intent["stage"], p.get("heals") or []
        words = N.load(self.s.contracts_dir) if self.s.contracts_dir else None
        # the finding as it is on record now: what was seen is said from its evidence, as Home says it
        incs = [{**(self.store.incident(i["incident_id"]) or {}), **i} for i in p.get("incidents") or []]
        first = incs[0] if incs else {"source_id": "", "period": "-", "check_id": ""}

        def where(i):
            sid = str(i.get("source_id") or "")
            if sid.startswith(("airflow.", "warehouse.")) or not sid:              # about a table, not a file
                table = str(i.get("pipeline_id") or "")
                try:
                    from pipeline_agent.healing import triage as T
                    table = T.destination(self.s.live_path(f"contracts/{table}.yaml"))[0] or table
                except Exception:                                      # noqa: BLE001  (then it is called by its pipeline)
                    pass
                return W.name(table, words.name("table", table) if words else "")
            return P.where({**i, "period": "-"}, words) if sid.startswith("table.") else W.name(sid, words.name("source", sid) if words else "")
        period = W.period_word(first["period"]) if first["period"] not in (None, "", "-") else ""
        checks = list(dict.fromkeys(i["check_id"] for i in incs))
        what = P.name(checks[0]) if len(checks) == 1 else f"{len(checks)} problems"
        about = f"{what}: {where(first)}" + (f", {period}" if period else "") + (
            f" (time {intent['occurrence']})" if intent["occurrence"] > 1 else "")
        pid = next((h.get("proposal_id") for h in heals if h.get("proposal_id")), None) or p.get("proposal_id")
        contain = any(str(h.get("verdict") or "").upper().startswith("CONTAIN") for h in heals)
        lines, seen_ = [], set()
        for i in incs:
            said = f"{P.said(i, where(i), words)} Found in {where(i)}" + (
                f", {W.period_word(i['period'])}" if i.get("period") not in (None, "", "-") else "") + "."
            if said not in seen_:
                seen_.add(said)
                lines.append(said if len(checks) == 1 else f"{P.name(i['check_id'])}: {said}")
        found = [d for d in dict.fromkeys(diagnosis_summary(self.s, h["proposal_id"]) for h in heals if h.get("proposal_id")) if d]
        page = f"/review/{pid}" if trigger == STAGED and pid else f"/evidence/{first.get('incident_id')}" if first.get("incident_id") else "/"
        if trigger == STAGED:
            head, _ = P.fix_ready(first, contain, where(first), words)
            tail = [P.fix_ready(first, contain, where(first), words)[1].rsplit(". ", 1)[-1],
                    "Nothing is changed until you approve it."]
            ask = "Review it, then approve or reject it"
        elif stage == "raised":
            head, ask = "A problem needs you", "See what was found and what you can do"
            tail = ["This kind of problem is not repaired automatically. " + P.goes_away(first)]
        elif stage == "verified":
            head, ask = "An approved fix did not work", "See what was found and what you can do"
            tail = ["The fix you approved was installed, but the check after it is not clean, so this stays open and needs you."
                    + (f" {W.scrub(p['detail'])}" if p.get("detail") else "")]
        else:
            head, ask = "The system could not fix this by itself", "See what was found and what you can do"
            tail = ["No fix could be proven, so nothing was changed.", P.CAN_DO]
        body = [*lines, *(["", "What the system found: " + "\n".join(found)] if found else []), "", *tail, "",
                f"{ask}: {self.dashboard}{page}"]
        return f"[datAutonomic] {head}: {about}", "\n".join(body) + "\n" + self._ids(incs, heals), pid

    def compose_notice(self, p: dict) -> tuple[str, str, None]:
        """A plain-language notice (lifecycle.notify): what was seen, what the system did, what it
        means, what the person can do. No internal names."""
        title = p.get("title") or "Something needs your attention"
        subject = f"[datAutonomic] {title}" + (f" ({p['where']})" if p.get("where") else "")
        lines = [f"You are getting this now because {p.get('why') or 'it needs you'}.", ""]
        for label, key in (("What was seen", "seen"), ("Where", "where"), ("What the system did", "did"),
                           ("What it means for the data", "effect"), ("What you can do", "can")):
            if p.get(key):
                lines.append(f"{label}: {p[key]}")
        for ln in p.get("lines") or []:
            lines.append(f"  - {ln}")
        link = p.get("link") or "/"
        lines += ["", f"Look at it: {self.dashboard}{link}"]
        return subject, "\n".join(lines) + "\n", None

    # ---- delivery ----------------------------------------------------------------
    def deliver_pending(self) -> int:
        """Send every decided alert that has not been sent. Idempotent across restarts."""
        sent = 0
        for intent in self.store.alert_intents():
            key = alert_key(intent["group_id"], intent["occurrence"], intent["stage"])
            if self.ledger.seen(key):
                continue
            subject, body, pid = self.compose(intent)
            sent += self._send(key, intent, subject, body, pid)
        return sent
