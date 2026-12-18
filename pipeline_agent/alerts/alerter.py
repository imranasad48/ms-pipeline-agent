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
import re
from pathlib import Path

from pipeline_agent.healing.proposals import proposal_dir
from pipeline_agent.healing.settings import Settings
from pipeline_agent.lifecycle import BROKE, HUMAN, STAGED     # noqa: F401  (re-exported)

from .ledger import Ledger, alert_key
from .mailer import FileMailer, build_message, select_backend


def diagnosis_summary(settings: Settings, proposal_id: str, limit: int = 600) -> str:
    """First prose paragraph of the proposal's Diagnosis section (what the agent said went wrong)."""
    try:
        text = (proposal_dir(settings, proposal_id) / "proposal.md").read_text()
    except (OSError, SystemExit):
        return "(no diagnosis available)"
    m = re.search(r"^## Diagnosis\s*\n(.*?)(?=^## |\Z)", text, re.S | re.M)
    for para in re.split(r"\n\s*\n", m.group(1) if m else ""):
        para = " ".join(ln.strip() for ln in para.splitlines()
                        if ln.strip() and not ln.lstrip().startswith("#"))
        if para:
            return para if len(para) <= limit else para[:limit].rsplit(" ", 1)[0] + " ..."
    return "(no diagnosis available)"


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
    def _lines(incs: list) -> str:
        return "".join(f"  - {i['pipeline_id']} / {i['source_id']}  {i['check_id']}  ({i['severity']})\n"
                       f"    incident {i['incident_id']}\n" for i in incs)

    def compose(self, intent: dict) -> tuple[str, str, str | None]:
        """(subject, body, first proposal id) for one alert intent."""
        p = intent["payload"]
        if intent["trigger"] == "NOTICE":
            return self.compose_notice(p)
        if intent["trigger"] == "DIGEST":                # the daily digest: its text was fixed when it was decided
            return str(p.get("subject") or "[datAutonomic] Daily digest"), str(p.get("body") or ""), None
        incs = p.get("incidents") or []
        trigger, stage = intent["trigger"], intent["stage"]
        pipes = sorted({i["pipeline_id"] for i in incs})
        first = incs[0] if incs else {"source_id": "?", "period": "?", "check_id": "?"}
        checks = sorted({i["check_id"] for i in incs})
        what = checks[0] if len(checks) == 1 else f"{len(checks)} checks"
        occ = f", occurrence {intent['occurrence']}" if intent["occurrence"] > 1 else ""
        subject = (f"[datAutonomic] {trigger}: {' '.join(pipes) or '?'} {what} "
                   f"({first['source_id']} {first['period']}{occ})")
        head = (f"Source   : {first['source_id']}\nPeriod   : {first['period']}\n"
                f"Group    : {intent['group_id']} (occurrence {intent['occurrence']})\n"
                f"Incidents:\n{self._lines(incs)}")
        heals = p.get("heals") or []
        pid = next((h.get("proposal_id") for h in heals if h.get("proposal_id")), None) or p.get("proposal_id")
        heal_text = ""
        for h in heals:
            heal_text += (f"\nPipeline : {h.get('pipeline_id')}\nResult   : {h.get('verdict')}\n"
                          f"Proposal : {h.get('proposal_id') or '-'}\n"
                          + (f"Diagnosis: {diagnosis_summary(self.s, h['proposal_id'])}\n" if h.get("proposal_id")
                             else f"Error    : {h.get('error') or '-'}\n"))
        if stage == "raised":
            body = ("A critical problem was detected that the system will NOT heal automatically.\n\n"
                    f"{head}\nOpen the dashboard: {self.dashboard}/\n")
        elif trigger == STAGED:
            body = ("A fix is staged and waiting for your approval. Nothing has been applied.\n\n"
                    f"{head}{heal_text}\nReview and Approve/Reject: {self.dashboard}/\n")
        elif stage == "verified":
            body = ("An approved fix did not verify: the pipeline run or the re-evaluated periods are not clean. "
                    f"A human is needed.\n\n{head}\nProposal : {pid or '-'}\nDetail   : {p.get('detail', '')}\n\n"
                    f"Details: {self.dashboard}/governance\n")
        else:
            body = ("The agent could not produce an approvable fix for every pipeline of this group. "
                    f"A human is needed.\n\n{head}{heal_text}\nDetails: {self.dashboard}/governance\n")
        return subject, body, pid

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
