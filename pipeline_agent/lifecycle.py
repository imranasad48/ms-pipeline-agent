"""The incident life cycle: what a detection pass, a heal, a human decision and a verification do
to incidents, groups, the job queue and alerts. Deterministic; no LLM; the only writer of incident
state (pipeline_agent/state.py).

States and transitions

    (raised) ----------------------------> open
    open            -> heal_queued         a heal job was queued for its group: triage first, then the agent
                                           unless workspace policy keeps this check from the agent
    open            -> escalated           policy: this check never goes to the agent and cannot be triaged
    healing         -> resolved            triage (or the agent) found that nothing needs to change
                                           (resolution no_change_needed, severity info, no alert)
    healing         -> escalated           policy: triaged without result, and the check never goes to the agent
    heal_queued     -> healing             the worker started the job
    healing         -> proposal_ready      the heal ended READY_FOR_APPROVAL
    healing         -> escalated           the agent decided a human must look (needs a human)
    healing         -> heal_failed         validation failed, or the heal crashed its allowed attempts (needs a human)
    healing         -> heal_queued         the heal crashed or was interrupted and is retried
    healing         -> escalated           the incident was reported by a person: whatever the agent found
                                           (also "no change"), only a person closes it
    open            -> escalated           the load of the source period is held: nothing is healed while
                                           it is held
    proposal_ready  -> applied             a human approved; the change was validated and installed
    proposal_ready  -> open (needs human)  a human rejected the proposal
    applied         -> verifying           the verify job started: Airflow run, periods re-evaluated
    verifying       -> resolved            the run and the periods are clean (resolution fix_verified)
    verifying       -> open (needs human)  they are not: "needs a human"
    verifying       -> contained_pending   the approved change was "contain pending confirmation": the rows
                                           are set aside and the incident waits for a person
    contained_pending -> resolved          a person confirmed the rows are bad (contained_confirmed), or
                                           released them into the table (released: the rule is removed)
    verifying       -> open (needs human)  the incident was reported by a person: verified, theirs to close
    (reported)      -> resolved            the person closes it (resolved_by_person); the system never does
    backlog, open   -> heal_queued         a person chose "heal this": the normal queue and life cycle
    resolved / info -> heal_queued         a person chose "treat this differently" on something the system
                                           ended or only recorded: a new occurrence goes to the agent with
                                           their instruction; from then on only a person closes it
    any but resolved-> resolved            a later pass finds the condition gone (resolution condition_gone)
    resolved        -> open                the condition returned: occurrence + 1 ("reopened")
    needs human / escalated / heal_failed / proposal_ready / applied
                    -> open                the evidence changed and the check still fails: occurrence + 1

The treatment policy (treatment.py) comes before all of this for a finding a person has set a
treatment for (and for a new column, which asks by default):
    record      -> resolved (recorded), shown in the "handled automatically" feed
    notify      -> the same, and a person is emailed at once
    ask         -> stays open, marked as waiting for a person and theirs to decide; the system never
                   decides it for them. When a later pass finds the condition gone there is nothing left
                   to decide: it leaves the waiting list and is shown in the "handled automatically"
                   feed, saying what was seen and that it is no longer present
    quarantine  -> a heal job without an agent adds the rule the finding points at to the contract;
                   validated like any containment, then installed as the policy setter's decision
    block       -> escalated, and the loads of the pipelines reading the source period are held
Triage still runs where it can and is kept as evidence (an "evidence" job that changes no state).

Circuit breaker: an open incident that says a source period is missing, incomplete or stale holds
the loads of the pipelines reading that source (`held`, written to state/internal/holds.json for the runtime)
until it resolves or a person chooses "load anyway".

An occurrence is healed and alerted at most once. An incident whose evidence fingerprint is
unchanged is never healed again, whatever happened to its proposal.

Backlog: incidents found the first time a source is ever evaluated (a new workspace, a new
pipeline over an existing history) or because a contract, threshold or learned value changed are
recorded (`backlog`) but neither healed nor alerted: only data that arrives or changes, or the
clock, starts a heal. A file whose approved change is being confirmed is the exception: what is
found in it is new.
"""
from __future__ import annotations

from .dashboard.ui.words import count as _count

import json
from dataclasses import dataclass, field
from pathlib import Path

import yaml

from .contracts import shared as SH
from .detection import kinds as K

from . import ledger as LEDGER
from . import cases as CS
from . import state as S
from . import treatment as T
from .runtime import holds as H

DEFAULT_PREFIXES = ("schema.", "value_range.", "duplicates.", "volume.", "nulls.")
NEVER_HEALED_PREFIX = "run_health."          # about the warehouse and Airflow, not the data: no patch heals it
# what is never healed: the loads themselves, and the warehouse checks (a table that is not what its
# loads wrote is rebuilt from its sources, or a person says the change was meant)
WAREHOUSE_FAMILY, WAREHOUSE_PREFIX = "warehouse", "warehouse."
RESULT_PREFIX = "result."                     # a figure a table works out (dbt/derived.py): told, never repaired by itself
NEVER_HEALED = (NEVER_HEALED_PREFIX, WAREHOUSE_PREFIX, RESULT_PREFIX)
REBUILD = "rebuild:"                          # meta key prefix: a rebuild from the sources was chosen for this occurrence
BROKE, STAGED, HUMAN = "PIPELINE BROKE", "FIX STAGED", "NEEDS A HUMAN"
READY_VERDICT, ESCALATED_VERDICT = "READY_FOR_APPROVAL", "ESCALATED"
TRIED_VERDICT = "TRIED_NOT_PROVEN"         # it loads and passes every check, and there is an objection to it: a person decides
NO_CHANGE_VERDICT, POLICY_VERDICT = "NO_CHANGE_NEEDED", "ESCALATED_BY_POLICY"
EVENT_VERDICT = "BUSINESS_EVENT"            # healing/verdict.py: every flagged row is an event a business rule reports
POLICY_REASON = "policy: this check is not healed automatically"
# Checks that never go to the agent: they are about the schedule (a file that is absent, late or a
# re-send), not about content a patch or a quarantine rule could handle. A check that could not run says
# nothing of the data: a person decides what it should look at. Files without a place go to the agent when
# their source may have changed how it delivers (ledger.could_be): the contract is what would change then.
DEFAULT_NO_AGENT = ("freshness.", "stale.", "checks.")
# Checks that hold the loads of the pipelines reading the source while their incident is open: a
# source period that is missing, incomplete or stale (the circuit breaker).
DEFAULT_HOLD = ("freshness.missing_file", "freshness.incomplete_file", "freshness.empty_file",
                "freshness.truncated_file",
                "freshness.unreadable_file", "freshness.silence", "stale.")
# an occurrence that was handled: changed evidence that still fails starts a new one
HANDLED = (S.PROPOSAL_READY, S.ESCALATED, S.HEAL_FAILED, S.APPLIED, S.VERIFYING, S.CONTAINED)
# An incident a person raised (no check fired): the system diagnoses and recommends, a person closes it.
PERSON_FAMILY, PERSON_CHECK = "person", "person.report"
HELD_REASON = "policy: the load of this source period is held; nothing is healed while it is held"
PENDING_REASON = ("contained pending confirmation: the rows are set aside; a person confirms they are bad or "
                  "releases them into the table")


def settling(inc: dict) -> bool:
    """A failed load the system tries again by itself shortly (service.poll_airflow, runtime/settle.py): it is on
    record and shown, and nobody is called for it yet."""
    if inc.get("check_id") != "run_health.airflow_run_failed":
        return False
    try:
        return bool((json.loads(inc.get("observed_json") or "{}") or {}).get("settling"))
    except ValueError:
        return False


def by_person(inc: dict) -> bool:
    return (inc.get("check_family") or "") == PERSON_FAMILY


AGAIN = ("(The change worked out for this before was approved, and could not be put in place because another change of the same "
         "table was approved first: work it out on the files as they are now.)")


def can_send_back(inc: dict, why: str | None) -> bool:
    """May a person send this incident back with their own words? What the system ended or only recorded by
    itself, what waits because the policy asks, what the system could not finish (a fix that could not be
    proven, or that the person rejected), and what it handed to a person because it needs a decision
    (brief X8, C6): the person's answer is what the agent then works from. Not while the load of the period is
    held for another finding. ``why``: what makes it theirs (``owned``), if anything."""
    from .feed import is_quiet
    status = inc["status"]
    return bool(is_quiet(inc) or (status in (S.OPEN, S.ESCALATED) and why in ("ask", "block"))
                or status == S.HEAL_FAILED
                or (status == S.ESCALATED and (why == "instruction" or inc.get("reason") != HELD_REASON))
                or (status == S.OPEN and int(inc.get("needs_human") or 0)
                    and (why == "instruction" or bool(inc.get("proposal_id")))))


def person_can(inc: dict, owned: dict | None) -> dict:
    """What a person may do with one incident from where they look at it (an opened Incidents row, the
    Evidence page, the assistant), brief X2: {"close": None | why not, "send_back": None | why not}.

    Close with a note: any incident still open, except while a change is being worked out, tried or
    waits for review (the proposal is decided on its page), and where a decision of its own is owed
    (a new column: load it or ignore it; rows set aside: bad or real; a changed table: rebuild or
    meant) -- closing is never a way round those. Send back with an instruction: what the system
    ended or only recorded by itself, or what waits because the policy says to ask (as
    treat_differently allows); never a load or the warehouse."""
    status = str(inc.get("status") or "")
    check = str(inc.get("check_id") or "")
    why = (owned or {}).get("why")
    close = None
    if status == S.RESOLVED:
        close = "it is already closed"
    elif status in (S.HEAL_QUEUED, S.HEALING, S.APPLIED, S.VERIFYING):
        close = "a change for it is being worked out or checked now: wait for that to end"
    elif status == S.PROPOSAL_READY:
        close = "a change for it waits for your review: approve or reject it on its page"
    elif status == S.CONTAINED:
        close = "its rows are set aside: say whether they are bad or real"
    elif check.startswith(NEW_COLUMN + ":") and int(inc.get("needs_human") or 0):
        close = "it is a new column: choose to load it or ignore it on its page"
    elif check.startswith(WAREHOUSE_PREFIX) and int(inc.get("needs_human") or 0):
        close = "a table was changed outside its loads: rebuild it or say it was on purpose"
    elif check == LEDGER.CHECK:
        close = "it is about files that belong nowhere: set them aside, or connect them as a source"
    back = None
    if check.startswith(NEVER_HEALED):
        back = "it is about a load or the warehouse, not the data: no change to a pipeline treats it"
    elif not can_send_back(inc, why):
        back = "the system did not handle it by itself"
    return {"close": close, "send_back": back}


def _same_error(a: str, b: str) -> bool:
    """Did two tries stop for the same reason? Numbers, times and ids differ from one try to the next."""
    from .setup.build import same_reason
    return same_reason(a) == same_reason(b)


def person_can_also(inc: dict, owned: dict | None) -> dict:
    """The two decisions of brief X9, E2, in the same form: {"leave_out": rows of its file can be left out, "reopen":
    it can be opened again}."""
    status, check, out = str(inc.get("status") or ""), str(inc.get("check_id") or ""), None
    if status == S.RESOLVED:
        out = "it is closed: open it again first"
    elif status in (S.HEAL_QUEUED, S.HEALING, S.APPLIED, S.VERIFYING, S.PROPOSAL_READY, S.CONTAINED):
        out = person_can(inc, owned)["close"]
    elif check == LEDGER.CHECK:
        out = "its rows are in no table"
    elif check.startswith(NEVER_HEALED) or not any("." in f and ":" not in f for f in _files(inc)):
        out = "it is not about the rows of a file"
    return {"leave_out": out, "reopen": None if status == S.RESOLVED else "it is not closed"}


def _observed(inc: dict) -> dict:
    try:
        return json.loads(inc.get("observed_json") or "{}") or {}
    except ValueError:
        return {}


def _files(inc: dict) -> list:
    try:
        return [str(f).split("#", 1)[0] for f in json.loads(inc.get("affected_files_json") or "[]")]
    except ValueError:
        return []


LOAD_FAILED = "run_health.airflow_run_failed"
UNCONFIRMED = "run_health.change_unconfirmed"       # an approved change no load has shown to hold (worker.py: _run_verify)
OWNED = "owned:"                              # meta key prefix: this occurrence is a person's to close
ASKED_REASON = "a person asked for this to be treated differently"
NEW_COLUMN = "schema.new_column"
SYSTEM = "the system"
REPEATS = "duplicates."                       # the checks whose id names what identifies a row
ASK_NOTE = "says to ask first"                # in the reason of an incident that waits because the policy asks
BLOCK_NOTE = "the load is blocked until a person decides"
# appended to the reason of an incident that was a person's to decide when its condition went away
WAITED_NOTE = "; it was waiting for a person's decision, and what was seen is no longer present"
NOTICE = "NOTICE"                             # an alert that carries its own plain-language text


# ------------------------------------------------------------------ policy
def auto_heal_prefixes(ws=None) -> tuple:
    """Which check ids may be healed automatically: workspace.yaml ``autonomy: {auto_heal_prefixes:
    [...]}`` if set, else the package default."""
    cfg = (ws.cfg if ws is not None else {}) or {}
    if "orchestrator" in cfg and "autonomy" not in cfg:
        raise ValueError("workspace.yaml: rename the `orchestrator:` section to `autonomy:`")
    own = (cfg.get("autonomy") or {}).get("auto_heal_prefixes")
    if own is None:
        return DEFAULT_PREFIXES
    if not isinstance(own, list) or not all(isinstance(p, str) and p for p in own):
        raise ValueError("workspace.yaml autonomy.auto_heal_prefixes must be a list of check-id prefixes")
    return tuple(own)


def _prefix_list(ws, key: str, default: tuple) -> tuple:
    own = (((ws.cfg if ws is not None else {}) or {}).get("autonomy") or {}).get(key)
    if own is None:
        return default
    if not isinstance(own, list) or not all(isinstance(p, str) and p for p in own):
        raise ValueError(f"workspace.yaml autonomy.{key} must be a list of check-id prefixes")
    return tuple(own)


def is_eligible(inc: dict, prefixes) -> bool:
    """May this incident be handled automatically at all: open, warn or critical, never
    run_health.*, not waiting for a human and not backlog; with ``prefixes`` (a workspace's own
    allowlist), its check on that list."""
    cid = inc["check_id"]
    return (inc["status"] == S.OPEN and inc["severity"] in ("warn", "critical")
            and not cid.startswith(NEVER_HEALED)
            and (prefixes is None or cid.startswith(tuple(prefixes)))
            and not inc.get("needs_human") and not inc.get("backlog"))


def can_triage(incs: list) -> bool:
    """Does every finding carry a row rule with a counterfactual read (healing/triage.py)?"""
    from .healing.triage import triageable
    return triageable(incs)


@dataclass
class Policy:
    """What happens to a warn or critical incident (workspace.yaml ``autonomy:``).

      triage            true (default): deterministic triage first, for every incident whose
                        finding can be triaged; "no change needed" ends it without an agent
      no_agent_prefixes checks that never go to the agent (default: the schedule-based ones,
                        freshness.* and stale.*; run_health.* never does): after triage they
                        are escalated to a human
      hold_prefixes     checks that hold the loads of the pipelines reading the source while
                        their incident is open (default: a period that is missing, empty,
                        truncated, unreadable, silent or a stale re-send); [] switches it off
      auto_heal_prefixes  optional allowlist: when set, only these checks go to the agent
      Everything else goes to the agent, which answers FIX, CONTAIN, CONTAIN_PENDING, NO_CHANGE or
      ESCALATE. Two rules come before the policy: a finding on a source period whose load is held
      is not healed while it is held, and an incident a person reported is never closed by the system.
    """
    prefixes: tuple | None = None
    heal_max_attempts: int = 2
    heal_timeout_s: float = 30 * 60
    verify_timeout_s: float = 30 * 60
    no_agent: tuple = DEFAULT_NO_AGENT
    hold: tuple = DEFAULT_HOLD
    triage: bool = True
    heal_most_s: float = 240 * 60

    def to_agent(self, inc: dict) -> bool:
        if inc["check_id"] == LEDGER.CHECK and not _observed(inc).get("like_the_source"):
            return False                      # no change of a source could take these files in: a person says what they are
        return is_eligible(inc, self.prefixes) and not inc["check_id"].startswith(tuple(self.no_agent))

    def holds(self, check_id: str) -> bool:
        return bool(self.hold) and check_id.startswith(tuple(self.hold))

    @classmethod
    def from_workspace(cls, ws) -> "Policy":
        lim = ws.limits
        own = ((ws.cfg or {}).get("autonomy") or {})
        return cls(auto_heal_prefixes(ws) if own.get("auto_heal_prefixes") is not None else None,
                   int(lim.get("heal_max_attempts", 2)),
                   float(lim.get("heal_time_limit_min", 30)) * 60, float(lim.get("verify_time_limit_min", 30)) * 60,
                   _prefix_list(ws, "no_agent_prefixes", DEFAULT_NO_AGENT),
                   _prefix_list(ws, "hold_prefixes", DEFAULT_HOLD), bool(own.get("triage", True)),
                   heal_most_s=float(lim.get("heal_most_min", 240)) * 60)


def same_as_ignored(finding: dict, ignored: list) -> str:
    """The ignored column a new one is, under another name, or '': the names are the same but for capitals and
    separators (a sign that carries meaning tells them apart: columns.py), and the file no longer has the ignored
    one. Names that are only alike are two columns until somebody says otherwise (brief AC, stage 5)."""
    import re

    from .columns import NAMELESS, spelled
    kind, _, col = str(finding.get("check_id") or "").partition(":")
    if kind != NEW_COLUMN or not col or col.startswith(NAMELESS):
        return ""
    fold = lambda x: re.sub(r"[^a-z0-9]", "", spelled(x).lower())     # noqa: E731
    there = set((finding.get("observed") or {}).get("columns_delivered") or [])
    for c in dict.fromkeys(ignored):
        if c not in there and fold(c) and fold(c) == fold(col):
            return c
    return ""


def ignored_as(inc: dict) -> str:
    try:
        return str((json.loads(inc.get("observed_json") or "{}") or {}).get("same_as_ignored") or "")
    except ValueError:
        return ""


def source_pipelines(contracts_dir) -> dict:
    """{source_id: [pipeline ids that declare it]} from the contracts as written."""
    out: dict = {}
    for p in sorted(Path(contracts_dir).glob("*.yaml")):
        try:
            raw = SH.load(p) or {}
        except (OSError, yaml.YAMLError):
            continue
        pid = str(raw.get("pipeline_id") or p.stem)
        for s in raw.get("sources") or []:
            if isinstance(s, dict) and s.get("id"):
                out.setdefault(str(s["id"]), [])
                if pid not in out[str(s["id"])]:
                    out[str(s["id"])].append(pid)
    return out


def optional_columns(contracts_dir, key: str = "optional_columns") -> dict:
    """{pipeline id: {source id: [columns the contract marks optional]}} from the contracts as written
    (``key="ignored_columns"``: the delivered columns a person decided the pipeline does not load)."""
    out: dict = {}
    for p in sorted(Path(contracts_dir).glob("*.yaml")):
        try:
            raw = SH.load(p) or {}
        except (OSError, yaml.YAMLError):
            continue
        from .contracts import kinds as K
        got = K.optional_columns(raw, key)
        if got:
            out[str(raw.get("pipeline_id") or p.stem)] = got
    return out


@dataclass
class PassSummary:
    raised: list = field(default_factory=list)          # incident ids raised or re-raised (new occurrence)
    resolved: list = field(default_factory=list)
    groups: list = field(default_factory=list)          # (group_id, occurrence)
    heal_jobs: list = field(default_factory=list)
    alerts: list = field(default_factory=list)          # (group_id, occurrence, trigger)
    backlog: int = 0
    rebuild: list = field(default_factory=list)         # warehouse findings the policy rebuilds at once (their first incident)

    def to_doc(self) -> dict:
        return {"raised": len(self.raised), "resolved": len(self.resolved), "groups": len(self.groups),
                "heal_jobs": len(self.heal_jobs), "alerts": len(self.alerts), "backlog": self.backlog}


class Lifecycle:
    def __init__(self, store: S.Store, contracts_dir, policy: Policy | None = None, healing_settings=None,
                 log=lambda *_: None, holds_path=None):
        self.store, self.contracts_dir = store, Path(contracts_dir)
        # the held loads the runtime reads (runtime/holds.py): in the state folder Airflow mounts
        self.holds_path = Path(holds_path) if holds_path else H.path(Path(store.path).parent)
        self.policy = policy or Policy()
        self.settings = healing_settings          # healing.settings.Settings: to supersede proposals
        # what is said to be normal (normal.py) lies beside the policy, in the workspace the contracts are in
        self.root = self.contracts_dir.parent
        self.log = log

    # ================================================================== detection
    def apply_pass(self, result: dict, verifying: set | None = None) -> PassSummary:
        """Apply one detection pass result (detection/watch.py: run_pass) in one transaction."""
        out = PassSummary()
        if result.get("nothing_to_check"):        # no table yet: the pass was made, and says nothing of any finding
            with self.store.tx():
                self.store.set_meta("last_pass_at", S.now_iso())
                self.store.set_meta("last_pass_as_of", result.get("as_of", ""))
                self.store.set_meta("last_pass_stats", "{}")
            return out
        pipes_of = source_pipelines(self.contracts_dir)
        optional = optional_columns(self.contracts_dir)
        ignored = optional_columns(self.contracts_dir, "ignored_columns")
        from . import plain as P
        from .detection.manifest import accepts
        with self.store.tx() as con:
            seen = self.store.sources_seen()
            raised_by_unit: dict = {}
            for u in result.get("units") or []:
                src, period = u["source_id"], u["period"]
                cause = u.get("cause", "data")
                if src not in seen:
                    if P.has_period(period):           # a word that stands for no period ("silence") is later than every day
                        self.store.set_meta(f"first_history:{src}", max([period, self.store.meta(f"first_history:{src}") or ""]))
                elif cause != "verify" and self._old_and_unchanged(src, period, u.get("parts") or {}):
                    cause = "config"            # nothing was delivered: another table, a parent or a limit is new (D5)
                # a file that belongs nowhere is no history to catch up with: it is told whenever it is first seen
                # and what a change a person approved leaves to decide in its own file is new, whichever pass sees it first
                backlog = period != LEDGER.PERIOD and cause != "verify" and (src not in seen or cause == "config") \
                    and not self._being_confirmed(src, period)
                findings = []
                for f in u.get("findings") or []:
                    ev = {r: (u.get("evidence") or {}).get(r) for r in f.get("files") or []}
                    findings.append({**f, "fingerprint": S.evidence_fingerprint(ev, None if ev else u.get("extra"))})
                pids = pipes_of.get(src, [])
                kept: dict = {pid: [] for pid in pids}      # one finding, kept under one of the tables that read it
                for f in findings:
                    tell = [p for p in pids if not accepts(optional.get(p, {}), src, f["check_id"], ignored.get(p, {}))]
                    if tell:
                        self._keep_once(f, src, period, tell, kept, ignored)
                for pid in pids:
                    r, gone = self._reconcile(pid, src, period, kept[pid], backlog, cause,
                                              verifying or set())
                    raised_by_unit.setdefault((src, period), []).extend(r)
                    out.resolved += gone
                if "notes" in u:
                    self._keep_notes(con, src, period, u["notes"] or [], told=src in seen and cause != "config" and bool(pids))
                con.execute("INSERT OR REPLACE INTO units VALUES (?,?,?,?,?)",
                            (src, period, u["signature"], json.dumps(u.get("parts") or {}), S.now_iso()))
            if not result.get("partial"):
                current = set(result.get("unit_keys") or [])
                for r in self.store.query("SELECT source_id, period FROM units"):
                    if r["source_id"].split(".", 1)[0] in ("airflow", "warehouse", "table", "pipeline"):
                        continue                    # the loads and the warehouse checks: not detection's to end
                    if f"{r['source_id']}|{r['period']}" not in current:
                        for inc in self.store.incidents("source_id=? AND period=? AND status<>? AND check_family<>?",
                                                        (r["source_id"], r["period"], S.RESOLVED, PERSON_FAMILY)):
                            self._resolve_gone(inc, "the condition is gone: " + (
                                "every file here has a place now" if r["period"] == LEDGER.PERIOD else
                                "the period is no longer expected"))
                            out.resolved.append(inc["incident_id"])
                        con.execute("DELETE FROM units WHERE source_id=? AND period=?", (r["source_id"], r["period"]))
                        con.execute("DELETE FROM notes WHERE source_id=? AND period=?", (r["source_id"], r["period"]))
                con.execute("DELETE FROM files")
                at = S.now_iso()
                con.executemany("INSERT INTO files VALUES (?,?,?,?,?)",
                                [(rel, v[0], v[1], v[2], at) for rel, v in (result.get("files") or {}).items()])
                self.store.set_meta("last_pass_at", at)
                self.store.set_meta("last_pass_as_of", result.get("as_of", ""))
                self.store.set_meta("last_pass_stats", json.dumps(result.get("stats") or {}))
                self.store.set_meta("books", json.dumps(result.get("books") or {}))
            self._after_raise(raised_by_unit, out)
            self._after_resolved(out.resolved)
            self._left_behind(out)
        self.publish_holds()
        return out

    def _left_behind(self, out: PassSummary) -> None:
        """Findings that waited for another one's outcome, and are still there now that it is closed (cases.py)."""
        waiting = CS.left_behind(self.store)
        for incs in waiting.values():
            for i in incs:
                self.store.transition(i["incident_id"], S.OPEN, "the finding it went with is closed and this one is still there: "
                                      "it is looked at for itself", needs_human=0)
        if waiting:
            again = PassSummary()
            self._after_raise({k: [i["incident_id"] for i in v] for k, v in waiting.items()}, again)
            out.heal_jobs += again.heal_jobs
            out.alerts += again.alerts

    def _goes_with(self, mine: list, case: dict) -> list:
        """The findings that are not the same one again, of a problem that is being dealt with already. Those wait for
        its outcome: one explanation, one agent run and one decision for the case (brief AC, stage 7)."""
        left = []
        for i in mine:
            line = case.get(i["incident_id"]) or {}
            if line.get("how") != CS.AGAIN or i["status"] != S.OPEN or int(i.get("needs_human") or 0):
                left.append(i)
                continue
            lead = self.store.incident(line["lead"])
            self.store.transition(i["incident_id"], S.ESCALATED, f"{CS.JOINED} the same finding in {lead['period']} "
                                  f"({lead['incident_id']}): one decision answers both", needs_human=1)
        return left

    def no_longer_expected(self, units) -> list:
        """The findings of source periods the contract does not name any more (its schedule was changed) are over."""
        gone = []
        with self.store.tx() as con:
            for src, period in sorted(units):
                for inc in self.store.incidents("source_id=? AND period=? AND status<>? AND check_family<>?", (src, period, S.RESOLVED, PERSON_FAMILY)):
                    self._resolve_gone(inc, "the condition is gone: the period is no longer expected")
                    gone.append(inc["incident_id"])
                con.execute("DELETE FROM units WHERE source_id=? AND period=?", (src, period))
            self._after_resolved(gone)
        self.publish_holds()
        return gone

    @staticmethod
    def _keep_notes(con, src: str, period: str, notes: list, told: bool) -> None:
        """What is worth knowing about one delivery (detection/notable.py). The history a source came with is not
        news (``told``: a delivery made it); a line that no longer holds goes, one that holds keeps its time."""
        keys = {(n["kind"], n.get("column") or "") for n in notes}
        old = {(r[0], r[1]) for r in con.execute("SELECT kind, col FROM notes WHERE source_id=? AND period=?", (src, period))}
        for k in old - keys:
            con.execute("DELETE FROM notes WHERE source_id=? AND period=? AND kind=? AND col=?", (src, period, *k))
        for n in notes:
            k = (n["kind"], n.get("column") or "")
            if k in old:
                con.execute("UPDATE notes SET data_json=? WHERE source_id=? AND period=? AND kind=? AND col=?", (S._dump(n), src, period, *k))
            elif told:
                con.execute("INSERT INTO notes VALUES (?,?,?,?,?,?)", (src, period, *k, S._dump(n), S.now_iso()))

    def _old_and_unchanged(self, src: str, period: str, parts: dict) -> bool:
        """A period of the source's first delivery whose own files are as they were when it was first looked
        at. What is found there later is history as well, whichever table asks: recorded, never healed."""
        last = self.store.meta(f"first_history:{src}")
        if not last or period > last:
            return False
        rows = self.store.query("SELECT parts_json FROM units WHERE source_id=? AND period=?", (src, period))
        if not rows:
            return False                    # nothing was there at the first look: a late or a missing file is news
        old = json.loads(rows[0]["parts_json"] or "{}")
        return (old.get("files") == parts.get("files") and old.get("arrival", parts.get("arrival")) == parts.get("arrival")
                and old.get("deps") != parts.get("deps"))      # what is new is another table or a parent of the source

    def _keep_once(self, f: dict, src: str, period: str, tell: list, kept: dict, ignored: dict) -> None:
        """One file with one problem is ONE finding, whatever number of tables read the source (brief X8, D3). It
        is kept under the table that has it already, else the first of them; the finding names them all. A
        finding that earlier versions kept once per table is put together here, and says so."""
        have = {i["pipeline_id"]: i for i in self.store.incidents(
            "source_id=? AND period=? AND check_id=?", (src, period, f["check_id"])) if not by_person(i)}
        lead = min(tell, key=lambda p: (p not in have, (have.get(p) or {}).get("status") == S.RESOLVED, tell.index(p)))
        obs = dict(f.get("observed") or {})
        if len(tell) > 1:
            obs["tables"] = tell
        old = same_as_ignored(f, [c for p in tell for c in (ignored.get(p) or {}).get(src) or []])
        if old:
            obs["same_as_ignored"] = old
        kept[lead].append({**f, "observed": obs})
        for pid, inc in have.items():
            if pid != lead and inc["status"] not in (S.RESOLVED, S.APPLIED, S.VERIFYING):
                self._supersede(inc.get("proposal_id"), "the finding is kept once for every table that reads the source")
                self.store.transition(inc["incident_id"], S.RESOLVED, "kept once for every table that reads the source: "
                                      f"it goes on as the finding of {lead}", resolution=S.GONE, needs_human=0)

    def readers(self, inc: dict) -> list:
        """The pipelines a finding about delivered data concerns: every one that reads its source and does not
        accept what was found; its own first."""
        mine = [inc["pipeline_id"]]
        if (inc.get("check_family") or "") == "run_health" or by_person(inc) or inc["check_id"].startswith(NEVER_HEALED):
            return mine
        from .detection.manifest import accepts
        opt, ign = optional_columns(self.contracts_dir), optional_columns(self.contracts_dir, "ignored_columns")
        return mine + [p for p in source_pipelines(self.contracts_dir).get(inc["source_id"], []) if p not in mine
                       and not accepts(opt.get(p, {}), inc["source_id"], inc["check_id"], ign.get(p, {}))]

    # ================================================================== the circuit breaker
    def held(self) -> dict:
        """{pipeline id: [hold, ...]}: an incident that is still open, is not backlog, whose check
        the policy holds on (a source period missing, incomplete or stale), and for which nobody
        chose "load anyway", holds the load of its pipeline."""
        out: dict = {}
        for inc in self.store.incidents("status<>? AND backlog=0 AND severity<>'info'", (S.RESOLVED,)):
            if not self.holds(inc) or self.released(inc):
                continue
            for pid in self.readers(inc):                  # the one finding holds every table that reads the source
                out.setdefault(pid, []).append(
                    {"incident_id": inc["incident_id"], "source_id": inc["source_id"], "period": inc["period"],
                     "check_id": inc["check_id"], "since": inc["detected_at"]})
        return out

    def released(self, inc: dict) -> bool:
        return self.store.meta(f"load_anyway:{inc['incident_id']}:{inc['occurrence']}") != ""

    def publish_holds(self) -> dict:
        """Write the held loads where the runtime reads them, and note on each incident when its
        hold starts."""
        now = self.held()
        before = H.read(self.holds_path)
        if now != before or not self.holds_path.exists():
            try:
                H.write(self.holds_path, now, S.now_iso())
            except OSError as ex:
                self.log(f"lifecycle: could not write {self.holds_path}: {ex}")
                return now
            was = {h["incident_id"] for hs in before.values() for h in hs}
            for pid, hs in now.items():
                for h in hs:
                    if h["incident_id"] not in was:
                        self.store.note(h["incident_id"], f"the load of {pid} is held until this incident "
                                                          "resolves or a person chooses \"load anyway\"")
        return now

    def loadable(self, inc: dict) -> bool:
        """Can the pipeline load at all while this finding is open? A cut-off or unreadable file stops
        every load that reads it, except of a Python pipeline that says it leaves such files out."""
        from . import plain as P
        if P.loadable(inc["check_id"]):
            return True
        try:
            code = (self.contracts_dir.parent / "pipelines" / inc["pipeline_id"] / "pipeline.py").read_text()
        except OSError:
            return False
        return "skip_unreadable=True" in code.replace(" ", "")

    def load_anyway(self, incident_id: str, decided: dict | None = None) -> dict:
        """A person chooses to load although the incident is open: the hold of this occurrence
        ends (recorded like any decision); the incident itself stays as it is."""
        inc = self.store.incident(incident_id)
        if inc is None:
            raise KeyError(incident_id)
        if inc["status"] == S.RESOLVED or not self.holds(inc):
            raise ValueError(f"{incident_id} does not hold a load")
        if self.released(inc):
            raise ValueError(f"the hold of {incident_id} was already released")
        if not self.loadable(inc):
            from . import plain as P
            raise ValueError(P.NOT_LOADABLE_WHY)
        decided = decided or {}
        with self.store.tx():
            self.store.set_meta(f"load_anyway:{incident_id}:{inc['occurrence']}", json.dumps(decided, default=str))
            self.store.note(incident_id, "load anyway: a person released the hold on "
                            f"{inc['pipeline_id']} (by {decided.get('decided_by', 'unknown')} via "
                            f"{decided.get('decided_via', 'unknown')})")
        self.publish_holds()
        return self.store.incident(incident_id)

    def recorded_text(self, pipeline_id: str, source_id: str, check_id: str, fingerprint: str) -> str:
        """The "text" an open finding already records for the same evidence (the same run), or ''."""
        for i in self.store.incidents("pipeline_id=? AND source_id=? AND check_id=? AND status<>?",
                                      (pipeline_id, source_id, check_id, S.RESOLVED)):
            if fingerprint and i.get("fingerprint") != fingerprint:
                continue
            try:
                text = (json.loads(i.get("observed_json") or "{}") or {}).get("text")
            except ValueError:
                text = None
            if text:
                return str(text)
        return ""

    def apply_run_health(self, pipeline_id: str, findings: list, sources=(), over=None) -> PassSummary:
        """Run-health findings of one pipeline (the service's Airflow poller): a failed Airflow run,
        a missing or empty table, a stale load. `findings`: finding dicts whose `source_id` is
        airflow.<pipeline> or warehouse.<table> and whose `fingerprint` names the evidence (the run id).
        `sources`: every run-health source that was looked at, also the clean ones (a source is new,
        and its findings backlog, only the first time it is looked at). ``over``: given the run id of a failed
        load, what shows that a later load of the table succeeded ("" while nothing does: that a run is no longer
        the latest one, or is running now, does not end the finding)."""
        out = PassSummary()
        with self.store.tx() as con:
            seen = self.store.sources_seen()
            raised_by_unit: dict = {}
            by_src: dict = {}
            for f in findings:
                by_src.setdefault(f["source_id"], []).append(f)
            known = {r["source_id"] for r in self.store.query(
                "SELECT DISTINCT source_id FROM incidents WHERE pipeline_id=? AND check_family='run_health' "
                "AND status<>?", (pipeline_id, S.RESOLVED))}
            for src in sorted(set(by_src) | known | set(sources) | {f"airflow.{pipeline_id}"}):
                # what a pipeline's own files show is no history to catch up with: it is raised at once
                # and what a table works out is watched from its first load on
                new = src not in seen and not src.startswith("pipeline.") and not any(
                    f["check_id"].startswith(RESULT_PREFIX) for f in by_src.get(src, []))
                still, said = [], {}
                here = {f["check_id"] for f in by_src.get(src, [])}
                for check in (LOAD_FAILED, UNCONFIRMED) if src == f"airflow.{pipeline_id}" else ():
                    for cur in self.store.incidents("pipeline_id=? AND check_id=? AND status<>?", (pipeline_id, check, S.RESOLVED)):
                        if check in here or (over is None and check == LOAD_FAILED):
                            continue
                        obs = _observed(cur)
                        words = over(str(obs.get("run_id") or ""), str(obs.get("at") or "")) if check == UNCONFIRMED and over else (
                            over(str(obs.get("run_id") or "")) if over else "")
                        if words:
                            said[check] = words
                        else:
                            still.append(check)
                r, gone = self._reconcile(pipeline_id, src, "-", by_src.get(src, []), new, "data", set(), unchecked=tuple(still),
                                          because=said or None)
                raised_by_unit.setdefault((src, "-"), []).extend(r)
                out.resolved += gone
                con.execute("INSERT OR REPLACE INTO units VALUES (?,?,?,?,?)", (src, "-", "run_health", "{}", S.now_iso()))
            self._after_raise(raised_by_unit, out)
        return out

    def unconfirmed(self, pipeline_id: str, proposal_id: str, run_id: str, why: str) -> None:
        """An approved change is in place and its confirmation did not succeed, while no finding is left to open
        again: that is told by itself, and closes when a later load of the table has succeeded."""
        src = f"airflow.{pipeline_id}"
        f = {"source_id": src, "check_id": UNCONFIRMED, "family": "run_health", "severity": "warn", "expected": {},
             "observed": {"proposal_id": proposal_id, "run_id": run_id, "at": S.now_iso(),
                          "text": f"The change {proposal_id} was approved and is in place, but no load has shown that it holds: {why}"[:700]},
             "files": [], "fingerprint": f"change:{proposal_id}:{run_id}"}
        out = PassSummary()
        with self.store.tx():
            others = [i["check_id"] for i in self.store.incidents("pipeline_id=? AND source_id=?", (pipeline_id, src)) if i["check_id"] != UNCONFIRMED]
            raised, _ = self._reconcile(pipeline_id, src, "-", [f], False, "data", set(), unchecked=tuple(others))
            self._after_raise({(src, "-"): raised}, out)

    def _being_confirmed(self, src: str, period: str) -> bool:
        """Is an approved change for this file of the source installed and not yet confirmed? The ordinary pass can come
        before the one of the confirmation; what they find must not depend on which was first."""
        return bool(self.store.incidents("source_id=? AND period=? AND status IN (?,?)", (src, period, S.APPLIED, S.VERIFYING)))

    def _reconcile(self, pid: str, src: str, period: str, findings: list, backlog: bool, cause: str,
                   verifying: set, unchecked=(), because=None) -> tuple[list, list]:
        """Bring the incidents of one pipeline and source period in line with what was found.
        ``unchecked``: checks not evaluated this time; their incidents are left as they are.
        ``because``: {check: what shows that it is over}, for a finding that closes on evidence of its own."""
        raised, gone = [], []
        existing = {i["check_id"]: i for i in self.store.incidents(
            "pipeline_id=? AND source_id=? AND period=?", (pid, src, period)) if not by_person(i)}
        self._same_repeat(existing, findings)
        for f in findings:
            cid, fp = f["check_id"], f["fingerprint"]
            cur = existing.get(cid)
            evidence = dict(severity=f["severity"], expected_json=S._dump(f.get("expected") or {}),
                            observed_json=S._dump(f.get("observed") or {}),
                            affected_files_json=S._dump(sorted(f.get("files") or [])))
            if cur is None:
                iid = self.store.insert_incident(
                    pipeline_id=pid, source_id=src, check_id=cid, period=period, severity=f["severity"],
                    check_family=f.get("family") or "", expected=f.get("expected"), observed=f.get("observed"),
                    files=f.get("files") or (), fingerprint=fp, backlog=backlog,
                    reason="found when the source was first evaluated (backlog)" if backlog else "raised")
                raised.append(iid)
                continue
            iid = cur["incident_id"]
            if cur["status"] == S.RESOLVED:
                if cur["resolution"] in S.ACCEPTED and cur["accepted_fingerprint"] == fp:
                    continue                    # the same evidence a verified fix, a triage or a person's decision absorbs
                self._new_occurrence(cur, fp, evidence, backlog, "reopened: the condition returned")
                raised.append(iid)
            elif settling(cur) and not (f.get("observed") or {}).get("settling"):
                self._new_occurrence(cur, fp, evidence, False, "the system tried the load again and it still fails")
                raised.append(iid)              # nobody was called while it was being tried again: now it needs one
            elif cur["fingerprint"] == fp:
                self.store.update_incident(iid, **({k: v for k, v in evidence.items() if k != "severity"}
                                                   if self.owned(cur) else evidence))
            elif iid in verifying:
                self._new_occurrence(cur, fp, evidence, False, "the evidence changed while the fix was being verified")
                raised.append(iid)
            elif (cur["status"] in HANDLED or cur["needs_human"]
                  or (cur["backlog"] and cause in ("data", "clock"))):
                if self._offered(cur):
                    self._supersede(cur.get("proposal_id"), "the evidence changed after this proposal was made")
                self._new_occurrence(cur, fp, evidence, backlog and cause not in ("data", "clock"),
                                     "new occurrence: the evidence changed and the check still fails")
                raised.append(iid)
            else:                               # open, queued or being healed: the same occurrence, fresher evidence
                self.store.update_incident(iid, fingerprint=fp, **evidence)
        found = {f["check_id"] for f in findings}
        for cid, cur in existing.items():
            if cid not in found and cid in unchecked:
                continue                        # not looked at this time: nothing is known of it
            if cid not in found and (cur["incident_id"] in verifying or cur["status"] in (S.APPLIED, S.VERIFYING)):
                # the fix removed it: the verify job resolves it as fix_verified (a pass that looks while
                # the verification run is in Airflow leaves it to that job; a failed verification reopens it)
                continue
            if (cid not in found and cur["status"] == S.RESOLVED and cur.get("accepted_fingerprint")
                    and cause in ("data", "clock")):
                # an accepted answer is about the delivery it was given for. That delivery has been
                # replaced by one without the condition: if the condition is ever delivered again,
                # even byte for byte, it is a new event and is raised again
                self.store.update_incident(cur["incident_id"], accepted_fingerprint=None)
                continue
            if cid not in found and cur["status"] != S.RESOLVED and (self.owned(cur) or {}).get("opened_again"):
                continue                        # a person opened it again: only a person closes it
            if cid not in found and cur["status"] != S.RESOLVED:
                # also when it was a person's to decide: with the condition gone nothing is left to
                # decide, and it must not wait forever; the feed says so (never quietly)
                anew = K.told_anew(cid, found)
                self._resolve_gone(cur, anew or "the condition is gone" + (f": {because[cid]}" if (because or {}).get(cid) else {
                    "data": ": the data changed and the check passes now",
                    "clock": ": the file arrived", "verify": " after the applied fix",
                    "config": ": the contract, thresholds or learned values changed"}.get(cause, "")))
                gone.append(cur["incident_id"])
        return raised, gone

    def _same_repeat(self, existing: dict, findings: list) -> None:
        """What identifies a row was changed (a new key in the contract), and rows of this delivery are still
        repeated under it: the open finding goes on under the new key. The check's id names the key, so it
        would otherwise close as "the condition is gone" although the repeat is still there."""
        found = {f["check_id"] for f in findings}
        fresh = [c for c in found if c.startswith(REPEATS) and c not in existing]
        open_ = [c for c, i in existing.items() if c.startswith(REPEATS) and c not in found and i["status"] != S.RESOLVED]
        for old, new in zip(sorted(open_), sorted(fresh)):
            inc = existing.pop(old)
            self.store.update_incident(inc["incident_id"], check_id=new)
            was, now = (x.partition(":")[2] for x in (old, new))
            self.store.note(inc["incident_id"], f"what identifies a row was changed from {was} to {now}; rows are still repeated under it, "
                            "so this finding stays open" if now else f"{was} no longer identifies a row, and nothing else does; some rows are the "
                            "same in every column")
            existing[new] = {**inc, "check_id": new}

    def _new_occurrence(self, cur: dict, fp: str, evidence: dict, backlog: bool, reason: str) -> None:
        self.store.transition(cur["incident_id"], S.OPEN, reason, occurrence=cur["occurrence"] + 1,
                              fingerprint=fp, needs_human=0, backlog=int(backlog), resolution=None,
                              accepted_fingerprint=None, resolved_at=None, proposal_id=None,
                              group_id=None, group_occurrence=None, **evidence)

    def _resolve_gone(self, cur: dict, reason: str) -> None:
        if self.owned(cur):
            reason += WAITED_NOTE
        self.store.transition(cur["incident_id"], S.RESOLVED, reason, resolution=S.GONE, needs_human=0)

    def _after_raise(self, raised_by_unit: dict, out: PassSummary, forced=None) -> None:
        """Group what one pass raised per source period; queue one heal job per group and pipeline;
        escalate what policy does not heal; decide the group's "pipeline broke" alert."""
        for (src, period), iids in sorted(raised_by_unit.items()):
            if not iids:
                continue
            incs = [self.store.incident(i) for i in iids]
            out.raised += iids
            live = [i for i in incs if not i["backlog"] and not settling(i)]
            out.backlog += sum(1 for i in incs if i["backlog"])
            if not live:
                continue
            gid, occ = self.store.bump_group(src, period)
            out.groups.append((gid, occ))
            for i in live:
                self.store.update_incident(i["incident_id"], group_id=gid, group_occurrence=occ)
            case = CS.place(self.store, live)
            queued = False
            for pid in sorted({i["pipeline_id"] for i in live}):
                mine = [self.store.incident(i["incident_id"]) for i in live if i["pipeline_id"] == pid]
                # the circuit breaker comes first: while the load of this source period is held, its
                # other findings are not healed (the held data is not loaded; a fix would be made for
                # a period that is missing, incomplete or stale)
                if any(h["source_id"] == src and h["period"] == period for h in self.held().get(pid, [])):
                    for i in mine:
                        if is_eligible(i, None) and not self.holds(i):
                            self.store.transition(i["incident_id"], S.ESCALATED, HELD_REASON, needs_human=1)
                    mine = [self.store.incident(i["incident_id"]) for i in mine]
                # the business's treatment policy comes next: what a person has set a treatment for
                # (and what asks by default) is treated that way; the rest goes on as before
                mine, jobs = self._by_policy(mine, gid, occ, pid, src, period, forced or ())
                if not forced:
                    mine = self._goes_with(self._known_already(mine), case)
                out.heal_jobs += jobs
                queued = queued or bool(jobs)            # its outcome decides the alert, not the finding
                targets = [i for i in mine if self.policy.to_agent(i)]
                # the rest never goes to the agent; what can be triaged is triaged first (no agent)
                rest = [i for i in mine if i not in targets and is_eligible(i, None)]
                triaged = rest if (self.policy.triage and rest and can_triage(rest)) else []
                for batch, agent in ((targets, True), (triaged, False)):
                    if not batch:
                        continue
                    jid = self.store.enqueue(
                        "heal", {"group_id": gid, "occurrence": occ, "pipeline_id": pid, "source_id": src,
                                 "period": period, "incident_ids": [i["incident_id"] for i in batch],
                                 "occurrences": {i["incident_id"]: i["occurrence"] for i in batch},
                                 "agent": agent},
                        dedupe_key=f"heal:{gid}:{occ}:{pid}" + ("" if agent else ":triage"),
                        max_attempts=self.policy.heal_max_attempts, timeout_s=self.policy.heal_timeout_s)
                    if jid:
                        # a triage job too: the "pipeline broke" alert waits for what it decides
                        # (_group_outcome); no email for a finding before triage has decided it
                        queued = True
                        out.heal_jobs.append(jid)
                        for i in batch:
                            self.store.transition(i["incident_id"], S.HEAL_QUEUED,
                                                  f"heal job {jid} queued" if agent else
                                                  f"triage job {jid} queued (no agent: policy)")
                healed = {i["incident_id"] for i in targets + triaged}
                for i in mine:
                    if i["incident_id"] not in healed and i["severity"] in ("warn", "critical") and i["status"] == S.OPEN:
                        self.store.transition(i["incident_id"], S.ESCALATED, POLICY_REASON, needs_human=1)
            if not queued and self._told_with_its_file(live):
                continue
            if not queued and any(i["severity"] == "critical" for i in (self.store.incident(x["incident_id"]) for x in live)
                                  if i["resolution"] != S.NO_CHANGE or i["status"] != S.RESOLVED):
                if self._alert(gid, occ, "raised", BROKE):
                    out.alerts.append((gid, occ, BROKE))

    def _told_with_its_file(self, live: list) -> bool:
        """Are these only loads that stopped at a file which a finding of its own is about, one whose message is on its
        way or sent? One event brings one message; each load stays on Home, and its record says where it is told."""
        about = {}
        for i in live:
            cause = CS.file_of_a_failed_load(self.store, i) if i["check_id"] == LOAD_FAILED else None
            if cause is None or cause["status"] not in (S.HEAL_QUEUED, S.HEALING, S.PROPOSAL_READY) and cause["severity"] != "critical":
                return False
            about[i["incident_id"]] = cause
        for iid, cause in about.items():
            self.store.note(iid, "no message of its own was sent: the load stopped at a file that the finding "
                                 f"{cause['incident_id']} ({cause['check_id']}, {cause['period']}) is about, and that one is told")
        return bool(about)

    def _after_resolved(self, iids: list) -> None:
        """Incidents that resolved themselves: a queued heal for them is cancelled, a ready
        proposal for them is superseded."""
        if not iids:
            return
        done = set(iids)
        for job in self.store.jobs(status=S.QUEUED, kind="heal"):
            if set(job["payload"].get("incident_ids") or []) <= done:
                self.store.finish_job(job["job_id"], S.CANCELLED, error="the condition disappeared before the heal started")
                self._group_outcome(job["payload"]["group_id"], job["payload"]["occurrence"])
        for pid in {self.store.incident(i).get("proposal_id") for i in iids} - {None, ""}:
            left = self.store.incidents("proposal_id=? AND status<>?", (pid, S.RESOLVED))
            if not left:
                self._supersede(pid, "the condition disappeared without the fix")

    def _offered(self, inc: dict) -> bool:
        """Does a change for this finding wait for a person: tested, or tried with an objection?"""
        if inc["status"] == S.PROPOSAL_READY:
            return True
        if inc["status"] != S.ESCALATED or not inc.get("proposal_id") or self.settings is None:
            return False
        from .healing.proposals import _read_index
        try:
            return (_read_index(self.settings).get(inc["proposal_id"]) or {}).get("status") == TRIED_VERDICT
        except (OSError, ValueError):
            return False

    def _supersede(self, proposal_id: str | None, reason: str) -> None:
        if not proposal_id or self.settings is None:
            return
        try:
            from .healing.proposals import supersede_proposal
            supersede_proposal(self.settings, proposal_id, reason)
        except (SystemExit, OSError, ValueError) as ex:
            self.log(f"lifecycle: could not supersede {proposal_id}: {ex}")

    # ================================================================== the treatment policy
    def decide(self, inc: dict) -> T.Decision:
        """What the workspace's treatment policy says for this incident (the defaults when the
        policy cannot be read: that is logged, and never guessed around)."""
        try:
            pol = T.load(self.contracts_dir.parent)
        except T.PolicyError as ex:
            self.log(f"lifecycle: the treatment policy is not valid, the defaults apply: {ex}")
            pol = T.Policy()
        return pol.decide(inc["check_id"], inc["source_id"], inc["severity"])

    def holds(self, inc: dict) -> bool:
        """Does an open incident of this kind hold the loads of its pipeline? What a person set
        decides; otherwise the workspace's hold list (a period that is missing, incomplete or stale)."""
        if inc["check_id"].startswith(WAREHOUSE_PREFIX):
            return True                       # a load must not build on a table known to be wrong
        if by_person(inc) or inc["check_id"].startswith(NEVER_HEALED_PREFIX):
            return False
        d = self.decide(inc)
        return d.treatment == T.BLOCK if d.explicit else self.policy.holds(inc["check_id"])

    def _by_policy(self, mine: list, gid: str, occ: int, pid: str, src: str, period: str, forced) -> tuple[list, list]:
        """Carry out the policy for the incidents of one pipeline and source period a person has
        set a treatment for. Returns (the incidents left to the usual path, the jobs queued)."""
        rest, jobs, evidence, contain = [], [], [], []
        for i in mine:
            d = self.decide(i)
            usual = (i["status"] != S.OPEN or by_person(i) or i["check_id"].startswith(NEVER_HEALED)
                     or i["incident_id"] in forced or d.treatment == T.PROPOSE
                     or not (d.explicit or d.treatment == T.ASK)
                     or (d.treatment == T.BLOCK and self.policy.holds(i["check_id"])))
            if usual:
                rest.append(i)
                continue
            iid, by = i["incident_id"], f"your treatment policy ({d.origin})"
            old = ignored_as(i)
            if old and d.treatment == T.ASK:
                # a column a person said to ignore, delivered under a slightly other name: their answer holds
                self.store.transition(iid, S.RESOLVED, f"recorded only: the column is “{old}”, which you chose to ignore, "
                                      "under another name; it goes on being ignored", severity="info",
                                      resolution=S.RECORDED, accepted_fingerprint=i["fingerprint"], needs_human=0)
                evidence.append(i)
                continue
            if d.treatment in (T.RECORD, T.NOTIFY):
                if i["severity"] != "info":
                    self.store.transition(iid, S.RESOLVED, f"recorded only: {by}", severity="info",
                                          resolution=S.RECORDED, accepted_fingerprint=i["fingerprint"], needs_human=0)
                else:
                    self.store.note(iid, f"recorded only: {by}")
                if d.treatment == T.NOTIFY:
                    self.notify(f"inc:{iid}", i["occurrence"], i, "you asked to be told about this at once",
                                "It was recorded and nothing else was done.")
                evidence.append(i)
            elif d.treatment == T.ASK:
                # it stays open and waits: nothing is held, nothing is healed, the system never closes it
                self.store.update_incident(iid, needs_human=1, reason=f"waiting for a person: {by} says to ask first")
                self.store.note(iid, f"waiting for a person: {by} says to ask first")
                self._own(self.store.incident(iid), "ask", d.decided())
                evidence.append(i)
            elif d.treatment == T.BLOCK:
                self.store.transition(iid, S.ESCALATED, f"the load is blocked until a person decides: {by}",
                                      needs_human=1)
                self._own(self.store.incident(iid), "block", d.decided())
                self.notify(f"inc:{iid}", i["occurrence"], i, "the load is blocked until you decide",
                            f"The pipeline {pid} does not load this data until you decide (your treatment policy).")
            elif d.treatment == T.QUARANTINE:
                contain.append((i, d))
        if contain:
            d = contain[0][1]
            batch = [i for i, _ in contain]
            jid = self.store.enqueue(
                "heal", {"group_id": gid, "occurrence": occ, "pipeline_id": pid, "source_id": src, "period": period,
                         "incident_ids": [i["incident_id"] for i in batch],
                         "occurrences": {i["incident_id"]: i["occurrence"] for i in batch}, "agent": False,
                         "policy_quarantine": {"max_fraction": {i["incident_id"]: (dd.max_fraction or T.DEFAULT_FRACTION)
                                                                for i, dd in contain}, "decided": d.decided()}},
                dedupe_key=f"heal:{gid}:{occ}:{pid}:policy",
                max_attempts=self.policy.heal_max_attempts, timeout_s=self.policy.heal_timeout_s)
            if jid:
                jobs.append(jid)
                for i in batch:
                    self.store.transition(i["incident_id"], S.HEAL_QUEUED,
                                          f"job {jid} queued: your treatment policy ({d.origin}) says to set the "
                                          "affected rows aside")
        if evidence and self.policy.triage and can_triage(evidence):
            self.store.enqueue(
                "heal", {"group_id": gid, "occurrence": occ, "pipeline_id": pid, "source_id": src, "period": period,
                         "incident_ids": [i["incident_id"] for i in evidence],
                         "occurrences": {i["incident_id"]: i["occurrence"] for i in evidence}, "agent": False,
                         "evidence_only": True},
                dedupe_key=f"evidence:{gid}:{occ}:{pid}", max_attempts=1, timeout_s=self.policy.heal_timeout_s)
        return rest, jobs

    def evidence_finished(self, job: dict, verdict: str | None, error: str = "") -> None:
        """An evidence job ended: what triage showed is noted on the incidents; no state changes
        (the policy already decided what happens)."""
        said = {NO_CHANGE_VERDICT: "checked: loading this data as delivered and with the deviation taken out gives "
                                   "exactly the same table",
                POLICY_VERDICT: "checked: it could not be shown that the load is unaffected"}.get(
            verdict or "", f"the check could not be run ({error or verdict})"[:300])
        with self.store.tx():
            for iid in job["payload"].get("incident_ids") or []:
                if self.store.incident(iid):
                    self.store.note(iid, said)
            self.store.finish_job(job["job_id"], S.SUCCEEDED if verdict else S.FAILED, {"verdict": verdict}, error)

    def policy_apply(self, proposal_id: str, policy: dict, busy: bool = False) -> bool:
        """Install a containment the treatment policy asked for: the person who set the policy is
        the one who decided (their standing decision), and it is logged as that."""
        from .healing.proposals import apply_proposal
        decided = policy.get("decided") or {}
        incs = self.store.incidents("proposal_id=? AND status=?", (proposal_id, S.PROPOSAL_READY))
        try:
            if busy:
                raise SystemExit("a pipeline is being generated right now")
            apply_proposal(self.settings, proposal_id, channel="policy", lifecycle=self, decided=decided)
        except (SystemExit, OSError, ValueError) as ex:
            for i in incs:
                self.store.note(i["incident_id"], "the rule your policy asks for is ready but was not installed "
                                                  f"automatically ({str(ex)[:200]}): approve or reject it yourself")
            return False
        for i in incs:
            self.store.note(i["incident_id"], f"installed under the standing treatment policy: decided by "
                                              f"{decided.get('decided_by', 'unknown')} via {decided.get('decided_via', 'policy')}")
        return True

    def notify(self, key: str, occurrence: int, inc: dict | None, why: str, did: str, **more) -> bool:
        """Decide an immediate plain-language email (delivered once, by the alerter)."""
        from . import plain as P
        payload = {"trigger": NOTICE, "why": why, "did": did, **more}
        if inc is not None:
            from . import names as N
            words = N.load(self.contracts_dir)
            payload.update(title=P.name(inc["check_id"]), seen=P.seen(inc, words), where=P.where(inc, words),
                           pipeline_id=inc["pipeline_id"], incident_id=inc["incident_id"],
                           link=f"/incident/{inc['incident_id']}", incidents=[])
        return self.store.add_alert_intent(f"notice:{key}", occurrence, "notice", NOTICE, payload)

    # ================================================================== alerts
    def _alert(self, gid: str, occ: int, stage: str, trigger: str, **extra) -> bool:
        incs = self.store.group_incidents(gid, occ)
        payload = {"group_id": gid, "occurrence": occ, "trigger": trigger, **extra,
                   "incidents": [{k: i[k] for k in ("incident_id", "pipeline_id", "source_id", "check_id", "severity",
                                                    "period", "status", "proposal_id", "reason")} for i in incs]}
        return self.store.add_alert_intent(gid, occ, stage, trigger, payload)

    def _group_outcome(self, gid: str, occ: int) -> None:
        """When every heal job of a group occurrence has ended: one alert for the group."""
        jobs = [j for j in self.store.jobs(kind="heal") if j["payload"].get("group_id") == gid
                and j["payload"].get("occurrence") == occ]
        if not jobs or any(j["status"] not in S.JOB_TERMINAL for j in jobs):
            return
        results = [j for j in jobs if j["status"] != S.CANCELLED]
        if not results:
            return                                  # everything resolved itself: nothing to tell
        verdicts = [(j["result"] or {}).get("verdict") or "FAILED" for j in results]
        told = [v for v in verdicts if v not in (NO_CHANGE_VERDICT, POLICY_VERDICT, EVENT_VERDICT)]
        if not told:
            # nothing to tell about a "no change needed"; a policy escalation alerts like one made
            # without a job: only when the pipeline is broken (a critical incident)
            if any(i["severity"] == "critical" and i["status"] == S.ESCALATED
                   for i in self.store.group_incidents(gid, occ)):
                self._alert(gid, occ, "raised", BROKE)
            return
        trigger = STAGED if all(v == READY_VERDICT for v in told) else HUMAN
        self._alert(gid, occ, "healed", trigger,
                    heals=[{"pipeline_id": j["payload"].get("pipeline_id"), "verdict": v,
                            "proposal_id": (j["result"] or {}).get("proposal_id"), "error": j.get("error") or ""}
                           for j, v in zip(results, verdicts)])

    # ================================================================== healing
    def _targets(self, job: dict, states) -> list:
        """The job's incidents that are still the occurrence it was queued for."""
        occs = job["payload"].get("occurrences") or {}
        out = []
        for iid in job["payload"].get("incident_ids") or []:
            inc = self.store.incident(iid)
            if inc and inc["status"] in states and inc["occurrence"] == occs.get(iid, inc["occurrence"]):
                out.append(inc)
        return out

    def heal_started(self, job: dict) -> list:
        """heal_queued -> healing. Returns the incident ids to heal (empty: nothing left to do)."""
        with self.store.tx():
            targets = self._targets(job, (S.HEAL_QUEUED, S.HEALING))
            for inc in targets:
                self.store.transition(inc["incident_id"], S.HEALING, f"heal job {job['job_id']} "
                                      f"(attempt {job['attempts']} of {job['max_attempts']})")
            return [i["incident_id"] for i in targets]

    def heal_finished(self, job: dict, proposal_id: str | None, verdict: str, events: set = frozenset()) -> None:
        """The heal ended with a verdict: the job succeeds, its incidents move on, the group may alert.
        ``events``: the incidents of which every row is an event a business rule reports; they end as that,
        whatever the verdict on the others."""
        to, human, why = {
            READY_VERDICT: (S.PROPOSAL_READY, 0, "a fix is staged for approval"),
            ESCALATED_VERDICT: (S.ESCALATED, 1, "the healing agent escalated: a human must decide"),
            TRIED_VERDICT: (S.ESCALATED, 1, "a change was tried in the test area, and there is an objection to it: a person must decide"),
        }.get(verdict, (S.HEAL_FAILED, 1, f"the heal did not produce an approvable fix ({verdict})"))
        if job["payload"].get("policy_quarantine") and verdict != READY_VERDICT:
            human, why = 1, ("your treatment policy says to set the affected rows aside, but that could not be done "
                             f"safely ({verdict}): a person has to decide")
            to = S.ESCALATED if verdict in (ESCALATED_VERDICT, TRIED_VERDICT) else to
        with self.store.tx():
            targets = self._targets(job, (S.HEALING, S.HEAL_QUEUED))
            for inc in targets if verdict != EVENT_VERDICT else []:
                if inc["incident_id"] in events and not by_person(inc) and not self.owned(inc):
                    self._is_event(inc)
            targets = self._targets(job, (S.HEALING, S.HEAL_QUEUED))
            if verdict == NO_CHANGE_VERDICT and targets and all(by_person(i) or self.owned(i) for i in targets):
                # a person reported it, or asked for another treatment: "nothing to change" is the
                # agent's recommendation, not an ending
                for inc in targets:
                    self.store.transition(inc["incident_id"], S.ESCALATED,
                                          ("reported by a person" if by_person(inc) else ASKED_REASON)
                                          + ": the agent recommends no change "
                                          f"({proposal_id or 'no record'}); only a person closes it",
                                          needs_human=1, proposal_id=proposal_id)
                self.store.finish_job(job["job_id"], S.SUCCEEDED, {"proposal_id": proposal_id, "verdict": ESCALATED_VERDICT,
                                                                    "recommendation": NO_CHANGE_VERDICT})
                self._group_outcome(job["payload"]["group_id"], job["payload"]["occurrence"])
                return
            for inc in targets:
                if verdict == NO_CHANGE_VERDICT:
                    self._no_change(inc, proposal_id)
                elif verdict == EVENT_VERDICT:
                    self._is_event(inc)
                elif verdict == POLICY_VERDICT:
                    self.store.transition(inc["incident_id"], S.ESCALATED, POLICY_REASON
                                          + " (triage could not show that nothing needs to change)", needs_human=1)
                else:
                    self.store.transition(inc["incident_id"], to, f"{why} ({proposal_id or 'no proposal'})",
                                          needs_human=human, proposal_id=proposal_id)
            self.store.finish_job(job["job_id"], S.SUCCEEDED, {"proposal_id": proposal_id, "verdict": verdict})
            self._group_outcome(job["payload"]["group_id"], job["payload"]["occurrence"])

    def _is_event(self, inc: dict) -> None:
        self.store.transition(inc["incident_id"], S.RESOLVED, "recorded only: every flagged row is an event one of "
                              "your business rules reports; the data is right and is not changed",
                              severity="info", resolution=S.RECORDED, accepted_fingerprint=inc["fingerprint"], needs_human=0)

    def _no_change(self, inc: dict, proposal_id: str | None) -> None:
        """Close an incident as "no change needed": resolved, informational, no alert. The same
        evidence never reopens it; changed evidence is a new occurrence and is triaged again."""
        how = ("the agent found nothing to change and the unpatched pipeline passes every check"
               if proposal_id else "triage: the unpatched pipeline builds the same table from all the files with and "
                                   "without the deviation")
        self.store.transition(inc["incident_id"], S.RESOLVED, f"no change needed ({how})", severity="info",
                              resolution=S.NO_CHANGE, accepted_fingerprint=inc["fingerprint"], needs_human=0,
                              proposal_id=proposal_id)
        how = ("the agent found nothing to change" if proposal_id else
               "compared without an agent: the table is the same with and without it")
        self._normal(inc, SYSTEM, how)
        self._explained(inc, how, proposal_id)

    def _explained(self, inc: dict, how: str, proposal_id: str | None) -> None:
        """What only a person can call fine is kept with its explanation (normal.py: explain)."""
        from . import normal
        from .detection import kinds
        if kinds.answerable(inc["check_id"]) and not kinds.itself(inc["check_id"]):
            try:
                normal.explain(self.root, inc, how, proposal_id)
            except OSError as ex:
                self.log(f"incident {inc['incident_id']}: its explanation is not written down: {ex}")

    def _known_already(self, incs: list) -> list:
        """The incidents of a pass that an earlier explanation does not cover; the others are closed with it, and
        cost no agent run. They stay in the list with what was said, and a person can say that they are fine."""
        from . import normal
        left = []
        for inc in incs:
            rec = normal.explained_before(self.root, inc) if inc["status"] == S.OPEN and not inc.get("backlog") else None
            if rec is None:
                left.append(inc)
                continue
            self.store.transition(inc["incident_id"], S.RESOLVED, f"no change needed: the same as in {rec['period']}, where "
                                  f"{rec['how']}", severity="info", resolution=S.NO_CHANGE, accepted_fingerprint=inc["fingerprint"],
                                  needs_human=0, proposal_id=rec.get("proposal"))
        return left

    def fine_from_now_on(self, incident_id: str, note: str, decided: dict | None = None, only=None) -> dict:
        """A person says that what a closed finding showed is fine: later deliveries with the same are quiet."""
        from . import normal
        inc = self._mine(incident_id)
        if inc["status"] != S.RESOLVED or not normal.covers(inc):
            raise ValueError(f"{incident_id} is not a closed finding an answer could cover")
        text = " ".join(str(note or "").split())
        self._normal(inc, (decided or {}).get("decided_by") or "unknown", "said to be fine" + (f": {text}" if text else ""), only)
        self.store.note(incident_id, self._said("this is fine from now on: said by", decided, text))
        return self.store.incident(incident_id)

    def _normal(self, inc: dict, by: str, how: str, only=None) -> None:
        """The delivery of a closed finding is normal for its check from now on (brief X8, D2): written where
        the Rules page and the decision record show it, and where it can be taken back."""
        from . import normal
        from .detection import kinds
        if by == SYSTEM and normal.subject(inc["check_id"]) != normal.LAYOUT and not kinds.itself(inc["check_id"]):
            return                          # for this kind only a person's word holds for later deliveries
        try:
            files = [f.split("#", 1)[0] for f in json.loads(inc.get("affected_files_json") or "[]")]
            shas = {r["rel"]: r["sha"] for r in self.store.query("SELECT rel, sha FROM files")} if files else {}
            if normal.accept(self.root, inc, by, how, {f: shas.get(f) for f in files}, only) is not None:
                self.log(f"incident {inc['incident_id']}: {inc['check_id']} of {inc['source_id']} {inc['period']} counts as "
                         f"normal from now on (Rules page, to undo)")
        except OSError as ex:
            self.log(f"incident {inc['incident_id']}: not written to the list of what is normal: {ex}")

    def _expected(self, incs: list, proposal_id: str, taken_back: str = "", fixed: bool = True) -> None:
        """What an approved change was made for is expected in the files after it, and is not reported for them
        every day: the layout of the file it reads (brief X9, A6), and, of a fix, the type and the spelling of the
        values it handles (detection/kinds.py, ``after``). Rows a change only sets aside stay a finding. Taken back
        when the change does not hold."""
        from . import normal
        from .detection import kinds
        seen = list({(i["source_id"], i["period"]): {**i, "check_id": normal.LAYOUT} for i in incs
                     if i["check_id"].startswith("schema.")}.values())
        seen += [i for i in incs if fixed and kinds.expected_after(i["check_id"]) and normal.subject(i["check_id"]) != normal.LAYOUT]
        seen += self._new_words(incs, proposal_id) if fixed else []
        for inc in seen:
            if not taken_back:
                self._normal(inc, normal.CHANGE, f"the change that reads this file was approved ({proposal_id})")
                continue
            k = normal.key(inc["source_id"], inc["check_id"], inc["period"])
            if proposal_id and proposal_id in str((normal.active(self.root).get(k) or {}).get("how")):
                normal.undo(self.root, k, f"the system: {taken_back}"[:200])

    def _new_words(self, incs: list, proposal_id: str) -> list:
        """A renamed column whose few values are written with other words from now on, as the approved change states it:
        those words are values of the column for every check of its values."""
        folder = getattr(self.settings, "proposals_dir", None)
        try:
            mapped = json.loads((Path(folder) / proposal_id / "validation.json").read_text())["proofs"]["mapped"]
        except (OSError, ValueError, KeyError, TypeError):
            return []
        out = []
        for p in mapped.values():
            inc = next((i for i in incs if i["source_id"] == p.get("source")), None)
            if inc is not None and p.get("ok") and p.get("words"):
                out.append({**inc, "check_id": f"referential.unknown_value:{p['column']}",
                            "observed_json": S._dump({"row_rule": {"rule": "orphan", "column": p["column"], "values": p["words"]}})})
        return out

    def not_normal(self, key: str, by: str) -> dict:
        """A person takes one back: the limit is as before, and the finding it closed may be raised again by
        the next check of the file (its evidence is no longer accepted)."""
        from . import normal
        rec = normal.active(self.root).get(key) or {}
        out = normal.undo(self.root, key, by)
        inc = self.store.incident(rec["incident"]) if rec.get("incident") else None
        if inc and inc["status"] == S.RESOLVED:
            self.store.update_incident(inc["incident_id"], accepted_fingerprint=None)
            self.store.note(inc["incident_id"], f"{by} took back that this is normal: the next check may raise it again")
        return out

    def manual_result(self, incident_ids: list, proposal_id: str | None, verdict: str) -> None:
        """A heal a person ran by hand (`pa heal heal`): the same transitions, no queue, no alert."""
        to, human = {READY_VERDICT: (S.PROPOSAL_READY, 0), ESCALATED_VERDICT: (S.ESCALATED, 1), TRIED_VERDICT: (S.ESCALATED, 1)}.get(
            verdict, (S.HEAL_FAILED, 1))
        with self.store.tx():
            for iid in incident_ids:
                inc = self.store.incident(iid)
                if inc and inc["status"] != S.RESOLVED and verdict == NO_CHANGE_VERDICT:
                    self._no_change(inc, proposal_id)
                elif inc and inc["status"] != S.RESOLVED:
                    self.store.transition(iid, to, f"healed by hand: {verdict} ({proposal_id})",
                                          needs_human=human, proposal_id=proposal_id, backlog=0)

    def heal_crashed(self, job: dict, error: str, interrupted: bool = False, again: bool = True) -> bool:
        """The heal ended without a verdict (crash, timeout, service stopped). Retried while attempts
        remain (True); otherwise the incidents need a human (False). ``again``: False for a repair whose time was
        up: the same work takes the same time, and would spend another run of the agent on it."""
        with self.store.tx():
            job = self.store.job(job["job_id"])
            alike = bool(not interrupted and job.get("error") and _same_error(job["error"], error))   # it would only end the same way
            if again and job["attempts"] < job["max_attempts"] and not alike:
                for inc in self._targets(job, (S.HEALING,)):
                    self.store.transition(inc["incident_id"], S.HEAL_QUEUED,
                                          f"heal {'interrupted' if interrupted else 'crashed'}; it will be retried: {error}"[:300])
                self.store.requeue(job["job_id"], error)
                return True
            for inc in self._targets(job, (S.HEALING, S.HEAL_QUEUED)):
                self.store.transition(inc["incident_id"], S.HEAL_FAILED,
                                      (f"the heal crashed {_count(job['attempts'], 'time')}: {error}" if again else
                                       f"the repair was stopped: {error}")[:300], needs_human=1)
            self.store.finish_job(job["job_id"], S.FAILED, {"verdict": "FAILED"}, error)
            self._group_outcome(job["payload"]["group_id"], job["payload"]["occurrence"])
            return False

    def heal_interrupted(self, job: dict) -> None:
        """The service stopped while the heal ran: queued again; the interrupted attempt is not
        counted against the heal's allowed attempts."""
        with self.store.tx():
            for inc in self._targets(job, (S.HEALING,)):
                self.store.transition(inc["incident_id"], S.HEAL_QUEUED, "heal interrupted by a service stop; queued again")
            self.store.update_job(job["job_id"], status=S.QUEUED, attempts=max(0, job["attempts"] - 1),
                                  owner_pid=None, child_pid=None, error="interrupted by a service stop")

    # ================================================================== human decisions
    def rejected(self, proposal_id: str, reason: str = "", tried: bool = False) -> list:
        """A human rejected the proposal: its incidents stay open, marked as needing a human."""
        out = []
        with self.store.tx():
            for inc in self.store.incidents("proposal_id=? AND status<>?", (proposal_id, S.RESOLVED)):
                if inc["status"] == S.PROPOSAL_READY or (tried and inc["status"] == S.ESCALATED):
                    self.store.transition(inc["incident_id"], S.OPEN,
                                          f"proposal {proposal_id} rejected" + (f": {reason}" if reason else ""),
                                          needs_human=1)
                else:
                    self.store.update_incident(inc["incident_id"], needs_human=1)
                out.append(inc["incident_id"])
        return out

    def worked_out_again(self, proposal_id: str, why: str, decided: dict | None = None) -> list:
        """A person approved a change that no longer fits the table, because another one was approved in between: the
        same is asked of the agent once more, for the table as it is now, in the words it was asked in before. Returns
        the heal jobs ([]: no finding waits for this change)."""
        incs = [i for i in self.store.incidents("proposal_id=? AND status<>?", (proposal_id, S.RESOLVED)) if self._offered(i)]
        if not incs:
            return []
        own = next((o for i in incs if (o := self.owned(i)) and o.get("instruction")), {})
        self._supersede(proposal_id, f"another change was approved before it, and the two do not fit together: {why}"[:400])
        with self.store.tx():
            for i in incs:
                self.store.transition(i["incident_id"], S.OPEN, "approved, but the table had been changed in between; it is worked "
                                      "out again", needs_human=1)
        text = own.get("instruction") or "Handle what was found as the change did that a person approved."
        out = self.treat_differently(incs[0]["incident_id"], text if AGAIN in text else f"{text} {AGAIN}", decided,
                                     pressed=own.get("pressed") or "Approve", tables=own.get("tables"))
        return out["heal_jobs"]

    def applied(self, proposal_id: str, pipeline_id: str, pending: bool = False, also=(),
                installed: bool = False, fixed: bool = True) -> str | None:
        """A human approved and the change is installed: proposal_ready -> applied, and a verify job.
        ``also``: the other pipelines the change is for (they load again after the first).
        ``pending``: the change is "contain pending confirmation" (verified, the incident waits).
        ``installed``: the caller just put the change in place, so it is confirmed also when no finding on
        record waits for it. Without it, a proposal no finding waits for changes nothing. ``fixed``: the change
        handles what was found, and does not only set rows aside."""
        with self.store.tx():
            incs = self.store.incidents("proposal_id=? AND status IN (?,?)", (proposal_id, S.PROPOSAL_READY, S.ESCALATED))
            if not incs and not installed:
                return None
            for inc in incs:
                self.store.transition(inc["incident_id"], S.APPLIED, f"proposal {proposal_id} approved and installed",
                                      confirmed=1)
            self._expected(incs, proposal_id, fixed=fixed and not pending)
            return self.store.enqueue(
                "verify", {"proposal_id": proposal_id, "pipeline_id": pipeline_id,
                           "incident_ids": [i["incident_id"] for i in incs],
                           "occurrences": {i["incident_id"]: i["occurrence"] for i in incs},
                           "units": sorted({(i["source_id"], i["period"]) for i in incs}), "pending": bool(pending),
                           "case_units": CS.other_units(self.store, incs), "also": list(also)},
                dedupe_key=f"verify:{proposal_id}", max_attempts=2, timeout_s=self.policy.verify_timeout_s)

    def verify_started(self, job: dict) -> list:
        with self.store.tx():
            targets = self._targets(job, (S.APPLIED, S.VERIFYING))
            for inc in targets:
                self.store.transition(inc["incident_id"], S.VERIFYING, f"verify job {job['job_id']}")
            return [i["incident_id"] for i in targets]

    def verify_finished(self, job: dict, ok: bool, detail: str, stays: dict | None = None) -> None:
        """verifying -> resolved (fix_verified) when the Airflow run and the periods are clean,
        else back to open, needing a human, with one "needs a human" alert. ``stays``: {(source, check): why}
        the approved proposal said would still be there: the change holds, the finding stays a person's."""
        with self.store.tx():
            targets = self._targets(job, (S.VERIFYING, S.APPLIED))
            for inc in targets:
                if ok and by_person(inc) and not (json.loads(inc["observed_json"] or "{}") or {}).get("source_change"):
                    from . import plain as P
                    self.store.transition(inc["incident_id"], S.OPEN, f"{P.CONFIRMED}{detail}; reported by a person: "
                                          "only a person closes it", needs_human=1)
                elif ok and job["payload"].get("pending"):
                    self.store.transition(inc["incident_id"], S.CONTAINED, f"{PENDING_REASON} (verified: {detail})"[:400],
                                          needs_human=1)
                elif ok and (inc["source_id"], inc["check_id"]) in (stays or {}):
                    self.store.transition(inc["incident_id"], S.ESCALATED, "the approved change is in place and holds; "
                                          f"{stays[(inc['source_id'], inc['check_id'])]}"[:600], needs_human=1)
                elif ok:
                    self.store.transition(inc["incident_id"], S.RESOLVED, f"fix verified: {detail}",
                                          resolution=S.FIXED, accepted_fingerprint=inc["fingerprint"], needs_human=0)
                else:
                    self.store.transition(inc["incident_id"], S.OPEN, f"verification failed: {detail}"[:400],
                                          needs_human=1)
            self.store.finish_job(job["job_id"], S.SUCCEEDED if ok else S.FAILED,
                                  {"verified": ok, "detail": detail}, "" if ok else detail)
            if not ok and not targets and job["payload"].get("pipeline_id"):
                self.unconfirmed(job["payload"]["pipeline_id"], str(job["payload"].get("proposal_id") or ""),
                                 f"verify__{job['payload'].get('proposal_id')}__{job['attempts']}", detail)
            if not ok:
                self._expected(targets, str(job["payload"].get("proposal_id") or ""), "the approved change did not hold")
                for gid, occ in sorted({(i["group_id"], i["group_occurrence"]) for i in targets if i["group_id"]}):
                    self._alert(gid, occ, "verified", HUMAN, detail=detail,
                                proposal_id=job["payload"].get("proposal_id"))

    # ================================================================== a person's other decisions
    def report(self, pipeline_id: str, source_id: str, period: str, text: str, files=(), decided: dict | None = None,
               marks: dict | None = None) -> str:
        """A person raises an incident no check raised. It goes through the normal queue (the agent
        diagnoses and recommends, unless policy or a held load keeps it from the agent) and is never
        closed by the system: not by triage, not by "no change", not by a verified fix, not by a
        detection pass. Only `resolve_reported` closes it."""
        decided = decided or {}
        text = " ".join(str(text or "").split())
        if not text:
            raise ValueError("a report needs its text: what the person saw")
        if source_id not in source_pipelines(self.contracts_dir) or pipeline_id not in source_pipelines(
                self.contracts_dir)[source_id]:
            raise ValueError(f"pipeline {pipeline_id} does not read a source {source_id}")
        who = decided.get("decided_by", "unknown")
        observed = {"report": text, "reported_by": who, "reported_via": decided.get("decided_via", "unknown"),
                    "reported_at": decided.get("decided_at"), **(marks or {})}
        fp = S.evidence_fingerprint({}, {"report": text, "at": decided.get("decided_at")})
        with self.store.tx():
            cur = next(iter(self.store.incidents("pipeline_id=? AND source_id=? AND period=? AND check_id=?",
                                                 (pipeline_id, source_id, period, PERSON_CHECK))), None)
            # what the owner says of a source takes the place of what they said of it before, unless that is being worked on
            again = (cur is not None and (marks or {}).get("source_change") and (json.loads(cur["observed_json"] or "{}") or {}).get("source_change")
                     and (cur["status"] in (S.OPEN, S.PROPOSAL_READY, S.ESCALATED)))
            if again:
                if self._offered(cur):
                    self._supersede(cur.get("proposal_id"), f"{who} said it anew")
            elif cur is not None and cur["status"] != S.RESOLVED:
                raise ValueError(f"a report for this pipeline, source and period is still open ({cur['incident_id']})")
            if cur is not None:
                self._new_occurrence(cur, fp, dict(severity="warn", expected_json=cur["expected_json"],
                                                   observed_json=S._dump(observed),
                                                   affected_files_json=S._dump(sorted(files))),
                                     False, f"reported again by {who}")
                iid = cur["incident_id"]
            else:
                iid = self.store.insert_incident(
                    pipeline_id=pipeline_id, source_id=source_id, check_id=PERSON_CHECK, period=period, severity="warn",
                    check_family=PERSON_FAMILY, expected={"note": "reported by a person; no check fired"},
                    observed=observed, files=files, fingerprint=fp, reason=f"reported by {who}")
            self._after_raise({(source_id, period): [iid]}, PassSummary())
        self.publish_holds()
        return iid

    def resolve_reported(self, incident_id: str, note: str = "", decided: dict | None = None) -> dict:
        """The person closes an incident a person reported."""
        inc = self._mine(incident_id)
        if not (by_person(inc) or self.owned(inc)):
            raise ValueError(f"{incident_id} was raised by a check, not reported by a person: it resolves when "
                             "the condition is gone or a fix is verified")
        if inc["status"] == S.RESOLVED:
            raise ValueError(f"{incident_id} is already resolved")
        if inc["status"] in (S.HEAL_QUEUED, S.HEALING, S.APPLIED, S.VERIFYING):
            raise ValueError(f"{incident_id} is {inc['status']}: wait for that to end")
        with self.store.tx():
            if self._offered(inc):
                self._supersede(inc.get("proposal_id"), "the person who reported the incident closed it")
            self.store.transition(incident_id, S.RESOLVED, self._said("closed by", decided, note),
                                  resolution=S.BY_PERSON, needs_human=0,
                                  # a check's finding a person closed is not raised again on the same evidence
                                  accepted_fingerprint=None if by_person(inc) else inc["fingerprint"])
        return self.store.incident(incident_id)

    def close_with_note(self, incident_id: str, note: str, decided: dict | None = None, only=None) -> dict:
        """A person closes an incident with a note (brief X2): nothing is changed in any pipeline or
        table; the same evidence does not raise it again. Refused where person_can says why. What the answer covers
        of later deliveries is written down (normal.py); ``only``: the values the person said are fine, when not all
        of them are -- the others are raised by the next check."""
        inc = self._mine(incident_id)
        why_not = person_can(inc, self.owned(inc))["close"]       # first, always: never a way round a decision
        if why_not:
            raise ValueError(f"{incident_id} cannot be closed here: {why_not}")
        if by_person(inc) or self.owned(inc):
            return self.resolve_reported(incident_id, note, decided)
        text = " ".join(str(note or "").split())
        if not text:
            raise ValueError("say why it can be closed: the note is kept in the decision record")
        if self._offered(inc):
            self._supersede(inc.get("proposal_id"), "a person closed the finding")
        with self.store.tx():
            self.store.transition(incident_id, S.RESOLVED, self._said("closed with a note by", decided, text),
                                  resolution=S.BY_PERSON, needs_human=0, accepted_fingerprint=inc["fingerprint"])
        self._normal(inc, (decided or {}).get("decided_by") or "unknown", "closed with a note: " + text, only)
        return self.store.incident(incident_id)

    def close_case(self, case_id: str, note: str, decided: dict | None = None) -> dict:
        """Close every finding of a case with one note. One that is owed a decision of its own (rows set aside, a new
        column, a change that waits for review) is left as it is and named: {"closed": [..], "left": {finding: why}}."""
        if not " ".join(str(note or "").split()):
            raise ValueError("say why the case can be closed: the note is kept in the decision record")
        out = {"case_id": case_id, "closed": [], "left": {}}
        for inc in CS.members(self.store, case_id):
            if inc["status"] == S.RESOLVED:
                continue
            why_not = person_can(inc, self.owned(inc))["close"]
            if why_not:
                out["left"][inc["incident_id"]] = why_not
            else:
                self.close_with_note(inc["incident_id"], note, decided)
                out["closed"].append(inc["incident_id"])
        if not out["closed"]:
            raise ValueError("nothing in this case can be closed here: " + ("; ".join(sorted(set(out["left"].values()))) or
                                                                         "everything in it is closed already"))
        return out

    def set_files_aside(self, incident_id: str, note: str, decided: dict | None = None, like: bool = False) -> list:
        """The owner says that the files of this finding are not for the tables (ledger.py): they are written down
        as set aside, and the finding is closed. ``like``: and every later file named like them."""
        inc = self._mine(incident_id)
        if inc["check_id"] != LEDGER.CHECK or inc["status"] == S.RESOLVED:
            raise ValueError(f"{incident_id} is not about files that belong nowhere")
        by, files = (decided or {}).get("decided_by") or "unknown", _files(inc)
        why = " ".join(str(note or "").split())
        LEDGER.set_aside(self.root, files, by, why, like=like)
        with self.store.tx():
            self.store.transition(incident_id, S.RESOLVED, self._said(
                f"{_count(len(files), 'file')} set aside" + (", and every later one named like them," if like else "") + " by", decided, why),
                resolution=S.BY_PERSON, needs_human=0, accepted_fingerprint=inc["fingerprint"])
        return files

    def files_taken_back(self, key: str, decided: dict | None = None) -> dict:
        """The owner takes a set-aside back: the files are looked at again at the next check, and are told again
        if they still belong nowhere."""
        rec = LEDGER.take_back(self.root, key, (decided or {}).get("decided_by") or "unknown")
        with self.store.tx() as con:
            for inc in self.store.incidents("check_id=? AND status=?", (LEDGER.CHECK, S.RESOLVED)):
                self.store.update_incident(inc["incident_id"], accepted_fingerprint=None)
            con.execute("DELETE FROM units WHERE period=?", (LEDGER.PERIOD,))
        return rec

    def reopen(self, incident_id: str, note: str = "", decided: dict | None = None) -> dict:
        """A person opens a closed finding again (brief X9, E2): it waits for them, nothing is started by it, and
        what its closing had made normal for the check is taken back."""
        from . import normal
        from .plain import OPENED_AGAIN
        inc = self._mine(incident_id)
        why_not = person_can_also(inc, self.owned(inc))["reopen"]
        if why_not:
            raise ValueError(f"{incident_id} cannot be opened again: {why_not}")
        by = (decided or {}).get("decided_by") or "unknown"
        with self.store.tx():
            self.store.transition(incident_id, S.OPEN, self._said(OPENED_AGAIN, decided, note), needs_human=1, backlog=0,
                                  resolution=None, accepted_fingerprint=None, resolved_at=None, proposal_id=None)
            self._own(self.store.incident(incident_id), "ask", decided, opened_again=True)
        for k, rec in normal.active(self.root).items():
            if rec.get("incident") == incident_id:
                normal.undo(self.root, k, by)
                self.store.note(incident_id, "what its closing had made normal is taken back")
        return self.store.incident(incident_id)

    def leave_out(self, incident_id: str, asked: dict, decided: dict | None = None) -> dict:
        """A person named rows of one file to leave out (healing/leave_out.py made ``asked``): the change is
        prepared and proven without an agent, and waits for approval like any other."""
        inc = self._mine(incident_id)
        why_not = person_can_also(inc, self.owned(inc))["leave_out"]
        if why_not:
            raise ValueError(f"no rows can be left out for {incident_id}: {why_not}")
        jobs, said = [], self._said(f"leave out {len(asked['rows'])} row(s) of {asked['file']}: chosen by", decided, asked.get("note") or "")
        if self._offered(inc):
            self._supersede(inc.get("proposal_id"), "a person named rows to leave out instead")
        with self.store.tx():
            self.store.update_incident(incident_id, occurrence=inc["occurrence"] + 1, needs_human=0, backlog=0, proposal_id=None,
                                       **({"severity": "warn"} if inc["severity"] == "info" else {}))
            self.store.note(incident_id, said)
            cur = self.store.incident(incident_id)
            self._own(cur, "instruction", decided, instruction=asked["said"], pressed="Leave out rows")
            gid, occ = self.store.bump_group(cur["source_id"], cur["period"])
            self.store.update_incident(incident_id, group_id=gid, group_occurrence=occ)
            jid = self.store.enqueue(
                "heal", {"group_id": gid, "occurrence": occ, "pipeline_id": cur["pipeline_id"], "source_id": cur["source_id"],
                         "period": cur["period"], "incident_ids": [incident_id], "agent": False,
                         "occurrences": {incident_id: cur["occurrence"]}, "leave_out": asked},
                dedupe_key=f"heal:{gid}:{occ}:{cur['pipeline_id']}:rows",
                max_attempts=self.policy.heal_max_attempts, timeout_s=self.policy.heal_timeout_s)
            if jid:
                jobs.append(jid)
                self.store.transition(incident_id, S.HEAL_QUEUED, f"job {jid} queued: the rows a person named are left out and "
                                      "the change is tried")
        return {"incident": self.store.incident(incident_id), "heal_jobs": jobs}

    # ---- a new column: a person decides (healing/column.py)
    def new_column(self, incident_id: str) -> tuple[dict, str]:
        """(the incident, the column) of a new-column finding that waits for a person's decision."""
        inc = self._mine(incident_id)
        kind, _, col = inc["check_id"].partition(":")
        if kind != NEW_COLUMN or not col:
            raise ValueError(f"{incident_id} is not about a new column")
        if inc["status"] == S.RESOLVED:
            raise ValueError(f"{incident_id} is already closed")
        if inc["status"] in (S.HEAL_QUEUED, S.HEALING, S.APPLIED, S.VERIFYING, S.PROPOSAL_READY):
            raise ValueError(f"{incident_id} is {inc['status']}: a decision about it is already being carried out")
        return inc, col

    def new_columns_of(self, case_id: str) -> list:
        """The new-column findings of a case that wait for a person, one list of ids for each pipeline and source."""
        out: dict = {}
        for i in CS.members(self.store, case_id):
            try:
                self.new_column(i["incident_id"])
            except (KeyError, ValueError):
                continue
            out.setdefault((i["pipeline_id"], i["source_id"]), []).append(i["incident_id"])
        return list(out.values())

    def column_tables(self, inc: dict) -> list:
        """The pipelines whose tables could take a new column: all that read its source and do not leave this
        column out already."""
        return self.readers(inc)

    def load_column(self, incident_id: str, decided: dict | None = None, tables=None) -> dict:
        """"Load it": the agent proposes adding the column through contract, pipeline and
        destination; a person approves the proposal like any other. ``tables``: the pipelines whose tables
        take it. With several tables of one source a person is asked which (the pages and ``pa`` pass what they
        said, an empty list when nothing: refused); a caller that knows of no choice (None) means the table the
        finding was raised for."""
        inc, col = self.new_column(incident_id)
        could = self.column_tables(inc)
        tables = [inc["pipeline_id"]] if tables is None else list(dict.fromkeys(t for t in tables if t))
        if not tables and len(could) > 1:
            raise ValueError(f"{len(could)} tables read this source: say which of them should have the column {col} "
                             f"({', '.join(could)})")
        strange = [t for t in tables if t not in could]
        if strange:
            raise ValueError(f"{', '.join(strange)} does not read this source (these do: {', '.join(could)})")
        tables = tables or could
        others = [t for t in could if t not in tables]
        self._own(inc, "ask", decided)                    # so a finding that was only recorded can be sent on too
        return self.treat_differently(
            incident_id,
            f"Load the new column `{col}` of source `{inc['source_id']}`: declare it in the contract, carry it "
            f"through the pipeline and add it to the destination table of {' and of '.join(tables)}, with the values "
            "exactly as delivered. " + (f"The table of {' and of '.join(others)} does not get it and stays as it is. " if others else "") + "Files "
            "delivered before the column appeared do not have it: for their rows the column is empty, and that must "
            "not be raised as a missing column. Change nothing else about the table.", decided,
            pressed=f"Load it (the new column {col})", tables=tables)

    def column_ignored(self, incident_id: str, decided: dict | None = None, detail: str = "") -> dict:
        """"Ignore it" was carried out (healing/column.py recorded the column in the contract as
        known and ignored): the incident is closed by that person's decision."""
        inc, col = self.new_column(incident_id)
        with self.store.tx():
            self.store.transition(incident_id, S.RESOLVED,
                                  (self._said(f"the column {col} is known and not loaded: decided by", decided)
                                   + (f" ({detail})" if detail else ""))[:500],
                                  resolution=S.BY_PERSON, accepted_fingerprint=inc["fingerprint"], needs_human=0)
        return self.store.incident(incident_id)

    def rule_answered(self, pipeline_id: str, rule: str, words: str, what: str, decided: dict | None = None, note: str = "") -> list:
        """A person confirmed an assumed rule or took it away (assumed.py): the finding about it is closed by that."""
        from .assumed import FINDING, RIGHT
        said = f"the rule “{words}” is right: said by" if what == RIGHT else f"the rule “{words}” was taken away, its rows are real: said by"
        hit = self.store.incidents("pipeline_id=? AND check_id=? AND status<>?", (pipeline_id, f"{FINDING}:{rule}", S.RESOLVED))
        for inc in hit:
            if self._offered(inc):
                self._supersede(inc.get("proposal_id"), "a person answered the finding")
            with self.store.tx():
                self.store.transition(inc["incident_id"], S.RESOLVED, self._said(said, decided, note)[:500], resolution=S.BY_PERSON,
                                      accepted_fingerprint=inc["fingerprint"], needs_human=0)
        return [i["incident_id"] for i in hit]

    def heal_this(self, incident_id: str, decided: dict | None = None) -> dict:
        """A person sends a backlog incident (found when its source was first evaluated, so never
        healed or alerted), or one escalated only because the load was held then, through the
        normal queue: grouped, triaged, healed by policy, alerted, like one a pass has just raised."""
        inc = self._mine(incident_id)
        waited = ((inc["status"] == S.ESCALATED and inc["reason"] == HELD_REASON)
                  or (inc["status"] in (S.OPEN, S.ESCALATED) and (self.owned(inc) or {}).get("why") in ("ask", "block")))
        if not ((inc["backlog"] and inc["status"] == S.OPEN) or waited):
            raise ValueError(f"{incident_id} is not a backlog incident waiting for a decision "
                             f"(status {inc['status']}{'' if inc['backlog'] else ', not backlog'})")
        if inc["severity"] not in ("warn", "critical") or inc["check_id"].startswith(NEVER_HEALED):
            raise ValueError(f"{incident_id} ({inc['check_id']}, {inc['severity']}) is not something a heal can change")
        out = PassSummary()
        with self.store.tx():
            self.store.transition(incident_id, S.OPEN, self._said("heal this: chosen by", decided), backlog=0,
                                  needs_human=0)
            if inc["status"] == S.OPEN:               # no state change to record: the decision is still logged
                self.store.note(incident_id, self._said("heal this: chosen by", decided))
            self._after_raise({(inc["source_id"], inc["period"]): [incident_id]}, out, forced={incident_id})
        self.publish_holds()
        return {"incident": self.store.incident(incident_id), "heal_jobs": out.heal_jobs}

    def confirm_contained(self, incident_id: str, note: str = "", decided: dict | None = None) -> dict:
        """A person confirms that the rows set aside pending confirmation are bad: they stay set
        aside and the incident is resolved."""
        inc = self._mine(incident_id)
        if inc["status"] != S.CONTAINED:
            raise ValueError(f"{incident_id} is {inc['status']}, not contained pending confirmation")
        with self.store.tx():
            self.store.transition(incident_id, S.RESOLVED, self._said("the rows set aside are bad: confirmed by",
                                                                      decided, note),
                                  resolution=S.CONFIRMED_BAD, accepted_fingerprint=inc["fingerprint"], needs_human=0)
        return self.store.incident(incident_id)

    def release_contained(self, incident_id: str, note: str, decided: dict | None = None, detail: str = "") -> dict:
        """A person said the rows set aside are real, and the rule that set them aside has been
        removed from the contract (healing/release.py does that, validated): the incident is
        resolved as released; the same evidence does not raise it again."""
        inc = self._mine(incident_id)
        if inc["status"] != S.CONTAINED:
            raise ValueError(f"{incident_id} is {inc['status']}, not contained pending confirmation")
        with self.store.tx():
            self.store.transition(incident_id, S.RESOLVED,
                                  (self._said("the values are real: released into the table by", decided, note)
                                   + (f" ({detail})" if detail else ""))[:500],
                                  resolution=S.RELEASED, accepted_fingerprint=inc["fingerprint"], needs_human=0)
        self._normal(inc, (decided or {}).get("decided_by") or "unknown", "the values are real: released into the table")
        return self.store.incident(incident_id)

    # ================================================================== nothing is quiet
    def owned(self, inc: dict) -> dict | None:
        """What a person decided about this occurrence that makes it theirs to close (an instruction
        to treat it differently, or a policy that says "ask me first"), or None."""
        raw = self.store.meta(OWNED + inc["incident_id"])
        if not raw:
            return None
        try:
            doc = json.loads(raw)
        except ValueError:
            return None
        return doc if doc.get("occurrence") == inc["occurrence"] else None

    def _own(self, inc: dict, why: str, decided: dict | None = None, **more) -> None:
        d = decided or {}
        self.store.set_meta(OWNED + inc["incident_id"], json.dumps(
            {"occurrence": inc["occurrence"], "why": why, "by": d.get("decided_by", ""), "via": d.get("decided_via", ""),
             "at": d.get("decided_at") or S.now_iso(), **more}, default=str))

    def acknowledge(self, keys, decided: dict | None = None) -> int:
        """A person has seen these entries of the "handled automatically" feed (feed.py)."""
        d = decided or {}
        n = self.store.acknowledge(keys, d.get("decided_by", "unknown"), d.get("decided_via", "unknown"))
        for k in keys:
            parts = str(k).split(":")
            if parts[0] == "inc" and len(parts) == 3 and self.store.incident(parts[1]):
                self.store.note(parts[1], self._said("seen and acknowledged by", decided))
        return n

    def treat_differently(self, incident_id: str, instruction: str, decided: dict | None = None,
                          pressed: str = "", tables=None) -> dict:
        """A person does not agree with how the system handled something it ended or only recorded
        by itself: they say what they want instead. A new occurrence of the incident goes to the
        agent with that instruction and ends in a normal proposal (or an escalation that says why it
        cannot be done). From then on only a person closes it. ``pressed``: the button's own words,
        when the instruction was written by the system for that button and not typed by the person.
        What a person types goes to every finding the same answer was given for: they are one case with one
        decision, and go back together."""
        inc = self._mine(incident_id)
        text = " ".join(str(instruction or "").split())
        if not text:
            raise ValueError("say what you want instead: the instruction is what the agent works from")
        mine = (self.owned(inc) or {}).get("why")
        if not can_send_back(inc, mine):
            raise ValueError(f"the finding {incident_id} was not handled automatically (it is {inc['status']}): use the "
                             "decision that is offered for it")
        if inc["check_id"].startswith(NEVER_HEALED):
            raise ValueError(f"{incident_id} is about a load or the warehouse, not about data: no change to a pipeline "
                             "treats it")
        out = PassSummary()
        together = [inc]
        if inc.get("proposal_id") and not pressed and not tables:
            together += [i for i in self.store.incidents("source_id=? AND period=? AND proposal_id=? AND incident_id<>? AND status<>?",
                                                         (inc["source_id"], inc["period"], inc["proposal_id"], incident_id, S.RESOLVED))
                         if can_send_back(i, (self.owned(i) or {}).get("why"))]
        if self._offered(inc):
            self._supersede(inc.get("proposal_id"), "it was sent back with other words")
        with self.store.tx():
            now = {}
            for i in together:
                iid = i["incident_id"]
                self.store.transition(iid, S.OPEN, self._said("treat this differently: asked by", decided, text),
                                      occurrence=i["occurrence"] + 1, needs_human=0, backlog=0, resolution=None,
                                      accepted_fingerprint=None, resolved_at=None, proposal_id=None, group_id=None,
                                      group_occurrence=None, severity="warn" if i["severity"] == "info" else i["severity"])
                now[iid] = self.store.incident(iid)
                self._own(now[iid], "instruction", decided, instruction=text, **({"pressed": pressed} if pressed else {}),
                          **({"tables": list(tables)} if tables else {}))
            cur = now[incident_id]
            gid, occ = self.store.bump_group(cur["source_id"], cur["period"])
            for iid in now:
                self.store.update_incident(iid, group_id=gid, group_occurrence=occ)
            jid = self.store.enqueue(
                "heal", {"group_id": gid, "occurrence": occ, "pipeline_id": cur["pipeline_id"],
                         "source_id": cur["source_id"], "period": cur["period"], "incident_ids": list(now),
                         "occurrences": {iid: i["occurrence"] for iid, i in now.items()}, "agent": True, "instruction": text},
                dedupe_key=f"heal:{gid}:{occ}:{cur['pipeline_id']}",
                max_attempts=self.policy.heal_max_attempts, timeout_s=self.policy.heal_timeout_s)
            if jid:
                out.heal_jobs.append(jid)
                for iid in now:
                    self.store.transition(iid, S.HEAL_QUEUED, f"heal job {jid} queued with the person's instruction")
        return {"incident": self.store.incident(incident_id), "heal_jobs": out.heal_jobs, "together": list(now)}

    # ================================================================== the warehouse checks
    def apply_warehouse(self, pipeline_id: str, findings: list, sources=(), unchecked=()) -> PassSummary:
        """What the warehouse checks found for one pipeline's table (runtime/storage/watch.py).
        ``sources``: the tables that were looked at this time (a table not looked at -- a load of
        it in flight -- keeps its incidents as they are). Never healed, never backlog: a finding is
        told at once and waits for a person (the default), or is rebuilt from the sources when the
        workspace's policy says so. While one is open, the pipeline's loads are held. ``unchecked``:
        {table source: checks this look did not make} (a look that read no row says nothing of the
        content): their incidents stay as they are."""
        out = PassSummary()
        unchecked = dict(unchecked or {})
        rebuild: list = []
        with self.store.tx() as con:
            by_src: dict = {}
            for f in findings:
                by_src.setdefault(f["source_id"], []).append(f)
            for src in sorted(set(sources) | set(by_src)):
                raised, gone = self._reconcile(pipeline_id, src, "-", by_src.get(src, []), False, "warehouse", set(),
                                               unchecked=frozenset(unchecked.get(src) or ()))
                for iid in gone:
                    self._warehouse_gone(self.store.incident(iid))
                out.resolved += gone
                con.execute("INSERT OR REPLACE INTO units VALUES (?,?,?,?,?)", (src, "-", WAREHOUSE_FAMILY, "{}",
                                                                                 S.now_iso()))
                if not raised:
                    continue
                out.raised += raised
                gid, occ = self.store.bump_group(src, "-")
                out.groups.append((gid, occ))
                incs = []
                for iid in raised:
                    self.store.update_incident(iid, group_id=gid, group_occurrence=occ)
                    incs.append(self.store.incident(iid))
                if self._warehouse_treat(incs, gid, occ):
                    rebuild.append(incs[0])
        self.publish_holds()
        out.rebuild = rebuild
        return out

    def _warehouse_treat(self, incs: list, gid: str, occ: int) -> bool:
        """The policy for what one look found on one table. True: rebuild it now (the policy)."""
        from . import plain as P
        decisions = [self.decide(i) for i in incs]
        auto = all(d.treatment == T.REBUILD for d in decisions)
        if auto:
            d = decisions[0]
            by = f"your treatment policy ({d.origin})"
            for i in incs:
                self.store.update_incident(i["incident_id"], needs_human=0,
                                           reason=f"being rebuilt from its sources automatically: {by}")
                self.store.set_meta(f"{REBUILD}{i['incident_id']}:{i['occurrence']}",
                                    json.dumps({**d.decided(), "auto": True}, default=str))
                self.store.set_meta(f"load_anyway:{i['incident_id']}:{i['occurrence']}",
                                    json.dumps({**d.decided(), "why": "rebuild"}, default=str))
            return True
        for i, d in zip(incs, decisions):
            by = "the default" if not d.explicit else f"your treatment policy ({d.origin})"
            self.store.transition(i["incident_id"], S.ESCALATED, f"waiting for a person: {by} says to tell you at "
                                  "once and wait; the loads of this table are held until you decide",
                                  needs_human=1)
            self._own(self.store.incident(i["incident_id"]), "ask", d.decided())
        first = incs[0]
        table = first["source_id"].split(".", 1)[1]
        seen = P.seen(first)
        self.notify(f"wh:{gid}", occ, None, "a table in the warehouse is not what its loads wrote",
                    f"Nothing was changed. The loads of {first['pipeline_id']} are held, so nothing is built on this "
                    "table until you decide.", seen=seen, title=f"The warehouse table {table} was changed",
                    where=f"table {table} (pipeline {first['pipeline_id']})", pipeline_id=first["pipeline_id"],
                    incident_id=first["incident_id"], link=f"/incident/{first['incident_id']}",
                    effect="Pages, checks and reports that read this table see rows its loads did not write.",
                    can="Rebuild this table from its sources (a normal load, recorded with your name), or say you "
                        "made this change on purpose (recorded; the next full load replaces it).",
                    lines=[f"{P.name(i['check_id'])}: {P.seen(i)}" for i in incs])
        return False

    def _warehouse_gone(self, inc: dict) -> None:
        """A warehouse finding that is no longer present: say why."""
        raw = self.store.meta(f"{REBUILD}{inc['incident_id']}:{inc['occurrence']}")
        if not raw:
            return                                     # resolved as gone, with the waiting note: the feed says so
        d = json.loads(raw)
        if d.get("auto"):
            self.store.update_incident(inc["incident_id"], reason=(
                "the condition is gone: rebuilt automatically from its sources under your treatment policy; the "
                "table holds exactly what its loads wrote"))
        else:
            self.store.update_incident(inc["incident_id"], resolution=S.FIXED, reason=(
                f"rebuilt from its sources, as {d.get('decided_by', 'a person')} chose via "
                f"{d.get('decided_via', 'unknown')}; the table holds exactly what its loads wrote"))

    def _warehouse_open(self, incident_id: str) -> list:
        inc = self._mine(incident_id)
        if not inc["check_id"].startswith(WAREHOUSE_PREFIX):
            raise ValueError(f"{incident_id} is not a warehouse finding")
        if inc["status"] == S.RESOLVED:
            raise ValueError(f"{incident_id} is already resolved")
        return [i for i in self.store.incidents("pipeline_id=? AND source_id=? AND status<>?",
                                                 (inc["pipeline_id"], inc["source_id"], S.RESOLVED))
                if i["check_id"].startswith(WAREHOUSE_PREFIX)]

    def rebuild_table(self, incident_id: str, decided: dict | None = None) -> dict:
        """A person chooses "rebuild this table from its sources": every open warehouse finding on
        the table releases its hold and is marked; the caller asks for a full load and starts it."""
        incs = self._warehouse_open(incident_id)
        decided = decided or {}
        with self.store.tx():
            for i in incs:
                if self.store.meta(f"{REBUILD}{i['incident_id']}:{i['occurrence']}"):
                    continue
                self.store.set_meta(f"{REBUILD}{i['incident_id']}:{i['occurrence']}", json.dumps(decided, default=str))
                self.store.set_meta(f"load_anyway:{i['incident_id']}:{i['occurrence']}",
                                    json.dumps({**decided, "why": "rebuild"}, default=str))
                self.store.transition(i["incident_id"], S.ESCALATED, self._said(
                    "rebuild from the sources: chosen by", decided) + "; it resolves when the table holds what its "
                    "loads wrote", needs_human=0)
        self.publish_holds()
        return {"pipeline_id": incs[0]["pipeline_id"], "table": incs[0]["source_id"].split(".", 1)[1],
                "incidents": [i["incident_id"] for i in incs]}

    def warehouse_meant(self, incident_id: str, note: str = "", decided: dict | None = None) -> dict:
        """A person says "I made this change on purpose": recorded, and every open warehouse finding
        on the table closes; the next full load of the pipeline replaces the change."""
        incs = self._warehouse_open(incident_id)
        decided = decided or {}
        said = self._said("made on purpose, said", decided, note)
        with self.store.tx():
            for i in incs:
                self.store.transition(i["incident_id"], S.RESOLVED, said + "; the next full load of "
                                      f"{i['pipeline_id']} replaces the change with what its sources give",
                                      resolution=S.BY_PERSON, accepted_fingerprint=i["fingerprint"], needs_human=0)
        self.publish_holds()
        return {"pipeline_id": incs[0]["pipeline_id"], "table": incs[0]["source_id"].split(".", 1)[1],
                "incidents": [i["incident_id"] for i in incs]}

    def _mine(self, incident_id: str) -> dict:
        inc = self.store.incident(incident_id)
        if inc is None:
            raise KeyError(incident_id)
        return inc

    @staticmethod
    def _said(what: str, decided: dict | None, note: str = "") -> str:
        d = decided or {}
        return (f"{what} {d.get('decided_by', 'unknown')} via {d.get('decided_via', 'unknown')}"
                + (f": {' '.join(note.split())}" if note and note.strip() else ""))[:500]

    def confirmed_periods(self) -> dict:
        """{source_id: {periods}} with a confirmed incident (a human approved a fix for it): learning
        leaves those periods out, so a bad period is never learned as normal."""
        out: dict = {}
        for r in self.store.query("SELECT DISTINCT source_id, period FROM incidents WHERE confirmed=1"):
            out.setdefault(r["source_id"], set()).add(r["period"])
        return out


def confirmed_periods(db_path) -> dict:
    """The same, for a reader that must not create the file (`pa learn`)."""
    out: dict = {}
    for r in S.read_only(db_path, "SELECT DISTINCT source_id, period FROM incidents WHERE confirmed=1"):
        out.setdefault(r["source_id"], set()).add(r["period"])
    return out
