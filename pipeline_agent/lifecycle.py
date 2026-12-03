"""The incident life cycle: what a detection pass, a heal, a human decision and a verification do
to incidents, groups, the job queue and alerts. Deterministic; no LLM; the only writer of incident
state (pipeline_agent/state.py).

States and transitions

    (raised) ----------------------------> open
    open            -> heal_queued         a heal job was queued for its group (workspace policy allows the check)
    open            -> escalated           policy: this check is never healed automatically (needs a human)
    heal_queued     -> healing             the worker started the job
    healing         -> proposal_ready      the heal ended READY_FOR_APPROVAL
    healing         -> escalated           the agent decided a human must look (needs a human)
    healing         -> heal_failed         validation failed, or the heal crashed its allowed attempts (needs a human)
    healing         -> heal_queued         the heal crashed or was interrupted and is retried
    proposal_ready  -> applied             a human approved; the change was validated and installed
    proposal_ready  -> open (needs human)  a human rejected the proposal
    applied         -> verifying           the verify job started: Airflow run, periods re-evaluated
    verifying       -> resolved            the run and the periods are clean (resolution fix_verified)
    verifying       -> open (needs human)  they are not: "needs a human"
    any but resolved-> resolved            a later pass finds the condition gone (resolution condition_gone)
    resolved        -> open                the condition returned: occurrence + 1 ("reopened")
    needs human / escalated / heal_failed / proposal_ready / applied
                    -> open                the evidence changed and the check still fails: occurrence + 1

An occurrence is healed and alerted at most once. An incident whose evidence fingerprint is
unchanged is never healed again, whatever happened to its proposal.

Backlog: incidents found the first time a source is ever evaluated (a new workspace, a new
pipeline over an existing history) or because a contract, threshold or learned value changed are
recorded (`backlog`) but neither healed nor alerted: only data that arrives or changes, or the
clock, starts a heal.
"""
from __future__ import annotations

import json
from dataclasses import dataclass, field
from pathlib import Path

import yaml

from . import state as S

DEFAULT_PREFIXES = ("schema.", "value_range.", "duplicates.", "volume.", "nulls.")
NEVER_HEALED_PREFIX = "run_health."          # about the warehouse and Airflow, not the data: no patch heals it
BROKE, STAGED, HUMAN = "PIPELINE BROKE", "FIX STAGED", "NEEDS A HUMAN"
READY_VERDICT, ESCALATED_VERDICT = "READY_FOR_APPROVAL", "ESCALATED"
# an occurrence that was handled: changed evidence that still fails starts a new one
HANDLED = (S.PROPOSAL_READY, S.ESCALATED, S.HEAL_FAILED, S.APPLIED, S.VERIFYING)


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


def is_eligible(inc: dict, prefixes) -> bool:
    """May this incident be healed automatically: open, warn or critical, its check on the
    allowlist, never run_health.*, not waiting for a human and not backlog."""
    cid = inc["check_id"]
    return (inc["status"] == S.OPEN and inc["severity"] in ("warn", "critical")
            and not cid.startswith(NEVER_HEALED_PREFIX) and cid.startswith(tuple(prefixes))
            and not inc.get("needs_human") and not inc.get("backlog"))


@dataclass
class Policy:
    prefixes: tuple = DEFAULT_PREFIXES
    heal_max_attempts: int = 2
    heal_timeout_s: float = 30 * 60
    verify_timeout_s: float = 30 * 60

    @classmethod
    def from_workspace(cls, ws) -> "Policy":
        lim = ws.limits
        return cls(auto_heal_prefixes(ws), int(lim.get("heal_max_attempts", 2)),
                   float(lim.get("heal_time_limit_min", 30)) * 60, float(lim.get("verify_time_limit_min", 30)) * 60)


def source_pipelines(contracts_dir) -> dict:
    """{source_id: [pipeline ids that declare it]} from the contracts as written."""
    out: dict = {}
    for p in sorted(Path(contracts_dir).glob("*.yaml")):
        try:
            raw = yaml.safe_load(p.read_text()) or {}
        except (OSError, yaml.YAMLError):
            continue
        pid = str(raw.get("pipeline_id") or p.stem)
        for s in raw.get("sources") or []:
            if isinstance(s, dict) and s.get("id"):
                out.setdefault(str(s["id"]), [])
                if pid not in out[str(s["id"])]:
                    out[str(s["id"])].append(pid)
    return out


@dataclass
class PassSummary:
    raised: list = field(default_factory=list)          # incident ids raised or re-raised (new occurrence)
    resolved: list = field(default_factory=list)
    groups: list = field(default_factory=list)          # (group_id, occurrence)
    heal_jobs: list = field(default_factory=list)
    alerts: list = field(default_factory=list)          # (group_id, occurrence, trigger)
    backlog: int = 0

    def to_doc(self) -> dict:
        return {"raised": len(self.raised), "resolved": len(self.resolved), "groups": len(self.groups),
                "heal_jobs": len(self.heal_jobs), "alerts": len(self.alerts), "backlog": self.backlog}


class Lifecycle:
    def __init__(self, store: S.Store, contracts_dir, policy: Policy | None = None, healing_settings=None,
                 log=lambda *_: None):
        self.store, self.contracts_dir = store, Path(contracts_dir)
        self.policy = policy or Policy()
        self.settings = healing_settings          # healing.settings.Settings: to supersede proposals
        self.log = log

    # ================================================================== detection
    def apply_pass(self, result: dict, verifying: set | None = None) -> PassSummary:
        """Apply one detection pass result (detection/watch.py: run_pass) in one transaction."""
        out = PassSummary()
        pipes_of = source_pipelines(self.contracts_dir)
        with self.store.tx() as con:
            seen = self.store.sources_seen()
            raised_by_unit: dict = {}
            for u in result.get("units") or []:
                src, period = u["source_id"], u["period"]
                backlog = u.get("cause") != "verify" and (src not in seen or u.get("cause") == "config")
                findings = []
                for f in u.get("findings") or []:
                    ev = {r: (u.get("evidence") or {}).get(r) for r in f.get("files") or []}
                    findings.append({**f, "fingerprint": S.evidence_fingerprint(ev, None if ev else u.get("extra"))})
                for pid in pipes_of.get(src, []):
                    r, gone = self._reconcile(pid, src, period, findings, backlog, u.get("cause", "data"),
                                              verifying or set())
                    raised_by_unit.setdefault((src, period), []).extend(r)
                    out.resolved += gone
                con.execute("INSERT OR REPLACE INTO units VALUES (?,?,?,?,?)",
                            (src, period, u["signature"], json.dumps(u.get("parts") or {}), S.now_iso()))
            if not result.get("partial"):
                current = set(result.get("unit_keys") or [])
                for r in self.store.query("SELECT source_id, period FROM units"):
                    if r["source_id"].split(".", 1)[0] in ("airflow", "warehouse"):
                        continue
                    if f"{r['source_id']}|{r['period']}" not in current:
                        for inc in self.store.incidents("source_id=? AND period=? AND status<>?",
                                                        (r["source_id"], r["period"], S.RESOLVED)):
                            self._resolve_gone(inc, "the condition is gone: the period is no longer expected")
                            out.resolved.append(inc["incident_id"])
                        con.execute("DELETE FROM units WHERE source_id=? AND period=?", (r["source_id"], r["period"]))
                con.execute("DELETE FROM files")
                at = S.now_iso()
                con.executemany("INSERT INTO files VALUES (?,?,?,?,?)",
                                [(rel, v[0], v[1], v[2], at) for rel, v in (result.get("files") or {}).items()])
                self.store.set_meta("last_pass_at", at)
                self.store.set_meta("last_pass_as_of", result.get("as_of", ""))
                self.store.set_meta("last_pass_stats", json.dumps(result.get("stats") or {}))
            self._after_raise(raised_by_unit, out)
            self._after_resolved(out.resolved)
        return out

    def apply_run_health(self, pipeline_id: str, findings: list, sources=()) -> PassSummary:
        """Run-health findings of one pipeline (the service's Airflow poller): a failed Airflow run,
        a missing or empty table, a stale load. `findings`: finding dicts whose `source_id` is
        airflow.<pipeline> or warehouse.<table> and whose `fingerprint` names the evidence (the run id).
        `sources`: every run-health source that was looked at, also the clean ones (a source is new,
        and its findings backlog, only the first time it is looked at)."""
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
                r, gone = self._reconcile(pipeline_id, src, "-", by_src.get(src, []), src not in seen, "data", set())
                raised_by_unit.setdefault((src, "-"), []).extend(r)
                out.resolved += gone
                con.execute("INSERT OR REPLACE INTO units VALUES (?,?,?,?,?)", (src, "-", "run_health", "{}", S.now_iso()))
            self._after_raise(raised_by_unit, out)
        return out

    def _reconcile(self, pid: str, src: str, period: str, findings: list, backlog: bool, cause: str,
                   verifying: set) -> tuple[list, list]:
        """Bring the incidents of one pipeline and source period in line with what was found."""
        raised, gone = [], []
        existing = {i["check_id"]: i for i in self.store.incidents(
            "pipeline_id=? AND source_id=? AND period=?", (pid, src, period))}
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
                if cur["resolution"] == S.FIXED and cur["accepted_fingerprint"] == fp:
                    continue                    # the same evidence a verified fix already absorbs
                self._new_occurrence(cur, fp, evidence, backlog, "reopened: the condition returned")
                raised.append(iid)
            elif cur["fingerprint"] == fp:
                self.store.update_incident(iid, **evidence)
            elif iid in verifying:
                self._new_occurrence(cur, fp, evidence, False, "the evidence changed while the fix was being verified")
                raised.append(iid)
            elif (cur["status"] in HANDLED or cur["needs_human"]
                  or (cur["backlog"] and cause in ("data", "clock"))):
                if cur["status"] == S.PROPOSAL_READY:
                    self._supersede(cur.get("proposal_id"), "the evidence changed after this proposal was made")
                self._new_occurrence(cur, fp, evidence, backlog and cause not in ("data", "clock"),
                                     "new occurrence: the evidence changed and the check still fails")
                raised.append(iid)
            else:                               # open, queued or being healed: the same occurrence, fresher evidence
                self.store.update_incident(iid, fingerprint=fp, **evidence)
        found = {f["check_id"] for f in findings}
        for cid, cur in existing.items():
            if cid not in found and cur["incident_id"] in verifying:
                continue                        # the fix removed it: the verify job resolves it as fix_verified
            if cid not in found and cur["status"] != S.RESOLVED:
                self._resolve_gone(cur, "the condition is gone" + {
                    "data": ": the data changed and the check passes now",
                    "clock": ": the file arrived", "verify": " after the applied fix",
                    "config": ": the contract, thresholds or learned values changed"}.get(cause, ""))
                gone.append(cur["incident_id"])
        return raised, gone

    def _new_occurrence(self, cur: dict, fp: str, evidence: dict, backlog: bool, reason: str) -> None:
        self.store.transition(cur["incident_id"], S.OPEN, reason, occurrence=cur["occurrence"] + 1,
                              fingerprint=fp, needs_human=0, backlog=int(backlog), resolution=None,
                              accepted_fingerprint=None, resolved_at=None, proposal_id=None,
                              group_id=None, group_occurrence=None, **evidence)

    def _resolve_gone(self, cur: dict, reason: str) -> None:
        self.store.transition(cur["incident_id"], S.RESOLVED, reason, resolution=S.GONE, needs_human=0)

    def _after_raise(self, raised_by_unit: dict, out: PassSummary) -> None:
        """Group what one pass raised per source period; queue one heal job per group and pipeline;
        escalate what policy does not heal; decide the group's "pipeline broke" alert."""
        for (src, period), iids in sorted(raised_by_unit.items()):
            if not iids:
                continue
            incs = [self.store.incident(i) for i in iids]
            out.raised += iids
            live = [i for i in incs if not i["backlog"]]
            out.backlog += len(incs) - len(live)
            if not live:
                continue
            gid, occ = self.store.bump_group(src, period)
            out.groups.append((gid, occ))
            for i in live:
                self.store.update_incident(i["incident_id"], group_id=gid, group_occurrence=occ)
            queued = False
            for pid in sorted({i["pipeline_id"] for i in live}):
                mine = [self.store.incident(i["incident_id"]) for i in live if i["pipeline_id"] == pid]
                targets = [i for i in mine if is_eligible(i, self.policy.prefixes)]
                if targets:
                    jid = self.store.enqueue(
                        "heal", {"group_id": gid, "occurrence": occ, "pipeline_id": pid, "source_id": src,
                                 "period": period, "incident_ids": [i["incident_id"] for i in targets],
                                 "occurrences": {i["incident_id"]: i["occurrence"] for i in targets}},
                        dedupe_key=f"heal:{gid}:{occ}:{pid}", max_attempts=self.policy.heal_max_attempts,
                        timeout_s=self.policy.heal_timeout_s)
                    if jid:
                        queued = True
                        out.heal_jobs.append(jid)
                        for i in targets:
                            self.store.transition(i["incident_id"], S.HEAL_QUEUED, f"heal job {jid} queued")
                healed = {i["incident_id"] for i in targets}
                for i in mine:
                    if i["incident_id"] not in healed and i["severity"] in ("warn", "critical"):
                        self.store.transition(i["incident_id"], S.ESCALATED,
                                              "policy: this check is not healed automatically", needs_human=1)
            if not queued and any(i["severity"] == "critical" for i in live):
                if self._alert(gid, occ, "raised", BROKE):
                    out.alerts.append((gid, occ, BROKE))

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

    def _supersede(self, proposal_id: str | None, reason: str) -> None:
        if not proposal_id or self.settings is None:
            return
        try:
            from .healing.proposals import supersede_proposal
            supersede_proposal(self.settings, proposal_id, reason)
        except (SystemExit, OSError, ValueError) as ex:
            self.log(f"lifecycle: could not supersede {proposal_id}: {ex}")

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
        trigger = STAGED if all(v == READY_VERDICT for v in verdicts) else HUMAN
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

    def heal_finished(self, job: dict, proposal_id: str | None, verdict: str) -> None:
        """The heal ended with a verdict: the job succeeds, its incidents move on, the group may alert."""
        to, human, why = {
            READY_VERDICT: (S.PROPOSAL_READY, 0, "a fix is staged for approval"),
            ESCALATED_VERDICT: (S.ESCALATED, 1, "the healing agent escalated: a human must decide"),
        }.get(verdict, (S.HEAL_FAILED, 1, f"the heal did not produce an approvable fix ({verdict})"))
        with self.store.tx():
            for inc in self._targets(job, (S.HEALING, S.HEAL_QUEUED)):
                self.store.transition(inc["incident_id"], to, f"{why} ({proposal_id or 'no proposal'})",
                                      needs_human=human, proposal_id=proposal_id)
            self.store.finish_job(job["job_id"], S.SUCCEEDED, {"proposal_id": proposal_id, "verdict": verdict})
            self._group_outcome(job["payload"]["group_id"], job["payload"]["occurrence"])

    def manual_result(self, incident_ids: list, proposal_id: str | None, verdict: str) -> None:
        """A heal a person ran by hand (`pa heal heal`): the same transitions, no queue, no alert."""
        to, human = {READY_VERDICT: (S.PROPOSAL_READY, 0), ESCALATED_VERDICT: (S.ESCALATED, 1)}.get(
            verdict, (S.HEAL_FAILED, 1))
        with self.store.tx():
            for iid in incident_ids:
                inc = self.store.incident(iid)
                if inc and inc["status"] != S.RESOLVED:
                    self.store.transition(iid, to, f"healed by hand: {verdict} ({proposal_id})",
                                          needs_human=human, proposal_id=proposal_id, backlog=0)

    def heal_crashed(self, job: dict, error: str, interrupted: bool = False) -> bool:
        """The heal ended without a verdict (crash, timeout, service stopped). Retried while attempts
        remain (True); otherwise the incidents need a human (False)."""
        with self.store.tx():
            job = self.store.job(job["job_id"])
            if job["attempts"] < job["max_attempts"]:
                for inc in self._targets(job, (S.HEALING,)):
                    self.store.transition(inc["incident_id"], S.HEAL_QUEUED,
                                          f"heal {'interrupted' if interrupted else 'crashed'}; it will be retried: {error}"[:300])
                self.store.requeue(job["job_id"], error)
                return True
            for inc in self._targets(job, (S.HEALING, S.HEAL_QUEUED)):
                self.store.transition(inc["incident_id"], S.HEAL_FAILED,
                                      f"the heal crashed {job['attempts']} time(s): {error}"[:300], needs_human=1)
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
    def rejected(self, proposal_id: str, reason: str = "") -> list:
        """A human rejected the proposal: its incidents stay open, marked as needing a human."""
        out = []
        with self.store.tx():
            for inc in self.store.incidents("proposal_id=? AND status<>?", (proposal_id, S.RESOLVED)):
                if inc["status"] == S.PROPOSAL_READY:
                    self.store.transition(inc["incident_id"], S.OPEN,
                                          f"proposal {proposal_id} rejected" + (f": {reason}" if reason else ""),
                                          needs_human=1)
                else:
                    self.store.update_incident(inc["incident_id"], needs_human=1)
                out.append(inc["incident_id"])
        return out

    def applied(self, proposal_id: str, pipeline_id: str) -> str | None:
        """A human approved and the change is installed: proposal_ready -> applied, and a verify job."""
        with self.store.tx():
            incs = self.store.incidents("proposal_id=? AND status=?", (proposal_id, S.PROPOSAL_READY))
            if not incs:
                return None                     # nothing on record waits for this proposal
            for inc in incs:
                self.store.transition(inc["incident_id"], S.APPLIED, f"proposal {proposal_id} approved and installed",
                                      confirmed=1)
            return self.store.enqueue(
                "verify", {"proposal_id": proposal_id, "pipeline_id": pipeline_id,
                           "incident_ids": [i["incident_id"] for i in incs],
                           "occurrences": {i["incident_id"]: i["occurrence"] for i in incs},
                           "units": sorted({(i["source_id"], i["period"]) for i in incs})},
                dedupe_key=f"verify:{proposal_id}", max_attempts=2, timeout_s=self.policy.verify_timeout_s)

    def verify_started(self, job: dict) -> list:
        with self.store.tx():
            targets = self._targets(job, (S.APPLIED, S.VERIFYING))
            for inc in targets:
                self.store.transition(inc["incident_id"], S.VERIFYING, f"verify job {job['job_id']}")
            return [i["incident_id"] for i in targets]

    def verify_finished(self, job: dict, ok: bool, detail: str) -> None:
        """verifying -> resolved (fix_verified) when the Airflow run and the periods are clean,
        else back to open, needing a human, with one "needs a human" alert."""
        with self.store.tx():
            targets = self._targets(job, (S.VERIFYING, S.APPLIED))
            for inc in targets:
                if ok:
                    self.store.transition(inc["incident_id"], S.RESOLVED, f"fix verified: {detail}",
                                          resolution=S.FIXED, accepted_fingerprint=inc["fingerprint"], needs_human=0)
                else:
                    self.store.transition(inc["incident_id"], S.OPEN, f"verification failed: {detail}"[:400],
                                          needs_human=1)
            self.store.finish_job(job["job_id"], S.SUCCEEDED if ok else S.FAILED,
                                  {"verified": ok, "detail": detail}, "" if ok else detail)
            if not ok:
                for gid, occ in sorted({(i["group_id"], i["group_occurrence"]) for i in targets if i["group_id"]}):
                    self._alert(gid, occ, "verified", HUMAN, detail=detail,
                                proposal_id=job["payload"].get("proposal_id"))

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
