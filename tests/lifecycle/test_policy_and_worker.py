"""Auto-heal policy, the heal queue and the worker (fake heal functions -- no LLM).

These are the tests of the old watch loop, on what replaced it: a detection pass raises incidents,
the life cycle queues one heal job per group and pipeline, the service's worker runs the queue."""
from __future__ import annotations

import sys
import types
from pathlib import Path

import pytest

from pipeline_agent import state as S
from pipeline_agent.healing.heal import run_heal
from pipeline_agent.healing.proposals import list_proposals
from pipeline_agent.lifecycle import DEFAULT_PREFIXES, auto_heal_prefixes, is_eligible
from pipeline_agent.worker import Worker
from tests.healing.conftest import finding, good_agent, unit

PFX = DEFAULT_PREFIXES
RENAMED = "schema.renamed:amount->amt"
TOYB = ("crm/toyb_2026-08-14.csv",)


def _inc(check, sev="warn", status="open", **kw):
    return {"check_id": check, "severity": sev, "status": status, **kw}


def _fresh(toy):
    toy.fresh()


def _two(toy, sha="v1"):
    """One pass that finds one healable problem on each of the toy's two sources."""
    return toy.detect(unit("toy_csv", findings=[finding(RENAMED)], sha=sha),
                      unit("toyb_csv", findings=[finding("nulls.spike:amount", files=TOYB)], sha=sha))


def _worker(toy, heal_fn, **kw):
    return Worker(None, toy.store, toy.life, toy.settings, heal_fn=heal_fn, log=lambda *_: None, **kw)


def _drain(w, limit=20):
    n = 0
    while w.run_once() and n < limit:
        n += 1
    return n


def test_default_allowlist():
    assert set(PFX) == {"schema.", "value_range.", "duplicates.", "volume.", "nulls."}


def test_eligibility_rules():
    assert is_eligible(_inc("schema.renamed:a->b"), PFX)
    assert is_eligible(_inc("nulls.spike:x", "critical"), PFX)
    assert not is_eligible(_inc("freshness.late_file"), PFX)           # not on the allowlist
    assert not is_eligible(_inc("referential.orphan:x"), PFX)
    assert not is_eligible(_inc("run_health.table_missing", "critical"), PFX)
    assert not is_eligible(_inc("run_health.load_stale"), ("run_health.",))   # never, even if listed
    assert not is_eligible(_inc("schema.new_column:x", "info"), PFX)   # info is not healable
    for status in ("heal_queued", "healing", "proposal_ready", "escalated", "heal_failed", "applied", "verifying",
                   "resolved"):
        assert not is_eligible(_inc("schema.renamed:a->b", status=status), PFX), status
    assert not is_eligible(_inc("schema.renamed:a->b", needs_human=1), PFX)   # a human rejected its fix
    assert not is_eligible(_inc("schema.renamed:a->b", backlog=1), PFX)       # found at the first evaluation


def test_only_eligible_incidents_get_a_heal_job_others_are_escalated(toy):
    _fresh(toy)
    toy.life.policy.prefixes = PFX            # a workspace's own allowlist (autonomy.auto_heal_prefixes)
    out = toy.detect(
        unit("toy_csv", "2026-07-01", findings=[finding("freshness.late_file")]),            # older, not allowlisted
        unit("toy_csv", findings=[finding(RENAMED), finding("referential.orphan:x")]),
        unit("toyb_csv", findings=[finding("nulls.spike:amount", files=TOYB)]))
    jobs = toy.store.jobs(kind="heal")
    assert len(jobs) == len(out.heal_jobs) == 2
    healed = {i for j in jobs for i in j["payload"]["incident_ids"]}
    by_check = {i["check_id"]: i for i in toy.store.incidents("status<>'resolved'")}
    assert healed == {by_check[RENAMED]["incident_id"], by_check["nulls.spike:amount"]["incident_id"]}
    assert by_check[RENAMED]["status"] == "heal_queued"
    for check in ("freshness.late_file", "referential.orphan:x"):
        assert (by_check[check]["status"], by_check[check]["needs_human"]) == ("escalated", 1)
    assert toy.store.lease(S.AGENT_KINDS)["job_id"] == jobs[0]["job_id"]                     # oldest first


def test_by_default_everything_but_schedule_checks_goes_to_the_agent(toy):
    """The default policy: schedule-based findings (and failed runs) are escalated without an agent;
    every other warn or critical incident gets a heal job (triage first, then the agent)."""
    _fresh(toy)
    out = toy.detect(
        unit("toy_csv", "2026-07-01", findings=[finding("freshness.late_file"), finding("stale.identical_to_previous")]),
        unit("toy_csv", findings=[finding(RENAMED), finding("referential.orphan:x"), finding("series.flatline:v"),
                                  finding("schema.new_column:z", "info")]),
        unit("toyb_csv", findings=[finding("ordering.out_of_window:t", files=TOYB)]))
    jobs = toy.store.jobs(kind="heal")
    assert len(jobs) == len(out.heal_jobs) == 2 and all(j["payload"]["agent"] for j in jobs)
    by_check = {i["check_id"]: i for i in toy.store.incidents("status<>'resolved'")}
    healed = {i for j in jobs for i in j["payload"]["incident_ids"]}
    assert healed == {by_check[c]["incident_id"] for c in (RENAMED, "referential.orphan:x", "series.flatline:v",
                                                           "ordering.out_of_window:t")}
    for check in ("freshness.late_file", "stale.identical_to_previous"):
        assert (by_check[check]["status"], by_check[check]["needs_human"]) == ("escalated", 1)
    assert by_check["schema.new_column:z"]["status"] == "open"          # info: recorded, nothing else


def test_a_schedule_finding_that_can_be_triaged_gets_a_triage_job_without_an_agent(toy):
    _fresh(toy)
    out = toy.detect(unit("toy_csv", findings=[finding("freshness.late_file", observed={"row_rule": {"rule": "arrival"}})]))
    [job] = toy.store.jobs(kind="heal")
    assert out.heal_jobs == [job["job_id"]] and job["payload"]["agent"] is False
    [inc] = toy.store.incidents("status<>'resolved'")
    assert inc["status"] == "heal_queued" and "triage job" in inc["reason"]
    leased = toy.store.lease(S.AGENT_KINDS)
    toy.life.heal_started(leased)
    toy.life.heal_finished(leased, None, "ESCALATED_BY_POLICY")       # triage could not show "no change"
    inc = toy.store.incident(inc["incident_id"])
    assert (inc["status"], inc["needs_human"]) == ("escalated", 1) and inc["reason"].startswith("policy:")
    assert toy.store.alert_intents() == []                             # a warn escalated by policy: no alert


def test_no_change_needed_closes_the_incident_quietly_and_a_new_occurrence_is_triaged_again(toy):
    _fresh(toy)
    f = finding("schema.column_order", observed={"row_rule": {"rule": "layout"}})
    toy.detect(unit("toy_csv", findings=[f]))
    job = toy.store.lease(S.AGENT_KINDS)
    toy.life.heal_started(job)
    toy.life.heal_finished(job, None, "NO_CHANGE_NEEDED")
    [inc] = toy.store.incidents()
    assert (inc["status"], inc["resolution"], inc["severity"], inc["needs_human"]) == (
        "resolved", "no_change_needed", "info", 0)
    assert inc["proposal_id"] is None and "no change needed" in inc["reason"]
    assert toy.store.alert_intents() == []                             # no alert
    out = toy.detect(unit("toy_csv", findings=[f]))                    # the same evidence: nothing happens
    assert out.raised == [] and toy.store.jobs(status=S.QUEUED, kind="heal") == []
    out = toy.detect(unit("toy_csv", findings=[f], sha="v2"))          # the file changed and still deviates
    inc = toy.store.incident(inc["incident_id"])
    assert out.raised == [inc["incident_id"]] and inc["occurrence"] == 2 and inc["status"] == "heal_queued"
    assert inc["severity"] == "warn" and len(toy.store.jobs(status=S.QUEUED, kind="heal")) == 1


def test_a_heal_job_is_scoped_to_its_source_period(toy):
    """No date is passed anywhere: each source period with a problem of its own is its own group and job. The same
    problem again in a later period is one case with the first: it waits for that answer (brief AC, stage 7)."""
    _fresh(toy)
    toy.detect(unit("toy_csv", findings=[finding(RENAMED)]),
               unit("toy_csv", "2026-10-19", findings=[finding(RENAMED, files=("crm/toy_2026-10-19.csv",))]),
               unit("toy_csv", "2026-10-20", findings=[finding("nulls.spike:amount", files=("crm/toy_2026-10-20.csv",))]))
    jobs = toy.store.jobs(kind="heal")
    assert sorted(j["payload"]["period"] for j in jobs) == ["2026-08-14", "2026-10-20"]
    assert len({j["payload"]["group_id"] for j in jobs}) == 2
    for j in jobs:
        [iid] = j["payload"]["incident_ids"]
        assert toy.store.incident(iid)["period"] == j["payload"]["period"]


@pytest.mark.parametrize("verdict,state", [("READY_FOR_APPROVAL", "proposal_ready"), ("ESCALATED", "escalated"),
                                           ("FAILED", "heal_failed"), ("FAILED_VALIDATION", "heal_failed")])
def test_handled_and_in_flight_incidents_are_never_queued_again(toy, verdict, state):
    """Any outcome of a heal ends that occurrence: the same evidence is never healed twice."""
    _fresh(toy)
    _two(toy)
    assert len(toy.store.jobs(kind="heal")) == 2
    _two(toy)                                                          # queued: the same pass again adds nothing
    assert len(toy.store.jobs(kind="heal")) == 2
    seen = []
    w = _worker(toy, lambda job, ids: (seen.append(tuple(ids)) or (None, verdict)))
    assert _drain(w) == 2
    assert {i["status"] for i in toy.store.incidents("status<>'resolved'")} == {state}
    for _ in range(3):
        _two(toy)                                                      # unchanged evidence, every state
        assert _drain(w) == 0
    assert len(seen) == 2 and len(toy.store.jobs(kind="heal")) == 2


def test_applied_and_rejected_incidents_are_not_queued_again_while_unchanged(toy):
    _fresh(toy)
    _two(toy)
    w = _worker(toy, lambda job, ids: (f"p-{ids[0]}", "READY_FOR_APPROVAL"))
    _drain(w)
    a, b = [i["incident_id"] for i in toy.store.incidents("status='proposal_ready'", order="source_id")]
    toy.life.applied(f"p-{a}", "toy")
    toy.life.rejected(f"p-{b}", "not this way")
    assert (toy.status(a), toy.status(b), toy.store.incident(b)["needs_human"]) == ("applied", "open", 1)
    _two(toy)
    assert len(toy.store.jobs(kind="heal")) == 2 and toy.store.incident(b)["occurrence"] == 1


def test_worker_heals_each_incident_once_sequentially(toy):
    _fresh(toy)
    _two(toy)
    seen, active = [], []

    def heal(job, ids):
        assert not active, "two heals overlapped"
        active.append(ids)
        seen.extend(ids)
        active.pop()
        return f"p-{ids[0]}", "READY_FOR_APPROVAL"

    w = _worker(toy, heal)
    assert _drain(w) == 2 and _drain(w) == 0
    assert sorted(seen) == sorted(i["incident_id"] for i in toy.store.incidents("status='proposal_ready'"))
    assert len(seen) == 2                                              # exactly once each
    assert {j["status"] for j in toy.store.jobs(kind="heal")} == {"succeeded"}
    assert w.agent_jobs == 1                                           # agent jobs one at a time by default


def test_in_flight_incident_is_not_picked_again(toy):
    _fresh(toy)
    _two(toy)
    calls = []

    def heal(job, ids):
        calls.append(ids[0])
        assert toy.status(ids[0]) == "healing"
        _two(toy)                                                      # a pass arrives while the heal runs
        assert toy.status(ids[0]) == "healing"
        assert all(j["job_id"] != job["job_id"] for j in toy.store.jobs(status="queued"))
        return None, "FAILED"

    w = _worker(toy, heal)
    assert w.run_once() and w.run_once() and not w.run_once()
    assert len(calls) == len(set(calls)) == 2 and w.running == {}


def test_heal_crash_does_not_kill_the_worker_and_is_retried_a_bounded_number_of_times(toy):
    _fresh(toy)
    toy.detect(unit("toy_csv", findings=[finding(RENAMED)]))
    [iid] = toy.store.jobs(kind="heal")[0]["payload"]["incident_ids"]
    attempts = []

    def heal(job, ids):
        attempts.append(job["attempts"])
        raise RuntimeError("boom")

    w = _worker(toy, heal)
    assert w.run_once() is True                                        # swallowed, logged
    assert toy.status(iid) == "heal_queued" and toy.store.jobs(kind="heal")[0]["status"] == "queued"
    assert w.run_once() is True and w.run_once() is False              # the last allowed attempt, then nothing
    inc = toy.store.incident(iid)
    assert attempts == [1, 2] and (inc["status"], inc["needs_human"]) == ("heal_failed", 1)
    assert toy.store.jobs(kind="heal")[0]["status"] == "failed" and w.running == {}
    [intent] = toy.store.alert_intents()                               # ... and one "needs a human" alert
    assert (intent["stage"], intent["trigger"]) == ("healed", "NEEDS A HUMAN")


def test_detection_runs_on_its_interval(tmp_path, monkeypatch):
    """The detection pass is scheduled by Airflow on the workspace's interval (default 15 minutes: the timed
    pass is for what only the clock can tell; a file that becomes ready starts a pass at once)."""
    from pipeline_agent import workspace as W
    from pipeline_agent.service import detection_interval
    (tmp_path / "data").mkdir()
    ws = W.init(tmp_path / "ws", tmp_path / "data", name="x", timezone="UTC", git=False)
    assert detection_interval(ws) == 15
    ws.cfg["detection"] = {"interval_minutes": 2}
    assert detection_interval(ws) == 2

    made = {}

    class DAG:
        def __init__(self, **kw):
            made.update(kw)

        def __enter__(self):
            return self

        def __exit__(self, *a):
            return False

    af = types.ModuleType("airflow")
    af.DAG = DAG
    ops = types.ModuleType("airflow.operators.python")
    ops.PythonOperator = lambda **kw: made.setdefault("task", kw)
    monkeypatch.setitem(sys.modules, "airflow", af)
    monkeypatch.setitem(sys.modules, "airflow.operators", types.ModuleType("airflow.operators"))
    monkeypatch.setitem(sys.modules, "airflow.operators.python", ops)
    monkeypatch.setenv(W.ENV_VAR, str(ws.root))
    (ws.root / "workspace.yaml").write_text((ws.root / "workspace.yaml").read_text()
                                            + "\ndetection:\n  interval_minutes: 2\n")
    src = Path(W.__file__).parent / "airflow" / "dags" / "detection_watch.py"
    exec(compile(src.read_text(), str(src), "exec"), {"__name__": "detection_watch"})
    assert made["dag_id"] == "detection_watch" and made["schedule"].total_seconds() == 120
    assert made["catchup"] is False and made["max_active_runs"] == 1 and made["is_paused_upon_creation"] is False
    assert made["default_args"]["retries"] >= 1                        # the service down: the task retries
    assert "business_date" not in src.read_text() and "{{ ds }}" not in src.read_text()


def test_end_to_end_with_toy_agent(toy):
    """Detection pass -> heal job -> worker -> real run_heal flow (fake agent) -> READY proposal on disk."""
    _fresh(toy)
    toy.detect(unit("toy_csv", findings=[finding(RENAMED)]))

    def heal(job, ids):
        case, verdict = run_heal(toy.settings, ids, agent_fn=good_agent)
        return case.proposal_id, verdict

    assert _worker(toy, heal).run_once()
    ready = [p for p in list_proposals(toy.settings) if p["status"] == "READY_FOR_APPROVAL"]
    assert len(ready) == 1
    [inc] = toy.store.incidents("status='proposal_ready'")
    assert inc["proposal_id"] == ready[0]["proposal_id"] and ready[0]["incident_ids"] == [inc["incident_id"]]
    assert ready[0]["group_id"] == inc["group_id"] and ready[0]["period"] == "2026-08-14"


def test_failed_validation_never_reheals_and_each_incident_is_raised_once(toy):
    """FAILED_VALIDATION must end the occurrence: one heal each, no loop, however many passes follow."""
    _fresh(toy)
    healed = []
    w = _worker(toy, lambda job, ids: (healed.extend(ids) or (None, "FAILED_VALIDATION")))
    raised = []
    for _ in range(6):
        raised += _two(toy).raised
        _drain(w)
    assert len(healed) == len(set(healed)) == 2 and len(raised) == len(set(raised)) == 2
    assert {i["occurrence"] for i in toy.store.incidents("status='heal_failed'")} == {1}


def test_workspace_may_replace_the_auto_heal_allowlist(tmp_path):
    from pipeline_agent import workspace as W
    (tmp_path / "data").mkdir()
    ws = W.init(tmp_path / "ws", tmp_path / "data", name="x", timezone="UTC", git=False)
    assert auto_heal_prefixes(ws) == PFX                               # package default
    assert auto_heal_prefixes(None) == PFX
    ws.cfg["autonomy"] = {"auto_heal_prefixes": ["schema.renamed:", "duplicates."]}
    assert auto_heal_prefixes(ws) == ("schema.renamed:", "duplicates.")
    ws.cfg["autonomy"] = {"auto_heal_prefixes": "schema."}
    with pytest.raises(ValueError, match="list of check-id prefixes"):
        auto_heal_prefixes(ws)
    del ws.cfg["autonomy"]
    ws.cfg["orchestrator"] = {"auto_heal_prefixes": ["schema."]}        # the section's old name is refused, not ignored
    with pytest.raises(ValueError, match="rename"):
        auto_heal_prefixes(ws)


def test_no_alert_for_a_critical_finding_before_triage_has_decided_it(toy):
    """Brief T2 part 3a (seen in S1 on duplicate rows and a broken reference): a critical finding
    that goes to triage is not mailed when it is raised; the alert waits for what triage decides.
    "No change needed" sends nothing; a finding still escalated after triage is then alerted once."""
    _fresh(toy)
    f = finding("freshness.late_file", "critical", observed={"row_rule": {"rule": "arrival"}})
    toy.detect(unit("toy_csv", findings=[f]))
    [job] = toy.store.jobs(kind="heal")
    assert job["payload"]["agent"] is False
    assert toy.store.alert_intents() == []                             # raised, triage queued: no alert yet
    leased = toy.store.lease(S.AGENT_KINDS)
    toy.life.heal_started(leased)
    toy.life.heal_finished(leased, None, "NO_CHANGE_NEEDED")
    assert toy.store.alert_intents() == []                             # triage: nothing to change, nothing to tell

    toy.detect(unit("toy_csv", findings=[f], sha="v2"))                # it deviates again, and triage cannot clear it
    leased = toy.store.lease(S.AGENT_KINDS)
    assert toy.store.alert_intents() == []
    toy.life.heal_started(leased)
    toy.life.heal_finished(leased, None, "ESCALATED_BY_POLICY")
    intents = toy.store.alert_intents()
    assert [i["trigger"] for i in intents] == ["PIPELINE BROKE"]       # now, once
