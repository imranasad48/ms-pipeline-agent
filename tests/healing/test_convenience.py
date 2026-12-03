"""heal-next selection, open-incident summary, and the sanctioned status write on apply."""
from __future__ import annotations

from pipeline_agent.healing.heal import run_heal
from pipeline_agent.healing.incidents import (explain_pick, open_incident_summary, open_incidents,
                               pick_next_incident)
from pipeline_agent.healing.proposals import apply_proposal, update_index

from .conftest import good_agent


def _status(toy, iid):
    return toy.status(iid)


def _add(toy, iid, check, sev, date="2026-08-14", status="open"):
    toy.add(iid, check, sev, period=date, status=status, detected_at="2026-09-01T00:00:00")


def test_pick_is_oldest_open_warn_or_critical(toy):
    _add(toy, "inc_old", "nulls.spike:amount", "critical", date="2026-08-01")
    assert pick_next_incident(toy.settings)["incident_id"] == "inc_old"


def test_pick_skips_run_health_info_and_non_open(toy):
    _add(toy, "inc_a_rh", "run_health.table_missing", "critical", date="2026-07-01")
    _add(toy, "inc_b_info", "schema.new_column:x", "info", date="2026-07-02")
    _add(toy, "inc_c_done", "nulls.spike:amount", "warn", date="2026-07-03",
         status="resolved")
    pick = pick_next_incident(toy.settings)
    assert pick["incident_id"] in {"inc_aaaa1111", "inc_bbbb2222"}      # the fixture's own two


def test_pick_passes_over_incidents_with_a_live_proposal(toy):
    first = pick_next_incident(toy.settings)["incident_id"]
    update_index(toy.settings, "p-1", incident_id=first, status="READY_FOR_APPROVAL")
    assert pick_next_incident(toy.settings)["incident_id"] != first
    update_index(toy.settings, "p-1", status="REJECTED")                # rejected -> eligible again
    assert pick_next_incident(toy.settings)["incident_id"] == first


def test_pick_returns_none_when_nothing_healable(toy):
    for inc in toy.store.incidents():
        toy.store.transition(inc["incident_id"], "resolved", "test", resolution="condition_gone")
    assert pick_next_incident(toy.settings) is None
    assert "nothing to heal" in explain_pick(toy.settings)


def test_explain_pick_names_the_incident(toy):
    text = explain_pick(toy.settings)
    assert pick_next_incident(toy.settings)["incident_id"] in text
    assert "oldest" in text


def test_open_incident_summary_counts_and_proposal_column(toy):
    _add(toy, "inc_rh", "run_health.table_missing", "critical")
    update_index(toy.settings, "p-9", incident_id="inc_aaaa1111", status="ESCALATED")
    s = open_incident_summary(toy.settings)
    assert s["total"] == 3 and s["healable"] == 2
    assert s["by_severity"] == {"warn": 2, "critical": 1}
    assert {r["incident_id"]: r["proposal"] for r in s["rows"]}["inc_aaaa1111"] == "ESCALATED"
    assert len(open_incidents(toy.settings, healable_only=True)) == 2


def test_apply_moves_incident_to_applied_and_queues_its_verification(toy):
    case, verdict = run_heal(toy.settings, "inc_aaaa1111", agent_fn=good_agent)
    assert _status(toy, "inc_aaaa1111") == "open"          # a mere proposal changes nothing
    toy.life.manual_result(["inc_aaaa1111"], case.proposal_id, verdict)      # what `pa heal heal` records
    assert _status(toy, "inc_aaaa1111") == "proposal_ready"
    apply_proposal(toy.settings, case.proposal_id, lifecycle=toy.life)
    assert _status(toy, "inc_aaaa1111") == "applied"       # not resolved: the fix is verified first
    assert _status(toy, "inc_bbbb2222") == "open"          # other incidents untouched
    [job] = toy.store.jobs(kind="verify")
    assert job["payload"]["proposal_id"] == case.proposal_id and job["payload"]["incident_ids"] == ["inc_aaaa1111"]
    assert job["payload"]["units"] == [["toy_csv", "2026-08-14"]]


def test_sanctioned_write_only_touches_the_proposals_ready_incidents(toy):
    """The one write a human decision makes to incidents: proposal_ready -> applied, for the
    incidents of that proposal only; evidence is never touched; nothing is created."""
    toy.store.transition("inc_bbbb2222", "proposal_ready", "test", proposal_id="p-1")
    before = toy.store.incident("inc_aaaa1111")
    assert toy.life.applied("p-1", "toy") is not None
    assert _status(toy, "inc_bbbb2222") == "applied" and toy.store.incident("inc_bbbb2222")["confirmed"] == 1
    assert toy.life.applied("p-1", "toy") is None                    # once: no second verify job
    assert toy.life.applied("p-missing", "toy") is None              # unknown proposal: nothing changes
    assert len(toy.store.jobs(kind="verify")) == 1
    assert toy.store.incident("inc_aaaa1111") == before and before["status"] == "open"
    assert toy.store.incident("inc_bbbb2222")["observed_json"] == "{}"
    assert len(toy.store.incidents()) == 2
