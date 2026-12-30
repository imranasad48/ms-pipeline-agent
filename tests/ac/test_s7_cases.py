"""Brief AC, stage 7: findings with one cause are one case: one agent run, one decision, closed together."""
from __future__ import annotations

import json

import pytest

from pipeline_agent import cases as CS
from pipeline_agent import state as S
from tests.dashboard.test_ui import get, post, visible     # noqa: F401
from tests.dashboard.test_ui import system as pages        # noqa: F401  (fixture)
from tests.healing.conftest import finding, unit
from tests.lifecycle.conftest import toy                    # noqa: F401  (fixture)

FILE = lambda d: f"crm/toy_{d}.csv"                         # noqa: E731
BY = {"decided_by": "Noor", "decided_via": "test"}


def day(n):
    return f"2026-08-{n:02d}"


def broken(n, *checks, sha="v1"):
    return unit("toy_csv", day(n), [finding(c, files=(FILE(day(n)),)) for c in checks], sha=sha)


THREE = ("volume.row_count", "nulls.spike:amount", "duplicates.row")


def by_check(toy, n):
    return {i["check_id"]: i for i in toy.store.incidents("source_id='toy_csv' AND period=?", (day(n),))}


def test_what_one_file_shows_is_one_case_and_one_agent_run(toy):  # noqa: F811
    toy.fresh()
    out = toy.detect(broken(15, *THREE))
    got, lines = by_check(toy, 15), CS.of(toy.store)
    assert len(got) == 3 and len({lines[i["incident_id"]]["case_id"] for i in got.values()}) == 1
    assert len(out.heal_jobs) == 1


def test_the_same_finding_in_the_next_delivery_waits_for_the_first(toy):  # noqa: F811
    toy.fresh()
    assert len(toy.detect(broken(15, *THREE)).heal_jobs) == 1
    out = toy.detect(broken(16, *THREE))
    assert out.heal_jobs == []                                        # the change is asked about once
    later = by_check(toy, 16)
    assert all(CS.joined(i) and "2026-08-15" in i["reason"] for i in later.values())
    [case] = {v["case_id"] for v in CS.of(toy.store).values()}
    assert len(CS.members(toy.store, case)) == 6


def test_a_new_problem_is_never_swallowed_by_an_old_one(toy):  # noqa: F811
    toy.fresh()
    toy.detect(broken(15, "volume.row_count"))
    out = toy.detect(broken(16, "volume.row_count", "nulls.spike:amount"))
    got, lines = by_check(toy, 16), CS.of(toy.store)
    assert CS.joined(got["volume.row_count"]) and not CS.joined(got["nulls.spike:amount"])
    assert lines[got["nulls.spike:amount"]["incident_id"]]["case_id"] == got["nulls.spike:amount"]["incident_id"]
    assert len(out.heal_jobs) == 1


def test_one_note_closes_the_whole_case(toy):  # noqa: F811
    toy.fresh()
    toy.detect(broken(15, *THREE))
    toy.detect(broken(16, *THREE))
    for i in toy.store.incidents("status<>?", (S.RESOLVED,)):         # the agent has answered: nothing to change
        if not CS.joined(i):
            toy.store.transition(i["incident_id"], S.ESCALATED, "nothing in the pipeline can mend it", needs_human=1)
    [case] = {v["case_id"] for v in CS.of(toy.store).values()}
    with pytest.raises(ValueError, match="note"):
        toy.life.close_case(case, " ", BY)
    out = toy.life.close_case(case, "The supplier sent a broken file and will not send another.", BY)
    assert len(out["closed"]) == 6 and out["left"] == {}
    assert all(i["status"] == S.RESOLVED for i in CS.members(toy.store, case))


def test_what_one_answer_was_given_for_goes_back_together(toy):  # noqa: F811
    """The agent asked one question about three findings; the person's words answer all three."""
    toy.fresh()
    toy.detect(broken(15, *THREE))
    got = by_check(toy, 15)
    for i in got.values():
        toy.store.transition(i["incident_id"], S.ESCALATED, "a person must decide", needs_human=1, proposal_id="p-1")
    out = toy.life.treat_differently(got["nulls.spike:amount"]["incident_id"], "It stays like this from now on.", BY)
    ids = {i["incident_id"] for i in got.values()}
    [job] = [j for j in toy.store.jobs(kind="heal") if j["job_id"] in out["heal_jobs"]]
    assert set(job["payload"]["incident_ids"]) == ids == set(job["payload"]["occurrences"])
    assert {i["status"] for i in by_check(toy, 15).values()} == {S.HEAL_QUEUED}


def test_what_the_answer_did_not_answer_is_looked_at_for_itself(toy):  # noqa: F811
    toy.fresh()
    toy.detect(broken(15, "volume.row_count"))
    toy.detect(broken(16, "volume.row_count"))
    first, later = by_check(toy, 15)["volume.row_count"], by_check(toy, 16)["volume.row_count"]
    assert CS.joined(later)
    out = toy.detect(broken(15, sha="v2"))                            # the first file was sent again, and is whole
    assert toy.store.incident(first["incident_id"])["status"] == S.RESOLVED
    assert not CS.joined(toy.store.incident(later["incident_id"])) and len(out.heal_jobs) == 1


def test_the_case_is_one_line_on_home_and_has_a_page_with_a_way_out(pages):  # noqa: F811
    s = pages
    ids = []
    for c in THREE:
        ids.append(s.store.insert_incident(pipeline_id="trips", source_id="rides", check_id=c, period="2027-04-10", severity="warn",
                                           check_family=c.split(".")[0], files=["rides/rides_2027-04-10.csv"], status=S.OPEN,
                                           observed={"rows": 3}))
    CS.place(s.store, [s.store.incident(i) for i in ids])
    for i in ids:
        s.store.transition(i, S.ESCALATED, "nothing in the pipeline can mend it", needs_human=1)
    [case] = {CS.of(s.store)[i]["case_id"] for i in ids}
    home = get(s, "/")[1]
    assert home.count(f"/case/{case}") >= 1 and "3 findings" in visible(home)
    page = visible(get(s, f"/case/{case}")[1])
    assert "One event, one case" in page and "Everything in this case (3)" in page
    post(s, "/incident-action", action="close_case", incident_id=case, note="a broken export", back="/")
    assert all(s.store.incident(i)["status"] == S.RESOLVED for i in ids)


def test_the_record_of_a_case_survives_a_finding_that_comes_back(toy):  # noqa: F811
    toy.fresh()
    toy.detect(broken(15, "volume.row_count"))
    [i] = toy.store.incidents("source_id='toy_csv'")
    con_lines = CS.of(toy.store)
    assert json.dumps(con_lines) and CS.case_of(toy.store, i["incident_id"]) == con_lines[i["incident_id"]]["case_id"]


def failed_load(pid, words):
    return {"source_id": f"airflow.{pid}", "check_id": "run_health.airflow_run_failed", "family": "run_health", "severity": "critical",
            "expected": {}, "observed": {"run_id": "r1", "text": words}, "files": [], "fingerprint": "r1"}


def test_a_load_that_stopped_at_a_file_a_finding_is_about_sends_no_message_of_its_own(toy):  # noqa: F811
    toy.fresh()
    assert toy.detect(broken(15, "volume.row_count")).heal_jobs                       # its outcome will be told
    toy.life.apply_run_health("toy", [])
    out = toy.life.apply_run_health("toy", [failed_load("toy", f"The load failed: toy_{day(15)}.csv has no column 'amount'")])
    [load] = toy.store.incidents("check_id='run_health.airflow_run_failed'")
    assert load["status"] == S.ESCALATED and out.raised == [load["incident_id"]]      # on record and on Home as before
    assert out.alerts == []
    assert any("no message of its own" in e["reason"] for e in toy.store.events(load["incident_id"]))


@pytest.mark.parametrize("words", ["The load failed: the storage did not answer", f"The load failed: toy_{day(14)}.csv has no column 'amount'"])
def test_a_load_that_failed_for_anything_else_is_told(toy, words):  # noqa: F811
    toy.fresh()
    toy.detect(broken(15, "volume.row_count"))
    toy.life.apply_run_health("toy", [])
    assert len(toy.life.apply_run_health("toy", [failed_load("toy", words)]).alerts) == 1
