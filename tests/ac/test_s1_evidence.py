"""Brief AC, stage 1: a finding closes only on evidence, and every agent run ends in an answer on the page."""
from __future__ import annotations

import json
import re

import pytest

from pipeline_agent.runtime import metadata as M
from pipeline_agent.runtime import settle as SE
from tests.dashboard.test_ui import get, post, system, visible     # noqa: F401  (fixture)
from tests.healing.conftest import Toy

FAILED = "run_health.airflow_run_failed"


@pytest.fixture
def toy(tmp_path):
    return Toy(tmp_path)


def failed(run="r1"):
    return {"source_id": "airflow.toy", "check_id": FAILED, "family": "run_health", "severity": "critical",
            "expected": {}, "observed": {"run_id": run, "state": "failed"}, "files": ["dag:toy"], "fingerprint": f"run:{run}"}


def test_a_failed_load_stays_open_until_a_later_load_succeeded(toy):
    toy.fresh()
    src = ("airflow.toy",)
    toy.life.apply_run_health("toy", [failed()], sources=src, over=lambda r: "")
    toy.life.apply_run_health("toy", [], sources=src, over=lambda r: "")            # another run is under way
    [inc] = toy.store.incidents("check_id=?", (FAILED,))
    assert inc["status"] != "resolved"
    asked = []
    toy.life.apply_run_health("toy", [], sources=src, over=lambda r: asked.append(r) or "the load that began at 09:00 succeeded")
    [inc] = toy.store.incidents("check_id=?", (FAILED,))
    assert asked == ["r1"] and inc["status"] == "resolved" and "the load that began at 09:00 succeeded" in inc["reason"]
    assert "the data changed" not in inc["reason"]


def test_only_a_later_successful_load_of_the_same_table_is_that_evidence(tmp_path):
    db = tmp_path / "wh.db"

    def run(pid, rid, at, status):
        M.start_run(db, pid, rid, contract_version=1, origin="airflow", table=pid)
        import sqlite3
        con = sqlite3.connect(db)
        with con:
            con.execute("UPDATE _pa_runs SET started_at=?, status=? WHERE pipeline_id=? AND run_id=?", (at, status, pid, rid))
        con.close()
    run("a", "early", "2027-01-01T08:00:00+00:00", "succeeded")
    run("a", "bad", "2027-01-01T09:00:00+00:00", "failed")
    run("b", "other", "2027-01-01T10:00:00+00:00", "succeeded")
    run("a", "now", "2027-01-01T11:00:00+00:00", "running")
    assert SE.loaded_since(db, "a", "bad") is None
    run("a", "good", "2027-01-01T12:00:00+00:00", "succeeded")
    assert SE.loaded_since(db, "a", "bad")["run_id"] == "good"


# ------------------------------------------------------------------ the agent's answer
@pytest.mark.parametrize("session, shown", [
    ({"ok": True, "error": None, "transcript": ["I read it.", "  [tool] Bash: ls", "The rate changed on the first of May.",
                                                "containment: 0 tool call(s) refused"]}, "The rate changed on the first of May."),
    ({"ok": False, "error": "TimeoutError: ", "transcript": []}, "stopped without an answer")])
def test_a_run_without_a_decision_shows_its_last_words_or_says_there_were_none(tmp_path, session, shown):
    from pipeline_agent.dashboard.ui import model as UM
    from pipeline_agent.healing.heal import run_heal
    from tests.healing.x8_world import World
    w = World(tmp_path)
    w.write(3, rows=[["a", None, 1, 0]])
    iid = w.finding("nulls.spike:Lost", 3, family="nulls")
    case, verdict = run_heal(w.settings, iid, agent_fn=lambda s, c: session)
    assert verdict == "FAILED_VALIDATION"
    world = UM.World.__new__(UM.World)
    world.paths = type("P", (), {"proposals": case.root.parent / "index.json"})()
    assert shown in world.trial_why(case.proposal_id, "heal_failed")


# ------------------------------------------------------------------ on the pages
def forms(html):
    return set(re.findall(r'action="([^"]+)"', html)) | {f"action={x}" for x in re.findall(r'name="action" value="([^"]+)"', html)}


def test_a_failed_load_and_an_unsettled_finding_have_a_way_out_on_home(system):
    s = system
    s.svc.life.apply_run_health("trips", [{**failed("first"), "source_id": "airflow.trips", "files": ["dag:trips"]}],
                                sources=("airflow.trips",))
    home = get(s, "/")[1]
    assert "action=load_again" in forms(home) and "?report=1#report" in home
    [inc] = s.store.incidents("check_id=?", (FAILED,))
    s.store.insert_incident(pipeline_id="trips", source_id=s.svc.life.store.query("SELECT source_id FROM units")[0]["source_id"],
                            check_id="nulls.spike:x", period="2027-01-01", severity="warn", check_family="nulls", files=[],
                            status="heal_failed", incident_id_="inc_stuck001")
    home = get(s, "/")[1]
    assert {"action=close", "/feed/treat"} <= forms(home)
    _, _, told, bad, _ = post(s, "/incident-action", incident_id=inc["incident_id"], action="load_again")
    assert not bad, told
    assert "asked__" in str(s.af.runs)


def test_the_table_page_offers_to_report_a_problem_and_to_rebuild(system):
    s = system
    from pipeline_agent.dashboard.ui import model as UM
    from pipeline_agent.dashboard.data import Paths
    w = UM.world(Paths.from_workspace(s.ws))
    t = w.tables[0]
    page = get(s, f"/data/{t['table']}")[1]
    assert {"/report-incident", "/rebuild-table"} <= forms(page)
    _, _, told, bad, _ = post(s, "/report-incident", pipeline_id=t["pipeline_id"], source_id=t["sources"][0], day="2027-03-02",
                              text="The amounts are ten times too high")
    assert not bad, told
    [inc] = s.store.incidents("check_family='person'")
    assert json.loads(inc["observed_json"])["report"].startswith("The amounts")
