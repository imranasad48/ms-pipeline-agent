"""Brief X6, faults 5, 8 and 9: "Load anyway" is offered only where a load can succeed, starts the load
now, says what it did, and stands in the Decision record; so does Generate."""
from __future__ import annotations

import datetime as dt

import pytest

from pipeline_agent import clock as CK
from pipeline_agent import decided as D
from pipeline_agent import plain as P
from pipeline_agent.dashboard.data import Paths
from pipeline_agent.dashboard.ui import governancepage as G
from pipeline_agent.dashboard.ui import home as HOME
from pipeline_agent.dashboard.ui import model as M
from tests.lifecycle.test_bikeshare_outcomes import TEST_DAY, _trips, system  # noqa: F401


def _missing(s):
    s.af.trigger("trips", "first")
    CK.set_time(s.ws.root, dt.datetime.combine(TEST_DAY, dt.time(12)))
    s.rides().unlink()
    CK.advance(s.ws.root, CK.parse_duration("1d"))
    s.detect()
    return s.inc("freshness.missing_file")


def test_load_anyway_starts_the_load_now_and_says_so_and_is_in_the_decision_record(system):  # noqa: F811
    s = system
    inc = _missing(s)
    before = _trips(s, "SELECT COUNT(*) FROM _pa_runs")[0][0]
    out = s.svc.load_anyway(inc["incident_id"], channel="dashboard")
    assert out["run_id"].startswith("anyway__") and "has been started now" in out["text"]
    last = _trips(s, "SELECT run_id, status FROM _pa_runs ORDER BY rowid DESC LIMIT 1")[0]
    assert _trips(s, "SELECT COUNT(*) FROM _pa_runs")[0][0] == before + 1 and last == (out["run_id"], "succeeded")
    rec = G.record(M.World(Paths.from_workspace(s.ws)))
    mine = [r for r in rec if r["decision"] == "Load anyway"]
    assert len(mine) == 1 and "did not arrive" in mine[0]["what"] and "(dashboard)" in mine[0]["who"]


def test_when_airflow_does_not_answer_nothing_claims_that_a_load_started(system, monkeypatch):  # noqa: F811
    s = system
    inc = _missing(s)

    def down(*a, **k):
        raise ConnectionError("no answer")
    monkeypatch.setattr(s.svc.airflow, "trigger", down)
    out = s.svc.load_anyway(inc["incident_id"])
    assert out["run_id"] is None and "could not be started now" in out["text"] and "has been started" not in out["text"]


def test_while_another_finding_holds_the_load_none_is_started(system):  # noqa: F811
    s = system
    inc = _missing(s)
    other = s.store.insert_incident(pipeline_id="trips", source_id="rides", check_id="freshness.missing_file",
                                    period="2027-01-01", severity="critical", check_family="freshness")
    out = s.svc.load_anyway(inc["incident_id"])
    assert out["run_id"] is None and "one other finding still holds its load" in out["text"] and other


def test_a_cut_off_file_is_never_offered_a_load_that_must_fail(system):  # noqa: F811
    s = system
    s.af.trigger("trips", "first")
    p = s.world.path("dock_feed", TEST_DAY)
    p.write_text(p.read_text()[:-40])                              # ends in the middle of a record
    s.detect()
    inc = s.inc("freshness.truncated_file")
    w = M.World(Paths.from_workspace(s.ws))
    n = next(n for n in w.needs if (n.get("incident") or {}).get("incident_id") == inc["incident_id"])
    assert n["hold"] and P.NOT_LOADABLE_WHY in n["text"] and "Load anyway" not in HOME.need_actions(n, "/")
    with pytest.raises(SystemExit, match="cannot be loaded as it is"):
        s.svc.load_anyway(inc["incident_id"])
    assert D.read(s.ws.root) == []


def test_a_pipeline_a_person_asks_for_is_in_the_decision_record(system):  # noqa: F811
    s = system
    job = {"kind": "generate", "pipeline_id": "fares", "prompt": "Fares per day", "actor": "A person", "channel": "dashboard",
           "created_at": "2027-03-02T10:00:00", "job_id": "g-1"}
    s.svc.jobs._decided(job)
    rec = [r for r in G.record(M.World(Paths.from_workspace(s.ws))) if r["decision"] == "Generate"]
    assert len(rec) == 1 and "fares" in rec[0]["what"] and "Fares per day" in rec[0]["what"] and "A person" in rec[0]["who"]


def test_a_load_that_waits_for_another_is_not_said_to_have_started(system, monkeypatch):  # noqa: F811
    s = system
    inc = _missing(s)
    monkeypatch.setattr(s.svc.airflow, "active_runs", lambda pid: [{"run_id": "arrival__1"}], raising=False)
    out = s.svc.load_anyway(inc["incident_id"])
    assert out["run_id"] and "is next: another load of this table has not finished" in out["text"]
    assert "started now" not in out["text"]
