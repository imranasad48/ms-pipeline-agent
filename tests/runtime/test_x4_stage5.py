"""Brief X4, stage 5: two weak spots of a load.

5.1 A load Airflow reports finished, of which this system holds no complete record (its task was
    stopped part-way, or before it wrote anything), is noticed at the service's start and on its
    normal check, started again THROUGH AIRFLOW, and shown in Activity in plain words.
5.2 A load task Airflow runs a second time after its run succeeded ends successfully with
    "nothing new", and leaves the run and the table as they were.
"""
from __future__ import annotations

import datetime as dt

from pipeline_agent.runtime import metadata as M
from pipeline_agent.runtime import settle as SE
from pipeline_agent.runtime.pipeline import PHASES
from tests.dashboard.test_ui import get, system, visible  # noqa: F401  (fixture)
from tests.runtime.test_runtime import _run, rt  # noqa: F401  (fixture)
from tests.runtime.test_settle import FakeAirflow, start


def _ago(minutes: float) -> str:
    return (dt.datetime.now(dt.timezone.utc) - dt.timedelta(minutes=minutes)).replace(microsecond=0).isoformat()


# ------------------------------------------------------------------ 5.2
def test_a_task_run_again_after_its_run_succeeded_ends_with_nothing_new(rt):
    from pipeline_agent.runtime.dag import pipeline_object
    res = _run(rt, "r1")
    assert res["results"]["step:load"] == "pass"
    before = M.run_of(rt.loc.warehouse, "trips", "r1")
    rows = before["rows_written"]
    pipe = pipeline_object("trips")
    for phase in PHASES:                                     # Airflow lost the heartbeat: any task, again
        said = []
        out = pipe.run_phase(phase, "r1", rt.loc, origin="airflow", log=said.append)
        assert out == {"nothing_new": True, "already_succeeded": "r1"}, phase
        assert "nothing new" in said[0] and "already finished successfully" in said[0]
    after = M.run_of(rt.loc.warehouse, "trips", "r1")
    assert after["status"] == "succeeded" and after["rows_written"] == rows and after["error"] in (None, "")
    assert after["checks"] == before["checks"] and after["finished_at"] == before["finished_at"]


# ------------------------------------------------------------------ 5.1, the record
def test_a_run_airflow_calls_finished_is_closed_when_its_record_was_never_finished(tmp_path):
    db = tmp_path / "wh.db"
    start(db, "p", "half", 10, phase="load")
    af = FakeAirflow({("p", "half"): {"state": "success", "tasks": [{"task_id": "load", "state": "success"}]}})
    closed = SE.close_unfinished(db, af, log=lambda *_: None)
    assert [c["run_id"] for c in closed] == ["half"]
    assert SE.STOPPED_WORDS in M.run_of(db, "p", "half")["error"]


def test_a_finished_airflow_run_with_no_record_at_all_is_noticed(tmp_path):
    db = tmp_path / "wh.db"
    start(db, "p", "older", 60, status="succeeded")
    dag = {"latest_run": {"run_id": "gone", "state": "failed", "end": _ago(5)}}
    r = SE.unrecorded(db, "p", dag)
    assert r["run_id"] == "gone" and SE.NO_RECORD_WORDS in r["error"]
    SE.record_unrecorded(db, r, "p")
    rec = M.run_of(db, "p", "gone")
    assert rec["status"] == "failed" and SE.NO_RECORD_WORDS in rec["error"]
    assert SE.unrecorded(db, "p", dag) is None                                   # on record now: once
    assert SE.unrecorded(db, "p", {"latest_run": {"run_id": "young", "state": "success", "end": _ago(0.5)}}) is None
    assert SE.unrecorded(db, "p", {"latest_run": {"run_id": "busy", "state": "running", "end": _ago(9)}}) is None
    assert SE.unrecorded(db, "p", {"latest_run": {"run_id": "t~1", "state": "failed", "end": _ago(9)}}) is None
    assert SE.unrecorded(db, "p", {"latest_run": {"run_id": "older", "state": "success", "end": _ago(9)}}) is None


# ------------------------------------------------------------------ 5.1, the service: noticed, started again, said
def test_the_check_starts_a_stopped_load_again_through_airflow_and_activity_says_so(system):
    s = system
    db = s.ws.warehouse
    first = M.latest_run(db, "trips")
    M.update_run(db, "trips", first["run_id"], started_at=_ago(120))               # the fixture's load, earlier
    start(db, "trips", "killed", 5, phase="transform")                             # stopped part-way
    s.af.runs["killed"] = {"state": "failed", "tasks": [{"task_id": "transform", "state": "failed", "start": "1"}]}
    before = [c for c in s.af.calls if c[0] == "trigger"]
    s.svc.poll_airflow()                                                          # the normal check (also at start)
    again = [c for c in s.af.calls if c[0] == "trigger" and c not in before]
    assert len(again) == 1 and again[0][1] == "trips" and again[0][2].startswith("rerun__")   # through Airflow
    rec = M.run_of(db, "trips", "killed")
    assert rec["status"] == "failed" and SE.STOPPED_WORDS in rec["error"] and again[0][2] in rec["error"]
    assert M.run_of(db, "trips", again[0][2])["status"] == "succeeded"           # the load ran again
    assert any(x.get("again_for") == "killed" for x in s.svc.loads)
    s.svc.poll_airflow()                                                          # once: not again at the next check
    assert len([c for c in s.af.calls if c[0] == "trigger" and c not in before]) == 1
    page = visible(get(s, "/activity")[1])
    assert "A load of Trips was stopped part-way" in page
    assert "The system noticed and started the load again, so the table is brought up to date." in page


def test_a_stopped_load_is_not_started_again_when_a_later_run_has_started(system):
    s = system
    db = s.ws.warehouse
    start(db, "trips", "killed", 30, phase="load")
    start(db, "trips", "later", 3, status="succeeded")
    assert s.svc.start_again({"pipeline_id": "trips", "run_id": "killed", "error": "x"}, {}) is None
    assert not [c for c in s.af.calls if c[0] == "trigger" and str(c[2]).startswith("rerun__")]


def test_a_dbt_pipeline_s_extract_retried_after_its_landing_succeeded_fails_for_its_own_reason(tmp_path):
    """Found in the Polish trial: the extract task of a dbt pipeline lands its source (a landing, with
    its own record in the raw layer under the same run id), then refuses a file without a declared
    column. Airflow retries the task: the landing had succeeded, and the quiet end of 5.2 must not apply
    to it (it ended without an extract, and the retry failed with "no extract for run …", hiding the
    missing column). The landing lands again; the retry fails for the run's own reason."""
    import sys

    from pipeline_agent.runtime.dag import pipeline_object
    from tests.bikeshare.world import D
    from tests.dbt.rig import DbtRig
    rig = DbtRig(tmp_path, days=3)
    assert rig.run()["ok"]
    p = rig.path("rides", D(1))
    p.write_text(p.read_text().replace("fare_eur", "fare", 1))
    res = rig.run()
    rid = f"r{rig.n:03d}"
    assert "has no column 'fare_eur'" in res["errors"]["step:extract"]
    sys.path.insert(0, str(rig.pipes))
    try:
        for m in [m for m in sys.modules if m.split(".")[0] == "trips"]:
            del sys.modules[m]
        said = []
        try:
            pipeline_object("trips").run_phase("extract", rid, rig.loc, origin="airflow", log=said.append)
            raise AssertionError("the retry passed")
        except Exception as e:                                    # noqa: BLE001
            assert "has no column 'fare_eur'" in str(e), e       # the run's own reason, again
        assert not any("nothing new" in s for s in said)
        run = M.run_of(rig.loc.warehouse, "trips", rid)
        assert run["status"] == "failed" and "has no column 'fare_eur'" in run["error"]
    finally:
        sys.path.remove(str(rig.pipes))


def test_a_run_stopped_between_two_steps_names_the_step_that_never_began(tmp_path):
    """X4, 7d: a run ended in Airflow after its validate step finished and before its load began: the
    record is still at validate (it moves to a step when that step starts). It said "the validate step
    never finished its record: the task ended as 'success'"; it names the load step instead."""
    db = tmp_path / "wh.db"
    start(db, "p", "between", 10, phase="validate")
    af = FakeAirflow({("p", "between"): {"state": "failed", "tasks": [
        {"task_id": "extract", "state": "success"}, {"task_id": "transform", "state": "success"},
        {"task_id": "validate", "state": "success"}, {"task_id": "load", "state": "failed"}]}})
    SE.close_unfinished(db, af, log=lambda *_: None)
    err = M.run_of(db, "p", "between")["error"]
    assert "the validate step finished, and the load step ended as 'failed' before it began" in err
    assert SE.STOPPED_WORDS in err and "validate step never finished" not in err


# ------------------------------------------------------------------ 5.1, found bringing supply_chain back (X4, end)
def test_a_run_that_finishes_its_record_while_airflow_is_asked_is_left_as_it_finished(tmp_path):
    """The poller reads the record ("running", at validate), then asks Airflow; a busy Airflow answers
    seconds later, after the load finished and wrote "succeeded". The finished record stays as it is:
    it is not closed as stopped, and no load is started again for it."""
    db = tmp_path / "wh.db"
    start(db, "p", "busy", 10, phase="validate")

    class SlowAirflow(FakeAirflow):
        def run(self, dag_id, run_id):
            M.update_run(db, dag_id, run_id, phase="load")                       # the load step begins
            M.update_run(db, dag_id, run_id, status="succeeded", phase="done", finished_at=M.utc_now())
            return super().run(dag_id, run_id)

    af = SlowAirflow({("p", "busy"): {"state": "success", "tasks": [{"task_id": "validate", "state": "success"},
                                                                     {"task_id": "load", "state": "success"}]}})
    assert SE.close_unfinished(db, af, log=lambda *_: None) == []
    run = M.run_of(db, "p", "busy")
    assert run["status"] == "succeeded" and run["phase"] == "done" and not run["error"]


def test_a_run_that_fails_for_its_own_reason_while_airflow_is_asked_keeps_that_reason(tmp_path):
    db = tmp_path / "wh.db"
    start(db, "p", "own", 10, phase="validate")

    class SlowAirflow(FakeAirflow):
        def run(self, dag_id, run_id):
            M.update_run(db, dag_id, run_id, status="failed", finished_at=M.utc_now(),
                         error="ValidationFailed: 1 of 3 check(s) failed: x")
            return super().run(dag_id, run_id)

    af = SlowAirflow({("p", "own"): {"state": "failed", "tasks": [{"task_id": "validate", "state": "failed"}]}})
    assert SE.close_unfinished(db, af, log=lambda *_: None) == []
    assert M.run_of(db, "p", "own")["error"] == "ValidationFailed: 1 of 3 check(s) failed: x"
