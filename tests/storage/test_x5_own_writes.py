"""Brief X5, stage 1: "changed outside a load" means something in the table differs from what the loads
wrote, through a change this system did not make.

On 22 Dec 2026 the computer slept while loads ran. BigQuery had taken four raw tables; the tasks were
killed before the loads were recorded. The rows were the same, only the last-modified time had moved,
and the checks called it a change nobody owned and held the loads.
"""
from __future__ import annotations

import datetime as dt
import json

import pytest

from pipeline_agent.runtime import metadata as M
from pipeline_agent.runtime import settle as SE
from pipeline_agent.runtime.storage import Storage
from pipeline_agent.runtime.storage import watch as WC
from tests.storage.test_storage_contract import frame
from tests.storage.test_warehouse_checks import change, load, loaded
from tests.storage.test_warehouse_service import open_wh, snapshot, system, tamper  # noqa: F401  (fixture)


class Killed(BaseException):
    """The task is gone: no handler of the pipeline runs."""


@pytest.fixture
def cut_off(monkeypatch):
    """Loads are killed after the warehouse took the table and before the load is recorded."""
    real = Storage._land_or_send

    def on():
        def dies(self, doc, record):
            raise Killed()
        monkeypatch.setattr(Storage, "_land_or_send", dies)

    def off():
        monkeypatch.setattr(Storage, "_land_or_send", real)
    return on, off


def kill_a_load(s, cut_off, run_id):
    on, off = cut_off
    on()
    try:
        s.af.trigger("trips", run_id)
    except Killed:
        pass
    finally:
        off()
    at = (dt.datetime.now(dt.timezone.utc) - dt.timedelta(minutes=10)).replace(microsecond=0).isoformat()
    first = M.run_of(s.ws.warehouse, "trips", "scheduled__1")
    M.update_run(s.ws.warehouse, "trips", first["run_id"], started_at="2026-01-01T00:00:00+00:00")
    M.update_run(s.ws.warehouse, "trips", run_id, started_at=at, origin="airflow")
    s.af.runs[run_id] = {"state": "failed", "tasks": [{"task_id": "load", "state": "failed", "start": "1"}]}


def ask_for_everything(s):
    from pipeline_agent.runtime import incremental as INC
    INC.write_request(s.ws.state / "internal" / "backfill", "trips", None, by="test")


# ------------------------------------------------------------------ the system's own writes
def test_a_load_cut_off_before_its_record_is_no_outside_change_and_is_loaded_again(system, cut_off):
    s = system
    said = []
    s.svc.log = said.append
    ask_for_everything(s)                                        # the run rewrites the table with the same rows
    kill_a_load(s, cut_off, "scheduled__2")
    s.svc.poll_airflow()                                         # noticed, and started again through Airflow
    again = [r for r in s.af.runs if r.startswith("rerun__")]
    assert len(again) == 1 and s.af.runs[again[0]]["state"] == "success", said
    s.svc.warehouse_tick()
    s.svc.warehouse_tick(full_now=["trips"])
    assert s.store.incidents("check_family='warehouse'") == []


def test_the_check_between_the_cut_off_load_and_its_rerun_raises_nothing_and_holds_nothing(system, cut_off):
    """Exactly 22 December: the check looks after the run was closed and before any new load."""
    s = system
    before = snapshot(s)
    ask_for_everything(s)
    kill_a_load(s, cut_off, "scheduled__2")
    assert SE.close_unfinished(s.ws.warehouse, s.af, log=lambda *_: None)
    doc = s.svc.warehouse_tick()
    assert s.store.incidents("check_family='warehouse'") == [], doc["tables"]["trips"]
    s.af.trigger("trips", "scheduled__3")                        # not held
    assert M.run_status(s.ws.warehouse, "trips", "scheduled__3") == "succeeded"
    s.svc.warehouse_tick(full_now=["trips"])
    assert s.store.incidents("check_family='warehouse'") == [] and snapshot(s) == before


def test_new_rows_a_cut_off_load_wrote_are_known_as_its_own(fake_project, tmp_path, cut_off):
    """The cut-off write brought other rows than the last load on record: still this system's own."""
    from tests.storage.conftest import Maker
    st = loaded(Maker("bigquery", tmp_path / "warehouse", fake_project))
    on, off = cut_off
    exp = WC.expectations(st)["t"]
    for write in (lambda: st.replace_periods("t", {"p2": frame(5, 40)}, st.identity("t"), [], "loaded_at"),
                  lambda: st.replace_periods("t", {"p9": frame(2, 90)}, st.identity("t"), [], "loaded_at"),
                  lambda: load(st, {"p1": frame(4, 0)})):
        on()
        with pytest.raises(Killed):
            write()
        off()
        lk = WC.cheap(st, "t", exp)
        deep = WC.full(st, "t", exp, st.periods("t"), lk["identity"])
        mine, _ = WC.own_write(st, "t", lk, deep, st.last_change("t", lk["modified_ms"]))
        assert mine and not mine["landed"] and mine["rows"] == lk["rows"] != exp["rows"]
        break_in = Maker("bigquery", tmp_path / "warehouse", fake_project)
        change(break_in, st, rows_fn=lambda r: r[:-1])           # then somebody deletes a row
        lk = WC.cheap(st, "t", exp)
        deep = WC.full(st, "t", exp, st.periods("t"), lk["identity"])
        assert WC.own_write(st, "t", lk, deep, st.last_change("t", lk["modified_ms"])) == (None, 0)
        load(st, {"p1": frame(3, 0), "p2": frame(3, 10), "p3": frame(2, 20)})
        exp = WC.expectations(st)["t"]


def test_every_way_the_system_writes_is_its_own(system):
    s = system
    s.af.trigger("trips", "scheduled__2")
    s.svc.warehouse_tick()
    s.af.trigger("trips", "manual__1")
    s.svc.warehouse_tick()
    ask_for_everything(s)
    s.af.trigger("trips", "rerun__1")                            # a re-run that writes the table again
    s.svc.warehouse_tick()
    s.af.trigger("trips", "rerun__1")                            # Airflow runs the finished run's tasks again
    s.svc.warehouse_tick(full_now=["trips"])
    assert s.store.incidents("check_family='warehouse'") == []


def test_a_table_rewritten_with_the_same_rows_is_settled_once_and_loads_go_on(system):
    s = system
    tamper(s, lambda r: r[::-1])
    doc = s.svc.warehouse_tick()
    assert s.store.incidents("check_family='warehouse'") == []
    if s.backend == "bigquery":
        assert "same rows" in doc["tables"]["trips"]["state"]
    assert s.svc.warehouse_tick()["tables"]["trips"]["tier"] == "cheap"      # not read back at every pass
    s.af.trigger("trips", "scheduled__2")
    plan = s.ws.storage.read(lambda c: c.execute("SELECT reason FROM _pa_run_plans WHERE run_id='scheduled__2'").fetchone())
    assert "not as the last load left it" not in plan[0]


# ------------------------------------------------------------------ a real change from outside
@pytest.mark.parametrize("how", ["deleted", "added", "changed"])
def test_a_table_changed_from_outside_is_still_a_finding(system, how):
    s = system
    tamper(s, {"deleted": lambda r: r[:-2], "added": lambda r: r + r[:1],
               "changed": lambda r: [(*r[0][:-2], *r[1][-2:])[:len(r[0])], *r[1:-1], r[1]]}[how])
    s.svc.warehouse_tick(full_now=["trips"])
    found = open_wh(s)
    assert found and WC.CONTENT in {i["check_id"] for i in found}
    if s.backend == "bigquery":
        out = json.loads(next(i for i in found if i["check_id"] == WC.OUTSIDE)["observed_json"])
        assert out["differs"] == ["rows"] and out["modified_ms"]
        assert out["made_by"]["user"] == "someone@example.org" and not out["made_by"]["write_id"]


def test_a_change_from_outside_after_a_cut_off_load_is_found(system, cut_off):
    s = system
    ask_for_everything(s)
    kill_a_load(s, cut_off, "scheduled__2")
    SE.close_unfinished(s.ws.warehouse, s.af, log=lambda *_: None)
    s.svc.warehouse_tick()
    tamper(s, lambda r: r[:-1])
    s.svc.warehouse_tick(full_now=["trips"])
    assert WC.CONTENT in {i["check_id"] for i in open_wh(s)}


def test_an_open_finding_ends_by_itself_when_nothing_differs(system):
    """The four findings of 22 December were raised by the old rule: the next look ends them."""
    s = system
    tamper(s, lambda r: r[:-2])
    s.svc.warehouse_tick(full_now=["trips"])
    assert open_wh(s) and s.svc.life.holds_path.exists()
    if s.backend != "bigquery":
        pytest.skip("only a warehouse gives a table a last-changed time of its own")
    tamper(s, lambda _r: LOADED["rows"])                         # the same rows as loaded, at another time
    s.svc.warehouse_tick()
    assert open_wh(s) == []
    assert "trips" not in (s.svc.life.holds_path.read_text() if s.svc.life.holds_path.exists() else "")


LOADED: dict = {}


@pytest.fixture(autouse=True)
def _keep_the_loaded_rows(request):
    if "system" in request.fixturenames:
        s = request.getfixturevalue("system")
        if s.backend == "bigquery":
            ds = next(d for d in s.project.datasets if "trips" in s.project.datasets[d]["tables"])
            LOADED["rows"] = list(s.project.datasets[ds]["tables"]["trips"]["rows"])
        else:
            LOADED["rows"] = s.ws.storage.read(lambda c: [tuple(r) for r in c.execute("SELECT * FROM trips ORDER BY rowid")])
    yield


# ------------------------------------------------------------------ a finished run with no record, in the service
def test_the_service_notices_a_finished_airflow_run_it_holds_no_record_of(system):
    """X4 gave settle.unrecorded Airflow's status in the snapshot's shape in its test, and the service
    gave it another: it never fired. On 22 Dec four such runs were left without a word."""
    s = system
    end = (dt.datetime.now(dt.timezone.utc) - dt.timedelta(minutes=9)).isoformat()
    status = {"trips": {"paused": False, "active": True, "schedule": "At 00:00", "has_import_errors": False,
                        "last_run_state": "failed", "last_run_id": "scheduled__gone", "last_run_time": end,
                        "last_run_start": end, "last_run_end": end, "last_run_failed_tasks": ["extract"]}}
    s.af.status_all = lambda: status
    M.update_run(s.ws.warehouse, "trips", "scheduled__1", started_at="2026-01-01T00:00:00+00:00")
    s.svc.poll_airflow()
    rec = M.run_of(s.ws.warehouse, "trips", "scheduled__gone")
    assert rec and rec["status"] == "failed" and SE.NO_RECORD_WORDS in rec["error"]
    assert len([r for r in s.af.runs if r.startswith("rerun__")]) == 1


def test_a_load_stopped_every_time_is_not_started_again_for_ever(system):
    s = system
    s.svc.loads = [{"pipeline_id": "trips", "run_id": f"rerun__{n}", "again_for": f"rerun__{n - 1}" if n > 1 else "sched"}
                   for n in (1, 2, 3)]
    assert s.svc._times_again("rerun__3") == 3 and s.svc._times_again("sched") == 0
    M.start_run(s.ws.warehouse, "trips", "rerun__3", contract_version=1, origin="airflow", table="trips")
    said = []
    s.svc.log = said.append
    assert s.svc.start_again({"pipeline_id": "trips", "run_id": "rerun__3", "error": "x"}, {}) is None
    assert any("3 times in a row" in t for t in said)


def test_a_stopped_load_that_was_held_is_started_again_when_its_hold_lifts(system):
    """23 Dec: the poller refused to start two stopped loads again because they were held; the holds lifted by
    themselves 22 s later and nothing asked again, so two tables stayed behind until their next schedule."""
    s = system
    said = []
    s.svc.log = said.append
    tamper(s, lambda r: r[:-2])
    s.svc.warehouse_tick(full_now=["trips"])                       # held
    M.start_run(s.ws.warehouse, "trips", "scheduled__2", contract_version=1, origin="airflow", table="trips")
    kill_time = (dt.datetime.now(dt.timezone.utc) - dt.timedelta(minutes=10)).replace(microsecond=0).isoformat()
    M.update_run(s.ws.warehouse, "trips", "scheduled__1", started_at="2026-01-01T00:00:00+00:00")
    M.update_run(s.ws.warehouse, "trips", "scheduled__2", started_at=kill_time, status="running", phase="extract")
    s.af.runs["scheduled__2"] = {"state": "failed", "tasks": [{"task_id": "extract", "state": "failed", "start": "1"}]}
    again = lambda: [r for r in s.af.runs if r.startswith("rerun__")]  # noqa: E731
    s.svc.poll_airflow()
    s.svc.poll_airflow()
    assert again() == [] and sum("its loads are held" in str(t) for t in said) == 1      # said once
    tamper(s, lambda _r: LOADED["rows"])
    s.svc.warehouse_tick(full_now=["trips"])                       # right again: the hold lifts by itself
    s.svc.poll_airflow()
    s.svc.poll_airflow()
    assert len(again()) == 1 and s.af.runs[again()[0]]["state"] == "success"
    assert SE.came_from(s.ws.warehouse, again()[0]) == "scheduled__2" and s.svc._times_again(again()[0]) == 1
    s.svc.loads = []                                               # a service started since knows it from the record
    assert s.svc._times_again(again()[0]) == 1
