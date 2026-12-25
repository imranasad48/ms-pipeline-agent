"""Brief X8, stage A, in a running system: what the loads did and are doing is said as it is, and a load that
failed for good is tried again without waiting for the next file."""
from __future__ import annotations

import datetime as dt
import sqlite3

import pytest
import yaml

from pipeline_agent.runtime import metadata as M
from pipeline_agent.runtime import settle as SE
from pipeline_agent.runtime.storage import watch as WC
from tests.dashboard.test_ui import get, system, visible  # noqa: F401  (fixture)

NET = "ConnectionError: the network went away"


def ago(minutes) -> str:
    return (dt.datetime.now(dt.timezone.utc) - dt.timedelta(minutes=minutes)).replace(microsecond=0).isoformat()


def failed(s, run_id: str, minutes: float, error: str = NET):
    db = s.ws.warehouse
    if (first := M.latest_run(db, "trips")) and first["status"] == "succeeded":
        M.update_run(db, "trips", first["run_id"], started_at="2026-01-01T00:00:00+00:00")
    M.start_run(db, "trips", run_id, contract_version=1, origin="airflow", table="trips")
    M.update_run(db, "trips", run_id, status="failed", phase="load", started_at=ago(minutes + 1),
                 finished_at=ago(minutes), error=error)
    s.af.runs[run_id] = {"state": "failed", "tasks": [{"task_id": "load", "state": "failed", "start": "1"}]}


def again(s) -> list:
    return [r for r in s.af.runs if r.startswith("rerun__")]


def test_a_load_that_failed_for_good_is_tried_again_by_itself_after_a_wait(system):
    s = system
    failed(s, "arrival__2", 2)
    s.svc.poll_airflow()
    assert again(s) == []                                            # not at once
    M.update_run(s.ws.warehouse, "trips", "arrival__2", finished_at=ago(SE.AGAIN_AFTER_MIN[0] + 1))
    s.svc.poll_airflow()
    s.svc.poll_airflow()
    assert len(again(s)) == 1 and M.run_status(s.ws.warehouse, "trips", again(s)[0]) == "succeeded"
    page = visible(get(s, "/activity")[1])
    assert "A run of Trips failed" in page and "The system started the load again by itself." in page


@pytest.mark.parametrize("error", ["ValidationFailed: 1 of 12 checks failed", "SourceError: rides: has no column 'x'"])
def test_a_load_the_same_files_would_fail_again_is_not_tried_again(system, error):
    s = system
    failed(s, "arrival__2", 600, error)
    s.svc.poll_airflow()
    assert again(s) == []


def test_the_waits_grow_and_end(tmp_path):
    run = {"error": NET, "finished_at": ago(0)}
    due = [SE.again_at(run, n) for n in range(len(SE.AGAIN_AFTER_MIN) + 1)]
    assert due[-1] is None and all(due[:-1]) and due[:-1] == sorted(due[:-1])


def test_a_stopped_load_of_unknown_end_is_due_at_once():
    run = {"error": SE.NO_RECORD_WORDS}
    assert SE.again_at(run, 0) <= dt.datetime.now(dt.timezone.utc)


def test_home_says_which_table_is_behind_until_the_load_succeeds(system):
    s = system
    failed(s, "arrival__2", 1)
    page = visible(get(s, "/")[1])
    assert "Trips is behind" in page and "tries it again by itself" in page and "is up to date" not in page
    # between the first try and the second (the record of the first is kept, the run is under way again)
    M.next_try(s.ws.warehouse, "trips", "arrival__2", "load")
    page = visible(get(s, "/")[1])
    assert "Trips is behind" in page and "being tried again now" in page and "is up to date" not in page
    M.update_run(s.ws.warehouse, "trips", "arrival__2", status="succeeded", phase="done", error=None, finished_at=M.utc_now())
    page = visible(get(s, "/activity")[1])
    assert "A load of Trips failed at try 1" in page and "It was tried again by itself." in page


def test_a_load_asked_for_is_said_to_be_loading_and_never_up_to_date(system):
    s = system
    M.update_run(s.ws.warehouse, "trips", M.latest_run(s.ws.warehouse, "trips")["run_id"], started_at=ago(9))
    s.svc.loads = [{"pipeline_id": "trips", "run_id": "arrival__7", "requested_at": dt.datetime.now().timestamp()}]
    s.svc._save_loads()                                              # Airflow has it; its first step has not begun
    page = visible(get(s, "/")[1])
    assert "New files of Trips are being loaded now" in page and "is up to date" not in page
    M.start_run(s.ws.warehouse, "trips", "arrival__7", contract_version=1, origin="airflow", table="trips")
    assert "New files of Trips are being loaded now" in visible(get(s, "/")[1])
    M.update_run(s.ws.warehouse, "trips", "arrival__7", status="succeeded", phase="done", finished_at=M.utc_now())
    assert "being loaded now" not in visible(get(s, "/")[1])


def test_a_load_of_another_table_that_writes_the_shared_table_is_a_load_in_flight(system):
    """A raw table is listed under one pipeline; the load of a second table that reads the source writes it too."""
    s = system
    name, _real, _pid, _st = next(x for x in WC.watched(s.ws) if x[2] == "trips")
    raw = yaml.safe_load((s.ws.contracts / "trips.yaml").read_text())
    raw["pipeline_id"] = "second"
    second = s.ws.contracts / "second.yaml"
    second.write_text(yaml.safe_dump(raw, sort_keys=False))
    assert sorted(WC.readers(s.ws)[name]) == ["second", "trips"]
    con = sqlite3.connect(s.ws.storage.path)
    with con:                                                        # the table is not as the last load left it ...
        con.execute("DELETE FROM trips WHERE rowid IN (SELECT rowid FROM trips LIMIT 2)")
    con.close()
    M.start_run(s.ws.warehouse, "second", "arrival__1", contract_version=1, origin="airflow", table="second")
    s.svc.warehouse_tick()                                           # ... because a load is writing it
    assert s.store.incidents("check_family='warehouse'") == []
    M.update_run(s.ws.warehouse, "second", "arrival__1", status="succeeded", finished_at=M.utc_now())
    s.svc.warehouse_tick()                                           # no load is: a change nobody owns is still found
    assert s.store.incidents("check_family='warehouse'") != []
