"""The warehouse checks in a running system, on both backends: a change made outside a load becomes
an incident that holds the pipeline's loads; "rebuild from sources" is a normal load that makes the
table right again; and what is not a finding -- a load in flight, the test area, any load the system
makes, an approved proposal's included -- raises nothing."""
from __future__ import annotations

import sqlite3
import sys

import pytest

from pipeline_agent import workspace as W
from pipeline_agent.runtime.storage import CHECK
from pipeline_agent.runtime.storage import watch as WC
from pipeline_agent.runtime.storage import workspace as SW
from tests.lifecycle.test_bikeshare_lifecycle import Sys


@pytest.fixture(params=["local", "bigquery"])
def system(request, tmp_path, fake_project, monkeypatch):
    if request.param == "bigquery":
        real = W.init

        def init(*a, **k):
            k["extra"] = {**(k.get("extra") or {}), "storage": {"backend": "bigquery", "bigquery": {
                "project": "fake-project", "location": "EU", "expiry_days": 60}}}
            return real(*a, **k)
        monkeypatch.setattr(W, "init", init)
    for m in ("trips", "trips.pipeline"):
        sys.modules.pop(m, None)
    s = Sys(tmp_path)
    if request.param == "bigquery":
        s.ws.storage.ensure_dataset()
    s.backend, s.project = request.param, fake_project
    s.detect()
    s.af.trigger("trips", "scheduled__1")
    assert s.af.runs["scheduled__1"]["state"] == "success"
    yield s
    s.stop()
    for m in ("trips", "trips.pipeline"):
        sys.modules.pop(m, None)


def snapshot(s):
    """The table's rows without their load time (which a rebuild sets anew)."""
    cols, rows = s.ws.storage.fetch("trips")
    keep = [i for i, c in enumerate(cols) if c != cols[-1]]
    assert len(keep) == len(cols) - 1
    return [cols[i] for i in keep], sorted((tuple(r[i] for i in keep) for r in rows), key=repr)


def tamper(s, rows_fn):
    if s.backend == "bigquery":
        s.project.tamper("pa_bike_live" if "pa_bike_live" in s.project.datasets else
                         next(d for d in s.project.datasets if d.endswith("_live")), "trips", rows_fn=rows_fn)
        return
    con = sqlite3.connect(s.ws.storage.path)
    with con:
        cols = [r[1] for r in con.execute('PRAGMA table_info("trips")')]
        rows = rows_fn([tuple(r) for r in con.execute('SELECT * FROM "trips" ORDER BY rowid')])
        con.execute('DELETE FROM "trips"')
        con.executemany(f'INSERT INTO "trips" VALUES ({",".join("?" * len(cols))})', rows)
    con.close()


def open_wh(s):
    return s.store.incidents("check_family='warehouse' AND status<>'resolved'")


def test_normal_loads_raise_nothing(system):
    s = system
    doc = s.svc.warehouse_tick(full_now=["trips"])
    assert doc["tables"]["trips"]["state"] == "as its loads left it" and doc["tables"]["trips"]["tier"] == "full"
    for k in range(2, 5):                                                     # more loads, each looked at after
        s.af.trigger("trips", f"scheduled__{k}")
        s.svc.warehouse_tick(full_now=["trips"])
    assert s.store.incidents("check_family='warehouse'") == []


def test_an_outside_change_holds_the_loads_until_a_person_rebuilds_the_table(system):
    s = system
    clean = snapshot(s)
    tamper(s, lambda r: r[:-2])                                               # two rows deleted from outside
    s.svc.warehouse_tick(full_now=["trips"])
    incs = open_wh(s)
    assert WC.CONTENT in {i["check_id"] for i in incs}
    assert {i["status"] for i in incs} == {"escalated"} and s.store.jobs(kind="heal") == []
    s.af.trigger("trips", "scheduled__2")                                     # the next load is held
    from pipeline_agent.runtime import metadata as M
    assert M.run_status(s.ws.warehouse, "trips", "scheduled__2") == "held"
    assert snapshot(s) != clean
    out = s.svc.incident_action("rebuild_table", incs[0]["incident_id"], channel="test")
    assert out["run_id"].startswith("rebuild__") and s.af.runs[out["run_id"]]["state"] == "success"
    assert snapshot(s) == clean                                               # the table is right again
    s.svc.warehouse_tick(full_now=["trips"])
    assert open_wh(s) == []
    assert {i["resolution"] for i in s.store.incidents("check_family='warehouse'")} == {"fix_verified"}
    req = (s.ws.state / "internal" / "backfill" / "trips.json").read_text()
    assert "via test: rebuild from the sources" in req                       # who chose it is on the request


def test_a_load_in_flight_is_not_a_finding(system):
    s = system
    st = s.ws.storage
    st.execute([["INSERT INTO _pa_runs (pipeline_id, run_id, status, started_at, origin) VALUES (?,?,?,?,?)",
                 ["trips", "inflight__1", "running", __import__("pipeline_agent.runtime.metadata",
                                                               fromlist=["utc_now"]).utc_now(), "airflow"]]])
    tamper(s, lambda r: r[:-1])                                               # as a load half done would look
    doc = s.svc.warehouse_tick(full_now=["trips"])
    assert "in flight" in doc["tables"]["trips"]["state"] and open_wh(s) == []
    st.execute([["UPDATE _pa_runs SET status='failed' WHERE run_id=?", ["inflight__1"]]])
    s.svc.warehouse_tick(full_now=["trips"])
    assert open_wh(s)                                                         # not in flight any more: found


def test_the_test_area_is_not_watched(system):
    s = system
    scope = SW.storage(s.ws, SW.TEST, "try1")
    if hasattr(scope, "ensure_dataset"):
        scope.ensure_dataset()
    import pandas as pd
    scope.replace_table("trips", pd.DataFrame({"a": ["x", "y"]}), [["CREATE TABLE IF NOT EXISTS _pa_t (v TEXT)", []],
                                                                  ["INSERT INTO _pa_t VALUES (?)", [CHECK]]],
                        {"p": pd.DataFrame({"a": ["x", "y"]})})
    assert WC.expectations(scope)["trips"]["rows"] == 2                     # the scope records its loads too
    scope.drop_table("trips")                                                 # and is changed: not live, not watched
    doc = s.svc.warehouse_tick(full_now=["trips"])
    assert set(doc["tables"]) == {"trips"} and doc["tables"]["trips"]["state"] == "as its loads left it"
    assert open_wh(s) == []


def test_the_check_before_a_load_and_what_a_person_sees(system):
    s = system
    tamper(s, lambda r: r + [r[0]])
    from pipeline_agent.dashboard.render import incident_action
    s.svc.warehouse_tick()
    [i] = [x for x in open_wh(s) if x["check_id"] == WC.CONTENT] or [None]
    if i is None:                                                             # local: the cheap tier saw no change
        assert s.backend == "local"
        s.svc.warehouse_tick(full_now=["trips"])
        [i] = [x for x in open_wh(s) if x["check_id"] == WC.CONTENT]
    html = str(incident_action(i))
    assert "Rebuild from sources" in html and "I made this change on purpose" in html
    out = s.svc.incident_action("meant_table", i["incident_id"], note="testing", channel="test")
    assert out["resolution"] == "resolved_by_person" and open_wh(s) == []
    s.svc.warehouse_tick(full_now=["trips"])
    assert open_wh(s) == []                                                   # the same change is not raised again


def test_a_run_that_died_does_not_hide_its_table(system):
    """A task killed by the machine never writes its end: Airflow, asked well after the run began,
    shows nothing under way, and the table is looked at again."""
    import time
    from pipeline_agent.runtime import metadata as M
    s = system
    st = s.ws.storage
    started = M.utc_now()
    st.execute([["INSERT INTO _pa_runs (pipeline_id, run_id, status, started_at, origin) VALUES (?,?,?,?,?)",
                 ["trips", "died__1", "running", started, "airflow"]]])
    begun = __import__("datetime").datetime.fromisoformat(started).timestamp()
    idle = {"trips": {"last_run_state": "failed", "last_run_id": "died__1"}}
    busy = {"trips": {"last_run_state": "running", "last_run_id": "died__1"}}
    assert WC.running(st, "trips")                                            # Airflow not asked: the record decides
    assert WC.running(st, "trips", (idle, begun + 5))                         # asked too soon after it began
    assert WC.running(st, "trips", (busy, begun + 300))                       # Airflow still runs it
    assert not WC.running(st, "trips", (idle, begun + 300))                   # it died
    tamper(s, lambda r: r[:-1])
    doc = WC.look(s.ws, full_now=["trips"], airflow=(idle, time.time() + 300))
    assert [f["check_id"] for f in doc["pipelines"]["trips"]["findings"]] and \
        "in flight" not in doc["tables"]["trips"]["state"]


def test_a_reload_asked_while_nothing_ran_is_started_once(system, monkeypatch):
    """A rebuild chosen while the service or Airflow was down is not left for the next scheduled
    run: the service starts it, once, unless a run under way or a later run takes it."""
    from pipeline_agent import service as SV
    from pipeline_agent.runtime import incremental as INC
    s = system
    INC.write_request(s.ws.state / "internal" / "backfill", "trips", None, by="a person via cli")
    assert list(SV.pending_requests(s.ws)) == ["trips"]
    assert s.svc.start_waiting_requests() == []                                 # just asked: its asker starts it
    monkeypatch.setattr(SV, "REQUEST_GRACE_S", 0)
    before = set(s.af.runs)
    s.svc.airflow_status.put({"trips": {"last_run_state": "running"}})
    assert s.svc.start_waiting_requests() == [] and set(s.af.runs) == before     # a run under way takes it
    s.svc.airflow_status.put({"trips": {"last_run_state": "success"}})
    [(pid, rid)] = s.svc.start_waiting_requests()
    assert pid == "trips" and rid.startswith("reprocess__") and s.af.runs[rid]["state"] == "success"
    assert SV.pending_requests(s.ws) == {}                                       # the run answered it
    assert s.svc.start_waiting_requests() == [] and set(s.af.runs) == before | {rid}


def _forget_expectations(s):
    s.ws.storage.execute([["DELETE FROM _pa_table_expect", []]])
    assert WC.expectations(s.ws.storage) == {}


def test_a_table_loaded_before_the_checks_began_is_watched_from_the_first_look(system):
    """An upgraded workspace: the loads recorded what they wrote, but no expectation. The first look
    reads the table back; equal to what the loads wrote, it is watched from then on."""
    s = system
    _forget_expectations(s)
    doc = s.svc.warehouse_tick()
    assert doc["tables"]["trips"]["state"].startswith("as its loads left it") and not open_wh(s)
    assert "trips" in WC.expectations(s.ws.storage)
    tamper(s, lambda r: r[:-1])                                               # watched now: a change is found
    s.svc.warehouse_tick()
    assert {i["check_id"] for i in open_wh(s)} >= {"warehouse.changed_outside_load", "warehouse.content_differs"}


def test_a_table_changed_before_the_checks_began_is_a_finding_not_the_new_normal(system):
    s = system
    _forget_expectations(s)
    tamper(s, lambda r: r[:-1])
    s.svc.warehouse_tick()
    assert [i["check_id"] for i in open_wh(s)] == ["warehouse.content_differs"]
    assert "trips" not in WC.expectations(s.ws.storage)                       # never adopted as it is
    s.svc.warehouse_tick()
    [inc] = open_wh(s)
    assert inc["occurrence"] == 1                                             # the same finding, not a new one


def test_a_look_that_reads_no_row_never_ends_a_content_finding(system):
    """A value changed in place, the count and (locally) the row ids kept: only a read-back sees it.
    The look before a load reads no row and must not call it gone; once a rebuild has written the
    table, the next pass reads it back and only then ends it."""
    s = system
    clean = snapshot(s)

    def one_value(rows):
        r = list(rows[0])
        r[1] = "changed outside"
        return [tuple(r)] + rows[1:]
    if s.backend == "local":                                                  # in place: same count, same row ids
        con = sqlite3.connect(s.ws.storage.path)
        with con:
            col = [r[1] for r in con.execute('PRAGMA table_info("trips")')][1]
            con.execute(f'UPDATE "trips" SET "{col}"=? WHERE rowid=(SELECT MIN(rowid) FROM "trips")',
                        ("changed outside",))
        con.close()
    else:                                                                     # BigQuery: any write is a new table version
        tamper(s, one_value)
    s.svc.warehouse_tick(full_now=["trips"])
    [inc] = [i for i in open_wh(s) if i["check_id"] == WC.CONTENT]
    for _ in range(2):
        doc = s.svc.warehouse_tick(only=["trips"], interval=False)             # as a load's look is
        assert doc["tables"]["trips"]["tier"] == ("cheap" if s.backend == "local" else "full")
        assert s.store.incident(inc["incident_id"])["status"] != "resolved"
    out = s.svc.incident_action("rebuild_table", inc["incident_id"], channel="test")
    assert s.af.runs[out["run_id"]]["state"] == "success" and snapshot(s) == clean
    doc = s.svc.warehouse_tick(only=["trips"], interval=False)                 # a load since: read back
    assert doc["tables"]["trips"]["tier"] == "full"
    assert s.store.incident(inc["incident_id"])["resolution"] == "fix_verified" and open_wh(s) == []
    doc = s.svc.warehouse_tick(only=["trips"], interval=False)
    assert doc["tables"]["trips"]["tier"] == "cheap"                           # and not again and again


def test_a_rebuild_started_at_once_is_not_started_again(system):
    """Between a rebuild's start and its run being recorded the service may look: the request
    says a run was started for it, so no second run is started."""
    from pipeline_agent import service as SV
    s = system
    s.svc.airflow_status.put({"trips": {"last_run_state": "success"}})           # a status from before the start
    rid = SV.start_rebuild(s.ws.root, "trips", {"decided_by": "a person", "decided_via": "test"},
                           trigger=lambda pid: "rebuild__not_yet_recorded")
    assert rid == "rebuild__not_yet_recorded"
    assert SV.pending_requests(s.ws) == {} and s.svc.start_waiting_requests() == []


def test_a_load_does_not_wait_for_the_daily_full_comparison(system, monkeypatch):
    """Brief X9: the comparison of every row, due once a day, read for minutes while each load that asked for its
    own look stood behind it. The load's look is answered meanwhile, and the comparison still counts."""
    import threading
    s = system
    real, reading, go_on = WC.full, threading.Event(), threading.Event()

    def slow(*a, **k):
        reading.set()
        assert go_on.wait(60)
        return real(*a, **k)
    monkeypatch.setattr(WC, "full", slow)
    f = WC.state_file(s.ws)                                                    # a day has passed since the last one
    f.write_text(f.read_text().replace('"last_full"', '"last_full_before"')) if f.is_file() else None
    done = {}
    daily = threading.Thread(target=lambda: done.update(doc=s.svc.warehouse_tick()), daemon=True)
    daily.start()
    try:
        assert reading.wait(60)
        load = threading.Thread(target=lambda: done.update(look=s.svc.warehouse_tick(only=["trips"], interval=False)), daemon=True)
        load.start()
        load.join(20)
        assert "look" in done and "doc" not in done                           # answered while the rows are being read
    finally:
        go_on.set()
        daily.join(60)
    assert done["doc"]["tables"]["trips"]["tier"] == "full" and open_wh(s) == []
