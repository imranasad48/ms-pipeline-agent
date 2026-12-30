"""Brief AC, stage 6: a value that does not fit its type is told, with its count, and stops no load."""
from __future__ import annotations

import pytest

from pipeline_agent import plain
from pipeline_agent.dbt import cleaned as CL
from pipeline_agent.dbt import onlynew as ON
from pipeline_agent.dbt import unfit as UF
from pipeline_agent.detection import kinds as KN
from pipeline_agent.runtime import metadata as M
from tests.bikeshare.world import D
from tests.dbt.test_dbt_service import system  # noqa: F401  (the running system, on both storages)
from tests.dbt.test_x9_new_rows import Rig, work
from tests.storage.conftest import fake_project  # noqa: F401

ID = "cleaned.rides.types_hold"


def spoil(r, day, n):
    r.rewrite_rides(day, lambda rows: [x.update(fare_eur="free") for x in rows[:n]])


def check(r) -> dict:
    return {c["check_id"]: c for c in M.latest_run(r.loc.warehouse, "trips")["checks"]}[ID]


def test_the_other_rows_load_and_the_count_stays_known_while_new_rows_are_added(tmp_path):
    r = Rig(tmp_path, days=4)
    assert r.run()["ok"]
    r.arrive(D(4))
    spoil(r, D(4), 3)
    res = r.run()
    assert res["ok"], res["errors"]
    assert work(r)["how"] in (ON.RL.APPEND, ON.RL.KEYS)
    c = check(r)
    assert not c["passed"] and c["failing_rows"] == 3 and "is loaded, and the value is empty" in c["message"]
    for day, n, total in ((5, 0, 3), (6, 2, 5)):               # a later delivery does not make the earlier ones readable
        r.arrive(D(day))
        if n:
            spoil(r, D(day), n)
        assert r.run()["ok"]
        assert work(r)["how"] in (ON.RL.APPEND, ON.RL.KEYS)
        assert CL.tests_of(r.layer("cleaned"), "rides")[ID]["failing_rows"] == total
    found = UF.finding(r.loc.warehouse, "trips", "trips", ["rides", "dock_feed"])
    assert found["check_id"] == UF.CHECK and found["observed"]["sources"]["rides"]["rows"] == 5
    assert UF.finding(r.loc.warehouse, "trips", "trips", ["rides", "dock_feed"], told=["rides"]) is None
    was = r.table("ready", "trips", without=("ingested_at",))
    for layer in ("ready", "cleaned", "raw"):
        r.layer(layer).destroy()
    assert r.run()["ok"]                                       # everything built again from the files: the same table
    assert r.table("ready", "trips", without=("ingested_at",)) == was and check(r)["failing_rows"] == 5


def test_corrected_files_end_the_finding(tmp_path):
    r = Rig(tmp_path, days=4)
    spoil(r, D(2), 2)
    assert r.run()["ok"] and UF.finding(r.loc.warehouse, "trips", "trips", ["rides"])
    r.rewrite_rides(D(2), lambda rows: None)
    assert r.run()["ok"]
    assert check(r)["passed"] and UF.finding(r.loc.warehouse, "trips", "trips", ["rides"]) is None


def test_a_running_system_loads_the_file_and_tells_what_it_could_not_read_once(system):  # noqa: F811
    s = system
    path = s.rides(D(3))                                          # an ordinary day of the history, delivered again
    lines = path.read_text().splitlines()
    head = lines[0].split(";")
    at = head.index("fare_eur")
    row = lines[1].split(";")
    row[at] = "free"
    path.write_text("\n".join([lines[0], ";".join(row), *lines[2:]]) + "\n")
    s.af.trigger("trips", "scheduled__2")
    assert s.af.runs["scheduled__2"]["state"] == "success", s.af.logs
    s.af.status = lambda: None
    dags = {"trips": {"paused": False, "last_run_id": "scheduled__2", "last_run_state": "success",
                      "last_run_failed_tasks": [], "active": True}}
    s.af.status_all = lambda: dags
    s.svc.poll_airflow()
    [inc] = s.store.incidents(f"check_id='{UF.CHECK}'")           # no check of the files had told it: the engine did
    assert "1 row of rides has a value that cannot be read as the type" in plain.seen(inc)
    s.svc.poll_airflow()
    assert len(s.store.incidents(f"check_id='{UF.CHECK}'")) == 1
    s.detect()
    typed = [i for i in s.store.incidents("check_id LIKE 'schema.type_change%'") if i["status"] != "resolved"]
    assert typed
    s.svc.poll_airflow()                                          # the file's own finding tells it: not twice
    [inc] = s.store.incidents(f"check_id='{UF.CHECK}'")
    assert inc["status"] == "resolved"


B = {ID: "fail"}
SAME = [{"check_id": ID, "failing_rows": 4}]


@pytest.mark.parametrize("now,about,kept,left", [
    (4, (), None, None),                       # there before, there after, and the change is about something else
    (5, (), "pass", "fail"),                   # the change makes more values unreadable
    (4, ("rides",), "fail", "fail"),           # the change was to make them readable
])
def test_a_repair_is_not_judged_by_values_it_is_not_about(now, about, kept, left):
    before, after = {f"validate:{k}": v for k, v in B.items()}, {f"validate:{k}": v for k, v in B.items()}
    UF.as_before(before, after, SAME, [{"check_id": ID, "failing_rows": now}], about)
    assert (before.get(f"validate:{ID}"), after.get(f"validate:{ID}")) == (kept, left)


def test_the_new_kind_keeps_the_promises_of_every_kind():
    assert UF.CHECK in plain.KINDS and "values_unfit" in str(vars(KN))
