"""Brief AC, stage 7: what a table works out is watched from its first load on. Told, never repaired by itself."""
from __future__ import annotations

import pytest
import yaml

from pipeline_agent import normal as N
from pipeline_agent import plain as P
from pipeline_agent.dbt import derived as DV
from pipeline_agent.dbt import onlynew as ON
from pipeline_agent.detection.config import load_config
from tests.bikeshare.world import D
from tests.dbt.test_dbt_service import system  # noqa: F401  (the running system, on both storages)
from tests.dbt.test_x9_new_rows import Rig, work
from tests.storage.conftest import fake_project  # noqa: F401

CFG = load_config(workspace=False)


def with_figure(r, words="r.minutes * 60 as seconds,"):
    [model] = (r.pipes / "trips" / "models").glob("trips.sql")
    text = model.read_text()
    assert "r.minutes," in text
    model.write_text(text.replace("r.minutes,", f"r.minutes, {words}"))
    r.edit(listed)


def listed(raw):
    """The table's own list of columns takes the new one in."""
    [c] = [c for c in raw["validation_checks"] if c["type"] == "columns"]
    c["params"]["columns"].insert(c["params"]["columns"].index("minutes") + 1, "seconds")


def spoil(r, day, minutes=9_000_000):
    r.rewrite_rides(day, lambda rows: rows[0].update(minutes=minutes))


def found(r, fine=()):
    return DV.findings(r.loc.warehouse, "trips", "trips", CFG, fine)


def test_a_figure_far_outside_the_others_is_told_after_the_first_load(tmp_path):
    r = Rig(tmp_path, days=6)
    with_figure(r)
    assert r.run()["ok"]
    doc = DV.of(r.loc.warehouse, "trips")["columns"]
    assert set(doc) == {"seconds"} and found(r) == []                 # minutes is the source's own: watched there
    spoil(r, D(3))
    assert r.run()["ok"]
    [f] = found(r)
    assert f["check_id"] == "result.far_out:seconds" and f["source_id"] == "warehouse.trips"
    [d] = f["observed"]["per_file"].values()
    assert d["count"] == 1 and d["most"] == 540_000_000
    said = P.seen(f)
    assert "540,000,000" in said and "Nothing is changed by itself" in said


def test_it_is_seen_too_when_only_the_new_rows_were_added(tmp_path):
    r = Rig(tmp_path, days=6)
    with_figure(r)
    assert r.run()["ok"]
    r.arrive(D(6))
    spoil(r, D(6))
    assert r.run()["ok"]
    assert work(r)["how"] in (ON.RL.APPEND, ON.RL.KEYS)
    assert [f["check_id"] for f in found(r)] == ["result.far_out:seconds"]


def test_an_answer_holds_up_to_the_size_it_was_given_for(tmp_path):
    r = Rig(tmp_path, days=6)
    with_figure(r)
    spoil(r, D(3))
    assert r.run()["ok"]
    [f] = found(r)
    rec = N.accept(tmp_path, {**f, "period": "-"}, "Noor", "said to be fine")
    fine = N.fine(tmp_path)["warehouse.trips"]
    assert rec and found(r, fine) == [] and "540,000,000" in N.says(rec)
    spoil(r, D(4), 90_000_000)
    assert r.run()["ok"]
    assert len(found(r, fine)) == 1


def test_a_total_larger_than_what_the_source_holds_is_told(tmp_path):
    r = Rig(tmp_path, days=6)
    [model] = (r.pipes / "trips" / "models").glob("trips.sql")
    for own in (r.pipes / "trips" / "tests").glob("*.sql"):          # the fixture's own check is about its old query
        own.unlink()
    twice = "(select 1 as side union all select 2 as side) t"
    model.write_text("select r.ride_ref, sum(r.fare_eur) as earned, sum(r.minutes) as minutes, min(r._period) as ride_date\n"
                     "from {{ ref('cleaned_rides') }} r group by r.ride_ref\n")
    r.edit(lambda raw: raw.update(validation_checks=[{"id": "keys", "type": "unique", "params": {"columns": ["ride_ref"]}}]))
    res = r.run()
    assert res["ok"], res["errors"]
    doc = DV.of(r.loc.warehouse, "trips")["columns"]
    assert doc["earned"]["there"]["source"] == "rides" and doc["earned"]["there"]["total"] == pytest.approx(doc["earned"]["total"])
    assert found(r) == []
    model.write_text(model.read_text().replace(" r group by", f" r cross join {twice} group by"))
    res = r.run()
    assert res["ok"], res["errors"]
    f = {x["check_id"]: x for x in found(r)}["result.more_than_there:earned"]
    assert f["observed"]["per_file"]["trips"]["times"] == pytest.approx(2.0)
    assert "2.00 times as much" in P.seen(f)


def test_the_running_system_tells_it_at_once_and_sends_nobody_to_repair_it(system):  # noqa: F811
    s = system
    [model] = (s.ws.pipelines / "trips" / "models").glob("trips.sql")
    model.write_text(model.read_text().replace("r.minutes,", "r.minutes, r.minutes * 60 as seconds,"))
    contract = s.ws.contracts / "trips.yaml"
    raw = yaml.safe_load(contract.read_text())
    listed(raw)
    contract.write_text(yaml.safe_dump(raw, sort_keys=False))
    path = s.rides(D(3))
    head, first, *rest = path.read_text().splitlines()
    row = first.split(";")
    row[head.split(";").index("minutes")] = "9000000"
    path.write_text("\n".join([head, ";".join(row), *rest]) + "\n")
    s.af.trigger("trips", "scheduled__2")
    assert s.af.runs["scheduled__2"]["state"] == "success", s.af.logs
    s.af.status = lambda: None
    s.af.status_all = lambda: {"trips": {"paused": False, "last_run_id": "scheduled__2", "last_run_state": "success",
                                         "last_run_failed_tasks": [], "active": True}}
    s.svc.poll_airflow()
    s.svc.poll_airflow()
    if s.backend != "local":                                  # the stand-in for the warehouse runs no SQL of its own
        return
    [inc] = s.store.incidents("check_id='result.far_out:seconds'")
    assert not inc["backlog"] and inc["status"] in ("open", "escalated") and not s.store.jobs(kind="heal")
