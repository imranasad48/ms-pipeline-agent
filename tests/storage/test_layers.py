"""The three layers of a workspace's storage (raw, cleaned, ready), each with a live and a test
area, on both backends (brief T1, part 1): where each is, that a workspace which uses only ready
gets nothing new, and that one writer, the warehouse checks, the expiry watch and the read copy
cover a table of any layer. BigQuery is the stand-in of tests/storage/fake_bigquery.py."""
from __future__ import annotations

import dataclasses
import sqlite3
import sys

import pytest
import yaml

from pipeline_agent import workspace as W
from pipeline_agent.runtime.context import RunLocations
from pipeline_agent.runtime.landing import Landing
from pipeline_agent.runtime.storage import connect as CN
from pipeline_agent.runtime.storage import keep, owner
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
    yield s
    s.stop()
    for m in ("trips", "trips.pipeline"):
        sys.modules.pop(m, None)


def rides(ws) -> dict:
    raw = yaml.safe_load((ws.contracts / "trips.yaml").read_text())
    return next(x for x in raw["sources"] if x["id"] == "rides")


def land(s, st, run_id="land1"):
    """Land the rides source in the raw storage ``st``, as a dbt pipeline's run does."""
    st.ensure()
    loc = RunLocations(s.world.root, s.ws.contracts, st.address, s.ws.root / "scratch_land", ("answer_key.*",),
                       cache=s.ws.root / "cache_land")
    return Landing(rides(s.ws)).land(run_id, loc, log=lambda *_: None)


def as_dbt(s):
    """The workspace's contract says its pipeline is a dbt one: its raw and cleaned tables are its
    sources' (the contract is read as written; nothing is built here)."""
    p = s.ws.contracts / "trips.yaml"
    raw = yaml.safe_load(p.read_text())
    raw["kind"] = "dbt"
    p.write_text(yaml.safe_dump(raw, sort_keys=False))


def test_each_layer_has_a_live_and_a_test_area_of_its_own(system):
    s = system
    seen = set()
    for layer in SW.LAYERS:
        live, test = SW.live(s.ws, layer), SW.test(s.ws, "try1", layer)
        assert SW.locate(s.ws, live) == (SW.LIVE, None, layer)
        assert SW.locate(s.ws, test) == (SW.TEST, "try1", layer)
        assert SW.locate(s.ws, SW.sibling(test, s.ws, SW.RAW)) == (SW.TEST, "try1", SW.RAW)
        seen |= {live.record_file, test.record_file}
        assert owner.is_live_file(s.ws.root, live.record_file) and not owner.is_live_file(s.ws.root, test.record_file)
    assert len(seen) == 6                                               # six places, none shared
    assert SW.live(s.ws).record_file == s.ws.storage.record_file         # ready is the storage there always was
    said = "\n".join(CN.text(CN.describe(s.ws)))
    for layer in SW.LAYERS:
        assert f"layer       {layer}" in said
    assert said.count("not used yet") == 2                              # raw and cleaned


def test_a_workspace_that_uses_only_ready_gets_nothing_new(system):
    s = system
    s.detect()
    s.af.trigger("trips", "scheduled__1")
    s.svc.warehouse_tick(full_now=["trips"])
    keep.tick(s.ws, s.af)
    CN.describe(s.ws)
    assert sorted(SW.live_layers(s.ws)) == [SW.READY]
    assert [n for n, *_ in WC.watched(s.ws)] == ["trips"]
    if s.backend == "bigquery":
        assert sorted(s.project.datasets) == ["pa_bike_live"] or sorted(s.project.datasets) == [
            "pa_bike_live", "pa_bike_test"]
    names = {p.name for p in s.ws.warehouse_dir.iterdir()}
    assert not any("raw" in n or "cleaned" in n for n in names)


def test_a_try_in_the_test_area_holds_every_layer_and_is_removed_whole(system):
    s = system
    raw = SW.test(s.ws, "try1", SW.RAW)
    land(s, raw)
    assert raw.info("rides")["rows"] > 0
    assert SW.scopes(s.ws) == ["try1"]
    assert not SW.live(s.ws, SW.RAW).exists()                           # a try never touches live
    SW.clean(s.ws, "try1")
    assert SW.scopes(s.ws) == [] and SW.test(s.ws, "try1", SW.RAW).info("rides") is None


def tamper_raw(s, rows_fn):
    st = SW.live(s.ws, SW.RAW)
    if s.backend == "bigquery":
        s.project.tamper("pa_bike_raw_live", "rides", rows_fn=rows_fn)
        return
    con = sqlite3.connect(st.path)
    with con:
        cols = [r[1] for r in con.execute('PRAGMA table_info("rides")')]
        rows = rows_fn([tuple(r) for r in con.execute('SELECT * FROM "rides" ORDER BY rowid')])
        con.execute('DELETE FROM "rides"')
        con.executemany(f'INSERT INTO "rides" VALUES ({",".join("?" * len(cols))})', rows)
    con.close()


def test_a_raw_table_is_watched_and_a_change_from_outside_is_found(system):
    s = system
    as_dbt(s)
    s.detect()
    land(s, SW.live(s.ws, SW.RAW))
    names = [n for n, *_ in WC.watched(s.ws)]
    assert "raw.rides" in names and "trips" in names
    doc = s.svc.warehouse_tick(full_now=["raw.rides"])
    assert doc["tables"]["raw.rides"]["state"] == "as its loads left it"
    assert s.store.incidents("check_family='warehouse'") == []
    tamper_raw(s, lambda r: r[:-3])                                     # three rows deleted from outside
    s.svc.warehouse_tick(full_now=["raw.rides"])
    incs = s.store.incidents("check_family='warehouse' AND status<>'resolved'")
    assert WC.CONTENT in {i["check_id"] for i in incs}
    assert all(i["pipeline_id"] == "trips" for i in incs)
    import json
    assert any("raw.rides holds" in json.dumps(i, default=str) for i in incs)        # a person reads which layer


def test_the_read_copy_answers_for_a_raw_table_and_notices_when_it_is_gone(system):
    s = system
    st = SW.live(s.ws, SW.RAW)
    out = land(s, st)
    cols, rows = st.fetch("rides")
    assert len(rows) == out["rows"] and len(st.rows("rides")[1]) == out["rows"]
    if s.backend != "bigquery":
        return
    as_dbt(s)
    doc = keep.tick(s.ws, s.af)
    assert 59 < doc["tables"]["raw.rides"]["days_left"] <= 60
    s.project.advance_days(61)                                          # past what the project keeps
    assert SW.live(s.ws, SW.RAW).rows("rides") is None                  # the read copy does not pretend
    doc = keep.tick(s.ws, s.af)
    assert "raw.rides" in doc["missing"]


def test_one_writer_holds_for_every_layer(system):
    s = system
    st = SW.live(s.ws, SW.RAW)
    land(s, st)
    # a program that is not the service is refused the record file of any live layer
    for layer in SW.LAYERS:
        assert owner.is_live_file(s.ws.root, SW.live(s.ws, layer).record_file)
    assert not owner.is_live_file(s.ws.root, s.ws.root / "elsewhere.db")
