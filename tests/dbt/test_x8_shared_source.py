"""Brief X8, stage A: tables that read one source start together under ONE run id, and must not disturb
each other. The first tests run real loads; the rest look at one mechanism each, on both backends."""
from __future__ import annotations

import dataclasses
import inspect
import threading
import time

import pytest
import yaml

from pipeline_agent.dbt import cleaned as CL
from pipeline_agent.dbt.pipeline import DbtPipeline
from pipeline_agent.runtime import metadata as M
from pipeline_agent.runtime.context import RunLocations
from pipeline_agent.runtime.storage import bigquery as BQ
from pipeline_agent.runtime.storage import open_storage
from tests.dbt import three_tables as T


def test_three_tables_of_one_source_loaded_together_all_load_at_the_first_try(tmp_path):
    T.build(tmp_path)
    for n in range(2):
        T.deliver(tmp_path / "data", n)
        res = T.together(tmp_path, f"arrival__{n}")
        assert {p: c for p, (c, _t) in res.items()} == {p: 0 for p in T.PIDS}, "\n".join(t[-600:] for _c, t in res.values())
        s, want = T.state(tmp_path), {T.day(k).isoformat(): T.ROWS for k in range(n + 1)}
        assert s["raw"] == want and s["cleaned"] == want
        assert len(s["lines"]) == T.ROWS * (n + 1) and [r[1] for r in s["counts"]] == [T.ROWS] * (n + 1)


@pytest.fixture(params=["local", "bigquery"])
def place(request, tmp_path, fake_project):
    """(locations, source declaration, storage of raw) with three deliveries in the data root."""
    T.build(tmp_path)
    for n in range(3):
        T.deliver(tmp_path / "data", n)
    wh = tmp_path / "wh.db"
    if request.param == "bigquery":
        bq = BQ.BigQueryStorage("fake-project", "pa_ws_live", tmp_path / "bigquery_live.db", "EU", "", 60)
        bq.ensure()
        wh = bq.address
    loc = RunLocations(tmp_path / "data", tmp_path / "contracts", wh, tmp_path / "scratch")
    raw = open_storage(wh).sibling("raw")
    raw.ensure()
    source = yaml.safe_load((tmp_path / "contracts" / "shared" / "sources.yaml").read_text())["sources"][0]
    return loc, source, raw


def land_together(place, run_id: str, pids=("a", "b", "c", "d"), delay=0.0) -> dict:
    """Every table's landing of the source at the same moment, under one run id: {pid: the error or None}."""
    loc, source, raw = place
    gate, out = threading.Barrier(len(pids)), {}

    def go(pid):
        gate.wait()
        try:
            DbtPipeline(pid, __file__)._land(source, None, run_id, loc, raw, lambda *_: None)
            out[pid] = None
        except BaseException as e:                              # noqa: BLE001
            out[pid] = f"{type(e).__name__}: {e}"
    ts = [threading.Thread(target=go, args=(p,)) for p in pids]
    [t.start() for t in ts]
    [t.join(120) for t in ts]
    return out


def per_file(raw) -> dict:
    from collections import Counter
    cols, rows = raw.fetch("sales")
    return dict(Counter(r[cols.index("_period")] for r in rows))


def test_a_delivery_is_landed_once_however_many_tables_land_it_together(place, fake_project):
    loc, _s, raw = place
    for n in range(3, 7):
        assert set(land_together(place, f"arrival__{n}").values()) == {None}
        assert per_file(raw) == {T.day(k).isoformat(): T.ROWS for k in range(n)}
        T.deliver(loc.data_root, n)
    # and again under the same run id, as when Airflow tries the tasks a second time
    assert set(land_together(place, "arrival__6").values()) == {None}
    assert per_file(raw) == {T.day(k).isoformat(): T.ROWS for k in range(7)}
    if raw.label == "BigQuery":                                  # the warehouse was asked to add each new day once
        assert [j[0] for j in fake_project.jobs if j[2] == "sales"].count("append") == 4


def test_what_the_loads_wrote_is_never_called_changed_from_outside(place):
    from pipeline_agent.runtime.storage import watch as W
    loc, _s, raw = place
    for n in range(3, 6):
        T.deliver(loc.data_root, n)
        land_together(place, f"arrival__{n}")
        exp = W.expectations(raw)["sales"]
        look = W.cheap(raw, "sales", exp)
        assert look["suspicious"] == []
        assert W.full(raw, "sales", exp, raw.periods("sales"))["same"]


def test_a_landing_whose_process_died_is_taken_over(place, monkeypatch):
    from pipeline_agent.runtime import turns as TN
    _loc, _s, raw = place
    monkeypatch.setattr(TN, "STILL_S", 1.0)
    monkeypatch.setattr(TN, "POLL_S", 0.05)
    raw.execute([["INSERT INTO _pa_turns VALUES ('landing:sales','dead','a killed load',7)"]], ddl=TN.DDL)
    t0 = time.monotonic()
    assert land_together(place, "arrival__9", pids=("a", "b")) == {"a": None, "b": None}
    assert time.monotonic() - t0 >= 1.0 and per_file(raw) == {T.day(k).isoformat(): T.ROWS for k in range(3)}
    assert TN.taken(raw) == []


def test_a_landing_that_lost_its_turn_writes_nothing(place, monkeypatch):
    from pipeline_agent.runtime import turns as TN
    _loc, _s, raw = place
    monkeypatch.setattr(TN, "BEAT_S", 30.0)
    said = []
    with pytest.raises(TN.Lost):
        with TN.Turn(raw, "landing:sales", "slow", said.append) as t:
            t.still_mine()
            raw.execute([["UPDATE _pa_turns SET holder='another' WHERE name='landing:sales'"]])
            t.still_mine()
    assert TN.look(raw, "landing:sales")[0] == "another"         # and it does not take the other's turn away


# ------------------------------------------------------------------ cleaned tables
def test_two_loads_with_one_run_id_do_not_both_build_a_cleaned_table(tmp_path):
    st = open_storage(tmp_path / "wh.cleaned.db")
    run = "arrival__1"
    assert CL.claim(st, "sales", "k", CL.owner("a", run)) == CL.owner("a", run)
    assert CL.claim(st, "sales", "k", CL.owner("b", run)) == CL.owner("a", run)
    CL.release(st, CL.owner("b", run))                           # b fails: a's claim stands
    assert CL.claims(st)["sales"][1] == CL.owner("a", run)


def test_two_loads_never_each_hold_what_the_other_waits_for(tmp_path, monkeypatch):
    """b holds the first source, a already claimed nothing past it: a would otherwise hold the second one
    while it waits for the first, and b would wait for the second."""
    raw, st = open_storage(tmp_path / "wh.raw.db"), open_storage(tmp_path / "wh.cleaned.db")
    monkeypatch.setattr(CL, "built_from", lambda _raw, sid, _p: f"key of {sid}")
    CL.claim(st, "one", "key of one", "b")
    said = []

    def look(text):
        said.append(text)
        assert "two" not in CL.claims(st)
        CL.claim(st, "two", "key of two", "b")
        CL.release(st, "b")
    build, _kept, _why = CL.plan(raw, st, ["two", "one"], tmp_path, "a", look, poll_s=0.01)
    assert sorted(build) == ["one", "two"] and len(said) == 1


def test_an_older_build_never_replaces_a_newer_cleaned_table(tmp_path, monkeypatch):
    raw, st = open_storage(tmp_path / "wh.raw.db"), open_storage(tmp_path / "wh.cleaned.db")
    monkeypatch.setattr(CL, "built_from", lambda *_: "newer")
    CL.claim(st, "sales", "older", "a")
    assert CL.may_publish(raw, st, "sales", "older", "a", tmp_path)
    CL.claim(st, "sales", "newer", "b")
    assert not CL.may_publish(raw, st, "sales", "older", "a", tmp_path)
    CL.release(st, "b")
    assert not CL.may_publish(raw, st, "sales", "older", "a", tmp_path)


# ------------------------------------------------------------------ who landed a file is not who can read it
def test_a_missing_column_stops_every_table_that_needs_it_not_only_the_one_that_landed_the_file(tmp_path):
    T.build(tmp_path)
    T.deliver(tmp_path / "data", 0)
    first = T.together(tmp_path, "arrival__0")
    assert all(c == 0 for c, _ in first.values()), [t[-1500:] for _c, t in first.values()]
    p = tmp_path / "data" / "sales" / f"sales_{T.day(1):%Y-%m-%d}.csv"
    p.write_text("sale_no,shop\nS001-001,shop1\n")
    for run in ("arrival__1", "arrival__1"):                     # and again, as Airflow tries it a second time
        res = T.together(tmp_path, run)
        assert all(c != 0 and "has no column 'qty'" in t for c, t in res.values()), [t[-300:] for _c, t in res.values()]


# ------------------------------------------------------------------ the record keeps a failed try
def test_a_failed_first_try_stays_on_record_when_the_second_succeeds(tmp_path):
    db = tmp_path / "wh.db"
    M.start_run(db, "p", "arrival__1", contract_version=1, origin="airflow", table="p")
    M.update_run(db, "p", "arrival__1", status="failed", phase="extract", finished_at=M.utc_now(), error="RuntimeError: x")
    M.start_run(db, "p", "arrival__1", contract_version=1, origin="airflow", table="p")      # its extract again
    assert M.run_of(db, "p", "arrival__1")["status"] == "running"
    M.next_try(db, "p", "arrival__1", "transform")
    M.update_run(db, "p", "arrival__1", status="failed", phase="transform", finished_at=M.utc_now(), error="OSError: y")
    M.next_try(db, "p", "arrival__1", "transform")                                           # only that step again
    assert M.run_of(db, "p", "arrival__1")["status"] == "running" and not M.run_of(db, "p", "arrival__1")["error"]
    M.update_run(db, "p", "arrival__1", status="succeeded", phase="done", finished_at=M.utc_now(), error=None)
    run = M.run_of(db, "p", "arrival__1")
    assert run["status"] == "succeeded"
    assert [(t["try"], t["phase"], t["error"]) for t in run["tries"]] == [(1, "extract", "RuntimeError: x"),
                                                                       (2, "transform", "OSError: y")]


def test_a_try_that_was_killed_is_on_record_too(tmp_path):
    db = tmp_path / "wh.db"
    for _ in range(2):
        M.start_run(db, "p", "r", contract_version=1, origin="airflow", table="p")
    assert [t["error"] for t in M.run_of(db, "p", "r")["tries"]] == [M.STOPPED_TRY]
