"""A dbt pipeline in the runtime (brief T1, part 2), on both backends: Python lands raw, dbt builds
cleaned and ready in a build area, tests run there, and only a run whose every test passed
publishes. BigQuery is the stand-in of tests/storage/fake_bigquery.py, which runs no SQL: its
builds happen in the local engine, its tables are loaded through the BigQuery backend."""
from __future__ import annotations

import dataclasses
import json

import pytest

from pipeline_agent.dbt import project as P
from pipeline_agent.runtime import metadata as M
from pipeline_agent.runtime.storage import bigquery as BQ
from pipeline_agent.runtime.storage import open_storage
from pipeline_agent.runtime.storage import watch as WC
from tests.bikeshare.world import D
from tests.dbt.rig import DbtRig
from tests.runtime.test_incremental import LTC

DAYS = 6


@pytest.fixture(params=["local", "bigquery"])
def rig(request, tmp_path, fake_project):
    r = DbtRig(tmp_path, days=DAYS)
    if request.param == "bigquery":
        bq = BQ.BigQueryStorage("fake-project", "pa_ws_live", tmp_path / "bigquery_live.db", "EU", "", 60)
        bq.ensure()
        r.loc = dataclasses.replace(r.loc, warehouse=bq.address)
    r.backend, r.project = request.param, fake_project
    return r


def python_table(rig):
    open_storage(rig.ref.warehouse).destroy()
    res = rig.run(rig.ref)
    assert res["ok"], res["errors"]
    st = open_storage(rig.ref.warehouse)
    cols, rows = st.fetch("trips")
    keep = [i for i, c in enumerate(cols) if c != LTC]
    return ([cols[i] for i in keep], sorted((tuple(r[i] for i in keep) for r in rows), key=repr),
            [t for c, t in st.info("trips")["columns"] if c != LTC])


def same_as_python(rig) -> bool:
    cols, rows, types = python_table(rig)
    ready = rig.layer("ready")
    mine = rig.table("ready", "trips", without=(LTC,))
    ref = open_storage(rig.ref.warehouse)
    kinds = [ready.kind_of_type(t) for c, t in ready.info("trips")["columns"] if c != LTC]
    return mine == (cols, rows) and kinds == [ref.kind_of_type(t) for t in types]


def test_the_dbt_pipeline_builds_the_table_the_python_pipeline_builds(rig):
    res = rig.run()
    assert res["ok"], res["errors"]
    assert same_as_python(rig)                                     # rows, columns and types under the mapping
    ready = rig.layer("ready")
    assert dict(ready.info("trips")["columns"])[LTC] == ready.mapping["timestamp"]     # the load time, added by the runtime
    # raw holds what was delivered, cleaned holds it typed, each in a storage of its own
    raw, cleaned = rig.layer("raw"), rig.layer("cleaned")
    assert {raw.record_file, cleaned.record_file, ready.record_file}.__len__() == 3
    assert {t for _c, t in raw.info("rides")["columns"][:7]} == {raw.mapping["string"]}
    assert [t for _c, t in cleaned.info("rides")["columns"]] == [cleaned.mapping[k] for k in (
        "string", "string", "string", "string", "string", "int64", "float64", "string", "string", "int64")]
    assert [c for c, _t in cleaned.info("rides")["columns"]][-3:] == ["_source_file", "_period", "_row"]
    assert raw.info("rides")["rows"] == cleaned.info("rides")["rows"] == ready.info("trips")["rows"]
    # every check of the contract ran as a dbt test and is in the run record, with the layer checks
    run = M.latest_run(rig.loc.warehouse, "trips")
    ids = {c["check_id"] for c in run["checks"]}
    assert run["status"] == "succeeded" and run["checks_failed"] == 0
    assert {"one_row_per_ride", "ride_ref_unique", "keys_present", "table_columns", "minutes_not_negative",
            "started_at_iso", "start_dock_observed", "capacity_known_when_dock_observed_that_day",
            "cleaned.rides.types_hold", "raw.rides.lines_parsed"} <= ids
    # every table a load wrote is as its load left it: the warehouse checks have something to compare with
    for layer, table in (("raw", "rides"), ("cleaned", "rides"), ("ready", "trips")):
        st = rig.layer(layer)
        exp = WC.expectations(st)[table]
        assert WC.full(st, table, exp, st.periods(table))["same"]
    if rig.backend == "bigquery":                                  # nothing is left of the build
        assert not [t for d in rig.project.datasets.values() for t in d["tables"] if "build__" in t]


def test_a_new_file_is_landed_alone_and_the_tables_are_built_again(rig):
    assert rig.run()["ok"]
    assert rig.run()["ok"]
    assert any("nothing to build" in line for line in rig.log)     # nothing new: dbt is not started
    assert not any("dbt builds" in line for line in rig.log)
    before = rig.layer("raw").periods("rides")
    rig.arrive(D(DAYS))
    res = rig.run()
    assert res["ok"], res["errors"]
    after = rig.layer("raw").periods("rides")
    assert sorted(set(after) - set(before)) == [D(DAYS).isoformat()]
    assert all(after[p]["fingerprint"] == before[p]["fingerprint"] for p in before)      # the other days were left alone
    assert same_as_python(rig)
    rig.rewrite_rides(D(2), lambda rows: rows.pop())               # a day delivered again, one ride fewer
    assert rig.run()["ok"] and same_as_python(rig)


def snapshot(rig):
    return {(layer, t): rig.table(layer, t) for layer, t in (("cleaned", "rides"), ("cleaned", "dock_feed"),
                                                               ("ready", "trips"))}


def test_a_failing_test_publishes_nothing(rig):
    assert rig.run()["ok"]
    live = snapshot(rig)

    def spoil(rows):
        rows[1]["ride_ref"] = rows[0]["ride_ref"]                  # the same ride twice
        rows[2]["minutes"] = -4
    rig.rewrite_rides(D(1), spoil)
    res = rig.run()
    assert res["results"]["step:validate"] == "fail" and res["results"]["step:load"] == "skipped"
    assert res["results"]["validate:ride_ref_unique"] == "fail" and res["results"]["validate:minutes_not_negative"] == "fail"
    assert res["results"]["validate:keys_present"] == "pass"       # every test ran: no short-circuit
    assert snapshot(rig) == live                                   # cleaned and ready are as they were
    run = M.latest_run(rig.loc.warehouse, "trips")
    # the tests of what this run built: the ready table's 8 and the raw and cleaned tables of rides;
    # dock_feed did not change, so its tables were read as kept and not tested again: the run reports
    # what their tests found when they were built (brief T2)
    assert run["status"] == "failed" and "2 of 12 check(s) failed" in run["error"]
    assert "validate:raw.rides.lines_parsed" in res["results"]
    kept = next(c for c in run["checks"] if c["check_id"] == "cleaned.dock_feed.types_hold")
    assert kept["passed"]
    unique = next(c for c in run["checks"] if c["check_id"] == "ride_ref_unique")
    assert unique["failing_rows"] == 2 and len(json.loads(unique["sample_json"])) == 2
    assert {r["ride_ref"] for r in json.loads(unique["sample_json"])} == {rig.source.ride_rows(D(1))[0]["ride_ref"]}
    assert any("[validate] FAIL ride_ref_unique rows=" in line and "failing=2" in line for line in rig.log)
    # raw says what was delivered, whatever the tests said
    assert "-4" in {r[5] for r in rig.layer("raw").fetch("rides")[1]}
    rig.rewrite_rides(D(1), lambda rows: None)                     # the file is delivered again, right
    res = rig.run()
    assert res["ok"], res["errors"]
    assert snapshot(rig)[("ready", "trips")] == live[("ready", "trips")]


def test_a_model_that_cannot_be_built_fails_in_plain_words_and_publishes_nothing(rig):
    assert rig.run()["ok"]
    live = snapshot(rig)
    model = rig.pipes / "trips" / "models" / "trips.sql"
    model.write_text(model.read_text().replace("r.minutes,", "r.minutes_typo,"))
    res = rig.run()
    assert res["results"]["step:transform"] == "fail"
    assert "dbt could not build trips" in res["errors"]["step:transform"] and "minutes_typo" in res["errors"]["step:transform"]
    assert snapshot(rig) == live


def test_a_file_without_a_declared_column_is_refused_before_anything_is_built(rig):
    assert rig.run()["ok"]
    live = snapshot(rig)
    rows = rig.source.ride_rows(D(2))
    for r in rows:
        r["fare"] = r.pop("fare_eur")
    rig.source.write_rides(D(2), rows, header=list(rows[0]))
    rig.arrive(D(2), ("rides",))
    res = rig.run()
    assert res["results"]["step:extract"] == "fail"
    assert "has no column 'fare_eur'" in res["errors"]["step:extract"]
    assert snapshot(rig) == live
    cols, _ = rig.layer("raw").fetch("rides")                     # raw kept the file as delivered: the new name is there
    assert "fare" in cols


def test_what_a_build_asked_and_what_depends_on_what_are_kept(rig):
    assert rig.run()["ok"]

    def q(con):
        return (con.execute("SELECT engine, queries, bytes_billed FROM _pa_run_cost WHERE pipeline_id='trips'").fetchall(),
                json.loads(con.execute("SELECT doc_json FROM _pa_dbt_lineage WHERE pipeline_id='trips'").fetchone()[0]))
    cost, lineage = rig.layer("ready").read(q)
    assert cost == [("DuckDB on this machine", 0, 0)]              # a local build asks no warehouse anything
    nodes = {n["name"]: n for n in lineage["nodes"]}
    assert nodes["trips"]["depends_on"] == ["cleaned_dock_feed", "cleaned_rides"] and nodes["trips"]["layer"] == "ready"
    assert nodes["cleaned_rides"]["depends_on"] == ["rides"] and nodes["cleaned_rides"]["table"] == "rides"
    assert nodes["rides"]["layer"] == "raw"


def test_the_project_is_the_same_bytes_for_the_same_contract_and_models(rig, tmp_path):
    from pipeline_agent.detection.manifest import read_contract
    raw = read_contract(rig.contracts / "trips.yaml")
    one = P.assemble(tmp_path / "a", {"trips": raw}, {"trips": rig.pipes / "trips"})
    two = P.assemble(tmp_path / "b", {"trips": raw}, {"trips": rig.pipes / "trips"})
    files = lambda d: {str(p.relative_to(d)): p.read_bytes() for p in sorted(d.rglob("*")) if p.is_file()}   # noqa: E731
    assert files(tmp_path / "a") == files(tmp_path / "b") and one["fingerprint"] == two["fingerprint"]
    profile = files(tmp_path / "a")["profiles.yml"].decode()        # names no place and holds no secret
    assert "token: \"{{ env_var('PA_DBT_TOKEN', '') }}\"" in profile and "keyfile" not in profile
    assert "fake-project" not in profile and "pa_ws" not in profile
    (rig.pipes / "trips" / "models" / "stray.sql").write_text("select 1 as x")
    with pytest.raises(P.ProjectError, match="stray.sql is not a table the contract keeps"):
        P.assemble(tmp_path / "c", {"trips": raw}, {"trips": rig.pipes / "trips"})


def test_a_load_that_fails_can_be_tried_again(rig, monkeypatch):
    """Airflow tries a failed task again: the build must still be there for the second try (seen
    for real: the load could not reach the service for a moment, and its retry found nothing)."""
    import sys

    from pipeline_agent.dbt import pipeline as DP
    from pipeline_agent.runtime.dag import pipeline_object
    for m in [m for m in sys.modules if m.split(".")[0] == "trips"]:
        del sys.modules[m]
    sys.path.insert(0, str(rig.pipes))
    try:
        pipe = pipeline_object("trips")
        for ph in ("extract", "transform", "validate"):
            pipe.run_phase(ph, "r1", rig.loc, origin="runner", log=lambda t: None)
        calls = []

        def failing_first(real):
            def once(*a, **kw):
                calls.append(1)
                if len(calls) == 1:
                    raise ConnectionError("the storage did not answer")
                return real(*a, **kw)
            return once
        from pipeline_agent.runtime.storage import bigquery, local
        monkeypatch.setattr(DP.INC, "load_full", failing_first(DP.INC.load_full))      # wherever a load writes its table
        for cls in (bigquery.BigQueryStorage, local.LocalStorage):
            monkeypatch.setattr(cls, "change_rows", failing_first(cls.change_rows))
        with pytest.raises(ConnectionError):
            pipe.run_phase("load", "r1", rig.loc, origin="runner", log=lambda t: None)
        out = pipe.run_phase("load", "r1", rig.loc, origin="runner", log=lambda t: None)
    finally:
        sys.path.remove(str(rig.pipes))
    assert out["rows_written"] > 0 and M.latest_run(rig.loc.warehouse, "trips")["status"] == "succeeded"
    if rig.backend == "bigquery":                                  # and nothing is left of the build
        assert not [t for d in rig.project.datasets.values() for t in d["tables"] if "build__" in t]
