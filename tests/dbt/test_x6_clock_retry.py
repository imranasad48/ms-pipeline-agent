"""Brief X6, stage 1, on a dbt pipeline: a second try of a failed check phase tells the same truth
(fault 10), a table counts from the workspace's day (fault 12), and no differing row is lost (fault 1)."""
from __future__ import annotations

import sys

import pytest

from pipeline_agent import plain
from pipeline_agent.dbt import ownclock as OC
from pipeline_agent.generation import dbt_rules as DR
from pipeline_agent.generation.validate import code_rules
from pipeline_agent.runtime import metadata as M
from pipeline_agent.runtime.dag import pipeline_object
from pipeline_agent.runtime.pipeline import ValidationFailed
from tests.bikeshare.world import D
from tests.dbt.rig import DbtRig


@pytest.fixture
def rig(tmp_path):
    return DbtRig(tmp_path, days=3)


@pytest.fixture
def pipe(rig):
    for m in [m for m in sys.modules if m.split(".")[0] == "trips"]:
        del sys.modules[m]
    sys.path.insert(0, str(rig.pipes))
    yield pipeline_object("trips")
    sys.path.remove(str(rig.pipes))


def phases(rig, pipe, run_id, *names):
    for ph in names:
        pipe.run_phase(ph, run_id, rig.loc, origin="runner", log=lambda t: None)


# ------------------------------------------------------------------ fault 10
def test_a_second_try_of_the_checks_says_what_the_first_one_found(rig, pipe):
    def spoil(rows):
        for r in rows[:2]:
            r["minutes"] = -5
    rig.rewrite_rides(D(1), spoil)
    phases(rig, pipe, "r1", "extract", "transform")
    with pytest.raises(ValidationFailed) as first:
        phases(rig, pipe, "r1", "validate")
    was = M.latest_run(rig.loc.warehouse, "trips")
    with pytest.raises(ValidationFailed) as second:              # Airflow tries the failed task again
        phases(rig, pipe, "r1", "validate")
    now = M.latest_run(rig.loc.warehouse, "trips")
    assert str(second.value) == str(first.value) and "could not run" not in str(first.value)
    assert (now["checks_failed"], now["checks_total"]) == (was["checks_failed"], was["checks_total"])
    failed = [c["check_id"] for c in now["checks"] if not c["passed"]]
    said = M.failure_words(rig.loc.warehouse, "trips", "r1")
    assert f"{len(failed)} of {len(now['checks'])} failed" in said and len(failed) < len(now["checks"])


def test_a_retry_of_the_build_is_judged_anew(rig, pipe):
    rig.rewrite_rides(D(1), lambda rows: rows[0].update(minutes=-5))
    phases(rig, pipe, "r1", "extract", "transform")
    with pytest.raises(ValidationFailed):
        phases(rig, pipe, "r1", "validate")
    phases(rig, pipe, "r1", "transform")                         # a person clears the build task
    with pytest.raises(ValidationFailed) as again:
        phases(rig, pipe, "r1", "validate")
    assert "could not run" not in str(again.value)


def test_checks_that_could_not_run_are_asked_again_and_never_counted_as_problems(rig, pipe, monkeypatch):
    from pipeline_agent.dbt import checking as CHK
    real, calls = CHK.run, []

    def once(project, names, eng, log=print):
        calls.append(1)
        if len(calls) == 1:
            return {n: CHK.Answer(status="error", failures=0, sample=[], message="no answer") for n in names}, [], 0
        return real(project, names, eng, log)
    monkeypatch.setattr(CHK, "run", once)
    phases(rig, pipe, "r1", "extract", "transform")
    with pytest.raises(ValidationFailed):
        phases(rig, pipe, "r1", "validate")
    said = M.failure_words(rig.loc.warehouse, "trips", "r1")
    assert "could not run" in said and "failed (" not in said
    inc = {"check_id": "run_health.airflow_run_failed", "status": "open", "observed_json": '{"text": %s}' % __import__("json").dumps(said)}
    assert "found a problem" not in plain.load_failure(inc, "trips")["what"]
    phases(rig, pipe, "r1", "validate", "load")                  # what they read is still there
    assert M.latest_run(rig.loc.warehouse, "trips")["status"] == "succeeded"


# ------------------------------------------------------------------ fault 12
def _model(rig):
    return rig.pipes / "trips" / "models" / "trips.sql"


def _count_from(rig, today: str):
    p = _model(rig)
    p.write_text(p.read_text().replace("    c.start_dock_capacity\nfrom",
                                       "    c.start_dock_capacity,\n    " + today + " as days_ago\nfrom"))

    def checks(raw):
        for c in raw["validation_checks"]:
            if c["type"] == "columns":
                c["params"]["columns"].append("days_ago")
    rig.edit(checks)


def test_a_table_counts_from_the_workspaces_day_and_is_built_again_when_it_changes(rig, monkeypatch):
    from pipeline_agent import clock
    day = ["2027-03-10"]
    monkeypatch.setattr(clock, "day_of_run", lambda loc: day[0])
    _count_from(rig, "{{ pa_days_between('r._period', pa_today()) }}")
    res = rig.run()
    assert res["ok"], res["errors"]
    cols, rows = rig.table("ready", "trips")
    at, per = cols.index("days_ago"), cols.index("ride_date")
    assert {(r[per], r[at]) for r in rows} == {("2027-03-01", 9), ("2027-03-02", 8), ("2027-03-03", 7)}
    rig.run()
    assert rig.plan()[0] == "none"                               # the same day: nothing to build
    day[0] = "2027-03-11"
    res = rig.run()
    assert res["ok"] and any("the day changed" in t and "2027-03-11" in t for t in rig.log)
    assert {r[at] for r in rig.table("ready", "trips")[1]} == {10, 9, 8}


def test_a_table_that_counts_from_no_day_is_not_built_again_when_the_day_changes(rig, monkeypatch):
    from pipeline_agent import clock
    day = ["2027-03-10"]
    monkeypatch.setattr(clock, "day_of_run", lambda loc: day[0])
    assert rig.run()["ok"]
    day[0] = "2027-03-11"
    assert rig.run()["ok"] and rig.plan()[0] == "none"


REF = "from {{ ref('cleaned_a') }}"


@pytest.mark.parametrize("sql", [
    f"select current_date as d {REF}", f"select CURRENT_TIMESTAMP() as d {REF}", f"select now() as d {REF}",
    "select {{ pa_days_between(\"cast(current_date as \" ~ pa_type('string') ~ \")\", 'e') }} as d " + REF])
def test_generation_refuses_a_model_that_reads_the_engines_clock(sql):
    got = DR.query_problems("m.sql", sql, {"cleaned_a"}, DR.macros())
    assert any("own clock" in e for e in got), got


@pytest.mark.parametrize("sql", [
    "select {{ pa_days_between(pa_today(), 'e') }} as d " + REF, f"select 'now()' as said, x.now, today {REF}",
    f"select 1 as d {REF} -- not current_date"])
def test_the_workspaces_day_and_mere_words_are_no_engine_clock(sql):
    assert DR.query_problems("m.sql", sql, {"cleaned_a"}, DR.macros()) == []


def test_generation_refuses_python_that_reads_the_computers_clock():
    code = ('import datetime as dt\nfrom pipeline_agent.runtime import Pipeline\npipeline = Pipeline("p")\n'
            '@pipeline.transform\ndef build(sources):\n    d = {}\n    return sources.read("a")\n')
    assert code_rules(code.format("sources.today"), "p", set()) == []
    for bad in ("dt.date.today()", "dt.datetime.now()"):
        assert any("own clock" in e for e in code_rules(code.format(bad), "p", set()))


@pytest.mark.parametrize("sql, want", [
    ("select {{ pa_days_between(\"cast(current_date as \" ~ pa_type('string') ~ \")\", 'b.e') }} as d",
     "select {{ pa_days_between(pa_today(), 'b.e') }} as d"),
    ("select {{ pa_days_between('current_date', 'b.e') }} as d", "select {{ pa_days_between(pa_today(), 'b.e') }} as d"),
    ("select current_date() as d, 'current_date' as said -- current_date",
     "select cast({{ pa_today() }} as {{ pa_type('date') }}) as d, 'current_date' as said -- current_date"),
    ("select cast(current_date as {{ pa_type('string') }}) as d", "select {{ pa_today() }} as d"),
    ("select current_timestamp as d", "select current_timestamp as d")])
def test_the_staged_change_replaces_the_date_and_nothing_else(sql, want):
    assert OC.corrected(sql) == want


def test_an_existing_model_on_the_engines_clock_is_a_finding(rig):
    assert OC.finding("trips", rig.pipes / "trips") is None
    _count_from(rig, "{{ pa_days_between('r._period', \"cast(current_date as \" ~ pa_type('string') ~ \")\") }}")
    f = OC.finding("trips", rig.pipes / "trips")
    assert f["check_id"] == OC.CHECK and f["observed"]["calls"] == {"models/trips.sql": ["current_date"]}
    assert plain.name(f["check_id"]) == "A table counts from another day"


# ------------------------------------------------------------------ fault 1
def test_a_dbt_table_that_would_lose_a_row_that_differs_fails_its_checks(rig):
    def checks(raw):
        # in the place of the fixture's own check that every delivered line is a row, copies included
        raw["validation_checks"] = [c for c in raw["validation_checks"] if not (c.get("params") or {}).get("equals_rows_of")]
        raw["validation_checks"].append({"id": "one_row_per_ride_record", "type": "row_count", "description": "d",
                                         "params": {"equals_distinct_of": {"source": "rides", "columns": ["ride_ref"]}}})
    rig.edit(checks)
    p = _model(rig)
    p.write_text(p.read_text().replace(
        "from {{ ref('cleaned_rides') }} r\n",
        "from (select * from (select x.*, row_number() over (partition by ride_ref order by _row desc) as n\n"
        "      from {{ ref('cleaned_rides') }} x) y where n = 1) r\n"))
    assert rig.run()["ok"]
    rig.rewrite_rides(D(1), lambda rows: rows.append(dict(rows[0])))              # an exact copy may go
    assert rig.run()["ok"], rig.log[-5:]
    rig.rewrite_rides(D(1), lambda rows: rows.append({**rows[0], "bike_ref": "B99"}))
    res = rig.run()
    assert res["results"]["validate:one_row_per_ride_record"] == "fail" and res["results"]["step:load"] == "skipped"
    c = next(c for c in M.latest_run(rig.loc.warehouse, "trips")["checks"] if c["check_id"] == "one_row_per_ride_record")
    assert "would be lost" in c["message"] and "ride_ref" in c["message"]


def test_a_stopped_load_leaves_no_claim_that_the_next_load_of_its_trial_area_waits_for(tmp_path):
    """Brief X6 stage 7: a trial load ended part-way kept its claim on the cleaned tables, and the next load
    into the same trial area waited half an hour for a load that was gone."""
    from pipeline_agent.dbt import cleaned as CL
    from pipeline_agent.runtime.storage import open_storage
    store = open_storage(tmp_path / "p__control.db").sibling("cleaned")
    assert CL.release_dead(store) == []                                    # nothing there yet, and nothing made
    assert CL.claim(store, "rides", "k1", "runner__1") == "runner__1"      # then its process was ended
    assert CL.claim(store, "rides", "k1", "runner__2") == "runner__1"      # the next one would wait for it
    assert CL.release_dead(store) == ["runner__1"] and CL.claims(store) == {}
    assert CL.claim(store, "rides", "k1", "runner__2") == "runner__2"
