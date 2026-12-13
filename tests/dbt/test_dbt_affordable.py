"""A dbt pipeline asks the warehouse little (brief T2, part 1): every test of a run in one query,
each check still with its own result, count and sample rows; a cleaned table built once, by the
run that finds it out of date, and read as kept by every other pipeline; a check that could not
run said apart from a check that failed."""
from __future__ import annotations

import json
import shutil

import pytest
import yaml

from pipeline_agent.dbt import cleaned as CL
from pipeline_agent.runtime import metadata as M
from pipeline_agent.runtime.__main__ import run as run_pipeline
from tests.bikeshare.world import D
from tests.dbt.rig import DbtRig
from tests.runtime.test_incremental import LTC

DAYS = 4


def second_pipeline(rig, pid="trips2"):
    """A second dbt pipeline over the same two sources (its own table, the same model)."""
    folder = rig.pipes / pid
    shutil.copytree(rig.pipes / "trips", folder, ignore=shutil.ignore_patterns("__pycache__", "tests"))
    (folder / "models" / "trips.sql").rename(folder / "models" / f"{pid}.sql")
    (folder / "pipeline.py").write_text((folder / "pipeline.py").read_text().replace('"trips"', f'"{pid}"'))
    raw = yaml.safe_load((rig.contracts / "trips.yaml").read_text())
    raw["pipeline_id"], raw["destination"]["table"] = pid, pid
    raw["validation_checks"] = [c for c in raw["validation_checks"] if c["type"] != "custom"]
    (rig.contracts / f"{pid}.yaml").write_text(yaml.safe_dump(raw, sort_keys=False))
    return pid


def run(rig, pid, n):
    log = []
    res = run_pipeline(rig.pipes, pid, rig.loc, f"{pid}-{n}", log=log.append)
    res["ok"] = all(v == "pass" for k, v in res["results"].items() if k.startswith("step:"))
    return res, log


def test_every_test_of_a_run_is_one_query_and_each_check_keeps_its_own_answer(tmp_path):
    rig = DbtRig(tmp_path, days=DAYS)

    def spoil(rows):
        rows[1]["ride_ref"] = rows[0]["ride_ref"]                  # one duplicate key
        rows[2]["minutes"] = -4                                    # one negative duration
    rig.rewrite_rides(D(1), spoil)
    res = rig.run()
    assert res["results"]["step:validate"] == "fail"
    assert any("checks passed (dbt tests, in the build area, 1 query)" in line for line in rig.log)
    checks = {c["check_id"]: c for c in M.latest_run(rig.loc.warehouse, "trips")["checks"]}
    unique, negative = checks["ride_ref_unique"], checks["minutes_not_negative"]
    assert unique["failing_rows"] == 2 and negative["failing_rows"] == 1   # each its own count
    assert {r["ride_ref"] for r in json.loads(unique["sample_json"])} == {rig.source.ride_rows(D(1))[0]["ride_ref"]}
    assert [r["minutes"] for r in json.loads(negative["sample_json"])] in ([-4], ["-4"], [-4.0])
    passed = [c for c in checks.values() if c["passed"]]
    assert passed and all(c["failing_rows"] == 0 and c["sample_json"] in ("[]", None, "") for c in passed)


def test_a_check_that_cannot_run_is_said_apart_from_a_check_that_failed(tmp_path):
    rig = DbtRig(tmp_path, days=DAYS)
    (rig.pipes / "trips" / "tests" / "capacity_known_when_dock_observed_that_day.sql").write_text(
        "select * from {{ ref('trips') }} where no_such_column > 1\n")

    def spoil(rows):
        rows[2]["minutes"] = -4
    rig.rewrite_rides(D(1), spoil)
    res = rig.run()
    run_ = M.latest_run(rig.loc.warehouse, "trips")
    checks = {c["check_id"]: c for c in run_["checks"]}
    broken = checks["capacity_known_when_dock_observed_that_day"]
    assert not broken["passed"] and broken["message"].startswith("could not run:")
    assert checks["minutes_not_negative"]["failing_rows"] == 1 and checks["keys_present"]["passed"]
    assert "check(s) failed: minutes_not_negative" in run_["error"]
    assert "1 could not run: capacity_known_when_dock_observed_that_day" in run_["error"]
    assert res["results"]["step:load"] == "skipped"
    assert any("could not run together" in line for line in rig.log)  # then each test was asked alone


def test_a_cleaned_table_is_built_once_and_read_as_kept_by_another_pipeline(tmp_path, monkeypatch):
    from pipeline_agent.dbt import checking as CHK
    asked_for: list = []
    real = CHK.run
    monkeypatch.setattr(CHK, "run", lambda project, names, *a, **k: (asked_for.append(list(names)),
                                                                     real(project, names, *a, **k))[1])
    rig = DbtRig(tmp_path, days=DAYS)
    other = second_pipeline(rig)
    first, log1 = run(rig, "trips", 1)
    assert first["ok"], first["errors"]
    cleaned = rig.layer("cleaned")
    built = CL.state(cleaned)
    assert set(built) == {"rides", "dock_feed"}
    second, log2 = run(rig, other, 1)
    assert second["ok"], second["errors"]
    assert any("read as kept (up to date with raw): cleaned.dock_feed, cleaned.rides" in line for line in log2)
    # the kept tables' tests are not asked again: the run reports what they found when the tables were built
    assert any("checks passed (dbt tests, in the build area, 1 query)" in line for line in log2)
    assert asked_for[-1] and not [n for n in asked_for[-1] if "types_hold" in n or "lines_parsed" in n]
    layered = {k: v for k, v in second["results"].items() if k.startswith(("validate:raw.", "validate:cleaned."))}
    assert layered == {k: v for k, v in first["results"].items() if k.startswith(("validate:raw.", "validate:cleaned."))}
    assert CL.state(cleaned) == built                               # nobody built them again
    assert rig.table("ready", other, (LTC,))[1] and rig.table("ready", other, (LTC,))[1] == rig.table("ready", "trips", (LTC,))[1]
    # a new day of rides: the first run to see it builds cleaned.rides; dock_feed stays as kept
    rig.arrive(D(DAYS), ("rides",))
    third, log3 = run(rig, other, 2)
    assert third["ok"], third["errors"]
    assert any("cleaned.rides is built by this run" in line for line in log3)
    assert any("read as kept (up to date with raw): cleaned.dock_feed" in line for line in log3)
    assert sorted(k for k in third["results"] if k.startswith(("validate:raw.", "validate:cleaned."))) == \
        ["validate:cleaned.dock_feed.types_hold", "validate:cleaned.rides.types_hold",
         "validate:raw.dock_feed.lines_parsed", "validate:raw.rides.lines_parsed"]
    assert CL.tests_of(cleaned, "rides") and CL.state(cleaned)["rides"] != built["rides"]   # rides' tests ran again
    assert CL.state(cleaned)["dock_feed"] == built["dock_feed"]
    fourth, log4 = run(rig, "trips", 2)                             # the other pipeline reads what was built
    assert fourth["ok"], fourth["errors"]
    assert any("read as kept (up to date with raw): cleaned.dock_feed, cleaned.rides" in line for line in log4)
    assert rig.table("ready", other, (LTC,))[1] == rig.table("ready", "trips", (LTC,))[1]


def test_a_run_waits_for_the_run_that_claimed_a_cleaned_table_and_builds_it_when_that_one_failed(tmp_path,
                                                                                                    monkeypatch):
    rig = DbtRig(tmp_path, days=DAYS)
    assert run(rig, "trips", 1)[0]["ok"]
    rig.arrive(D(DAYS), ("rides",))
    monkeypatch.setattr(CL, "WAIT_S", 1.0)
    monkeypatch.setattr(CL, "POLL_S", 0.2)
    cleaned, raw = rig.layer("cleaned"), rig.layer("raw")
    CL.claim(cleaned, "rides", "an older key", "someone-else")      # a claim on an older state: not honoured
    res, log = run(rig, "trips", 2)
    assert res["ok"], res["errors"] and any("cleaned.rides is built by this run" in line for line in log)
    # a claim on the current state, by a run that then never finishes: waited for, then taken over
    rig.arrive(D(DAYS + 1), ("rides",))
    import dataclasses

    from pipeline_agent.runtime.landing import Landing
    src = next(s for s in yaml.safe_load((rig.contracts / "trips.yaml").read_text())["sources"] if s["id"] == "rides")
    Landing(src).land("pre-land", dataclasses.replace(rig.loc, warehouse=raw.address,
                                                      scratch=rig.loc.scratch / "_pre"), log=lambda *_: None)
    project = tmp_path / "proj"
    from pipeline_agent.dbt import project as P
    from pipeline_agent.detection.manifest import read_contract
    P.assemble(project, {"trips": read_contract(rig.contracts / "trips.yaml")}, {"trips": rig.pipes / "trips"})
    CL.claim(cleaned, "rides", CL.built_from(raw, "rides", project), "stuck-run")
    res, log = run(rig, "trips", 3)
    assert res["ok"], res["errors"]
    assert any("cleaned.rides is being built by run stuck-run; waiting for it" in line for line in log)
    assert any("cleaned.rides is built by this run" in line for line in log)
    assert CL.claims(cleaned) == {}


def test_a_failed_run_gives_up_its_claim(tmp_path):
    rig = DbtRig(tmp_path, days=DAYS)
    assert run(rig, "trips", 1)[0]["ok"]

    def spoil(rows):
        rows[2]["minutes"] = -4
    rig.rewrite_rides(D(1), spoil)
    res, _log = run(rig, "trips", 2)
    assert res["results"]["step:validate"] == "fail"
    assert CL.claims(rig.layer("cleaned")) == {}                   # the next run need not wait for it


@pytest.mark.parametrize("dialect", ["bigquery", "duckdb"])
def test_the_one_query_names_every_test_and_limits_the_sample(dialect):
    from pipeline_agent.dbt import checking as CHK
    sql = CHK.combined(dialect, {"a__x": "select 1 as v", "a__y": "with n as (select 2 as v) select * from n"})
    assert sql.count("union all") == 1 and "'a__x' as pa_check" in sql and "'a__y' as pa_check" in sql
    assert ("limit 8" in sql) if dialect == "bigquery" else ("[1:8]" in sql)
