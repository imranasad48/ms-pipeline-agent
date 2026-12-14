"""The quarantine path, held loads and optional columns of the runtime, on the bike-share fixture.

Each mechanism is shown working and shown NOT firing when it should not: a rule that is not
declared blocks, a flood of bad rows is not quietly set aside, a pipeline nobody holds loads."""
from __future__ import annotations

import json
import shutil
import sqlite3
import sys
import types
from pathlib import Path

import pytest
import yaml

from pipeline_agent.contracts import rowrules as RR
from pipeline_agent.contracts.schema import validate_contract
from pipeline_agent.runtime import holds as H
from pipeline_agent.runtime import metadata as M
from pipeline_agent.runtime.__main__ import run as run_pipeline
from pipeline_agent.runtime.context import RunLocations
from tests.bikeshare.world import CONTRACTS, Bikeshare, D

FIX = Path(__file__).parents[1] / "fixtures" / "bikeshare" / "runtime"
PINGS = '''from pipeline_agent.runtime import Pipeline

pipeline = Pipeline("pings")


@pipeline.transform
def build(sources):
    return sources.read("telemetry")
'''


def _pings_contract() -> dict:
    fleet = yaml.safe_load((CONTRACTS / "fleet.yaml").read_text())
    tel = next(s for s in fleet["sources"] if s["id"] == "telemetry")
    return {"contract_version": 2, "pipeline_id": "pings", "version": 1, "sources": [tel],
            "orchestration": {"schedule": "@daily", "start_date": "2027-03-01"},
            "validation_checks": [{"id": "every_ping", "type": "row_count", "params": {"equals_rows_of": "telemetry"}}],
            "destination": {"table": "pings",
                            "load_time_column": "ingested_at", "mode": "full_refresh"}}


@pytest.fixture
def rt(tmp_path):
    w = Bikeshare(tmp_path / "data", contaminate=False).build()
    contracts = tmp_path / "contracts"
    shutil.copytree(CONTRACTS, contracts)
    shutil.copy(FIX / "trips.yaml", contracts / "trips.yaml")
    (contracts / "pings.yaml").write_text(yaml.safe_dump(_pings_contract(), sort_keys=False))
    pipes = tmp_path / "pipelines"
    shutil.copytree(FIX / "pipelines", pipes)
    (pipes / "pings").mkdir()
    (pipes / "pings" / "__init__.py").write_text("")
    (pipes / "pings" / "pipeline.py").write_text(PINGS)
    loc = RunLocations(w.root, contracts, tmp_path / "wh.db", tmp_path / "scratch", ())
    mods = ("trips.pipeline", "trips", "pings.pipeline", "pings")
    for m in mods:
        sys.modules.pop(m, None)
    yield types.SimpleNamespace(world=w, contracts=contracts, pipes=pipes, loc=loc, tmp=tmp_path)
    for m in mods:
        sys.modules.pop(m, None)
    for folder in {str(pipes), str(pipes.resolve())}:     # a run puts the resolved folder on the path, once
        while folder in sys.path:                          # per run: left there, its pings/ package would be
            sys.path.remove(folder)                        # imported by a later test's pipeline "pings"


def _run(rt, pid="trips", run_id="r1", loc=None):
    return run_pipeline(rt.pipes, pid, loc or rt.loc, run_id, log=lambda t: None)


def _edit(rt, pid, fn):
    p = rt.contracts / f"{pid}.yaml"
    raw = yaml.safe_load(p.read_text())
    fn(raw)
    assert validate_contract(raw) == [], validate_contract(raw)
    p.write_text(yaml.safe_dump(raw, sort_keys=False))


def _q(rt, sql, *args):
    con = sqlite3.connect(rt.loc.warehouse)
    try:
        return con.execute(sql, args).fetchall()
    finally:
        con.close()


def _negative_minutes(rt, day, k):
    rows = rt.world.ride_rows(day)
    for r in rows[:k]:
        r["minutes"] = -5
    rt.world.write_rides(day, rows)
    return rows


MINUTES_RULE = {"id": "negative_minutes", "source": "rides", "rule": "out_of_range", "column": "minutes",
                "min": 0, "max_fraction": 0.2}


# ------------------------------------------------------------------ contain
def test_without_a_rule_bad_rows_block_and_with_one_they_are_set_aside(rt):
    assert _run(rt, run_id="good")["results"]["step:load"] == "pass"
    good = _q(rt, "SELECT COUNT(*) FROM trips")[0][0]
    rows = _negative_minutes(rt, D(5), 2)
    res = _run(rt, run_id="blocked")                               # the default: block
    assert res["results"]["validate:minutes_not_negative"] == "fail" and res["results"]["step:load"] == "skipped"
    assert _q(rt, "SELECT COUNT(*) FROM trips")[0][0] == good     # the live table is as it was
    assert _q(rt, "SELECT COUNT(*) FROM _pa_quarantine") == [(0,)]

    _edit(rt, "trips", lambda raw: raw.update(quarantine=[MINUTES_RULE]))
    res = _run(rt, run_id="contained")
    assert res["results"]["step:load"] == "pass", res["errors"]
    assert res["results"]["validate:quarantine_bound:negative_minutes"] == "pass"
    assert res["results"]["validate:one_row_per_ride"] == "pass"   # rows read no longer count the rows set aside
    assert _q(rt, "SELECT COUNT(*) FROM trips")[0][0] == good - 2
    assert _q(rt, "SELECT COUNT(*) FROM trips WHERE minutes < 0") == [(0,)]
    q = _q(rt, "SELECT rule_id, rule, reason, source_id, source_file, period, row, original FROM _pa_quarantine "
               "ORDER BY row")
    assert [r[:2] for r in q] == [("negative_minutes", "out_of_range")] * 2
    assert all("minutes = '-5' is outside min 0" in r[2] or "minutes = -5 is outside min 0" in r[2] for r in q)
    rel = rt.world.path("rides", D(5)).relative_to(rt.world.root).as_posix()
    assert {(r[3], r[4], r[5]) for r in q} == {("rides", rel, D(5).isoformat())}
    assert [r[6] for r in q] == [0, 1]
    assert json.loads(q[0][7])["ride_ref"] == rows[0]["ride_ref"]  # the original values are kept
    run = M.latest_run(rt.loc.warehouse, "trips")
    assert run["quarantine"] == [{"rule_id": "negative_minutes", "rule": "out_of_range", "source_id": "rides",
                                  "rows": 2, "files": 1, "worst_fraction": pytest.approx(2 / len(rows), abs=1e-5),
                                  "max_fraction": 0.2, "within_bound": 1}]
    assert len(M.quarantine_rows(rt.loc.warehouse, "trips")) == 2

    rt.world.write_rides(D(5))                                     # the file is corrected: nothing is set aside
    assert _run(rt, run_id="clean")["results"]["step:load"] == "pass"
    assert _q(rt, "SELECT COUNT(*) FROM trips")[0][0] == good and _q(rt, "SELECT COUNT(*) FROM _pa_quarantine") == [(0,)]


def test_a_flood_of_bad_rows_is_not_quietly_quarantined(rt):
    _edit(rt, "trips", lambda raw: raw.update(quarantine=[MINUTES_RULE]))
    assert _run(rt, run_id="good")["results"]["step:load"] == "pass"
    good = _q(rt, "SELECT COUNT(*), MAX(ingested_at) FROM trips")[0]
    rows = rt.world.ride_rows(D(5))
    _negative_minutes(rt, D(5), len(rows) // 2)                    # half of one file: far above the 20% bound
    res = _run(rt, run_id="flood")
    assert res["results"]["validate:quarantine_bound:negative_minutes"] == "fail"
    assert res["results"]["step:validate"] == "fail" and res["results"]["step:load"] == "skipped"
    msg = next(c["message"] for c in res["checks"] if c["check_id"] == "quarantine_bound:negative_minutes")
    assert "above its bound of 20.0%" in msg and "too many to contain" in msg
    assert _q(rt, "SELECT COUNT(*), MAX(ingested_at) FROM trips")[0] == good      # last good state kept
    assert _q(rt, "SELECT COUNT(*) FROM _pa_quarantine") == [(0,)]                # and nothing was set aside
    run = M.latest_run(rt.loc.warehouse, "trips")
    assert run["status"] == "failed" and run["quarantine"][0]["within_bound"] == 0


def test_unparseable_lines_are_never_skipped_silently(rt):
    p = rt.world.path("telemetry", D(4))
    lines = p.read_text().splitlines()
    lines[10] = lines[10][:25]                                     # a line cut mid-record, not the last one
    lines[30] = "<<<garbage>>>"
    p.write_text("\n".join(lines) + "\n")
    res = _run(rt, "pings", "blocked")                             # no rule: counted, kept, and the load blocks
    assert res["results"]["validate:unparseable_lines:telemetry"] == "fail"
    assert res["results"]["step:load"] == "skipped"
    assert "2 line(s) of telemetry could not be parsed" in res["checks"][-1]["message"]
    assert M.latest_run(rt.loc.warehouse, "pings")["quarantine"][0]["rows"] == 2

    _edit(rt, "pings", lambda raw: raw.update(quarantine=[
        {"id": "bad_lines", "source": "telemetry", "rule": "unparseable", "max_fraction": 0.05}]))
    res = _run(rt, "pings", "contained")
    assert res["results"]["step:load"] == "pass", res["errors"]
    q = _q(rt, "SELECT rule_id, row, original, source_file FROM _pa_quarantine WHERE pipeline_id='pings' ORDER BY row")
    assert [(r[0], r[1]) for r in q] == [("bad_lines", 11), ("bad_lines", 31)]    # 1-based line numbers
    assert q[1][2] == "<<<garbage>>>" and q[0][2] == lines[10]                    # the raw text is kept
    total = sum(len(pp.read_text().splitlines()) for pp in (rt.world.root / "telemetry").rglob("pings.jsonl"))
    assert _q(rt, "SELECT COUNT(*) FROM pings")[0][0] == total - 2


def test_frozen_readings_orphans_and_nulls_are_selected_the_same_way_everywhere(rt):
    day = D(6)
    rows = rt.world.pings(day)
    mine = [r for r in rows if r["bike_ref"] == "B02"]
    for r in mine[20:32]:
        r["battery_v"] = mine[20]["battery_v"]                     # 12 identical readings in a row
    rows[5]["bike_ref"] = "B99"                                    # not a registered bike
    rows[7]["speed_kmh"] = None
    rt.world.write_telemetry(day, rows)

    def rules(raw):
        fleet = yaml.safe_load((CONTRACTS / "fleet.yaml").read_text())
        raw["sources"].append(next(s for s in fleet["sources"] if s["id"] == "fleet_register"))
        raw["quarantine"] = [
            {"id": "frozen", "source": "telemetry", "rule": "frozen_run", "columns": ["battery_v"], "min_run": 8,
             "max_fraction": 0.1},
            {"id": "unknown_bike", "source": "telemetry", "rule": "orphan", "column": "bike_ref",
             "parent": [{"source": "fleet_register", "column": "bike_ref"}], "max_fraction": 0.1},
            {"id": "no_speed", "source": "telemetry", "rule": "null", "column": "speed_kmh", "max_fraction": 0.1}]
    _edit(rt, "pings", rules)
    res = _run(rt, "pings")
    assert res["results"]["step:load"] == "pass", res["errors"]
    by_rule = dict(_q(rt, "SELECT rule_id, COUNT(*) FROM _pa_quarantine GROUP BY rule_id"))
    # the first reading of a frozen run is the last one measured: it stays, the 11 repeats go
    assert by_rule == {"frozen": 11, "unknown_bike": 1, "no_speed": 1}
    kept = _q(rt, "SELECT COUNT(*) FROM pings WHERE ping_ref=?", mine[20]["ping_ref"])
    assert kept == [(1,)] and _q(rt, "SELECT COUNT(*) FROM pings WHERE ping_ref=?", mine[21]["ping_ref"]) == [(0,)]
    # the shared row rule selects exactly the rows the runtime set aside
    rule = {"rule": "frozen_run", "columns": ["battery_v"], "entity_column": "bike_ref",
            "time_column": "ping_time", "min_run": 8}
    picked = RR.select(rule, rows)
    assert sorted(picked) == sorted(r[0] for r in _q(rt, "SELECT row FROM _pa_quarantine WHERE rule_id='frozen'"))
    assert RR.select({**rule, "min_run": 13}, rows) == {}          # a shorter run than the rule asks for is left alone


# ------------------------------------------------------------------ held loads
def test_a_held_pipeline_reads_nothing_and_keeps_its_table_and_another_pipeline_loads(rt):
    assert _run(rt, run_id="good")["results"]["step:load"] == "pass"
    good = _q(rt, "SELECT COUNT(*), MAX(ingested_at) FROM trips")[0]
    rt.world.path("rides", D(9)).unlink()                          # a period goes missing
    holds = rt.tmp / "holds.json"
    H.write(holds, {"trips": [{"incident_id": "inc_x", "source_id": "rides", "period": D(9).isoformat(),
                               "check_id": "freshness.missing_file"}]}, "2027-04-01T00:00:00")
    loc = RunLocations(rt.loc.data_root, rt.loc.contracts, rt.loc.warehouse, rt.loc.scratch, (), holds=holds)
    res = _run(rt, run_id="held", loc=loc)
    assert res["results"]["step:extract"] == "held" and res["results"]["step:load"] == "skipped"
    assert "freshness.missing_file" in res["errors"]["held"] and "inc_x" in res["errors"]["held"]
    assert _q(rt, "SELECT COUNT(*), MAX(ingested_at) FROM trips")[0] == good      # destination unchanged
    run = M.latest_run(rt.loc.warehouse, "trips")
    assert run["status"] == "held" and run["rows_read"] is None and "rides" in run["error"]
    assert _run(rt, "pings", "other", loc=loc)["results"]["step:load"] == "pass"  # nobody holds this one
    H.write(holds, {}, "2027-04-01T01:00:00")                      # the hold is released
    res = _run(rt, run_id="released", loc=loc)
    assert res["results"]["step:load"] == "pass" and _q(rt, "SELECT COUNT(*) FROM trips")[0][0] < good[0]


# ------------------------------------------------------------------ optional columns
def test_an_optional_column_may_be_absent_and_a_required_one_may_not(rt):
    day = D(8)
    rows = [{k: v for k, v in r.items() if k != "dock_to"} for r in rt.world.ride_rows(day)]
    rt.world.write_rides(day, rows, header=[c for c in rows[0]])
    res = _run(rt, run_id="required")
    assert res["results"]["step:transform"] == "fail" and "no column 'dock_to'" in res["errors"]["step:transform"]
    _edit(rt, "trips", lambda raw: raw.update(optional_columns={"rides": ["dock_to"]}))
    res = _run(rt, run_id="optional")
    assert res["results"]["step:load"] == "pass", res["errors"]
    assert _q(rt, "SELECT COUNT(*) FROM trips WHERE ride_date=? AND dock_to IS NOT NULL", day.isoformat()) == [(0,)]
    assert _q(rt, "SELECT COUNT(*) FROM trips WHERE ride_date=?", day.isoformat()) == [(len(rows),)]


def test_contract_errors_for_quarantine_and_optional_columns_are_specific():
    raw = yaml.safe_load((FIX / "trips.yaml").read_text())
    raw["optional_columns"] = {"rides": ["nope"], "ghost": ["x"]}
    raw["quarantine"] = [
        {"id": "a", "source": "rides", "rule": "out_of_range", "column": "minutes", "max_fraction": 0.1},
        {"id": "a", "source": "rides", "rule": "null", "column": "minutes"},
        {"id": "b", "source": "rides", "rule": "orphan", "column": "bike_ref", "max_fraction": 2,
         "parent": [{"source": "fleet_register", "column": "bike_ref"}]},
        {"id": "c", "source": "rides", "rule": "frozen_run", "columns": ["minutes"], "min_run": 8, "max_fraction": 0.1},
        {"id": "d", "source": "rides", "rule": "unparseable", "max_fraction": 0.1},
        {"id": "e", "source": "rides", "rule": "drop_everything", "max_fraction": 0.1}]
    errs = "\n".join(validate_contract(raw))
    for needle in ("optional_columns.rides: 'nope' is not in the source's expected_schema",
                   "optional_columns.ghost: is not a source of this contract",
                   "quarantine[0]: an out_of_range rule needs min, max",
                   "quarantine[1]: missing required field 'max_fraction'",
                   "quarantine[2].max_fraction: must be a number above 0 and below 1",
                   "quarantine[2].parent[0].source: must be a source of this contract",
                   "quarantine[3].source: a frozen_run rule needs the source's `series`",
                   "quarantine[4].rule: unparseable applies to line-based sources",
                   "quarantine[5].rule: must be one of"):
        assert needle in errs, (needle, errs)


def test_a_padded_rule_sets_aside_the_rows_whose_value_has_whitespace_around_it(rt):
    assert _run(rt, run_id="good")["results"]["step:load"] == "pass"
    good = _q(rt, "SELECT COUNT(*) FROM trips")[0][0]
    rows = rt.world.ride_rows(D(5))
    rows[1]["ride_ref"] += " "
    rows[6]["ride_ref"] = " " + rows[6]["ride_ref"]
    rt.world.write_rides(D(5), rows)
    _edit(rt, "trips", lambda raw: raw.update(quarantine=[
        {"id": "padded_ride_ref", "source": "rides", "rule": "padded", "column": "ride_ref", "max_fraction": 0.2}]))
    res = _run(rt, run_id="contained")
    assert res["results"]["step:load"] == "pass", res["errors"]
    q = _q(rt, "SELECT rule, row, reason FROM _pa_quarantine ORDER BY row")
    assert [(r[0], r[1]) for r in q] == [("padded", 1), ("padded", 6)] and "has whitespace around it" in q[0][2]
    assert _q(rt, "SELECT COUNT(*) FROM trips")[0][0] == good - 2
    bad = yaml.safe_load((rt.contracts / "trips.yaml").read_text())
    bad["quarantine"][0]["column"] = "no_such"
    assert any("must be a column of the source's expected_schema" in e for e in validate_contract(bad))


def test_a_pipeline_on_trial_is_held_until_the_trial_ends_or_runs_out(tmp_path):
    """While a new pipeline's first run is being proven in the test area, its other runs are held;
    a trial whose job died runs out by itself."""
    import time
    holds = tmp_path / "internal" / "holds.json"
    assert H.on_trial(holds, "p") is None and H.on_trial(None, "p") is None
    H.set_trial(holds, "p", "g-1", 600)
    t = H.on_trial(holds, "p")
    assert t["job"] == "g-1" and "g-1" in H.trial_reason(t) and "test area" in H.trial_reason(t)
    assert H.on_trial(holds, "other") is None
    assert H.on_trial(holds, "p", now=time.time() + 601) is None          # the job died: the trial ran out
    H.set_trial(holds, "q", "g-2", 600)
    H.clear_trial(holds, "p")
    assert H.on_trial(holds, "p") is None and H.on_trial(holds, "q")["job"] == "g-2"
    assert H.read(holds) == {}                                             # the held loads are another file
