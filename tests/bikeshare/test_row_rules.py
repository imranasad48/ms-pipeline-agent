"""Findings that identify rows carry a row rule that selects those rows deterministically, and
findings about absent or unknown content carry none (so they can be neither triaged nor contained)."""
from __future__ import annotations

import json

import pytest

from pipeline_agent.contracts import rowrules as RR
from pipeline_agent.detection.checks.context import Context
from pipeline_agent.detection.engine import run_date
from pipeline_agent.detection.readers import profile_file
from pipeline_agent.detection.schedule import expected_files
from tests.bikeshare import test_bikeshare as B
from tests.bikeshare.test_bikeshare import TEST_DAY, learned, world  # noqa: F401  (fixtures)

RULES = [
    (B.seed_nulls, "nulls.spike:bike_ref", {"rule": "null", "column": "bike_ref"}),
    (B.seed_duplicates, "duplicates.key:ride_ref", {"rule": "repeat", "key": ["ride_ref"]}),
    (B.seed_out_of_window, "ordering.out_of_window:ping_time", {"rule": "misfiled", "column": "ping_time"}),
    (B.seed_out_of_order, "ordering.non_monotonic:started_at", {"rule": "order", "column": "started_at"}),
    (B.seed_orphan, "referential.orphan:bike_ref->fleet_register.bike_ref",
     {"rule": "orphan", "column": "bike_ref", "values": ["B99"]}),
    (B.seed_unknown_value, "referential.unknown_value:dock_to",
     {"rule": "orphan", "column": "dock_to", "values": ["DK-999"]}),
    (B.seed_flatline, "series.flatline:battery_v",
     {"rule": "frozen_run", "columns": ["battery_v"], "entity_column": "bike_ref", "time_column": "ping_time",
      "min_run": 8}),
    (B.seed_late, "freshness.late_file", {"rule": "arrival"}),
    (B.seed_sheet, "schema.sheet_renamed", {"rule": "layout"}),
    # absent, incomplete or unknown content: no rule, so never triaged away and never contained
    (B.seed_missing, "freshness.missing_file", None),
    (B.seed_truncated, "freshness.truncated_file", None),
    (B.seed_stale, "stale.identical_to_previous", None),
    (B.seed_gap, "series.cadence_gap", None),
    (B.seed_volume, "volume.row_count", None),
    (B.seed_rename, "schema.renamed:fare_eur->fare", None),
]


def _incidents(world):
    w, cfg, ms = world
    return run_date(ms, TEST_DAY, Context(w.root, w.warehouse, cfg, now=B.NOW))


@pytest.mark.parametrize("seed,check,rule", RULES, ids=[c for _, c, _ in RULES])
def test_a_finding_carries_the_rule_that_selects_its_rows(world, seed, check, rule):  # noqa: F811
    seed(world[0])
    inc = next(i for i in _incidents(world) if i.check_id == check)
    assert json.loads(inc.observed_json).get("row_rule") == rule


def test_the_rule_selects_exactly_the_damaged_rows_of_the_file(world):  # noqa: F811
    w, cfg, ms = world
    B.seed_flatline(w)
    inc = next(i for i in _incidents(world) if i.check_id == "series.flatline:battery_v")
    rule = json.loads(inc.observed_json)["row_rule"]
    spec = next(s for m in ms for s in m.sources if s.source_id == "telemetry")
    [slot] = expected_files(spec, TEST_DAY, w.root)
    recs = profile_file(slot, spec, tuple(cfg["nulls"]["null_tokens"])).records
    picked = RR.select(rule, recs)
    frozen = [i for i, r in enumerate(recs) if r["bike_ref"] == "B02" and r["battery_v"] == 39.5]
    assert sorted(picked) == frozen[1:] and len(frozen) == 12      # the first reading of the run stays
    # the counterfactual of a cell rule keeps every row and changes only the flagged cells
    rows = [{"k": 1, "v": 5.0}, {"k": 2, "v": None}, {"k": 3, "v": 7.0}]
    out, cols = RR.counterfactual({"rule": "null", "column": "v"}, rows, ["k", "v"])
    assert out == [{"k": 1, "v": 5.0}, {"k": 2, "v": 5.0}, {"k": 3, "v": 7.0}] and cols == ["k", "v"]
    assert RR.counterfactual({"rule": "null", "column": "v"}, [{"k": 1, "v": None}], ["k", "v"]) is None
    assert RR.counterfactual({"rule": "frozen_run", "columns": ["v"]}, rows, ["k", "v"]) is None
