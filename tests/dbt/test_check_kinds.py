"""Every kind of check a contract can declare has a dbt counterpart, and the counterpart fires on
the rows the Python check fires on (brief T1, part 2: the table in docs/dbt.md names each of these
tests). One table, the same contract, both kinds of pipeline; then the two checks that only a dbt
pipeline has (the types of the cleaned layer, the unparseable lines of raw)."""
from __future__ import annotations

import shutil

import pytest
import yaml

from pipeline_agent.contracts.schema import validate_contract
from pipeline_agent.runtime import metadata as M
from pipeline_agent.runtime.__main__ import run as run_pipeline
from pipeline_agent.runtime.context import RunLocations
from tests.bikeshare.world import CONTRACTS, D
from tests.dbt.rig import FIX, DbtRig, as_dbt

DAYS = 4
# one check of every kind, each written to FAIL on the fixture's rides (and one that passes)
CHECKS = [
    {"id": "k_row_count", "type": "row_count", "params": {"max": 5}},
    {"id": "k_row_count_source", "type": "row_count", "params": {"equals_rows_of": "dock_feed"}},
    {"id": "k_row_count_distinct", "type": "row_count",
     "params": {"equals_distinct_of": {"source": "rides", "columns": ["bike_ref"]}}},
    {"id": "k_unique", "type": "unique", "params": {"columns": ["bike_ref", "dock_from"]}},
    {"id": "k_not_null", "type": "not_null", "params": {"columns": ["ride_ref", "dock_to"]}},
    {"id": "k_columns", "type": "columns", "params": {"columns": ["ride_ref", "bike_ref", "colour"]}},
    {"id": "k_columns_order", "type": "columns",
     "params": {"columns": ["bike_ref", "ride_ref", "dock_from", "dock_to", "started_at", "minutes", "fare_eur",
                            "ride_date", "start_dock_capacity"], "ordered": True}},
    {"id": "k_accepted_values", "type": "accepted_values", "params": {"column": "bike_ref", "values": ["B01", "B02"]}},
    {"id": "k_range", "type": "range", "params": {"column": "minutes", "min": 10, "max_exclusive": 60}},
    {"id": "k_format_regex", "type": "format", "params": {"column": "ride_ref", "kind": "regex", "pattern": "R27030[12]-.*"}},
    {"id": "k_format_date", "type": "format", "params": {"column": "started_at", "kind": "date"}},
    {"id": "k_foreign_key", "type": "foreign_key",
     "params": {"column": "dock_to", "source": "dock_feed", "source_column": "dock_id"}},
    {"id": "k_custom", "type": "custom", "description": "no ride is longer than half an hour"},
    {"id": "k_passes", "type": "format", "params": {"column": "started_at", "kind": "datetime"}},
]
KINDS = {"row_count", "unique", "not_null", "columns", "accepted_values", "range", "format", "foreign_key", "custom"}


@pytest.fixture(scope="module")
def both(tmp_path_factory):
    rig = DbtRig(tmp_path_factory.mktemp("kinds"), days=DAYS)

    def spoil(rows):
        rows[0]["dock_to"] = ""                                    # an empty value
        rows[1]["dock_to"] = "DK-999"                              # a dock no feed observed
    rig.rewrite_rides(D(1), spoil)

    def checks(raw):
        raw["validation_checks"] = CHECKS
    rig.edit(checks)
    rig.edit_ref = None
    p = rig.ref_contracts / "trips.yaml"
    raw = yaml.safe_load(p.read_text())
    raw["validation_checks"] = CHECKS
    assert validate_contract(raw) == []
    p.write_text(yaml.safe_dump(raw, sort_keys=False))
    (rig.pipes / "trips" / "tests" / "capacity_known_when_dock_observed_that_day.sql").unlink()
    (rig.pipes / "trips" / "tests" / "k_custom.sql").write_text(
        "select * from {{ ref('trips') }} where minutes > 30\n")
    code = rig.py_pipes / "trips" / "pipeline.py"
    code.write_text(code.read_text().split("@pipeline.check")[0]
                    + '@pipeline.check("k_custom")\ndef k_custom(table, sources):\n    return table[table["minutes"] > 30]\n')
    dbt, py = rig.run(), rig.run(rig.ref)
    return rig, dbt, {c["check_id"]: c for c in M.latest_run(rig.loc.warehouse, "trips")["checks"]}, \
        {c["check_id"]: c for c in M.latest_run(rig.ref.warehouse, "trips")["checks"]}


def test_the_fixture_covers_every_kind():
    assert {c["type"] for c in CHECKS} == KINDS
    from pipeline_agent.contracts import checktypes
    # `reconcile` compares with the cleaned table, which only a dbt pipeline has: test_x8_numbers.py makes it fail and pass
    assert KINDS | {"reconcile"} == set(checktypes.CHECK_TYPES)


@pytest.mark.parametrize("check", [c for c in CHECKS], ids=[c["id"] for c in CHECKS])
def test_a_check_fires_as_a_dbt_test_where_the_python_check_fires(both, check):
    rig, res, dbt, py = both
    mine, theirs = dbt[check["id"]], py[check["id"]]
    assert bool(mine["passed"]) == bool(theirs["passed"]) == (check["id"] == "k_passes")
    assert mine["check_type"] == theirs["check_type"] == check["type"]
    assert mine["rows_checked"] == theirs["rows_checked"] > 0
    if check["type"] not in ("row_count", "columns"):              # a check on rows: the same rows offend
        assert mine["failing_rows"] == theirs["failing_rows"]
        assert (mine["failing_rows"] > 0) == (check["id"] != "k_passes")
    if not mine["passed"]:
        assert mine["message"]                                     # a person is told what is wrong
    assert res["results"][f"validate:{check['id']}"] == ("pass" if check["id"] == "k_passes" else "fail")


def test_what_a_table_level_check_says(both):
    _rig, _res, dbt, _py = both
    assert "rows above the most allowed" in dbt["k_row_count"]["message"] and "expected 5" in dbt["k_row_count"]["message"]
    assert "rows of cleaned_dock_feed" in dbt["k_row_count_source"]["message"]
    assert "distinct bike_ref of cleaned_rides" in dbt["k_row_count_distinct"]["message"]
    assert "missing colour" in dbt["k_columns"]["message"] and "unexpected" in dbt["k_columns"]["message"]
    assert dbt["k_columns_order"]["message"].startswith("order ")


def pings(tmp_path, spoil, quarantine=None):
    """A dbt pipeline over a source read line by line (the fixture's telemetry), three days of it."""
    from tests.bikeshare.world import Bikeshare
    world = Bikeshare(tmp_path / "all").build()
    root = tmp_path / "data"
    for n in range(3):
        src = world.path("telemetry", D(n))
        dst = root / src.relative_to(world.root)
        dst.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(src, dst)
    spoil(root / world.path("telemetry", D(1)).relative_to(world.root))
    fleet = yaml.safe_load((CONTRACTS / "fleet.yaml").read_text())
    raw = {"contract_version": 2, "pipeline_id": "pings", "version": 1, "kind": "dbt",
           "sources": [s for s in fleet["sources"] if s["id"] == "telemetry"],
           "orchestration": {"schedule": "@daily", "start_date": "2027-03-01"},
           "destination": {"table": "pings"},
           "validation_checks": [{"id": "has_rows", "type": "row_count", "params": {"min": 1}}]}
    if quarantine:
        raw["quarantine"] = quarantine
    assert validate_contract(raw) == [], validate_contract(raw)
    (tmp_path / "contracts").mkdir()
    (tmp_path / "contracts" / "pings.yaml").write_text(yaml.safe_dump(raw, sort_keys=False))
    folder = tmp_path / "pipelines" / "pings"
    (folder / "models").mkdir(parents=True)
    (folder / "models" / "pings.sql").write_text("select ping_ref, bike_ref, ping_time, battery_v from {{ ref('cleaned_telemetry') }}\n")
    from pipeline_agent.dbt import project as P
    (folder / "pipeline.py").write_text(P.pipeline_file_text("pings"))
    loc = RunLocations(root, tmp_path / "contracts", tmp_path / "wh.db", tmp_path / "scratch", ("answer_key.*",))
    log = []
    res = run_pipeline(tmp_path / "pipelines", "pings", loc, "r1", log=log.append)
    return res, {c["check_id"]: c for c in M.latest_run(loc.warehouse, "pings")["checks"]}, log


def test_a_line_that_cannot_be_parsed_fails_a_test_on_raw(tmp_path):
    def spoil(path):
        lines = path.read_text().splitlines()
        lines[4] = '{"ping_ref": "P1", "bike_ref": '
        path.write_text("\n".join(lines) + "\n")
    res, checks, log = pings(tmp_path, spoil)
    c = checks["raw.telemetry.lines_parsed"]
    assert not c["passed"] and c["failing_rows"] == 1 and '{\\"ping_ref\\": \\"P1\\"' in c["sample_json"]
    assert checks["cleaned.telemetry.types_hold"]["passed"]
    assert res["results"]["step:validate"] == "fail" and res["results"]["step:load"] == "skipped"


def test_a_value_of_the_wrong_type_fails_a_test_on_cleaned(tmp_path):
    """The test tells it, with its count. It does not keep the other rows out (brief AC, stage 6)."""
    def spoil(path):
        import json
        lines = [json.loads(ln) for ln in path.read_text().splitlines()]
        lines[2]["battery_v"] = "flat"
        lines[3]["ping_time"] = "yesterday"
        path.write_text("\n".join(json.dumps(ln) for ln in lines) + "\n")
    res, checks, log = pings(tmp_path, spoil)
    c = checks["cleaned.telemetry.types_hold"]
    assert not c["passed"] and c["failing_rows"] == 2
    assert checks["raw.telemetry.lines_parsed"]["passed"]
    assert res["results"]["step:validate"] == "pass" and res["results"]["step:load"] == "pass", res["errors"]


def test_a_line_a_rule_contains_is_set_aside_and_the_rest_loads(tmp_path):
    """An `unparseable` rule on a dbt pipeline (brief T2: seen as a crash of the validate step on the
    supply-chain copy, so the agent could not prove a containment)."""
    def spoil(path):
        lines = path.read_text().splitlines()
        lines[4] = '{"ping_ref": "P1", "bike_ref": '
        path.write_text("\n".join(lines) + "\n")
    rule = [{"id": "bad_lines", "source": "telemetry", "rule": "unparseable", "max_fraction": 0.05}]
    res, checks, log = pings(tmp_path, spoil, quarantine=rule)
    assert res["results"]["step:load"] == "pass", res.get("errors")
    c = checks["raw.telemetry.lines_parsed"]
    assert c["passed"] and c["message"].startswith("1 line(s) that cannot be parsed are set aside")
    assert checks["quarantine_bound:bad_lines"]["passed"]
