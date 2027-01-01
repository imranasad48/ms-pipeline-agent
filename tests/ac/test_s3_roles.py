"""Brief AC, stage 3: every column has a role, decided from its values, and the checks apply by it; a word for
"missing" in a column of numbers does not make it text. Invented data."""
from __future__ import annotations

import dataclasses

import pytest

from pipeline_agent import roles as RO
from pipeline_agent.contracts import schema as CS
from pipeline_agent.detection import notable
from pipeline_agent.detection.checks.value_range import column_bounds
from pipeline_agent.detection.config import load_config
from pipeline_agent.detection.engine import check_source, profile_source
from pipeline_agent.detection.manifest import compile_source
from pipeline_agent.profiling import profile as PR
from tests.ac.test_s2_columns import World, edit, layer, load
from tests.ac.test_s3_promises import LAST, Rig, col, one, put

CFG = load_config(workspace=False)


@pytest.mark.parametrize("dtype, files, role", [
    ("int64", [[1000 * n + i for i in range(40)] for n in range(6)], RO.RUNNING),
    ("int64", [[(i * 37 + n * 11) % 400 for i in range(40)] for n in range(6)], RO.MEASUREMENT),
    ("int64", [[n * 10] for n in range(20)], RO.MEASUREMENT),            # one row a file: growing, not numbered
    ("float64", [[1000 * n + i + .5 for i in range(40)] for n in range(6)], RO.MEASUREMENT),
    ("int64", [[i % 2 for i in range(40)] for n in range(6)], RO.CATEGORY),
    ("datetime", [["2027-01-01T00:00:00"]], RO.MOMENT),
    ("bool", [["true"]], RO.CATEGORY),
    ("string", [["open", "closed", "open"] * 9 for n in range(5)], RO.CATEGORY),
    ("string", [[f"R{n}-{i}" for i in range(40)] for n in range(5)], RO.IDENTIFIER),
    ("string", [[f"it was {i} and {n} so I called" for i in range(40)] for n in range(5)], RO.TEXT)])
def test_a_role_is_decided_from_the_values(dtype, files, role):
    got, why = RO.decide(dtype, files, CFG)
    assert got == role and why


def test_a_key_and_a_reference_are_identifiers_whatever_their_values():
    assert RO.decide("int64", [[5, 6, 7]], CFG, key=True)[0] == RO.IDENTIFIER
    assert RO.decide("int64", [[5, 5, 7]], CFG, refers=True)[0] == RO.IDENTIFIER


def numbered(tmp, **over):
    """A daily file with a running number and an amount, both with a learned usual range asked for."""
    schema = {"no": "string", "at": "datetime", "code": "string", "amount": "float64", "serial": "int64"}
    rig = Rig(tmp, expected_schema=schema, ranges={"amount": {"learn": True}, "serial": {"learn": True}}, **over)
    rig.serials = lambda i, rows: [{**r, "serial": 5000 * i + k} for k, r in enumerate(rows)]
    rig.history(rig.serials)
    return rig


def test_a_running_number_has_no_usual_range_and_no_record(tmp_path):
    rig = numbered(tmp_path)
    assert RO.role(rig.ctx().config, rig.spec, "serial")[0] == RO.RUNNING
    rig.put(LAST, [{**r, "serial": 900_000 + k} for k, r in enumerate(rig.rows(LAST))])
    ctx = rig.ctx()
    found = check_source(rig.spec, rig.day(LAST), ctx)
    assert not [f for f in found if "serial" in f.check_id]
    notes = notable.of_delivery(rig.spec, ctx, profile_source(rig.spec, rig.day(LAST), ctx), found)
    assert not [n for n in notes if n["column"] == "serial"]
    assert column_bounds(rig.spec, "amount", ctx.cfg(rig.spec), ctx, rig.path(LAST).relative_to(rig.tmp).as_posix()) is not None


def test_the_contracts_word_counts_before_what_was_learned(tmp_path):
    rig = numbered(tmp_path, roles={"serial": "measurement"})
    assert RO.role(rig.ctx().config, rig.spec, "serial") == ("measurement", "the contract says so", "the contract")
    rig.put(LAST, [{**r, "serial": 9_000_000 + k} for k, r in enumerate(rig.rows(LAST))])
    assert "value_range.out_of_bounds:serial" in rig.found(LAST)


def test_the_reading_of_a_meter_may_stand_still(tmp_path):
    rig = Rig(tmp_path, series={"entity_column": "code", "time_column": "at", "value_columns": ["amount"]})
    rig.history(lambda i, rows: [{**r, "code": "north", "amount": 1000 + 100 * i + 2 * k} for k, r in enumerate(rows)])
    assert RO.role(rig.ctx().config, rig.spec, "amount")[0] == RO.RUNNING
    put(lambda g, i: [{**r, "code": "north", "amount": 5000} for r in g.rows(i)])(rig, LAST)
    assert "series.flatline:amount" not in rig.found(LAST)


def test_a_number_written_two_ways_is_no_spelling_of_another():
    from pipeline_agent.detection.checks.hygiene import Known
    drift, near = Known(["11", "2500", "north-west"]).classify(["1.1", "250.0", "North West"], 4)
    assert drift == {"North West": "north-west"} and near == {}


# ------------------------------------------------------------------ a word for "missing"
def test_a_word_for_missing_leaves_a_column_of_numbers_one_of_numbers():
    vals = ["12", "7.5", "NA", "3", "NA", "11"]
    assert PR.infer_type(vals, False)[0] == "string"
    assert PR.missing_marks(vals, False) == ["NA"]
    assert PR.missing_marks(["2027-01-01", "-", "2027-01-02"], False) == ["-"]
    assert PR.missing_marks(["1", "2", "G", "B"], False) == []           # two floors of a building are values
    assert PR.missing_marks(["NA", "NA"], False) == []                   # nothing says that this is a number


def test_what_stands_for_missing_is_empty_for_every_check(tmp_path):
    rig = Rig(tmp_path, missing_values={"amount": ["NA"]})
    rig.history()
    col("amount", "NA", 6)
    rig.put(LAST, col("amount", "NA", 6)(rig, LAST))
    got = rig.found(LAST)
    assert "schema.type_change:amount" not in got and "nulls.spike:amount" in got
    rig.put(LAST + 1, col("amount", "broken", 6)(rig, LAST + 1))
    assert "schema.type_change:amount" in rig.found(LAST + 1)            # only that word means nothing


def test_the_raw_layer_keeps_the_word_and_the_cleaned_one_has_a_number_or_nothing(tmp_path):
    w = World(tmp_path, days=0, pids=("places",))
    edit(w.root / "contracts" / "shared" / "sources.yaml",
         lambda d: d["sources"][0].update(expected_schema={"Place": "string", "Level": "float64"}, missing_values={"Level": ["NA", "-"]}))
    (w.root / "pipelines" / "places" / "models" / "places.sql").write_text(
        "select Place as place, _period as day, Level as level from {{ ref('cleaned_counts') }}\n")
    p = w.root / "contracts" / "places.yaml"
    edit(p, lambda d: d["validation_checks"][0]["params"].update(columns=["place", "day"]))
    w.write(0, ["Place", "Level"], [["P1", "1.5"], ["P2", "NA"], ["P3", " - "], ["NA", "2"]])
    load(w, "r1")
    assert [r["Level"].strip() for r in layer(w, "raw")] == ["1.5", "NA", "-", "2"]
    assert {(r["Place"], r["Level"]) for r in layer(w, "cleaned")} == {("P1", 1.5), ("P2", None), ("P3", None), ("NA", 2.0)}


def test_the_contract_says_both_and_refuses_what_makes_no_sense():
    src = {"id": "s", "format": "csv", "path_pattern": "${DATA_ROOT}/s.csv", "schedule": {"cadence": "static", "period": "none"},
           "expected_schema": {"a": "string", "b": "int64"}}
    def errors(**over):
        raw = {"contract_version": 2, "pipeline_id": "p", "version": 1, "brief": "x", "sources": [{**src, **over}],
               "orchestration": {"schedule": "@daily", "start_date": "2027-01-01", "retries": 1, "retry_delay_minutes": 5},
               "destination": {"table": "p"}, "validation_checks": [{"id": "c", "type": "not_null", "params": {"columns": ["a"]}, "description": "d"}]}
        return [e for e in CS.validate_contract(raw) if "missing_values" in e or "roles" in e or "read_as_values" in e]
    assert errors(missing_values={"b": ["NA"]}, roles={"b": "identifier"}) == []
    # brief AC2, stage 2: a word may stand for no value among texts too (the same word is read the same way in every column);
    # what makes no sense is a word that is a value in a column of numbers, and one that is said to be both
    assert errors(missing_values={"a": ["NA"]}) == []
    assert "a word cannot be a value in it" in errors(read_as_values={"b": ["NA"]})[0]
    assert "no value as well" in errors(missing_values={"a": ["NA"]}, read_as_values={"a": ["NA"]})[0]
    assert errors(missing_values={"c": ["NA"]}) and errors(missing_values={"a": [""]})
    assert "must be one of" in errors(roles={"b": "price"})[0]


def test_a_contract_without_them_is_the_same_contract_as_before():
    """What was learned for a source, and what the ledger knows of it, stay with it at the update."""
    raw = {"id": "s", "format": "csv", "path_pattern": "${DATA_ROOT}/s.csv", "schedule": {"cadence": "static", "period": "none"},
           "expected_schema": {"a": "string", "b": "int64"}}
    spec = compile_source(raw)
    assert spec.fingerprint != dataclasses.replace(spec, missing_values={"b": ("NA",)}).fingerprint
    assert spec.fingerprint == "b80f0d65b39a"          # as v1-x9 gave it
