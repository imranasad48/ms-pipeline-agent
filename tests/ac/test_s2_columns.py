"""A column is not its name (brief AC, stage 2; docs/columns.md). Invented data."""
from __future__ import annotations

import shutil

import pytest
import yaml

from pipeline_agent.contracts import shared as SH
from pipeline_agent.runtime.storage import open_storage
from tests.dbt.three_tables import together
from tests.healing.x8_world import World, edit

HEAD = ["Place", "Rate>5", "Rate<5", ""]
TYPES = {"Place": "string", "Rate>5": "float64", "Rate<5": "float64"}
MODEL = ("select Place as place, _period as day, Rate_5 as over_five, Rate_less_than_5 as under_five "
         "from {{ ref('cleaned_counts') }}\n")


def rows(n):
    return [[f"P{i}", 1.5 + n + i, 0.25 + n + i, f"note {i}"] for i in range(5)]


def world(tmp, days=2, **decl):
    w = World(tmp, days=0, pids=("places",))
    edit(w.root / "contracts" / "shared" / "sources.yaml", lambda d: d["sources"][0].update(expected_schema=dict(TYPES), **decl))
    p = w.root / "contracts" / "places.yaml"
    raw = yaml.safe_load(p.read_text())
    raw["validation_checks"][0]["params"]["columns"] = ["place", "day"]
    p.write_text(yaml.safe_dump(raw, sort_keys=False))
    (w.root / "pipelines" / "places" / "models" / "places.sql").write_text(MODEL)
    for n in range(days):
        w.write(n, HEAD, rows(n))
    return w


def load(w, run):
    for d in ("contracts", "pipelines"):
        shutil.rmtree(w.tmp / d, ignore_errors=True)
        shutil.copytree(w.root / d, w.tmp / d)
    [(code, text)] = together(w.tmp, run, pids=("places",)).values()
    assert code == 0, text[-1500:]
    return text


def layer(w, name, table="counts"):
    st = open_storage(w.tmp / "wh.db")
    cols, got = (st if name == "ready" else st.sibling(name)).fetch(table)
    return [dict(zip(cols, r)) for r in got]


def test_two_names_that_differ_only_in_a_sign_are_two_columns_with_their_own_values(tmp_path):
    w = world(tmp_path)
    load(w, "r1")
    raw = {(r["_period"], r["Place"]): r for r in layer(w, "raw")}
    assert raw[(w.day(0), "P1")]["Rate_5"] == "2.5" and raw[(w.day(0), "P1")]["Rate_less_than_5"] == "1.25"
    assert raw[(w.day(0), "P1")]["no_name"] == "note 1"                       # a column without a name is a column
    clean = {(r["_period"], r["Place"]): r for r in layer(w, "cleaned")}
    assert (clean[(w.day(1), "P2")]["Rate_5"], clean[(w.day(1), "P2")]["Rate_less_than_5"]) == (4.5, 3.25)
    assert clean[(w.day(1), "P2")]["no_name"] == "note 2"
    assert {(r["over_five"], r["under_five"]) for r in layer(w, "ready", "places")} == {(1.5 + n + i, .25 + n + i)
                                                                                       for n in (0, 1) for i in range(5)}
    w.write(2, HEAD, rows(2))
    load(w, "r2")
    assert len(layer(w, "ready", "places")) == 15


def test_a_rename_is_one_change_of_mapping_also_to_a_name_that_differs_only_in_a_sign(tmp_path):
    w = world(tmp_path)
    load(w, "r1")
    w.write(2, ["Place", "Rate-5", "Rate<5", ""], rows(2))
    edit(w.root / "contracts" / "shared" / "sources.yaml", lambda d: d["sources"][0].update(aliases={"Rate>5": ["Rate-5"]}))
    load(w, "r2")
    raw = [r for r in layer(w, "raw") if r["_period"] == w.day(2)]
    assert all(r["Rate_5"] is None and r["Rate_5_2"] is not None for r in raw)   # its own column, as delivered
    got = {(r["over_five"], r["under_five"]) for r in layer(w, "ready", "places") if r["day"] == w.day(2)}
    assert got == {(3.5 + i, 2.25 + i) for i in range(5)}                       # and the same column of the table


def test_a_column_declared_later_does_not_take_the_place_of_one_that_was_there(tmp_path):
    w = world(tmp_path, days=0)
    edit(w.root / "contracts" / "shared" / "sources.yaml",
         lambda d: d["sources"][0].update(expected_schema={"Place": "string", "Rate<5": "float64"}))
    (w.root / "pipelines" / "places" / "models" / "places.sql").write_text(
        "select Place as place, _period as day, Rate_5 as under_five from {{ ref('cleaned_counts') }}\n")
    w.write(0, HEAD, rows(0))
    load(w, "r1")
    assert {r["under_five"] for r in layer(w, "ready", "places")} == {.25 + i for i in range(5)}
    extra = {k for k in layer(w, "cleaned")[0] if k.startswith("Rate")}
    assert extra == {"Rate_5", "Rate_greater_than_5"}                           # the other one is there, as text


def test_a_workspace_from_before_the_register_is_not_landed_again(tmp_path):
    w = World(tmp_path, days=2, pids=("places",))
    load(w, "r1")
    st = open_storage(w.tmp / "wh.db").sibling("raw")
    before = st.periods("counts")
    st.execute([["DELETE FROM _pa_columns WHERE source_id=?", ["counts"]]])
    w.write(2)
    load(w, "r2")
    from pipeline_agent import columns as COL
    st = open_storage(w.tmp / "wh.db").sibling("raw")
    assert {p: v for p, v in st.periods("counts").items() if p in before} == before
    assert COL.register(st, "counts") == {"Place/Name": "Place_Name", "Land/Area": "Land_Area", "Head Count": "Head_Count",
                                          "Lost": "Lost"}


def test_spellings_an_old_raw_table_keeps_together_stay_together():
    from pipeline_agent import columns as COL
    src = {"expected_schema": {"A/B": "string"}, "aliases": {"A/B": ["A_B"]}}
    known = COL.before_the_register(src, [["A/B", ""], ["A_B", ""]])
    assert known == {"A/B": "A_B", "A_B": "A_B", "(no name)": "c_"}
    assert COL.reading(src, known) == {"read": {}, "extra": {}}


def test_a_stored_name_never_changes_unless_the_declaration_settles_it():
    from pipeline_agent import columns as COL
    old = {"expected_schema": {"X>1": "string", "X<1": "string", "x 1": "string"}}
    assert COL.stored(old) == {"X>1": "X_1", "X<1": "X_less_than_1", "x 1": "x_1_2"}
    new = {"expected_schema": {"X<1": "string"}}
    assert COL.moved(new, old) == [("X<1", "X_less_than_1", "X_1")]
    assert COL.moved({**new, "stored_names": {"X<1": "X_less_than_1"}}, old) == []


def test_a_proposal_that_changes_a_stored_name_is_refused_with_the_line_that_settles_it(tmp_path):
    from pipeline_agent.generation.validate import validate_staged
    w = world(tmp_path)
    edit(w.root / "contracts" / "places.yaml", lambda d: d.update(sources=[{**SH.declarations(w.root / "contracts")["counts"]}]))
    st = tmp_path / "staged"
    shutil.copytree(w.root / "contracts", st / "contracts")
    shutil.copytree(w.root / "pipelines", st / "pipelines")
    edit(st / "contracts" / "places.yaml", lambda d: d["sources"][0].update(expected_schema={"Place": "string", "Rate<5": "float64"}))
    rep = validate_staged(st, "places", w.root / "contracts", w.data, replacing="places", run=False)
    assert any('stored_names: {"Rate<5": Rate_less_than_5}' in x for x in rep.errors), rep.errors


@pytest.mark.parametrize("bad", [{"Nope": "x"}, {"Place": "a b"}, {"Place": "same", "Rate>5": "SAME"}])
def test_settled_names_are_checked(bad):
    from pipeline_agent.contracts.schema import validate_contract
    src = {"id": "s", "format": "csv", "path_pattern": "${DATA_ROOT}/s.csv", "schedule": {"cadence": "static", "period": "none"},
           "expected_schema": dict(TYPES), "stored_names": bad}
    raw = {"contract_version": 2, "pipeline_id": "p", "sources": [src], "destination": {"table": "p"}}
    assert any("stored_names" in x for x in validate_contract(raw))


def test_every_column_of_a_header_is_its_own():
    from pipeline_agent.detection.readers import header_names
    assert header_names(["", "a", " ", "a", None, "a (2)"]) == ["(no name)", "a", "(no name) (2)", "a (2)", "(no name) (3)", "a (2) (2)"]




def test_an_ignored_column_does_not_take_one_that_differs_in_a_sign_with_it():
    from pipeline_agent.lifecycle import same_as_ignored
    f = {"check_id": "schema.new_column:Rate<5", "observed": {"columns_delivered": ["Rate<5"]}}
    assert same_as_ignored(f, ["Rate>5"]) == ""
    f = {"check_id": "schema.new_column:rate-5", "observed": {"columns_delivered": ["rate-5"]}}
    assert same_as_ignored(f, ["Rate 5"]) == "Rate 5"


def test_the_page_of_the_source_shows_the_stored_name_beside_the_delivered_one(tmp_path):
    from types import SimpleNamespace as NS

    from pipeline_agent.dashboard.ui import datapage as DP
    w = world(tmp_path)
    load(w, "r1")
    page = NS(paths=NS(manifests=w.tmp / "contracts", warehouse=w.tmp / "wh.db"))
    got = DP.names_of_columns(page, "counts")
    assert got["beside"] == {"Rate>5": "kept as Rate_5", "Rate<5": "kept as Rate_less_than_5"}
    assert got["further"] == [("(no name)", "no_name")]
    assert "no table uses" in DP.further_columns(got["further"]) and "(no name)" in DP.further_columns(got["further"])
