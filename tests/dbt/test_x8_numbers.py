"""Brief X8, stage B: no row is left out by habit (B2), minus zero is zero (B4), and a table and its check round
the same way (B5)."""
from __future__ import annotations

import subprocess
import sys
from types import SimpleNamespace

import pytest

from pipeline_agent.contracts.checktypes import validate_check
from pipeline_agent.dbt import project as P
from pipeline_agent.generation import validate as V
from pipeline_agent.runtime import quarantine as Q
from pipeline_agent.runtime.storage import open_storage
from pipeline_agent.runtime.storage import rowkeys as RK
from pipeline_agent.runtime.storage import types as T
from pipeline_agent.runtime.storage import watch as WC
from tests.dbt import three_tables as TT


# ------------------------------------------------------------------ B4
def test_minus_zero_and_zero_are_the_same_value():
    assert RK.keys_of([("a", -0.0)], ["TEXT", "REAL"]) == RK.keys_of([("a", 0.0)], ["TEXT", "REAL"])
    assert str(T.cell(-0.0)) == "0.0" and T.cell(-1.5) == -1.5


def test_a_table_with_minus_zero_is_as_its_load_left_it(tmp_path):
    from tests.storage.test_warehouse_checks import load
    import pandas as pd
    st = open_storage(tmp_path / "wh.db")
    load(st, {"p1": pd.DataFrame({"id": ["a", "b"], "worth": [-0.0, 2.5], "loaded_at": ["x", "x"]})})
    exp = WC.expectations(st)["t"]
    assert WC.full(st, "t", exp, st.periods("t"))["same"]


# ------------------------------------------------------------------ B5
@pytest.mark.parametrize("sql, want", [
    ("select round(sum(q * p), 2) as v from t", "select round(round(sum(q * p), 6), 2) as v from t"),
    ("select ROUND(coalesce(sum(case when a in (1, 2) then p end), 0), 2)", "select round(round(coalesce(sum(case when a in (1, 2) then p end), 0), 6), 2)"),
    ("select round(x), my_round(x, 2), 'round(x, 2)' -- round(x, 2)", "select round(x), my_round(x, 2), 'round(x, 2)' -- round(x, 2)"),
    ("select round(round(a, 3) / b, n)", "select round(round(round(a, 7), 3) / b, n)"),
    ("select round(x, 2", "select round(x, 2")])
def test_every_round_is_written_the_same_way(sql, want):
    if "/ b, n" in sql:                                              # digits that are no plain number: only the inner one
        assert "round(round(a, 7), 3)" in P.one_rounding(sql)
        return
    assert P.one_rounding(sql) == want


def test_a_sum_on_half_a_cent_rounds_the_same_in_any_order_of_its_rows():
    """Fifteen sales of one piece at 0.001 are 0.015: added in one order 0.015000000000000006, in another
    0.014999999999999998 (here as the engine adds them)."""
    code = """
import duckdb, sys
c = duckdb.connect()
for v in ("0.015000000000000006", "0.014999999999999998", "0.015"):
    print(c.execute("select " + sys.argv[1].replace("X", "cast(" + v + " as double)")).fetchone()[0])
"""
    import os
    from pathlib import Path
    home = Path(os.environ.get("PA_DBT_HOME") or Path(__file__).parents[3] / ".venv-dbt")
    out = subprocess.run([str(home / "bin" / "python"), "-c", code, P.one_rounding("round(X, 2)")], capture_output=True, text=True)
    assert out.returncode == 0, out.stderr
    assert len(set(out.stdout.split())) == 1, out.stdout


# ------------------------------------------------------------------ B2: a declared rule sets copies aside, counted
def files():
    a, b = {"no": "1", "qty": 2}, {"no": "2", "qty": 1}
    f = lambda rel, per, recs: SimpleNamespace(rel=rel, period=per, status="ok", records=recs, rows=len(recs), corrupt=[])   # noqa: E731
    return {"sales": [f("s1", "2024-01-01", [dict(a), dict(b), dict(a)]), f("s2", "2024-01-02", [dict(b), {"no": "2", "qty": 9}])]}


def test_a_rule_sets_exact_copies_aside_with_their_count():
    raw = {"quarantine": [{"id": "copies", "source": "sales", "rule": "repeated", "max_fraction": 0.6}]}
    fl = files()
    Q.apply(raw, {"sales": None}, fl)
    [o] = Q.outcomes(raw, fl)
    assert o["rows"] == 2 and [len(f.records) for f in fl["sales"]] == [2, 1]      # the record that differs stays
    assert "record 1 of this file" in Q.entries(fl)[0]["reason"] and "record 2 of s1" in Q.entries(fl)[1]["reason"]


def test_without_a_rule_every_row_is_kept():
    fl = files()
    Q.apply({}, {}, fl)
    assert [len(f.records) for f in fl["sales"]] == [3, 2]


# ------------------------------------------------------------------ B2: the totals against the delivered rows
KEEP = "select shop, sum(qty) as qty, count(*) as n from {{ ref('cleaned_sales') }} group by shop\n"
DROP = ("select shop, sum(qty) as qty, count(*) as n from (select distinct sale_no, shop, qty from {{ ref('cleaned_sales') }}) d "
        "group by shop\n")
TOTALS = [{"id": "qty_all", "type": "reconcile", "params": {"column": "qty", "source": "sales", "equals": "qty"}},
          {"id": "n_all", "type": "reconcile", "params": {"column": "n", "source": "sales", "equals": "1"}}]


def one_table(tmp_path, model: str, checks=TOTALS, repeat=True):
    import yaml
    TT.build(tmp_path)
    TT.deliver(tmp_path / "data", 0)
    if repeat:
        p = next((tmp_path / "data" / "sales").glob("*.csv"))
        lines = p.read_text().splitlines()
        p.write_text("\n".join(lines + [lines[1]]) + "\n")
    c = tmp_path / "contracts" / "shops.yaml"
    raw = yaml.safe_load(c.read_text())
    raw["validation_checks"] = [{"id": "rows", "type": "row_count", "params": {"min": 1}}, *checks]
    c.write_text(yaml.safe_dump(raw, sort_keys=False))
    folder = tmp_path / "pipelines" / "shops"
    (folder / "models" / "shops.sql").write_text(model)
    for f in P.test_files(folder):
        f.unlink()
    return raw, folder


def test_a_load_whose_table_lost_repeated_rows_is_stopped_with_the_numbers(tmp_path):
    one_table(tmp_path / "keep", KEEP)
    code, text = TT.together(tmp_path / "keep", "r1", pids=("shops",))["shops"]
    assert code == 0, text[-800:]
    one_table(tmp_path / "drop", DROP)
    code, text = TT.together(tmp_path / "drop", "r1", pids=("shops",))["shops"]
    assert code != 0 and "qty_all" in text and "n_all" in text, text[-800:]


def test_an_expression_of_the_check_cannot_leave_repeats_out_itself():
    for bad in ("count(distinct sale_no)", "sum(qty)", "qty) from x --", "(select 1)"):
        assert validate_check("c", {"type": "reconcile", "params": {"column": "qty", "source": "sales", "equals": bad}}, {"sales"}), bad
    assert validate_check("c", TOTALS[0], {"sales"}) == []


@pytest.mark.parametrize("model, checks, said", [
    (KEEP, TOTALS, None), (DROP, TOTALS, "leave repeated rows out"), (KEEP, [], "no `reconcile` check"),
    ("select distinct shop from {{ ref('cleaned_sales') }}\n", [], None)])
def test_a_built_pipeline_that_drops_repeats_is_refused_before_anyone_sees_it(tmp_path, model, checks, said):
    import shutil
    raw, folder = one_table(tmp_path, model, checks, repeat=False)       # the files themselves hold no repeat
    raw["sources"] = [yaml_source(tmp_path)]
    stage = tmp_path / "stage"
    shutil.copytree(folder, stage / "pipelines" / "shops")
    shutil.copytree(tmp_path / "contracts", stage / "contracts")
    db = tmp_path / "trial.db"
    if V.adds_up(folder) and checks:
        res = V.run_staged(stage, "shops", tmp_path / "data", trial=db)
        assert res["results"].get("step:load") == "pass", res["output"][-800:]
    rep = V.Report("shops")
    V._repeats_kept(rep, stage, "shops", raw, tmp_path / "data", (), sys.executable, db)
    assert (rep.errors == []) if said is None else (len(rep.errors) == 1 and said in rep.errors[0]), (rep.errors, rep.lines)


def yaml_source(tmp_path) -> dict:
    import yaml
    return yaml.safe_load((tmp_path / "contracts" / "shared" / "sources.yaml").read_text())["sources"][0]


def test_the_builder_is_never_told_to_remove_repeats():
    import inspect

    from pipeline_agent.generation import instructions_dbt as I
    from pipeline_agent.setup import build as SB
    for text in (I._MODELS, inspect.getsource(SB.request_text), I._doc("dbt-models.md")):
        assert "remove only rows" not in text and "removes a repeat only" not in text and "remove a repeat only" not in text


def test_a_table_built_again_from_its_recorded_request_is_not_told_to_drop_repeats():
    """The request of an existing table is used again by "replace"; it carried the old habit as this system's own line."""
    from pipeline_agent.setup import build as B
    old = ("Build the table `moves`.\n\nKeep it short.\nIf the same record can arrive twice, remove only rows that are identical in "
           "every column the source delivers (`select distinct` of those columns). Rows that differ are kept.\n\nWe move boxes.")
    new = B.as_asked(old)
    assert "select distinct" not in new and B.KEEP_REPEATS in new
    assert new.replace(B.KEEP_REPEATS, "") == old.replace(old.split("\n")[3], "")
    assert B.as_asked("Remove the repeats, please.") == "Remove the repeats, please."       # a person's own words stay
