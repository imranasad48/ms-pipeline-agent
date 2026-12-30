"""A check may name a delivered column that SQL keeps for itself, through its source, on every engine; what the
warehouse says against it is asked before anything is built, and is told in its own words."""
from __future__ import annotations

from pipeline_agent.dbt import checking as CHK
from pipeline_agent.dbt import dryrun as DY
from pipeline_agent.dbt import project as P
from tests.dbt import three_tables as TT

TOTAL = {"id": "qty_all", "type": "reconcile", "params": {"column": "qty", "source": "sales", "equals": "sales.qty + sales.no", "where": "sales.qty > 0"}}


def _engine(tmp, prefix=""):
    from pipeline_agent.dbt import engine as E
    from pipeline_agent.runtime.storage import open_storage
    st = open_storage(tmp / "wh.db")
    eng = E.engine_for({k: st if k == "ready" else st.sibling(k) for k in ("raw", "cleaned", "ready")}, "counts", tmp / "scratch")
    eng.scratch.mkdir(parents=True, exist_ok=True)
    return eng, {**eng.variables(), "pa_cleaned_prefix": prefix}


def test_a_total_names_its_source_by_its_id_wherever_the_table_is_kept(tmp_path):
    """In a test area, or in a warehouse, the cleaned table has another name than its source."""
    from pipeline_agent.contracts import shared as SH
    from pipeline_agent.dbt import engine as E
    TT.build(tmp_path / "ws")
    raw = SH.load(tmp_path / "ws" / "contracts" / "counts.yaml")
    raw["validation_checks"] = [TOTAL]
    eng, variables = _engine(tmp_path, "trial_7__")
    project = tmp_path / "project"
    project.mkdir()
    made = P.assemble(project, {"counts": raw}, {"counts": tmp_path / "ws" / "pipelines" / "counts"})
    [name] = [n for n, c in made["checks"].items() if c["check_id"] == "qty_all"]
    f = project / "macros" / "pa_tests.sql"                            # the finished table is not there: do not look for it
    f.write_text(f.read_text().replace("set have = pa_columns_of(model)", "set have = columns"))
    got = E.run_dbt(project, ["compile", "--no-populate-cache", "--select", name], eng.env(), variables)
    sql = CHK.compiled(project, [name]).get(name) or got["output"]
    assert "trial_7__sales" in sql and 'as "sales" where sales.qty > 0' in sql, sql


def test_the_words_of_a_total_are_asked_before_anything_is_built(tmp_path):
    from pipeline_agent.contracts import shared as SH
    TT.build(tmp_path / "ws")
    raw = SH.load(tmp_path / "ws" / "contracts" / "counts.yaml")
    raw["validation_checks"] = [TOTAL]
    eng, variables = _engine(tmp_path)
    found = DY.queries(tmp_path / "project", "counts", raw, tmp_path / "ws" / "pipelines" / "counts", eng.env(), variables)
    assert "sales.qty + sales.no" in found["check qty_all"] and "limit 0" in found["check qty_all"]


def test_what_the_warehouse_says_is_not_lost():
    said = CHK._words("03:53:13  Encountered an error:\nRuntime Error\n  Database Error in sql_operation inline_query (from remote system.sql)\n"
                      "  Unrecognized name: e0 at [5:40]\n  compiled code at target/compiled/x.sql\n")
    assert "Unrecognized name: e0 at [5:40]" in said and "compiled code" not in said


def test_the_condition_of_a_total_is_about_the_delivered_rows(tmp_path):
    """Two of three rows count; the table's total is theirs."""
    from tests.dbt.test_x8_numbers import one_table
    model = "select shop, sum(case when qty > 1 then qty else 0 end) as qty from {{ ref('cleaned_sales') }} group by shop\n"
    ok = [{"id": "big", "type": "reconcile", "params": {"column": "qty", "source": "sales", "equals": "sales.qty", "where": "sales.qty > 1"}}]
    one_table(tmp_path / "a", model, ok, repeat=False)
    code, text = TT.together(tmp_path / "a", "r1", pids=("shops",))["shops"]
    assert code == 0, text[-900:]
    wrong = [{"id": "big", "type": "reconcile", "params": {"column": "qty", "source": "sales", "equals": "sales.qty", "where": "sales.qty > 2"}}]
    one_table(tmp_path / "b", model, wrong, repeat=False)
    code, text = TT.together(tmp_path / "b", "r1", pids=("shops",))["shops"]
    assert code != 0 and "big" in text, text[-900:]
