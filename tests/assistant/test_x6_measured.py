"""Brief X6, stage 4: the assistant answers from the rows with a structured definition, compiled by the
dashboards' own compiler with the same guards, and says how a table is built from its contract and model."""
from __future__ import annotations

import json
import types
from pathlib import Path

import pytest

from pipeline_agent import names as N
from pipeline_agent.assistant import check as C
from pipeline_agent.assistant import tools as TL
from pipeline_agent.dashboards import catalog as DC
from tests.dashboards.test_charts import catalog, frame, live  # noqa: F401
from tests.storage.conftest import fake_project, make_storage  # noqa: F401


@pytest.fixture
def ask(live, monkeypatch):  # noqa: F811
    cat = {**catalog(live), "today": "2026-11-11"}
    monkeypatch.setattr(DC, "for_world", lambda w, live_of: (live, cat))
    w = types.SimpleNamespace(ws=None)
    return lambda **a: TL.run(w, "measure", a)


def test_a_figure_from_the_rows_equals_an_independent_count(ask):
    f = frame()
    f = f[(f["started_at"] >= "2026-10-01") & (f["started_at"] < "2026-11-01")]
    october = [{"column": "started_at", "op": ">=", "value": "2026-10-01"}, {"column": "started_at", "op": "<", "value": "2026-11-01"}]
    assert ask(table="Rides", measure={"kind": "count"}, filters=october)["answer"]["value"] == f"{len(f):,}"
    covers = ask(table="Rides", measure={"kind": "count"}, filters=october)["covers"]
    assert covers == "started at from 2026-10-01; started at up to and including 2026-10-31"      # so "31 October" may be said
    share = 100 * (f["rider"] == "casual").sum() / len(f)
    out = ask(table="rides", measure={"kind": "share", "where": {"column": "rider", "op": "=", "value": "casual"}}, filters=october)
    assert float(out["answer"]["value"].rstrip("%")) == pytest.approx(share, abs=0.005)
    out = ask(table="rides", measure={"kind": "sum", "column": "minutes", "times": "minutes"}, filters=october)
    assert float(out["answer"]["value"].replace(",", "")) == pytest.approx((f["minutes"] ** 2).sum()) and "×" in out["what"]


def test_a_ranking_says_how_many_groups_there_are_and_the_total_of_them_all(ask):
    out = ask(table="rides", measure={"kind": "count"}, group={"by": "category", "column": "station_id", "top": 2})
    assert (out["groups_in_all"], out["total_of_all_groups"]["value"], out["cut"]) == (4, "40", "the 2 largest of 4 groups")
    assert [r["value"] for r in out["rows"]] == ["10", "10"]


def test_nothing_that_meets_the_conditions_is_zero_not_an_error(ask):
    out = ask(table="rides", measure={"kind": "count"}, filters=[{"column": "station_id", "op": "=", "value": "nowhere"}])
    assert out["answer"] == "0" and "error" not in out


@pytest.mark.parametrize("bad", [
    {"table": "secret", "measure": {"kind": "count"}},
    {"table": "rides; DROP TABLE rides", "measure": {"kind": "count"}},
    {"table": "rides", "measure": {"kind": "sum", "column": "minutes) FROM secret --"}},
    {"table": "rides", "measure": {"kind": "sum", "column": "minutes", "times": "rider"}},
    {"table": "rides", "measure": {"kind": "avg", "column": "minutes", "times": "minutes"}},
    {"table": "rides", "measure": {"kind": "count"}, "joins": ["secret"]},
])
def test_what_the_dashboards_refuse_is_refused_here_with_its_reason(ask, bad):
    out = ask(**bad)
    assert out["error"] and "answer" not in out and "rows" not in out


def test_there_is_no_way_to_hand_over_a_query():
    _, says, spec = TL.TOOLS["measure"]
    assert set(spec) == {"table", "measure", "filters", "group", "joins"} and "read only" in says
    assert "sql" not in json.dumps(spec).lower()


def test_a_figure_the_tool_gave_is_kept_as_it_was_written_and_another_is_cut():
    res = [{"tool": "measure", "result": json.dumps({"answer": {"value": "17,172,454.12", "rounded": "17,172,454"}, "page": "/data/x"})}]
    w = types.SimpleNamespace(incidents=[], d={})
    got = C.vet({"text": "It cost 17,172,454 more. That is 12.5% of all."}, w, res)
    assert got["text"] == "It cost 17,172,454 more." and got["dropped"]


def test_how_a_table_is_built_is_read_from_the_build_not_from_its_description(tmp_path):
    (tmp_path / "pipelines/counts/models").mkdir(parents=True)
    (tmp_path / "pipelines/counts/models/counts.sql").write_text("select * from x qualify row_number() over (partition by product, qty) = 1")
    t = {"table": "counts", "name": "Counts", "pipeline_id": "counts", "state": "up to date", "why": "", "rows": 5, "run": {}, "loaded_at": None,
         "sources": [], "checks": (1, 1), "brief": "One row per count date and zone."}
    w = types.SimpleNamespace(tables=[t], table=lambda x: t, sto={}, root=Path(tmp_path), needs_for=lambda pid="": [], names=N.Names({}),
                              contracts={"counts": {"version": 2, "sources": [{"id": "count_file", "unique": [["product", "qty"]]}],
                                                    "checks": [{"id": "one", "type": "unique", "params": {"columns": ["product", "qty"]}}]}},
                              source_name=lambda s: s, column_name=lambda k, i, c: c.title(), holds={}, clock_now=None, now=None)
    out = TL.table(w, "counts")
    assert out["build"]["one_row_is_identified_by"] == [{"columns": ["product", "qty"], "names": ["Product", "Qty"]}]
    assert "partition by product, qty" in out["build"]["model"] and out["build"]["sources"][0]["records_identified_by"] == [["product", "qty"]]
    assert out["data_text"]["what_was_asked_for"] == "One row per count date and zone."
