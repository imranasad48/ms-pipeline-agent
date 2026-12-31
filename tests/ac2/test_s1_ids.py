"""Brief AC2, stage 1: the id of a table is decided by rule when the table is proposed, and works everywhere it is used."""
from __future__ import annotations

import sys

import pytest

from pipeline_agent.runtime.dag import pipeline_object
from pipeline_agent.setup import agent as A

SOURCES = {"boats": {"facts": {"columns": [{"name": "boat"}, {"name": "tons"}]}}}


def table(tid, name="Something"):
    return {"id": tid, "name": name, "sources": ["boats"], "columns": [{"id": "boat", "from": {"source": "boats", "column": "boat"}}]}


@pytest.mark.parametrize("tid,why", [
    ("requests", "library"), ("json", "library"), ("calendar", "library"), ("order", "database"), ("group", "database"),
    ("qualify", "database"), ("index", "database"), ("boats", "source"), ("cleaned_boats", "cleaned"), ("ready", "system"), ("9 lives", "")])
def test_an_id_that_means_something_else_somewhere_is_replaced_before_it_is_shown(tid, why):
    alert = {"id": "big", "name": "Big", "table": tid, "column": "boat", "kind": "value", "op": "=", "value": "x"}
    ask = {"question": "Is one row one boat?", "table": tid, "columns": ["boat"]}
    plan, dropped = A.check_plan({"tables": [table(tid)], "alerts": [alert], "questions": [ask]}, SOURCES, set())
    assert len(plan["tables"]) == 1 and plan["not_as_asked"] == [], dropped
    new = plan["tables"][0]["id"]
    assert new != tid and new.isidentifier() and new.startswith(tid.replace(" ", "_").lstrip("9")[:4] if tid[0].isalpha() else "t_9_lives")
    assert [q["table"] for q in plan["questions"]] == [new]
    assert all("not proposed" not in d for d in dropped)
    assert any(new in d and why in d for d in dropped)


def test_an_id_that_works_stays_and_two_tables_never_share_one():
    plan, _ = A.check_plan({"tables": [table("voyages"), table("requests"), table("requests_table", "Other")]}, SOURCES, set())
    ids = [t["id"] for t in plan["tables"]]
    assert ids[0] == "voyages" and len(set(ids)) == 3


def test_a_source_of_the_workspace_that_is_not_in_this_proposal_counts_too():
    plan, _ = A.check_plan({"tables": [table("crews")]}, SOURCES, set(), {"crews"})
    assert plan["tables"][0]["id"] == "crews_table"


def test_a_name_a_person_types_is_refused_with_one_that_works(tmp_path):
    from pipeline_agent.dashboard.jobs import GenConfig, id_problem
    for d in ("contracts", "pipelines", "jobs"):
        (tmp_path / d).mkdir()
    cfg = GenConfig(repo_root=tmp_path, data_root=tmp_path, warehouse=tmp_path / "w.db", jobs_dir=tmp_path / "jobs", history=tmp_path / "h.jsonl")
    assert "“requests_table”" in id_problem(cfg, "requests") and "“order_table”" in id_problem(cfg, "order")
    assert id_problem(cfg, "voyages") == ""


def test_a_pipeline_named_like_an_installed_library_is_still_the_one_that_is_loaded(tmp_path, monkeypatch):
    """The scheduler's own Python has libraries this computer has not: the file in the pipelines folder is meant."""
    lib, mine = tmp_path / "site-packages", tmp_path / "pipelines"
    for root, text in ((lib, "x = 1\n"), (mine, "from pipeline_agent.dbt import DbtPipeline\n\npipeline = DbtPipeline('harbourlib', __file__)\n")):
        (root / "harbourlib").mkdir(parents=True)
        (root / "harbourlib" / ("__init__.py" if root is lib else "pipeline.py")).write_text(text)
    monkeypatch.setattr(sys, "path", [str(lib), *sys.path, str(mine)])
    try:
        assert pipeline_object("harbourlib").folder == (mine / "harbourlib").resolve()
    finally:
        for m in [m for m in sys.modules if "harbourlib" in m]:
            del sys.modules[m]
