"""Brief X8, E1: every model and every check is put to the warehouse as a query that stands alone, before anything
is built, and what it refuses is the reason the table is not built."""
from __future__ import annotations

from types import SimpleNamespace

import pytest

from pipeline_agent.dbt import dryrun as DY
from pipeline_agent.generation import validate as V
from tests.dbt import three_tables as TT


@pytest.fixture(scope="module")
def made(tmp_path_factory):
    """The queries of the three pipelines, made by dbt from the engine of this computer. No table is there."""
    import yaml

    from pipeline_agent.contracts import shared as SH
    from pipeline_agent.dbt import engine as E
    from pipeline_agent.runtime.storage import open_storage
    tmp = tmp_path_factory.mktemp("dry")
    TT.build(tmp / "ws")
    raw = SH.load(tmp / "ws" / "contracts" / "counts.yaml")
    raw["validation_checks"].append({"id": "some_pieces", "type": "custom", "description": "a day has pieces", "params": {}})
    raw["validation_checks"].append({"id": "all_there", "type": "row_count", "description": "one row per delivered row",
                                     "params": {"equals_distinct_of": {"source": raw["sources"][0]["id"], "columns": ["sale_no"],
                                                                       "one_per_record": True}}})
    folder = tmp / "ws" / "pipelines" / "counts"
    (folder / "tests").mkdir()
    (folder / "tests" / "some_pieces.sql").write_text("select day from {{ ref('counts') }} where pieces <= 0\n")
    st = open_storage(tmp / "wh.db")
    stores = {k: st if k == "ready" else st.sibling(k) for k in ("raw", "cleaned", "ready")}
    eng = E.engine_for(stores, "counts", tmp / "scratch")
    eng.scratch.mkdir(parents=True, exist_ok=True)
    assert yaml
    return SimpleNamespace(found=DY.queries(tmp / "project", "counts", raw, folder, eng.env(), eng.variables()), raw=raw, folder=folder,
                           staging=tmp / "ws")


def test_every_model_and_check_stands_alone(made):
    # what an agent wrote; the platform's own checks look at the finished table's columns, and there is no table yet
    assert set(made.found) == {"models/counts.sql", "check some_pieces"}, sorted(made.found)
    for sql in made.found.values():                      # it names no table that would have to be there
        assert "{{" not in sql and "raw." not in sql and "limit 0" in sql


def test_they_are_queries_the_engine_answers_with_no_table_there(made, tmp_path):
    import json
    import subprocess

    from pipeline_agent.dbt.engine import dbt_home
    f = tmp_path / "q.json"
    f.write_text(json.dumps(made.found))
    code = ("import duckdb,json,sys\nfor n,q in json.load(open(sys.argv[1])).items():\n    print(n, duckdb.connect().execute(q).fetchall())\n")
    p = subprocess.run([str(dbt_home() / "bin" / "python"), "-c", code, str(f)], capture_output=True, text=True)
    assert p.returncode == 0, p.stderr[-800:]
    assert "models/counts.sql []" in p.stdout


def test_what_the_warehouse_refuses_is_named_by_its_file(made):
    def ask(sql):
        if "sum(qty)" in sql:
            raise ValueError("Unrecognized name: qty at [3:5]")
    bad = DY.refused({"check other": "select 1", **made.found}, ask)
    assert any(b.startswith("models/counts.sql:") and "Unrecognized name: qty" in b for b in bad)
    assert not any(b.startswith("check other") for b in bad)


def test_a_refused_model_stops_the_job_before_the_build(made, monkeypatch, tmp_path):
    """The whole validation, with a warehouse that builds and refuses: nothing is built, and the error says why."""
    ran = []
    monkeypatch.setattr(DY, "problems", lambda st, pid, raw, trial, log=print: (["the warehouse does not accept models/counts.sql: no"], "dry run: 1 refused"))
    monkeypatch.setattr(V, "run_staged", lambda *a, **k: ran.append(a) or {"results": {}, "errors": {}, "checks": []})
    import shutil
    st = tmp_path / "staging"
    (st / "contracts").mkdir(parents=True)
    shutil.copy(made.staging / "contracts" / "lines.yaml", st / "contracts" / "lines.yaml")
    shutil.copytree(made.staging / "contracts" / "shared", st / "contracts" / "shared")
    shutil.copytree(made.staging / "pipelines" / "lines", st / "pipelines" / "lines")
    from pipeline_agent.dbt.project import pipeline_file_text
    (st / "pipelines" / "lines" / "pipeline.py").write_text(pipeline_file_text("lines"))
    TT.deliver(made.staging / "data", 0)
    live = made.staging / "contracts"
    rep = V.validate_staged(st, "lines", live, made.staging / "data", replacing="lines", trial=str(tmp_path / "trial.db"), kind="dbt")
    assert not rep.ok and any("does not accept models/counts.sql" in e for e in rep.errors), rep.errors
    assert not ran


def test_where_this_computer_builds_there_is_nothing_to_ask(made, tmp_path):
    assert DY.problems(made.staging, "counts", made.raw, str(tmp_path / "wh.db")) == ([], "")
