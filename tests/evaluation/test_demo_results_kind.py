"""The demonstration expects the outcomes of an evaluation made on the kind of pipeline the workspace
runs (brief T2: on dbt a padded key reaches the table, and the expected outcome is a FIX, where on
Python it was "no change needed"). A results folder made before the kind was recorded is Python's."""
from __future__ import annotations

import json
import os
import time

from pipeline_agent.evaluation import demo
from pipeline_agent.evaluation import settings as S


def _results(root, name, kinds=None, age=0):
    d = root / name
    d.mkdir()
    (d / "cases.json").write_text("{}")
    (d / "table.csv").write_text("type,outcome\n")
    if kinds is not None:
        (d / demo.EVALUATED).write_text(json.dumps({"pipelines": kinds}))
    t = time.time() - age
    os.utime(d / "table.csv", (t, t))
    return d


def test_the_newest_results_of_the_workspaces_kind_are_chosen(tmp_path, monkeypatch):
    monkeypatch.setattr(S, "RESULTS_DIR", tmp_path)
    old_python = _results(tmp_path, "healing_v1", age=300)
    dbt = _results(tmp_path, "healing_dbt", ["dbt"], age=200)
    new_python = _results(tmp_path, "healing_py2", ["python"], age=100)
    assert demo.latest_results(["dbt"]) == dbt
    assert demo.latest_results(["python"]) == new_python
    new_python.joinpath(demo.EVALUATED).unlink()
    new_python.joinpath("cases.json").unlink()
    assert demo.latest_results(["python"]) == old_python             # recorded before kinds were: Python
    assert demo.latest_results(["dbt", "python"]) == dbt             # none of a mixed workspace: the newest


def test_the_kinds_of_a_workspace_come_from_its_contracts(tmp_path):
    (tmp_path / "a.yaml").write_text("pipeline_id: a\nkind: dbt\n")
    (tmp_path / "b.yaml").write_text("pipeline_id: b\n")
    assert demo.pipeline_kinds(tmp_path) == ["dbt", "python"]
