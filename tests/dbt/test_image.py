"""The Airflow image: the stock one unless the workspace has a dbt pipeline; then the same image
with dbt added in an environment of its own, pinned as requirements-dbt.txt pins it."""
from __future__ import annotations

from pathlib import Path
from types import SimpleNamespace

import yaml

from pipeline_agent.airflow import compose as C

REPO = Path(__file__).parents[2]


def _ws(tmp_path, kind=None):
    d = tmp_path / "contracts"
    d.mkdir()
    raw = {"pipeline_id": "p", "orchestration": {"schedule": "@daily"}, "destination": {"table": "p"}}
    if kind:
        raw["kind"] = kind
    (d / "p.yaml").write_text(yaml.safe_dump(raw))
    return SimpleNamespace(contracts=d, airflow={"image": "apache/airflow:2.10.4"})


def test_a_workspace_without_a_dbt_pipeline_keeps_the_stock_image(tmp_path):
    ws = _ws(tmp_path)
    assert C.image(ws) == "apache/airflow:2.10.4" and C.ensure_image(ws, lambda t: None)


def test_a_workspace_with_a_dbt_pipeline_runs_the_image_with_dbt_added(tmp_path):
    ws = _ws(tmp_path, "dbt")
    name = C.image(ws)
    assert name.startswith("pa-airflow-dbt:") and name == C.image(ws)      # the same recipe, the same name
    recipe = C.dockerfile("apache/airflow:2.10.4")
    assert recipe.startswith("FROM apache/airflow:2.10.4\n") and "/opt/pa-dbt" in recipe
    pinned = (REPO / "requirements-dbt.txt").read_text().splitlines()
    for pin in C.DBT_PINS:
        assert pin in pinned and pin in recipe                             # what the host runs is what the image runs
    assert "key" not in recipe.lower() and "token" not in recipe.lower()
