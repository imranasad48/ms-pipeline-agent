"""A workspace carries its own copy of every number of the version it was made with. One that is gone since then has no
effect and is said; a name nobody ever had stays an error, and is told before anything is started (hard rule 7)."""
from __future__ import annotations

import pytest

from pipeline_agent import bringup as BU
from pipeline_agent.detection import config as C
from tests.test_workspace import ws  # noqa: F401  (fixture)

OLD = ("defaults:\n  schema: {rename_min_name_similarity: 0.6, rename_min_values: 5, rename_min_shared: 0.5, rename_clear_by: 0.2}\n"
       "sources:\n  src_a: {schema: {rename_clear_by: 0.4}}\n")


def test_a_number_that_is_gone_stops_nothing_and_is_said(ws):  # noqa: F811
    ws.thresholds.write_text(OLD)
    assert C.load_config(workspace=ws)["schema"]["rename_min_values"] == 5
    [line] = BU.no_longer_used(ws)
    assert "3 limits this version no longer uses" in line and "schema.rename_clear_by" in line and "found out by the agent" in line
    assert BU.limits_wrong(ws) == ""


def test_every_number_of_the_workspace_file_of_an_earlier_version_is_known_or_retired():
    """The names of v1-x9, written down here: none may go without being retired by name."""
    names = {"schema": ["type_bad_rate_tolerance", "rename_min_name_similarity", "rename_min_values", "rename_min_shared",
                        "rename_clear_by", "rename_look_back"]}
    base = C._yaml(C.DEFAULTS_FILE)
    for section, keys in names.items():
        for k in keys:
            assert k in base[section] or (section, k) in C.RETIRED, (section, k)


def test_a_mistyped_name_is_told_before_anything_is_started(ws, monkeypatch):  # noqa: F811
    from pipeline_agent.airflow import compose
    from pipeline_agent.setup import flow
    monkeypatch.setattr(compose, "docker_ready", lambda: True)
    monkeypatch.setattr(flow, "before_build", lambda w: False)
    monkeypatch.setattr(BU, "service", lambda *a, **k: pytest.fail("started"))
    ws.thresholds.write_text("defaults: {nulls: {abs_detla: 0.5}}\n")
    said = []
    assert BU.bring_up(ws, say=said.append) == 1
    assert "nothing was started" in said[0] and "abs_detla" in said[0]
    assert BU.no_longer_used(ws) == []
