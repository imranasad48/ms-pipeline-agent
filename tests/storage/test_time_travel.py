"""What BigQuery deletes or replaces it keeps, and counts as stored, for the dataset's time-travel
window. Test areas and scratch workspaces are made to be thrown away, so the datasets the system
creates for them get the shortest window BigQuery allows. So do a workspace's live datasets: a table that
is rewritten at every load would otherwise be stored many times over for a week."""
from __future__ import annotations

import pandas as pd
import yaml

from pipeline_agent import workspace as W
from pipeline_agent.runtime.storage import open_storage
from pipeline_agent.runtime.storage import workspace as SW
from pipeline_agent.runtime.storage.bigquery import SHORTEST_TIME_TRAVEL_HOURS

PROJECT = "fake-project"


def make(tmp_path, name, **more):
    (tmp_path / "data").mkdir(exist_ok=True)
    ws = W.init(tmp_path / name, tmp_path / "data", name=name, timezone="UTC", git=False)
    cfg = yaml.safe_load((ws.root / "workspace.yaml").read_text())
    cfg["storage"] = {"backend": "bigquery", "bigquery": {"project": PROJECT}}
    cfg.update(more)
    (ws.root / "workspace.yaml").write_text(yaml.safe_dump(cfg, sort_keys=False))
    return W.load(ws.root)


def windows(project):
    return {name: d["time_travel_hours"] for name, d in project.datasets.items()}


def test_the_shortest_window_is_the_shortest_bigquery_allows():
    assert SHORTEST_TIME_TRAVEL_HOURS == 48


def test_a_workspace_has_the_shortest_window_in_its_live_area_and_in_its_test_area(tmp_path, fake_project):
    ws = make(tmp_path, "real")
    SW.ensure_areas(ws)
    for layer in SW.LAYERS:                                  # every layer's dataset, both areas
        SW.live(ws, layer=layer).ensure()
        SW.storage(ws, SW.TEST, "try1", layer=layer).ensure()
    got = windows(fake_project)
    assert len(got) == 2 * len(SW.LAYERS)
    assert sum(n.endswith("_live") for n in got) == len(SW.LAYERS) == sum(n.endswith("_test") for n in got)
    assert set(got.values()) == {SHORTEST_TIME_TRAVEL_HOURS}                 # live datasets too


def test_where_a_layer_is_built_has_the_shortest_window_even_when_made_from_the_live_storage(tmp_path, fake_project):
    ws = make(tmp_path, "real")
    live = SW.live(ws)
    area = live.build_area("k", tmp_path / "scratch")
    area.ensure()
    assert windows(fake_project) == {"pa_real_test": SHORTEST_TIME_TRAVEL_HOURS}
    again = open_storage(area.address)                        # and the address carries it to another process
    assert again.time_travel_hours == SHORTEST_TIME_TRAVEL_HOURS and open_storage(live.address).time_travel_hours == SHORTEST_TIME_TRAVEL_HOURS


def test_every_dataset_of_a_scratch_workspace_has_the_shortest_window(tmp_path, fake_project):
    ws = make(tmp_path, "copy_one", scratch=True)
    SW.ensure_areas(ws)
    for layer in SW.LAYERS:
        SW.live(ws, layer=layer).ensure()
    SW.live(ws).replace_table("t", pd.DataFrame({"k": [1]}))
    got = windows(fake_project)
    assert "pa_copy_one_live" in got and len(got) == len(SW.LAYERS) + 1
    assert set(got.values()) == {SHORTEST_TIME_TRAVEL_HOURS}
    other = open_storage(SW.live(ws).address)                 # a load in another process: still a scratch storage
    assert other.brief and other.sibling("raw").time_travel_hours == SHORTEST_TIME_TRAVEL_HOURS


def test_the_healing_evaluation_marks_its_copies_as_scratch(tmp_path, fake_project):
    import inspect
    from pipeline_agent.evaluation import healing_eval
    assert "scratch=True" in inspect.getsource(healing_eval._make_ws)


def test_the_datasets_the_storage_check_creates_have_the_shortest_window_too(tmp_path, fake_project, monkeypatch):
    """`pa storage test` is what creates a new project's live and test datasets, before any load."""
    import json

    from pipeline_agent.runtime.storage import connect as CN
    from pipeline_agent.runtime.storage import credentials as CR
    key = {"type": "service_account", "project_id": PROJECT, "private_key": "x", "client_email": f"l@{PROJECT}.iam"}
    monkeypatch.setattr(CR, "keychain_get", lambda project: key)
    ws = make(tmp_path, "real")
    CN.check(ws, "bigquery")
    got = windows(fake_project)
    assert {"pa_real_live", "pa_real_test"} <= set(got), json.dumps(got)
    assert set(got.values()) == {SHORTEST_TIME_TRAVEL_HOURS}
