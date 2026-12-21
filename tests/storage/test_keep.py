"""Living within the limits of a warehouse that removes tables: a table that expired is said
plainly, loaded again from the sources by its pipeline's normal run, and that is recorded."""
from __future__ import annotations

import re

import sys

import pytest

from pipeline_agent import workspace as W
from pipeline_agent.runtime.storage import connect as CN
from pipeline_agent.runtime.storage import keep
from pipeline_agent.runtime.storage import workspace as SW
from tests.lifecycle.test_bikeshare_lifecycle import Sys


@pytest.fixture
def on_bigquery(tmp_path, fake_project, monkeypatch):
    real = W.init

    def init(*a, **k):
        k["extra"] = {**(k.get("extra") or {}), "storage": {"backend": "bigquery", "bigquery": {
            "project": "fake-project", "location": "EU", "expiry_days": 60}}}
        return real(*a, **k)
    monkeypatch.setattr(W, "init", init)
    for m in ("trips", "trips.pipeline"):
        sys.modules.pop(m, None)
    s = Sys(tmp_path)
    s.ws.storage.ensure_dataset()
    yield s, fake_project
    s.stop()
    for m in ("trips", "trips.pipeline"):
        sys.modules.pop(m, None)


def events(ws):
    return [x["event"] for x in reversed(ws.storage.log())]


def test_an_expired_table_is_said_plainly_rebuilt_by_its_pipeline_and_recorded(on_bigquery):
    s, project = on_bigquery
    assert keep.tick(s.ws, s.af)["missing"] == {}                       # never loaded: nothing is missing
    s.detect()
    s.af.trigger("trips", "scheduled__1")
    assert s.af.runs["scheduled__1"]["state"] == "success"
    rows = s.ws.storage.info("trips")["rows"]
    doc = keep.tick(s.ws, s.af)
    assert doc["missing"] == {} and 59 < doc["tables"]["trips"]["days_left"] <= 60
    assert doc["tables"]["trips"]["rows"] == rows

    project.advance_days(61)                                            # past what the project keeps
    assert s.ws.storage.rows("trips") is None                           # the first reader notices
    assert s.ws.storage.being_restored("trips")                         # in hand: no "table missing" alarm yet
    s.af.paused["trips"] = True                                         # its pipeline cannot run yet
    doc = keep.tick(s.ws, s.af)
    assert doc["missing"]["trips"]["waiting"] == "the pipeline is not enabled in Airflow"
    said = "\n".join(CN.text(CN.describe(s.ws)))
    assert "MISSING     trips is not in the warehouse since" in said and "it expired or was removed" in said
    assert "loads it again from the sources as soon as it can be started" in said
    assert events(s.ws) == ["gone", "rebuild waiting"]
    keep.tick(s.ws, s.af)
    assert events(s.ws) == ["gone", "rebuild waiting"]                  # said once, not at every look

    assert not s.ws.storage.being_restored("trips")                     # it cannot be started: a person is told
    s.af.paused["trips"] = False
    doc = keep.tick(s.ws, s.af, now=__import__("time").time() + keep.RETRY_SECONDS + 1)
    run_id = doc["missing"]["trips"]["run_id"]
    assert run_id.startswith("rebuild__") and ("trigger", "trips", run_id) in s.af.calls
    assert s.af.runs[run_id]["state"] == "success"                      # the normal run loaded it from the sources
    doc = keep.tick(s.ws, s.af)
    assert doc["missing"] == {} and doc["tables"]["trips"]["rows"] == rows
    assert events(s.ws) == ["gone", "rebuild waiting", "rebuild requested", "rebuilt"]
    assert f"run {run_id}" in s.ws.storage.log()[0]["detail"]
    assert "MISSING" not in "\n".join(CN.text(CN.describe(s.ws)))


def test_the_storage_page_shows_time_left_what_was_used_and_the_log(on_bigquery):
    from pipeline_agent.dashboard import health
    from pipeline_agent.dashboard.data import Paths
    s, project = on_bigquery
    s.detect()
    s.af.trigger("trips", "scheduled__1")
    keep.tick(s.ws, s.af)
    project.advance_days(61)
    s.af.paused["trips"] = True
    keep.tick(s.ws, s.af)
    html = health._storage_card(Paths.from_workspace(s.ws))
    assert "Tables that are missing" in html and "trips is not in the warehouse since" in html
    assert "What the system has used" in html and re.search(r"\d+ load jobs? wrote", html) and "Queries: 0, reading 0 bytes" in html
    assert "Storage log" in html and "rebuild waiting" in html
    use = {u["kind"]: u for u in s.ws.storage.usage()}
    assert use["load job"]["n"] == 1 and use["load job"]["rows"] > 0


def test_a_storage_that_keeps_its_tables_is_left_alone(tmp_path):
    for m in ("trips", "trips.pipeline"):
        sys.modules.pop(m, None)
    s = Sys(tmp_path)
    try:
        assert keep.tick(s.ws, s.af) is None and not keep.state_file(s.ws).exists()
        assert SW.config(s.ws)["backend"] == "local"
    finally:
        s.stop()
