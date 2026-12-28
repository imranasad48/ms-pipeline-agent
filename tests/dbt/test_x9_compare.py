"""Brief X9, B4 and B2: a person asks for the full comparison, a difference is told and repaired, and the table's
page says how it takes in new rows. In a real workspace, on both storages."""
from __future__ import annotations

import types

from pipeline_agent.dashboard.ui import datapage
from pipeline_agent.dbt import compare as CP
from pipeline_agent.dbt import onlynew as ON
from pipeline_agent.runtime import incremental as INC
from pipeline_agent.runtime import metadata as M
from pipeline_agent.runtime.storage import workspace as SW
from tests.dbt.test_dbt_service import system  # noqa: F401

QUIET = lambda *_: None                                                                 # noqa: E731


def open_(s) -> list:
    return s.store.incidents("check_id=? AND status<>'resolved'", (CP.CHECK,))


def test_the_full_comparison_and_the_words_on_the_page(system):                         # noqa: F811
    s = system
    got = CP.full(s.ws, "trips", log=QUIET)
    assert got["ok"] and got["same"], got["text"]
    assert SW.scopes(s.ws) == []                                    # nothing is left in the test area
    page = datapage.brought_up_to_date(types.SimpleNamespace(paths=types.SimpleNamespace(warehouse=s.ws.warehouse)),
                                       {"pipeline_id": "trips", "table": "trips"})
    rule = ON.rule_of(M.storage(s.ws.warehouse), "trips")
    assert rule["words"].split(".")[0].split("<")[0][:40] in page and "The last load" in page and "compared" not in page
    s.svc.poll_airflow()
    assert open_(s) == []


def test_a_difference_is_a_finding_and_asks_for_the_rebuild(system, monkeypatch):       # noqa: F811
    s, real = system, SW.compare
    with monkeypatch.context() as m:
        m.setattr(SW, "compare", lambda *a, **k: {**real(*a, **k), "identical": False, "text": "3 rows are not the same."})
        got = CP.full(s.ws, "trips", log=QUIET)
    assert got["ok"] and not got["same"] and "A full rebuild was asked for" in got["text"]
    s.svc.poll_airflow()
    [inc] = open_(s)
    assert "3 rows are not the same" in inc["observed_json"] and not inc["needs_human"]
    assert s.svc.life.held().get("trips") in (None, [])              # its loads go on: the next one repairs it
    assert INC.read_state(s.ws.warehouse, "trips")["meta"]
    s.af.trigger("trips", "scheduled__2")
    assert s.af.runs["scheduled__2"]["state"] == "success", s.af.logs
    w = ON.work_of(M.storage(s.ws.warehouse), "trips")
    assert w["how"] in (ON.RL.REBUILD, "whole")
    s.svc.poll_airflow()
    assert open_(s) == []
