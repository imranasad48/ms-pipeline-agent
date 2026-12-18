"""A dbt pipeline in a running system, on both backends: Airflow runs it, the warehouse checks
and the expiry watch cover its three layers, a failing test leaves every live table as it was and
raises an incident a person can read, and a Python pipeline beside it works as before."""
from __future__ import annotations

import shutil
import sys

import pytest
import yaml

from pipeline_agent import plain
from pipeline_agent import workspace as W
from pipeline_agent.runtime import metadata as M
from pipeline_agent.runtime.storage import keep
from pipeline_agent.runtime.storage import watch as WC
from pipeline_agent.runtime.storage import workspace as SW
from tests.bikeshare.world import TEST_DAY
from tests.dbt.rig import FIX, as_dbt
from tests.lifecycle.test_bikeshare_lifecycle import Sys


@pytest.fixture(params=["local", "bigquery"])
def system(request, tmp_path, fake_project, monkeypatch):
    if request.param == "bigquery":
        real = W.init

        def init(*a, **k):
            k["extra"] = {**(k.get("extra") or {}), "storage": {"backend": "bigquery", "bigquery": {
                "project": "fake-project", "location": "EU", "expiry_days": 60}}}
            return real(*a, **k)
        monkeypatch.setattr(W, "init", init)
    for m in ("trips", "trips.pipeline"):
        sys.modules.pop(m, None)
    s = Sys(tmp_path)
    if request.param == "bigquery":
        s.ws.storage.ensure_dataset()
    s.backend, s.project = request.param, fake_project
    # the workspace's pipeline becomes the dbt one (its Python twin is what the other tests run)
    shutil.rmtree(s.ws.pipelines / "trips")
    shutil.copytree(FIX / "trips", s.ws.pipelines / "trips", ignore=shutil.ignore_patterns("__pycache__"))
    p = s.ws.contracts / "trips.yaml"
    raw = yaml.safe_load(p.read_text())
    as_dbt(raw)
    p.write_text(yaml.safe_dump(raw, sort_keys=False))
    s.detect()
    s.af.trigger("trips", "scheduled__1")
    assert s.af.runs["scheduled__1"]["state"] == "success", s.af.logs
    yield s
    s.stop()
    for m in ("trips", "trips.pipeline"):
        sys.modules.pop(m, None)


def tables(s) -> dict:
    out = {}
    for name, real, _pid, st in WC.watched(s.ws):
        cols, rows = st.fetch(real)
        out[name] = (cols, sorted(rows, key=repr))
    return out


def test_airflow_runs_it_and_every_layer_is_watched(system):
    s = system
    names = [n for n, *_ in WC.watched(s.ws)]
    assert names == ["cleaned.dock_feed", "cleaned.rides", "raw.dock_feed", "raw.rides", "trips"]
    assert sorted(SW.live_layers(s.ws)) == ["cleaned", "raw", "ready"]
    doc = s.svc.warehouse_tick(full_now=names)
    assert {t["state"].split(" (")[0] for t in doc["tables"].values()} == {"as its loads left it"}
    assert s.store.incidents("check_family='warehouse'") == []
    run = M.latest_run(s.ws.warehouse, "trips")
    assert run["status"] == "succeeded" and run["rows_written"] == s.ws.storage.info("trips")["rows"] > 0
    if s.backend == "bigquery":                                    # the expiry watch knows the tables of every layer
        doc = keep.tick(s.ws, s.af)
        assert sorted(doc["tables"]) == names and doc["missing"] == {}


def test_a_failing_test_leaves_live_untouched_and_raises_an_incident_a_person_can_read(system):
    s = system
    before = tables(s)
    path = s.rides(TEST_DAY)
    lines = path.read_text().splitlines()
    path.write_text("\n".join(lines + [lines[-1]]) + "\n")            # the last ride is delivered twice
    s.af.trigger("trips", "scheduled__2")
    assert s.af.runs["scheduled__2"]["state"] == "failed"
    after = tables(s)
    assert after["trips"] == before["trips"] and after["cleaned.rides"] == before["cleaned.rides"]
    assert len(after["raw.rides"][1]) == len(before["raw.rides"][1]) + 1   # raw is what was delivered
    s.af.status = lambda: None
    dags = {"trips": {"paused": False, "last_run_id": "scheduled__2", "last_run_state": "failed",
                      "last_run_failed_tasks": ["validate"], "active": True}}
    s.af.status_all = lambda: dags
    s.svc.poll_airflow()
    [inc] = s.store.incidents("check_id='run_health.airflow_run_failed'")
    words = plain.seen(inc)
    assert "The load of trips stopped at its checks: 1 of 12 failed" in words
    assert "ride_ref_unique (2 offending row(s))" in words
    assert "Nothing was loaded" in words
    # no warehouse finding: the tables are as their loads left them
    s.svc.warehouse_tick(full_now=[n for n, *_ in WC.watched(s.ws)])
    assert s.store.incidents("check_family='warehouse'") == []


def test_a_person_sees_the_tables_of_each_layer_and_what_queries_cost(system):
    s = system
    from pipeline_agent.dashboard.layers import tables_card, tables_of
    from pipeline_agent.runtime.storage import connect as CN
    d = tables_of(s.ws, "trips")
    assert [(x["layer"], x["table"]) for x in d["tables"]] == [
        ("raw", "rides"), ("raw", "dock_feed"), ("cleaned", "rides"), ("cleaned", "dock_feed"), ("ready", "trips")]
    assert all(x["rows"] and x["loaded_at"] for x in d["tables"])
    html = tables_card(s.ws.root, "trips")
    assert "built by dbt" in html and "What is built from what" in html and "cleaned_rides" in html
    assert tables_of(s.ws, "nothing") is None                      # not a dbt pipeline: no card
    said = "\n".join(CN.text(CN.describe(s.ws)))
    for layer in ("raw", "cleaned", "ready"):
        assert f"layer       {layer}" in said
    assert "not used yet" not in said and "2 table(s) loaded" in said
    if s.backend != "bigquery":
        return
    doc = CN.describe(s.ws)                                         # the storage figure counts every layer of live
    assert sorted(doc["held"]) == ["cleaned", "raw", "ready"] and all(v > 0 for v in doc["held"].values())
    from pipeline_agent.dashboard.ui.settingspage import stored_meter
    from pipeline_agent.dashboard.ui.words import size
    assert f">{size(sum(doc['held'].values()))} of" in stored_meter(doc)
    s.ws.storage.count_queries(3, 3 * 10_485_760)                   # what three small queries are billed
    said = "\n".join(CN.text(CN.describe(s.ws)))
    assert "Queries: 3, reading 31,457,280 bytes of the 1 TiB a month that are free (0.00% of it" in said
    assert "this workspace warns from 50%" in said and "WARNING" not in said
    s.ws.storage.count_queries(1, 600 * 1024 ** 3)                  # past the workspace's warning level
    said = "\n".join(CN.text(CN.describe(s.ws)))
    assert "WARNING: this month's queries have used 59% of the free allowance" in said


def test_the_workspace_keeps_one_dbt_project_written_by_the_system(system):
    s = system
    from pipeline_agent.dbt import workspace as DW
    said = []
    out = DW.sync(s.ws, said.append)
    d = DW.folder(s.ws)
    assert out["pipelines"] == ["trips"] and out["changed"] and not out["problems"]
    assert (d / "dbt_project.yml").is_file() and (d / "models" / "ready" / "trips" / "trips.sql").is_file()
    assert (d / "models" / "cleaned" / "cleaned_rides.sql").is_file()
    text = "".join(p.read_text() for p in d.rglob("*") if p.is_file())
    prof = (d / "profiles.yml").read_text()
    assert "token: \"{{ env_var('PA_DBT_TOKEN'" in prof and "keyfile" not in prof    # the token is only ever named
    assert "private_key" not in text and "ya29." not in text
    assert DW.sync(s.ws, said.append)["changed"] is False            # the same contracts: the same project
    assert DW.command(s.ws, "show") == 0


def test_a_test_run_keeps_every_layer_in_its_scope_and_leaves_live_alone(system):
    """A run whose id says it is a try (a new pipeline's first run, a proposal's proof) lands raw
    in the scope's raw storage, builds from it, and loads the scope's cleaned and ready storage."""
    s = system
    from pipeline_agent.runtime.context import test_run_id
    before = tables(s)
    rid = test_run_id("try_one", "manual__1")
    s.af.trigger("trips", rid)
    assert s.af.runs[rid]["state"] == "success", s.af.logs
    rows = {}
    for layer, table in (("raw", "rides"), ("cleaned", "rides"), ("ready", "trips")):
        st = SW.test(s.ws, "try_one", layer=layer)
        assert st.tables() == ([table] if layer == "ready" else ["dock_feed", "rides"]), (layer, st.tables())
        rows[layer] = st.info(table)["rows"]
    assert rows["raw"] == rows["cleaned"] == rows["ready"] == s.ws.storage.info("trips")["rows"] > 0
    assert tables(s) == before                                      # live: untouched
    SW.clean(s.ws, "try_one")
    assert SW.scopes(s.ws) == []
