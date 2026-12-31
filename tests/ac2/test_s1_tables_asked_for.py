"""Brief AC2, stage 1: a table a person confirmed is built, being built, or not built with its reason; "Try again" for one
and for all; the alerts accepted for it wait for it; nothing of a stopped workspace stays in Docker. Invented data."""
from __future__ import annotations

import json
import subprocess
from types import SimpleNamespace

import pytest

from pipeline_agent import business as BU
from pipeline_agent import ledger as LG
from pipeline_agent.airflow import compose
from tests.setup.rig import DBT_AGENT, Fresh
from tests.setup.test_setup_conversation import plain

UNTIL = '''
import runpy, sys, json
from pathlib import Path
jd = Path(sys.argv[sys.argv.index("--job-dir") + 1])
req = json.loads((jd / "request.json").read_text())
if req["pipeline_id"] == "trips" and not Path(r"{ok}").exists():
    print("FINAL STATUS: FAILED nothing goes right today")
    raise SystemExit(0)
sys.argv = [r"{agent}", *sys.argv[1:]]
runpy.run_path(r"{agent}", run_name="__main__")
'''


@pytest.fixture
def broken(tmp_path):
    s = Fresh(tmp_path)
    s.ok, until = tmp_path / "ok", tmp_path / "until.py"
    until.write_text(UNTIL.format(ok=s.ok, agent=DBT_AGENT))
    gen = s.svc.jobs.cfg.generator
    s.svc.jobs.cfg.generator = [gen[0], str(until), *gen[2:]]
    yield s
    s.stop()


def missing(s) -> dict:
    return {t["table"]: t for t in LG.missing(s.ws.root, s.ws.contracts)}


def test_a_confirmed_table_stays_in_the_books_and_its_alerts_wait_for_it(broken):
    s = broken
    s.decided()
    b = s.build()
    assert {t["status"] for t in b["tables"].values()} == {"failed"}
    gone = missing(s)
    assert set(gone) == {"trips", "bike_list"} and all(t["state"] == LG.MISSING and t["why"] for t in gone.values())
    home = s.get("/")
    assert "Your data is healthy" not in home and "all up to date" not in home
    page = plain(s.get("/setup"))
    assert "Try all 2 again" in page and "Leave it out" in page

    s.ok.write_text("")                                              # what was in the way is gone: one press for all
    s.flow.background = True
    s.post("/setup/retry", id="")
    b = s.finish()
    assert b["tables"]["trips"]["status"] == "done" and b["tables"]["bike_list"]["status"] == "failed" and b["status"] == "partial"
    assert set(missing(s)) == {"bike_list"}
    rules = BU.load(s.ws.root)
    assert "long_ride" in {r["id"] for r in rules["rules"]} and not rules["waiting"]
    assert 'data-missing="bike_list"' in s.get("/")
    home = plain(s.get("/"))
    assert "1 table you asked for is not built" in home and "Bikes: not built" in home and "Your data is healthy" not in home

    s.post("/tables/leave-out", table="bike_list")
    assert not missing(s) and s.doc()["build"]["status"] == "done"
    assert "not built" not in plain(s.get("/"))


def test_alerts_of_a_table_that_failed_while_another_was_built_are_kept_until_it_comes(broken, monkeypatch):
    s = broken
    s.decided()
    rule = {"id": "long_ride", "name": "A very long ride", "kind": "limit", "table": "trips", "column": "minutes", "direction": "above",
            "limit": {"value": 100000}, "message": "A ride took long.", "per": ["ride_ref"], "treatment": "notify"}
    from pipeline_agent.setup import decisions as D
    doc = s.doc()
    who = {"decided_by": "Noor", "decided_via": "test", "decided_at": "2027-04-28T09:00:00"}
    out = D.apply(s.ws, {**doc["decisions"], "alerts": {"long_ride": True}}, who, {}, {}, [{"rule": BU.check_shape(rule), "would": 0}], {"other"})
    said = next(x["said"] for x in out if x["card"] == "alerts")
    assert "switched on by itself as soon as its table is built" in said
    (w,) = BU.load(s.ws.root)["waiting"]
    assert w["rule"]["id"] == "long_ride" and w["by"] == "Noor"
    assert "Accepted, and waiting for its table" in plain(s.get("/business"))
    got = {"groups": 2, "rows": 2, "examples": []}                   # the table is there: by whatever way it came
    monkeypatch.setattr(BU, "validate", lambda r, wh, now: {"rule": BU.check_shape(r), **got})
    assert not BU.its_table_came(s.ws.root, "another", s.ws.warehouse)
    (said,) = BU.its_table_came(s.ws.root, "trips", s.ws.warehouse)
    now = BU.load(s.ws.root)
    assert said["ok"] and [r["id"] for r in now["rules"]] == ["long_ride"] and not now["waiting"]


def test_a_table_asked_for_again_while_others_are_built_takes_its_turn(broken, monkeypatch):
    s = broken
    s.decided()
    s.build()
    with s.flow.session.change() as d:
        d["build"]["status"] = "running"
    s.flow.retry("trips")                                            # the running build takes it up: no second one is started
    assert s.doc()["build"]["tables"]["trips"]["status"] == "waiting"
    assert missing(s)["trips"]["state"] == LG.MAKING
    from pipeline_agent.setup import build as B
    asked = []

    def job(setup, form, follow, kind="generate"):                   # while the first is built, the other one is asked for again
        asked.append(form["pipeline_id"][0])
        if len(asked) == 1:
            s.flow.retry("bike_list")
        return {"job_id": "g-1", "status": "succeeded", "rows_loaded": 3}, ""
    monkeypatch.setattr(B, "_job", job)
    monkeypatch.setattr(B, "land_the_rest", lambda setup: None)
    monkeypatch.setattr(B, "doubtful", lambda setup, built: [])
    monkeypatch.setattr(B, "draft_dashboard", lambda setup: "")
    B.run(s.flow)
    b = s.doc()["build"]
    assert asked == ["trips", "bike_list"] and b["status"] == "done" and {t["status"] for t in b["tables"].values()} == {"done"}


def test_what_the_books_say_when_nobody_wrote_the_end(tmp_path):
    (tmp_path / "contracts").mkdir()
    LG.table_says(tmp_path, LG.CONFIRMED, "a", name="Rides")
    LG.table_says(tmp_path, LG.CONFIRMED, "b")
    got = {t["table"]: (t["state"], bool(t["why"])) for t in LG.missing(tmp_path, tmp_path / "contracts", {"b"})}
    assert got == {"a": (LG.MISSING, True), "b": (LG.MAKING, False)}
    (tmp_path / "contracts" / "a.yaml").write_text("")
    LG.table_says(tmp_path, LG.GONE, "b")
    assert LG.missing(tmp_path, tmp_path / "contracts") == []


def test_a_stopped_workspace_leaves_no_container_and_no_network(tmp_path, monkeypatch):
    calls = []
    monkeypatch.setattr(compose, "docker_ready", lambda: True)
    monkeypatch.setattr(compose, "compose_file", lambda ws: tmp_path)
    monkeypatch.setattr(compose, "run", lambda ws, *a, **k: calls.append(a) or subprocess.CompletedProcess(a, 0, "", ""))
    assert compose.stop(SimpleNamespace(), log=lambda *_: None)
    (args,) = calls
    assert args[0] == "down" and "-v" not in args and "--volumes" not in args          # what they hold stays


FULL = ("Error response from daemon: all predefined address pools have been fully subnetted",
        "could not find an available, non-overlapping IPv4 address pool among the defaults to assign to the network")


@pytest.mark.parametrize("text", FULL)
def test_no_room_in_docker_is_said_with_what_to_do(text, monkeypatch):
    monkeypatch.setattr(compose, "idle_networks", lambda: ["north", "south"])
    said = compose._tail(subprocess.CompletedProcess([], 1, "", "Network pa-x_default  Creating\n" + text))
    assert "no room for one more network" in said and "2 workspaces" in said and "north, south" in said and "pa down" in said
    assert compose.no_room("port is already allocated") == ""
    from pipeline_agent.setup import build as B
    monkeypatch.setattr(compose, "render", lambda ws: "x")
    monkeypatch.setattr(compose, "healthy", lambda ws: False)
    monkeypatch.setattr(compose, "compose_file", lambda ws: SimpleNamespace(is_file=lambda: False))
    monkeypatch.setattr(compose, "up", lambda ws, log: [log(said), log(text), False][-1])
    from pipeline_agent.dashboard import airflow as afl
    monkeypatch.setattr(afl.AirflowCLI, "for_workspace", lambda ws: None)
    assert "no room for one more network" in B.ensure_airflow(SimpleNamespace())


def test_a_removed_workspace_leaves_no_network(monkeypatch):
    from pipeline_agent import remove as RM
    calls = []

    def docker(args, timeout=120):
        calls.append(args)
        return 0, "pa-x_default\n" if args[:2] == ["network", "ls"] else ""
    monkeypatch.setattr(RM, "_docker", docker)
    parts = RM.docker_parts("pa-x")
    assert parts["networks"] == ["pa-x_default"]
    p = {"name": "x", "root": "/nowhere", "project": "pa-x", "containers": [], "volumes": [], "networks": parts["networks"], "files": [], "left": []}
    assert "pa-x_default" in RM.describe(p)
    monkeypatch.setattr("pipeline_agent.workspaces.remove", lambda root: False)
    RM.carry_out(p, log=lambda *_: None)
    assert ["network", "rm", "pa-x_default"] in calls and json.dumps(calls)


def test_the_weekday_of_files_is_the_one_in_their_names_not_the_one_they_were_copied_on():
    from pipeline_agent.setup import survey as SV
    prof = {"periods": {"weekdays": ["Tuesday"], "distinct_periods": 4}, "arrival": {"arrival_weekday": {"Saturday": 4}}, "columns": []}
    assert SV.facts(prof, {"cadence": "weekly"})["arrives"] == "every week, on Tuesdays"
    prof["periods"]["weekdays"] = []                                 # the names say none: the day they came is all there is
    assert SV.facts(prof, {"cadence": "weekly"})["arrives"] == "every week, on Saturdays"
