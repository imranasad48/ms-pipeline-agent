"""Brief X9, stage D: a workspace that was moved or restored. Its folder says the scheduler was set up; the
scheduler's database, a Docker volume, stayed behind on the other computer or was removed."""
from __future__ import annotations

import json

import pytest

from pipeline_agent import bringup as B
from pipeline_agent import workspaces as WL
from pipeline_agent.airflow import compose as C
from pipeline_agent.dashboard import airflow as AF
from tests.test_x5_bringup import created_but_stopped, world  # noqa: F401  (a fixture)


@pytest.fixture
def moved(world, monkeypatch):  # noqa: F811
    """The world of ``pa up``, with a database that is empty until Airflow's one-time setup has run on it, an
    Airflow that never becomes healthy on an empty database, and pipelines a new Airflow lists as switched off."""
    w = world
    w.set_up, w.inits, w.paused = False, 0, {"alpha": True, "beta": True}
    plain_run, plain_health = w.run, w.health

    def run(ws, *args, **k):
        if args[0] == "exec":
            word = ("tables" if "to_regclass" in args[-1] else "ready") if w.set_up else "empty"
            return type("R", (), {"returncode": 0, "stdout": word + "\n", "stderr": ""})()
        if args[0] == "run" and "airflow-init" in args:
            w.set_up, w.inits = True, w.inits + 1
        return plain_run(ws, *args, **k)
    monkeypatch.setattr(C, "run", run)
    monkeypatch.setattr(C, "health", lambda ws: plain_health(ws) if w.set_up else None)
    monkeypatch.setattr(AF.AirflowCLI, "dag_info", lambda af, d: {"paused": w.paused[d]} if d in w.paused else None)
    monkeypatch.setattr(AF.AirflowCLI, "unpause", lambda af, d: w.paused.update({d: False}))
    for p in w.paused:
        (w.ws.pipelines / p).mkdir(parents=True, exist_ok=True)
    w.ws.airflow_snapshot.parent.mkdir(parents=True, exist_ok=True)
    w.ws.airflow_snapshot.write_text(json.dumps({"dags": {
        "alpha": {"paused": False}, "beta": {"paused": True}, "gone": {"paused": False}}}))
    return w


def test_an_empty_database_is_set_up_and_what_was_on_is_on_again(moved, capsys):
    assert B.bring_up(moved.ws) == 0, capsys.readouterr().out
    out = capsys.readouterr().out
    assert moved.inits == 1 and "is empty" in out and "everything works" in out
    assert moved.paused == {"alpha": False, "beta": True}                # as the workspace's own record says
    assert "alpha" in out and "switched it on again" in out
    assert not C.to_enable(moved.ws).exists()


def test_a_database_that_is_set_up_is_left_alone(moved, capsys):
    moved.set_up = True
    assert B.bring_up(moved.ws) == 0, capsys.readouterr().out
    assert moved.inits == 0 and moved.paused == {"alpha": True, "beta": True}     # a person's own switch stays


def test_a_start_that_was_interrupted_goes_on_with_what_is_left(moved, monkeypatch, capsys):
    monkeypatch.setattr(AF.AirflowCLI, "unpause", lambda af, d: (_ for _ in ()).throw(AF.AirflowError("busy")))
    assert B.bring_up(moved.ws) == 1
    assert "alpha" in capsys.readouterr().out and json.loads(C.to_enable(moved.ws).read_text()) == ["alpha"]
    moved.ws.airflow_snapshot.write_text(json.dumps({"dags": {"alpha": {"paused": True}}}))   # what the poller saw
    monkeypatch.setattr(AF.AirflowCLI, "unpause", lambda af, d: moved.paused.update({d: False}))
    assert B.bring_up(moved.ws) == 0, capsys.readouterr().out
    assert moved.paused["alpha"] is False


def test_what_was_found_is_still_said_after_the_database_was_asked(world, capsys):  # noqa: F811
    created_but_stopped(world)
    assert B.bring_up(world.ws) == 0
    lines = [ln for ln in capsys.readouterr().out.splitlines() if C.PART_NAMES["postgres"] in ln]
    assert lines and "stopped" in lines[0] and "started it" in lines[0]


def test_an_existing_workspace_folder_can_be_put_on_this_computers_list(world, capsys):  # noqa: F811
    from pipeline_agent import cli
    assert str(world.ws.root) not in [x["root"] for x in WL.load()] or WL.remove(str(world.ws.root))
    assert cli.main(["workspaces", "add", str(world.ws.root)]) == 0
    assert str(world.ws.root) in [x["root"] for x in WL.load()]
