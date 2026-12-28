"""Brief X5, stage 2: one `pa up --detach` brings the whole system to working order from any starting
state, says one plain line per part, and never answers "already running" while a part is down. Docker,
Airflow and the service are stand-ins here: nothing on this computer is started or stopped."""
from __future__ import annotations

import datetime as dt
import json
import os
import subprocess
import time
import types

import pytest
import yaml

from pipeline_agent import bringup as B
from pipeline_agent import cli
from pipeline_agent import service as SV
from pipeline_agent import workspace as W
from pipeline_agent.airflow import compose as C
from pipeline_agent.dashboard import airflow as AF
from pipeline_agent.dashboards import grafana as GF

ALL = ["postgres", "airflow-webserver", "airflow-scheduler", "grafana"]


class World:
    """Docker with a workspace's four containers, the Airflow in them, and the service."""

    def __init__(self, ws):
        self.ws, self.clock, self.docker = ws, 0.0, True
        self.box = {s: None for s in ALL}                  # None: no such container
        self.stuck: set = set()                            # containers that loop until they are made anew
        self.never: dict = {}                              # service -> why it cannot be brought up
        self.runs, self.n, self.service, self.last_pass = [], 0, None, None
        self.started = self.stopped = 0
        self.poller_dead = False

    # ---- docker
    def put(self, s, state="running", health=None):
        self.n += 1
        health = ("healthy" if s in ("postgres", "grafana") else "") if health is None else health
        self.box[s] = {"Service": s, "State": state, "Health": health if state == "running" else "", "ID": f"c{self.n}"}

    def all_running(self):
        for s in ALL:
            self.put(s)

    def settle(self):                                      # Airflow's containers live only with their database
        db = self.box["postgres"]
        ok = bool(db and db["State"] == "running" and db["Health"] == "healthy")
        for s in ("airflow-webserver", "airflow-scheduler"):
            c = self.box[s]
            if c and c["State"] in ("running", "restarting"):
                c["State"] = "running" if ok and s not in self.stuck else "restarting"

    def run(self, ws, *args, timeout=600, capture=True):
        self.runs.append(args)
        out = lambda rc=0, o="", e="": types.SimpleNamespace(returncode=rc, stdout=o, stderr=e)  # noqa: E731
        if args[0] == "ps":
            return out(o="\n".join(json.dumps(c) for c in self.box.values() if c))
        if args[0] == "logs":
            return out(o="FATAL: the disk is full\n")
        if args[0] == "exec":                              # its database is asked whether it was set up
            return out(o=("tables" if "to_regclass" in args[-1] else "ready") if self.box["postgres"] else "")
        assert args[0] in ("up", "run"), args
        if args[0] == "run":
            return out()
        names = [a for a in args if a in ALL]
        for s in names:
            if s in self.never:
                return out(1, e=f"Error response from daemon: {self.never[s]}")
            c = self.box[s]
            if "--force-recreate" in args:
                self.stuck.discard(s)
                self.put(s)
            elif c is None or c["State"] in ("exited", "created"):
                self.put(s)
        self.settle()
        return out()

    def health(self, ws):
        self.settle()
        web, sch = self.box["airflow-webserver"], self.box["airflow-scheduler"]
        if not web or web["State"] != "running":
            return None
        return {"metadatabase": {"status": "healthy"},
                "scheduler": {"status": "healthy" if sch and sch["State"] == "running" else "unhealthy"}}

    # ---- the service and its checking
    def start_service(self, ws, port=None, timeout=90):
        self.started += 1
        self.service, self.poller_dead = {"port": 8571}, False
        ws.service_file.write_text(json.dumps({"pid": os.getpid(), "port": 8571}))
        return types.SimpleNamespace(pid=os.getpid()), {"port": 8571}

    def stop_service(self, ws, info, grace_s=45):
        self.stopped += 1
        self.service = None
        ws.service_file.unlink(missing_ok=True)
        return True

    def status(self, ws, timeout=20):
        if not self.service:
            return None
        ok = C.healthy(ws) and not self.poller_dead
        at = lambda m: (dt.datetime.now() - dt.timedelta(minutes=m)).isoformat(timespec="seconds")  # noqa: E731
        return {"detection": {"interval_minutes": 15, "last_pass_at": self.last_pass},
                "parts": {"airflow_poller": {"last_ok_at": at(0) if ok else at(400), "error": "" if ok else "down"}},
                "beats": {}}

    def trigger(self, _af, run_id):
        if self.box["airflow-scheduler"]["State"] == "running" and self.service:
            self.last_pass = dt.datetime.now().isoformat()


@pytest.fixture
def world(tmp_path, monkeypatch):
    (tmp_path / "data").mkdir()
    ws = W.init(tmp_path / "ws", tmp_path / "data", name="fix", timezone="UTC", git=False)
    ws.ensure_dirs()
    monkeypatch.setenv("TZ", "UTC")                        # `pa` runs in the workspace's zone, as its service does
    time.tzset()
    C.initialised_marker(ws).write_text("done")
    w = World(ws)
    monkeypatch.setattr(C, "docker_ready", lambda: w.docker)
    monkeypatch.setattr(C, "run", w.run)
    monkeypatch.setattr(C, "health", w.health)
    monkeypatch.setattr(C, "ensure_image", lambda ws, log=print: True)
    monkeypatch.setattr(GF, "state", lambda ws: {"enabled": True, "url": "", "dashboards": 0, "up": bool(
        w.box["grafana"] and w.box["grafana"]["State"] == "running")})
    clock = types.SimpleNamespace(monotonic=lambda: w.clock, strftime=lambda f: "now",
                                  sleep=lambda s: setattr(w, "clock", w.clock + s))
    monkeypatch.setattr(C, "time", clock)
    monkeypatch.setattr(B, "time", clock)
    monkeypatch.setattr(cli, "start_service_detached", w.start_service)
    monkeypatch.setattr(cli, "stop_service", w.stop_service)
    monkeypatch.setattr(cli, "service_unanswered", lambda ws, timeout=10: "" if w.service else "no answer")
    monkeypatch.setattr(cli, "_enable_system_dag", lambda ws, wait_s=120: True)
    monkeypatch.setattr(B, "_status", w.status)
    monkeypatch.setattr(AF.AirflowCLI, "trigger_detection", lambda af, run_id: w.trigger(af, run_id))
    w.up = lambda **k: cli.cmd_up(types.SimpleNamespace(**{"workspace": ws.root, "service_only": False,
                                                           "restart": False, "port": None, "detach": True, **k}))
    yield w
    monkeypatch.undo()
    time.tzset()


def service_up(w, passed_min_ago=3.0):
    w.service = {"port": 8571}
    w.ws.service_file.write_text(json.dumps({"pid": os.getpid(), "port": 8571}))
    w.last_pass = (dt.datetime.now() - dt.timedelta(minutes=passed_min_ago)).isoformat()


def nothing(w):
    pass


def created_but_stopped(w):
    w.all_running()
    for c in w.box.values():
        c.update(State="exited", Health="")


def service_up_containers_stopped(w):
    created_but_stopped(w)
    service_up(w, 300)


def the_night_of_22_december(w):
    w.all_running()
    w.box["postgres"].update(State="exited", Health="")
    w.settle()
    service_up(w, 324)


def one_stopped(name):
    def f(w):
        w.all_running()
        w.box[name].update(State="exited", Health="")
        w.settle()
        service_up(w, 60)
    return f


def one_unhealthy(name):
    def f(w):
        w.all_running()
        w.box[name].update(Health="unhealthy")
        w.settle()
        service_up(w, 60)
    return f


def stale_pid(w):
    w.all_running()
    child = subprocess.Popen(["true"])
    child.wait()
    w.ws.service_file.write_text(json.dumps({"pid": child.pid, "port": 8571}))
    w.last_pass = (dt.datetime.now() - dt.timedelta(minutes=90)).isoformat()


def checking_does_not_pass(w):
    w.all_running()
    service_up(w, 200)


def airflow_loops_though_its_database_runs(w):
    w.all_running()
    w.stuck = {"airflow-webserver"}
    w.settle()
    service_up(w, 60)


def the_service_stands_still(w):
    w.all_running()
    service_up(w, 200)
    w.poller_dead = True


STATES = {"nothing running, never started": nothing, "nothing running": created_but_stopped,
          "service up, containers stopped": service_up_containers_stopped,
          "22 December": the_night_of_22_december, "stale pid": stale_pid,
          "checking does not pass": checking_does_not_pass, "Airflow loops": airflow_loops_though_its_database_runs,
          "the service stands still": the_service_stands_still,
          **{f"{s} stopped": one_stopped(s) for s in ALL}, **{f"{s} unhealthy": one_unhealthy(s) for s in ALL}}


@pytest.mark.parametrize("state", STATES)
def test_one_command_from_every_starting_state(world, capsys, state):
    w = world
    STATES[state](w)
    before = w.last_pass
    assert w.up() == 0, capsys.readouterr().out
    out = capsys.readouterr().out
    assert all(c["State"] == "running" and c["Health"] != "unhealthy" for c in w.box.values())
    assert C.healthy(w.ws) and w.service and w.last_pass and w.last_pass != before
    assert "already running" not in out and "NOT" not in out and "everything works" in out
    for name in (*C.PART_NAMES.values(), "the service ", "Airflow ", "the checking job", "the service's watch"):
        assert sum(ln.startswith("  " + name) for ln in out.splitlines()) == 1, (name, out)
    w.runs.clear()                                                # and once more: nothing is touched
    ids, started = {s: c["ID"] for s, c in w.box.items()}, w.started
    assert w.up() == 0
    assert ids == {s: c["ID"] for s, c in w.box.items()} and w.started == started
    assert "made it anew" not in capsys.readouterr().out


def test_the_lines_say_what_was_found_and_what_was_done(world, capsys):
    the_night_of_22_december(world)
    world.up()
    lines = {ln.strip().split("  ")[0]: ln for ln in capsys.readouterr().out.splitlines()}
    assert "stopped; started it; working" in lines["the scheduler's database (Postgres)"]
    assert "starting over and over; made it anew; working" in lines["the scheduler (Airflow)"]
    assert lines["the dashboards' server (Grafana)"].rstrip().endswith("running")
    assert "last pass 5.4 h ago; asked for a pass" in lines["the checking job"]


def test_docker_not_running_is_one_line_and_nothing_is_started(world, capsys, monkeypatch):
    monkeypatch.setattr(C, "ensure_docker", lambda *a, **k: pytest.fail("pa up must not start Docker"))
    world.docker = False
    for detach in (True, False):
        assert world.up(detach=detach) == 1
        out = capsys.readouterr().out.strip().splitlines()
        assert out[-1] == "Docker is not running. Open Docker Desktop, then run pa up again." and len(out) == 2
    assert not world.runs and not world.started


def test_a_part_that_cannot_be_brought_up_is_named_with_its_reason(world, capsys):
    the_night_of_22_december(world)
    world.never = {"postgres": "no space left on device"}
    assert world.up() == 1
    out = capsys.readouterr().out
    line = next(ln for ln in out.splitlines() if "(Postgres)" in ln)
    assert "NOT WORKING" in line and "no space left on device" in line and "NOT everything works" in out


def test_no_pass_within_the_wait_is_a_failure(world, capsys, monkeypatch):
    checking_does_not_pass(world)
    monkeypatch.setattr(AF.AirflowCLI, "trigger_detection", lambda self, r: None)
    assert world.up() == 1
    assert "no pass was done within 10 minutes" in capsys.readouterr().out


def test_a_hung_service_of_this_workspace_is_started_again(world, capsys, monkeypatch):
    world.all_running()
    world.ws.service_file.write_text(json.dumps({"pid": os.getpid(), "port": 8571}))
    monkeypatch.setattr(B, "is_our_service", lambda ws, pid: True)
    assert world.up() == 0
    assert world.stopped == 1 and world.started == 1 and "not answering; stopped its old process" in capsys.readouterr().out


def test_a_pid_another_program_has_now_is_not_the_service(world):
    """After the computer restarted the number in the pid file can belong to anything: neither taken for
    the service nor ever stopped."""
    pid = int(subprocess.run(["sh", "-c", "sleep 60 >/dev/null 2>&1 & echo $!"], capture_output=True, text=True).stdout)
    try:
        world.ws.service_file.write_text(json.dumps({"pid": pid, "port": 8571}))
        assert SV.service_state(world.ws)["pid"] == pid           # started before the record: may be it
        old = dt.datetime.now().timestamp() - 3600
        os.utime(world.ws.service_file, (old, old))               # the record is older than the process
        assert SV.service_state(world.ws) is None
        assert not B.is_our_service(world.ws, pid)
    finally:
        os.kill(pid, 9)


def test_every_container_comes_back_when_docker_restarts(world):
    doc = yaml.safe_load(C.render(world.ws))
    assert {s: doc["services"][s].get("restart") for s in C.services(world.ws)} == {s: "unless-stopped" for s in ALL}


# ------------------------------------------------------------------ Home
def runtime(down=None, error="", passed_h=0.0):
    at = lambda h: (dt.datetime.now() - dt.timedelta(hours=h)).isoformat(timespec="seconds")  # noqa: E731
    return {"detection": {"interval_minutes": 5, "last_pass_at": at(passed_h)}, "beats": {},
            "parts": {"airflow_poller": {"last_ok_at": at(passed_h), "error": error,
                                         "down": {k: at(h) for k, h in (down or {}).items()}}}}


def test_home_says_which_part_is_down_and_the_one_thing_to_do(world):
    from pipeline_agent.dashboard.data import Paths
    from pipeline_agent.dashboard.ui import model as M
    w = M.World(Paths.from_workspace(world.ws))
    say = lambda **k: w.status_line(runtime(**k))["text"]  # noqa: E731
    t = say(down={"postgres": 5}, error="Airflow is not running", passed_h=5.4)
    assert "has not checked for new files since" in t and "database (Postgres) is not running. Run pa up:" in t
    assert "its checking job is not running. Run pa up" in say(passed_h=5.4)
    assert "Docker is not running. Open Docker Desktop, then run pa up." in say(down={"docker": 1}, error="x")
    t = say(down={"postgres": 1, "airflow-scheduler": 1}, error="x")
    assert "(Postgres) and the scheduler (Airflow) are not running" in t
    assert "The dashboards' server (Grafana) is not running. Run pa up" in say(down={"grafana": 1})
    assert "pa up" not in say(down={"grafana": 0})                # a part that restarts right now is not down
    assert "(Postgres) is not running" in say(down={"postgres": 0}, error="x")   # not reached: said at once
    assert "pa up" not in say()
    w.now -= dt.timedelta(minutes=10)                             # what the page reads was kept from before
    assert "(Postgres) is not running" in say(down={"postgres": 0}, error="x")
    assert "(Grafana) is not running" in say(down={"grafana": 0.1})


def test_the_service_finds_which_part_is_down_and_that_it_is_back(world, monkeypatch):
    monkeypatch.setattr(GF, "state_cached", lambda ws, ttl_s=20: GF.state(ws))
    C.write(world.ws)
    svc = SV.Service(world.ws, 0, log=lambda *_: None)
    the_night_of_22_december(world)
    svc.look_at_parts(False)
    assert set(svc.poller["down"]) == {"postgres", "airflow-webserver", "airflow-scheduler"}
    since = svc.poller["down"]["postgres"]
    svc.look_at_parts(False)
    assert svc.poller["down"]["postgres"] == since and svc.status()["parts"]["airflow_poller"]["down"]
    world.docker = False
    svc.look_at_parts(False)
    assert set(svc.poller["down"]) == {"docker"}
    world.docker = True
    world.all_running()
    svc.look_at_parts(True)
    assert svc.poller["down"] == {}
