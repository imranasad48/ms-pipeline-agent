"""Brief X1, F1/F2: one slow page never stops the others, the service notices by itself when its
dashboard stops answering and starts again, `pa up` does not call an unanswering service
"already running", and Home says when the service had to start again."""
from __future__ import annotations

import json
import os
import subprocess
import threading
import time
import types
import urllib.request

import pytest

from pipeline_agent import cli
from pipeline_agent import internal_api
from pipeline_agent import service as SV
from pipeline_agent import workspace as W
from pipeline_agent.dashboard.ui import serve as UI
from tests.dashboard.test_ui import get, system  # noqa: F401  (fixture)


# ------------------------------------------------------------------ one slow page
def test_a_slow_page_does_not_hold_up_the_others(system, monkeypatch):  # noqa: F811
    s = system
    assert get(s, "/")[0] == 200                                   # warm: the first look reads everything
    real = UI.get
    release = threading.Event()

    def slow(paths, path, *a, **k):
        if path == "/data":
            release.wait(30)
        return real(paths, path, *a, **k)
    monkeypatch.setattr(UI, "get", slow)
    stuck = [threading.Thread(target=get, args=(s, "/data"), daemon=True) for _ in range(8)]
    for t in stuck:
        t.start()
    time.sleep(0.5)
    try:
        t0 = time.monotonic()
        assert get(s, "/")[0] == 200 and get(s, "/activity")[0] == 200
        assert time.monotonic() - t0 < 10
        with urllib.request.urlopen(f"http://127.0.0.1:{s.port}/__alive", timeout=2) as r:
            assert r.status == 200 and r.read() == b"ok"
    finally:
        release.set()
        for t in stuck:
            t.join(35)


# ------------------------------------------------------------------ the watchdog
def test_the_watchdog_starts_the_service_again_after_three_missed_answers_and_only_once():
    answers = iter([True, False, False, True, False, False, False, False, False])
    dead = []

    def probe():
        if not next(answers):
            raise OSError("[Errno 24] Too many open files")
    wd = SV.Watchdog(0, dead.append, misses=3, log=lambda *_: None, probe=probe)
    seen = [wd.check() for _ in range(9)]
    assert seen == [True, False, False, True, False, False, False, False, False]
    assert dead == ["OSError: [Errno 24] Too many open files"]       # a miss streak broken by an answer resets


def test_the_watchdog_of_a_real_service_finds_it_answering(system):  # noqa: F811
    s = system
    dead = []
    wd = SV.Watchdog(s.port, dead.append, log=lambda *_: None)
    assert wd.check() and wd.failed == 0 and dead == []


def test_the_open_file_limit_is_raised_for_the_service():
    import resource
    soft, hard = resource.getrlimit(resource.RLIMIT_NOFILE)
    try:
        resource.setrlimit(resource.RLIMIT_NOFILE, (256, hard))
        got = SV.raise_open_file_limit(log=lambda *_: None)
        assert got >= min(SV.OPEN_FILES_WANTED, hard) and resource.getrlimit(resource.RLIMIT_NOFILE)[0] == got
    finally:
        resource.setrlimit(resource.RLIMIT_NOFILE, (soft, hard))


def test_home_says_when_the_service_started_again_by_itself_or_a_part_stalled(tmp_path):
    from pipeline_agent.dashboard.data import Paths
    from pipeline_agent.dashboard.ui import model as M
    (tmp_path / "data").mkdir()
    ws = W.init(tmp_path / "ws", tmp_path / "data", name="x", timezone="UTC", git=False)
    SV.record_restart(ws, "OSError: no answer")
    runtime = {"restarted_itself": SV.last_restart(ws), "detection": {}, "parts": {},
               "beats": {"alerts": time.strftime("%Y-%m-%dT%H:%M:%S")}}
    w = M.World(Paths.from_workspace(ws))
    text = w.status_line(runtime)["text"]
    assert "started again by itself today" in text and "nothing was lost" in text
    runtime["beats"]["alerts"] = "2020-01-01T00:00:00"
    line = w.status_line(runtime)
    assert not line["healthy"] and "(sending alerts) has not finished its work since" in line["text"]


# ------------------------------------------------------------------ pa up
@pytest.fixture
def hung(tmp_path):
    """A workspace whose service file names a live process that does not answer."""
    (tmp_path / "data").mkdir()
    ws = W.init(tmp_path / "ws", tmp_path / "data", name="hung", timezone="UTC", git=False)
    ws.ensure_dirs()
    internal_api.ensure(ws, 1)                                     # port 1: nothing listens there
    # like the real service, not a child of this process (`pa up --detach` leaves it to the system)
    pid = int(subprocess.run(["sh", "-c", "sleep 120 >/dev/null 2>&1 & echo $!"], capture_output=True,
                             text=True).stdout)
    ws.service_file.write_text(json.dumps({"pid": pid, "port": 1, "workspace": str(ws.root)}))
    yield ws, pid
    try:
        os.kill(pid, 9)
    except ProcessLookupError:
        pass


def alive(pid: int) -> bool:
    try:
        os.kill(pid, 0)
        return True
    except ProcessLookupError:
        return False


def test_pa_up_does_not_call_an_unanswering_service_running(hung, capsys, monkeypatch):
    ws, pid = hung
    monkeypatch.setattr(cli, "_ask", lambda q: False)
    a = types.SimpleNamespace(workspace=ws.root, service_only=False, restart=False, port=None, detach=True)
    assert cli.cmd_up(a) == 1
    out = capsys.readouterr().out
    assert "already running" not in out
    assert f"pid {pid}) is alive but does not answer" in out and "pa up --restart" in out
    assert alive(pid)                                              # nothing was changed


def test_pa_up_restart_stops_the_unanswering_process(hung):
    ws, pid = hung
    assert cli.service_unanswered(ws, timeout=2)
    assert cli.stop_service(ws, {"pid": pid}, grace_s=5)
    assert not alive(pid) and SV.service_state(ws) is None
