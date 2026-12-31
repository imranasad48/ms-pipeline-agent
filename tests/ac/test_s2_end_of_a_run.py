"""A run of an agent ends with its answer: a command it left running is stopped, and nobody waits for it."""
from __future__ import annotations

import asyncio
import json
import os
import subprocess
import sys
import time

import claude_agent_sdk
import pytest

from pipeline_agent.dashboard.jobs import validate_request
from pipeline_agent.generation import job as G
from pipeline_agent.generation.__main__ import main as gen_main
from tests.dashboard.test_generate import form, gw                                    # noqa: F401


class Text:
    def __init__(self, text):
        self.text = text


class AssistantMessage:
    def __init__(self, text):
        self.content = [Text(text)]


class ResultMessage:
    content, num_turns = [], 3


def _gone(pid: int) -> bool:
    for _ in range(100):
        out = subprocess.run(["ps", "-o", "stat=", "-p", str(pid)], capture_output=True, text=True).stdout.strip()
        if not out or out.startswith("Z"):
            return True
        time.sleep(0.05)
    return False


def _run(gw, monkeypatch, fake):                                                     # noqa: F811
    req, errors = validate_request(gw.cfg, form())
    assert not errors
    jd = gw.tmp / "ends"
    G.prepare(jd, req, gw.repo, gw.data, ("error_manifest.*",))
    monkeypatch.setattr(claude_agent_sdk, "query", fake)
    assert gen_main(["agent", "--job-dir", str(jd)]) == 0
    return jd


def test_a_run_that_has_answered_is_not_waited_for(gw, monkeypatch):                 # noqa: F811
    waited = []

    async def fake(prompt, options):
        yield AssistantMessage("Done.\n\nFINAL STATUS: SUCCESS")
        yield ResultMessage()
        await asyncio.sleep(1)                                                       # its program is still open
        waited.append(1)

    jd = _run(gw, monkeypatch, fake)
    assert not waited and json.loads((jd / "refusals.json").read_text()) == []


def test_a_run_without_an_answer_yet_is_waited_for(gw, monkeypatch, capsys):         # noqa: F811
    async def fake(prompt, options):
        yield AssistantMessage("The check runs in the background; I wait for it.")
        yield ResultMessage()
        yield AssistantMessage("It passed.\n\nFINAL STATUS: SUCCESS")
        yield ResultMessage()

    _run(gw, monkeypatch, fake)
    assert "FINAL STATUS: SUCCESS" in capsys.readouterr().out


def test_what_the_agent_left_running_is_stopped_and_nothing_else(gw, monkeypatch, tmp_path):     # noqa: F811
    note = tmp_path / "pid"
    child = ("import subprocess, sys, time; p = subprocess.Popen(['sleep', '120'], start_new_session=True); "
             f"open({str(note)!r}, 'w').write(str(p.pid)); time.sleep(0.2)\nwhile True: time.sleep(1)")
    mine = subprocess.Popen(["sleep", "120"])                                         # a program of the system itself
    started = []

    async def fake(prompt, options):
        p = subprocess.Popen([sys.executable, "-c", child, "--output-format", "stream-json"])
        started.append(p)
        try:
            while not (note.exists() and note.read_text()):
                await asyncio.sleep(0.05)
            yield AssistantMessage("FINAL STATUS: SUCCESS")
            yield ResultMessage()
            await asyncio.sleep(1)
        finally:                                                                     # as the library closes its program
            p.terminate()
            p.wait()

    try:
        _run(gw, monkeypatch, fake)
        assert _gone(int(note.read_text()))
        assert mine.poll() is None
    finally:
        mine.kill()
        for p in started:
            p.kill()
        try:
            os.kill(int(note.read_text()), 9)
        except (OSError, ValueError):
            pass


def test_the_page_says_when_the_button_to_try_again_comes():
    from pipeline_agent.dashboard.ui import setuppage as P
    def page(status):
        return P._screen_build({"plan": {"tables": [{"id": "a", "name": "A"}, {"id": "b", "name": "B"}]},
                                "build": {"status": status, "tables": {
                                    "a": {"status": "failed", "said": "It did not load.", "can_said": "Try again.", "attempts": 1},
                                    "b": {"status": "running" if status == "running" else "done", "said": "", "attempts": 1}}}}, False)
    # brief AC2, stage 1: the button is there while the others are built, and the page says when its turn comes
    assert "it takes its turn after the other tables" in page("running") and ">Try again<" in page("running")
    assert "it takes its turn" not in page("failed") and ">Try again<" in page("failed")


@pytest.mark.parametrize("command,refused", [("pkill -f 'find / -name'", True), ("cd x; /usr/bin/killall python", True),
                                             ("sleep 5 & kill $!", False), ("grep -n pkill_count notes.md", False)])
def test_an_agent_stops_no_programs_by_their_name(tmp_path, command, refused):
    from pipeline_agent.generation.containment import Containment
    assert bool(Containment(staging=tmp_path).check("Bash", {"command": command})) == refused
