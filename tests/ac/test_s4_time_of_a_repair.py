"""A repair is stopped when it hangs, not when it is long: a proof takes as long as its tables take to load. One whose
time was up is told, and spends no second run of the agent."""
from __future__ import annotations

import subprocess
import sys
import threading
from types import SimpleNamespace

import pytest

from pipeline_agent import state as S
from pipeline_agent.lifecycle import Policy
from pipeline_agent.worker import HealCrashed, Worker

WORKS = "import sys, time\nfor i in range(12):\n    open(sys.argv[1], 'a').write('step\\n'); time.sleep(0.25)\n"
HANGS = "import time; time.sleep(60)"


def waiting(tmp_path, code, silent_s, most_s):
    w = Worker.__new__(Worker)
    w._lock, w._children, w._stop = threading.Lock(), {}, threading.Event()
    w.store = SimpleNamespace(update_job=lambda *a, **k: None)
    log = tmp_path / "timeline.jsonl"
    proc = subprocess.Popen([sys.executable, "-c", code, str(log)], start_new_session=True)
    try:
        return w._wait({"job_id": "j"}, proc, silent_s, signs=(log,), most_s=most_s)
    finally:
        if proc.poll() is None:
            proc.kill()


def test_a_repair_that_works_is_not_stopped(tmp_path):
    assert waiting(tmp_path, WORKS, 1.5, 60) == 0             # about three seconds in all, never silent for long


def test_a_repair_that_hangs_is_stopped_and_the_reason_said(tmp_path):
    with pytest.raises(HealCrashed, match="no sign of work"):
        waiting(tmp_path, HANGS, 1.0, 60)


def test_no_repair_goes_on_for_ever(tmp_path):
    with pytest.raises(HealCrashed, match="still working after"):
        waiting(tmp_path, WORKS, 0.9, 1.5)


def test_the_most_a_repair_may_take_is_the_workspaces_own():
    ws = SimpleNamespace(limits={"heal_most_min": 90}, cfg={})
    assert Policy.from_workspace(ws).heal_most_s == 90 * 60


def test_a_repair_whose_time_was_up_is_not_started_again(tmp_path):
    from pipeline_agent.lifecycle import Lifecycle
    from pipeline_agent.worker import HealTimedOut
    asked = []
    life = SimpleNamespace(heal_started=lambda job: ["i"], heal_crashed=lambda job, why, again=True: asked.append((why, again)))
    w = Worker.__new__(Worker)
    w.life, w.log, w.ws = life, lambda *a: None, None

    def heal(job, ids):
        raise HealTimedOut("timed out: it showed no sign of work for 30 min")
    w.heal_fn = heal
    w._run_heal({"job_id": "j", "payload": {"incident_ids": ["i"]}})
    assert asked == [("timed out: it showed no sign of work for 30 min", False)]

    told, ended = [], []
    from contextlib import nullcontext
    job = {"job_id": "j", "attempts": 1, "max_attempts": 2, "error": "", "payload": {"group_id": "g", "occurrence": 1}}
    me = SimpleNamespace(store=SimpleNamespace(tx=nullcontext, job=lambda j: job, finish_job=lambda *a: ended.append(a[1]),
                                               transition=lambda i, to, why, **k: told.append((to, why))),
                         _targets=lambda job, st: [{"incident_id": "i"}], _group_outcome=lambda *a: None)
    assert Lifecycle.heal_crashed(me, job, "timed out: no sign", again=False) is False
    assert told == [(S.HEAL_FAILED, "the repair was stopped: timed out: no sign")] and ended == [S.FAILED]
