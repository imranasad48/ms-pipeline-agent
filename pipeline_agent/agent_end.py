"""When a run of an agent is over: when its last message is in and its answer is there.

An agent may leave a command running that it does not need any more. Its own program then stays open for as long as that
command runs, and a run that ended well would be waited for until its time limit and thrown away as too slow. So the
answer ends the run: the program is closed and what it left running is stopped. A last message without an answer ends
nothing: the agent may be waiting for a command whose result it needs, and the time limit is there for that."""
from __future__ import annotations

import os
import signal
import subprocess


def _running() -> dict:
    """{pid: (parent, when it was started, command)}; empty when it cannot be told."""
    try:
        out = subprocess.run(["ps", "-axo", "pid=,ppid=,lstart=,command="], capture_output=True, text=True, timeout=20).stdout
    except (OSError, subprocess.SubprocessError):
        return {}
    got = {}
    for line in out.splitlines():
        p = line.split(None, 7)
        if len(p) >= 7 and p[0].isdigit() and p[1].isdigit():
            got[int(p[0])] = (int(p[1]), " ".join(p[2:7]), p[7] if len(p) > 7 else "")
    return got


def _below(roots, procs: dict) -> list:
    out, todo = [], list(roots)
    while todo:
        pid = todo.pop()
        kids = [k for k, v in procs.items() if v[0] == pid]
        out += kids
        todo += kids
    return out


def _is_agent(command: str) -> bool:
    return "stream-json" in command


async def until_answered(messages, answered):
    """The messages of one run (``claude_agent_sdk.query``), up to its last one. ``answered()``: is the answer there?"""
    me, before = os.getpid(), set(_running())
    try:
        async for msg in messages:
            yield msg
            if type(msg).__name__ == "ResultMessage" and answered():
                return
    finally:
        now = _running()
        mine = [p for p, v in now.items() if v[0] == me and p not in before and _is_agent(v[2])]
        left = {p: now[p][1] for p in _below(mine, now)}
        close = getattr(messages, "aclose", None)
        if close is not None:
            await close()
        if left:
            still = _running()
            for p, since in left.items():
                if p in still and still[p][1] == since:             # the same program, not another with its number
                    try:
                        os.kill(p, signal.SIGTERM)
                    except OSError:
                        pass
