"""When a run of an agent is over: when its last message is in and its answer is there.

An agent may leave a command running that it does not need any more. Its own program then stays open for as long as that
command runs, and a run that ended well would be waited for until its time limit and thrown away as too slow. So the
answer ends the run: the program is closed and what it left running is stopped. A last message without an answer ends
nothing: the agent may be waiting for a command whose result it needs, and the time limit is there for that."""
from __future__ import annotations

import os
import signal
import subprocess
from pathlib import Path


def at_home(root, *names):
    """``names``: the files a run answers with, by their path in its folder ``root``. The returned function brings them there
    and says whether the first is there. The shell of an agent stays in a folder it changed into, so a command that
    writes the answer to its path writes it below that folder: written, said to be written, and found by nobody. Files
    that were there before the run are no answer."""
    root = Path(root)
    below = lambda n: {p for p in root.rglob(Path(n).name) if p.is_file() and p != root / n and p.as_posix().endswith("/" + n)}      # noqa: E731
    before = {n: below(n) for n in names}

    def answered() -> bool:
        for n in names:
            if not (root / n).is_file() and (new := below(n) - before[n]):
                (root / n).parent.mkdir(parents=True, exist_ok=True)
                os.replace(max(new, key=lambda p: p.stat().st_mtime), root / n)
        return (root / names[0]).is_file()
    return answered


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
