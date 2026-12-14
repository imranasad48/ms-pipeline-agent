"""Where the seconds of a piece of work go (brief T3).

A heal job is a chain of processes: the job itself, the test loads it starts, dbt, the agent. Each
writes what it spent time on, as one line per span, to the file named by ``$PA_TIMELINE``; a
process started by a recording process records into the same file, because the environment is
inherited. Without the variable nothing is recorded and a span costs one dictionary lookup.

    with span("dbt run", models=3):          one piece of work, timed
        ...
    mark("agent tool", tool="Bash")          one moment

``$PA_TIMELINE_RUN`` names the test load a process belongs to (baseline, control, patched, ...).
Recording never fails the work it times: a file that cannot be written is ignored.

``python -m pipeline_agent.timeline FILE`` prints the timeline: every span in order with its
depth, then the totals per kind of work with the time that was the warehouse's.
"""
from __future__ import annotations

import contextlib
import json
import os
import sys
import time

ENV, RUN = "PA_TIMELINE", "PA_TIMELINE_RUN"


def on() -> bool:
    return bool(os.environ.get(ENV))


def _write(doc: dict) -> None:
    path = os.environ.get(ENV)
    if not path:
        return
    doc["pid"] = os.getpid()
    if os.environ.get(RUN):
        doc["run"] = os.environ[RUN]
    try:
        fd = os.open(path, os.O_WRONLY | os.O_APPEND | os.O_CREAT, 0o644)
        try:
            os.write(fd, (json.dumps(doc, default=str) + "\n").encode())
        finally:
            os.close(fd)
    except OSError:
        pass


@contextlib.contextmanager
def span(what: str, **detail):
    """Time one piece of work. ``detail`` may be added to inside the block (the dict is yielded)."""
    if not os.environ.get(ENV):
        yield detail
        return
    t0 = time.time()
    try:
        yield detail
    except BaseException as e:
        detail["error"] = type(e).__name__
        raise
    finally:
        _write({"what": what, "t0": round(t0, 3), "t1": round(time.time(), 3), **detail})


def mark(what: str, **detail) -> None:
    if os.environ.get(ENV):
        t = round(time.time(), 3)
        _write({"what": what, "t0": t, "t1": t, **detail})


def env_for(run: str, env: dict | None = None) -> dict:
    """The environment of a process started for the test load ``run``."""
    out = dict(os.environ if env is None else env)
    if out.get(ENV):
        out[RUN] = run
    return out


# ------------------------------------------------------------------ reading
def read(path) -> list:
    out = []
    try:
        with open(path) as fh:
            for line in fh:
                try:
                    out.append(json.loads(line))
                except ValueError:
                    continue
    except OSError:
        return []
    return sorted(out, key=lambda e: (e["t0"], -e["t1"]))


def kind_of(what: str) -> str:
    return what.split(":", 1)[0].strip()


def summary(events: list) -> dict:
    """{"seconds": first start to last end, "by_kind": {kind: {"n", "seconds"}}, "runs": {run:
    seconds of its test load}, "builds": {table: times built}}. A kind's seconds are the sum of its
    spans (spans of different kinds nest, so kinds do not add up to the total)."""
    if not events:
        return {"seconds": 0.0, "by_kind": {}, "runs": {}, "builds": {}}
    by, runs, builds = {}, {}, {}
    for e in events:
        k = by.setdefault(kind_of(e["what"]), {"n": 0, "seconds": 0.0})
        k["n"] += 1
        k["seconds"] += e["t1"] - e["t0"]
        if kind_of(e["what"]) == "test load":
            runs[e.get("tag") or e["what"]] = round(e["t1"] - e["t0"], 1)
        for t in e.get("built") or []:
            builds[t] = builds.get(t, 0) + 1
    for k in by.values():
        k["seconds"] = round(k["seconds"], 1)
    return {"seconds": round(max(e["t1"] for e in events) - min(e["t0"] for e in events), 1),
            "by_kind": dict(sorted(by.items(), key=lambda kv: -kv[1]["seconds"])), "runs": runs,
            "builds": dict(sorted(builds.items()))}


def render(events: list, min_seconds: float = 0.5) -> str:
    """The timeline as text: one line per span of at least ``min_seconds`` (marks always), indented
    by how many spans of the same process contain it; then the totals."""
    if not events:
        return "nothing was recorded"
    start = min(e["t0"] for e in events)
    lines, open_ = [], {}
    for e in events:
        stack = open_.setdefault(e["pid"], [])
        while stack and stack[-1] < e["t1"] - 1e-6:           # ended before this one does: not around it
            stack.pop()
        depth = len(stack)
        dur = e["t1"] - e["t0"]
        if dur > 0:
            stack.append(e["t1"])
        if 0 < dur < min_seconds:
            continue
        extra = {k: v for k, v in e.items() if k not in ("what", "t0", "t1", "pid", "run")}
        note = "  " + json.dumps(extra, default=str)[:160] if extra else ""
        lines.append(f"{e['t0'] - start:8.1f}s  {dur:7.1f}s  {e.get('run') or '-':<16} {'  ' * depth}{e['what']}{note}")
    s = summary(events)
    lines.append("")
    lines.append(f"total {s['seconds']} s")
    for k, v in s["by_kind"].items():
        lines.append(f"  {k:<28} {v['n']:>4} time(s)  {v['seconds']:>8.1f} s")
    if s["builds"]:
        lines.append("tables built: " + ", ".join(f"{t} x{n}" for t, n in s["builds"].items()))
    return "\n".join(lines)


if __name__ == "__main__":
    print(render(read(sys.argv[1]), float(sys.argv[2]) if len(sys.argv) > 2 else 0.5))
