"""One agent session per conversation (brief X2, stage 3): the agent process of __main__.py is started
at the first question of a conversation and kept for the next ones. At most MAX_LIVE sessions run at
once (this Mac has 8 GB): the one used longest ago is closed first; one idle for IDLE_S is closed.

``ARGV`` is what starts a session; a test replaces it with a stand-in."""
from __future__ import annotations

import json
import os
import subprocess
import sys
import threading
import time
import uuid
from pathlib import Path

from . import check as C
from . import record as R

ARGV = [sys.executable, "-m", "pipeline_agent.assistant", "agent"]
MAX_LIVE = 2
IDLE_S = 15 * 60
TIME_LIMIT_S = 240.0
NO_KEY = ("ANTHROPIC_API_KEY", "ANTHROPIC_AUTH_TOKEN", "CLAUDE_API_KEY")     # the subscription sign-in only


class Session:
    def __init__(self, root: Path):
        repo = str(Path(__file__).resolve().parents[2])
        env = {k: v for k, v in os.environ.items() if k not in NO_KEY}
        env.update(PYTHONUNBUFFERED="1", PYTHONPATH=os.pathsep.join([repo] + [x for x in env.get("PYTHONPATH", "").split(os.pathsep) if x]))
        (Path(root) / "assistant").mkdir(parents=True, exist_ok=True)
        self.proc = subprocess.Popen(list(ARGV) + ["--workspace", str(root)], cwd=str(Path(root) / "assistant"),
                                     stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
                                     text=True, env=env, start_new_session=True)
        self.used = time.monotonic()
        self.lock = threading.Lock()
        self.results: list = []                        # every tool result of this conversation
        self.said: list = []                           # every question of this conversation
        self.ready = False

    def _line(self, limit: float) -> dict | None:
        box = {}

        def rd():
            box["l"] = self.proc.stdout.readline()
        t = threading.Thread(target=rd, daemon=True)
        t.start()
        t.join(limit)
        line = box.get("l")
        if not line:
            return None
        try:
            return json.loads(line)
        except ValueError:
            return {"error": "the session said something unreadable"}

    def ask(self, q: str) -> dict:
        with self.lock:
            self.used = time.monotonic()
            start = time.monotonic()
            if self.proc.poll() is not None:
                return {"error": "the session has ended", "seconds": 0.0}
            if not self.ready:
                first = self._line(TIME_LIMIT_S)
                if not first or not first.get("ready"):
                    self.close()
                    return {"error": "the session did not start", "seconds": time.monotonic() - start}
                self.ready = True
            self.proc.stdin.write(json.dumps({"q": q}) + "\n")
            self.proc.stdin.flush()
            out = self._line(max(1.0, TIME_LIMIT_S - (time.monotonic() - start)))
            if out is None:
                self.close()
                return {"error": "it took too long and was stopped", "seconds": time.monotonic() - start}
            self.results += out.get("tool_results") or []
            out["seconds"] = round(time.monotonic() - start, 1)
            self.used = time.monotonic()
            return out

    def alive(self) -> bool:
        return self.proc.poll() is None

    def close(self) -> None:
        try:
            self.proc.stdin.close()
        except Exception:                                            # noqa: BLE001
            pass
        try:
            self.proc.wait(timeout=5)
        except Exception:                                            # noqa: BLE001
            try:
                os.killpg(self.proc.pid, 9)
            except Exception:                                        # noqa: BLE001
                pass


class Assistant:
    """The conversations of one workspace."""

    def __init__(self, root):
        self.root = Path(root)
        self.live: dict[str, Session] = {}
        self.lock = threading.Lock()

    def _session(self, conv: str) -> Session:
        with self.lock:
            now = time.monotonic()
            for c, s in list(self.live.items()):
                if not s.alive() or now - s.used > IDLE_S:
                    s.close()
                    del self.live[c]
            s = self.live.get(conv)
            if s is None:
                while len(self.live) >= MAX_LIVE:
                    oldest = min(self.live, key=lambda c: self.live[c].used)
                    self.live.pop(oldest).close()
                s = self.live[conv] = Session(self.root)
            return s

    def ask(self, conv: str, q: str, world, who: str, jobs=None) -> dict:
        """Ask one question; returns the recorded answer entry (with its cards)."""
        q = str(q or "").strip()[:2000]
        R.write(self.root, {"conv": conv, "type": "question", "by": who, "text": q})
        s = self._session(conv)
        out = s.ask(q)
        if out.get("error") and not out.get("text"):
            return R.write(self.root, {"conv": conv, "type": "answer", "text": "I could not answer: " + out["error"] + ".",
                                       "sources": [], "error": out["error"], "seconds": out.get("seconds"),
                                       "tools_used": out.get("tools_used") or []})
        s.said.append(q)                                # a figure the person gave is theirs to use
        v = C.vet(out, world, s.results + [{"result": x} for x in s.said], jobs)
        ans = R.write(self.root, {"conv": conv, "type": "answer", "text": v["text"], "sources": v["sources"],
                                  "refused": v["refused"], "dropped": v["dropped"], "seconds": out.get("seconds"),
                                  "turns": out.get("turns"), "tools_used": out.get("tools_used") or [],
                                  "error": out.get("error") or ""})
        ans["cards"] = []
        for card in v["cards"]:
            ans["cards"].append(R.write(self.root, {"conv": conv, "type": "proposed", "card_id": uuid.uuid4().hex[:12],
                                                    **card}))
        return ans

    def close_all(self) -> None:
        with self.lock:
            for s in self.live.values():
                s.close()
            self.live.clear()


def new_conv() -> str:
    return uuid.uuid4().hex[:16]
