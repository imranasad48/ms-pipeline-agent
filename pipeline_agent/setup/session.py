"""Where the setup conversation stands, and the record of what the person said and confirmed.

    <workspace>/state/setup/session.json    the conversation as it stands: the step, the messages,
                                            what was connected, understood, decided and planned,
                                            and the build's progress. Runtime state (not tracked):
                                            a person can leave and come back to the same place.
    <workspace>/setup/record.jsonl          the decision record of the setup: one line per answer
                                            and per confirmation, with who, through what and when.
                                            Tracked with the workspace; shown under Governance.

One writer at a time (a lock): the page's requests and the background work (the agent, the build)
change the same document.
"""
from __future__ import annotations

import datetime as dt
import json
import os
import threading
from pathlib import Path

STEPS = ("Connect", "Explain", "Decide", "Preview", "Build")
CONNECT, EXPLAIN, DECIDE, PREVIEW, BUILD = 1, 2, 3, 4, 5
RECORD = "record.jsonl"
_LOCK = threading.RLock()


def now() -> str:
    return dt.datetime.now().isoformat(timespec="seconds")


def folder(ws) -> Path:
    return Path(ws.root) / "state" / "setup"


def record_file(ws_root) -> Path:
    return Path(ws_root) / "setup" / RECORD


def empty() -> dict:
    return {"step": CONNECT, "mode": "new", "started_at": now(), "data": {}, "storage": {}, "messages": [],
            "description": "", "sources": {}, "unreadable": [], "confirmed": {}, "decisions": {}, "plan": {},
            "build": {}, "work": {}, "agent_sessions": 0}


class Session:
    """The conversation's document. ``with session.change() as doc:`` reads, lets the caller
    change, and writes it back whole (atomically)."""

    def __init__(self, ws):
        self.ws = ws
        self.path = folder(ws) / "session.json"

    def exists(self) -> bool:
        return self.path.is_file()

    def read(self) -> dict:
        with _LOCK:
            try:
                doc = json.loads(self.path.read_text())
            except (OSError, ValueError):
                return empty()
            return {**empty(), **doc} if isinstance(doc, dict) else empty()

    def write(self, doc: dict) -> None:
        with _LOCK:
            self.path.parent.mkdir(parents=True, exist_ok=True)
            tmp = self.path.with_suffix(".json.tmp")
            tmp.write_text(json.dumps(doc, indent=1, default=str, ensure_ascii=False))
            os.replace(tmp, self.path)

    def change(self):
        return _Change(self)

    def say(self, who: str, text: str) -> None:
        """One line of the conversation (who: "me" the person, "system")."""
        with self.change() as doc:
            doc["messages"].append({"who": who, "text": str(text).strip(), "at": now()})

    def reset(self, mode: str = "new") -> dict:
        doc = {**empty(), "mode": mode}
        self.write(doc)
        return doc


class _Change:
    def __init__(self, s: Session):
        self.s = s

    def __enter__(self) -> dict:
        _LOCK.acquire()
        self.doc = self.s.read()
        return self.doc

    def __exit__(self, exc_type, *_):
        try:
            if exc_type is None:
                self.s.write(self.doc)
        finally:
            _LOCK.release()
        return False


# ------------------------------------------------------------------ the decision record
def record(ws_root, step: str, what: str, value, decided: dict, kind: str = "answer") -> dict:
    """Write one answer or confirmation into the setup's decision record. ``decided``: who, through
    what, when (healing.proposals.decision_record)."""
    rec = {"at": decided.get("decided_at") or now(), "by": decided.get("decided_by") or "",
           "via": decided.get("decided_via") or "", "step": step, "kind": kind, "what": what, "value": value}
    f = record_file(ws_root)
    with _LOCK:
        f.parent.mkdir(parents=True, exist_ok=True)
        with open(f, "a") as fh:
            fh.write(json.dumps(rec, ensure_ascii=False, default=str) + "\n")
    return rec


def history(ws_root) -> list:
    """The setup's decision record, newest first."""
    out = []
    try:
        for ln in record_file(ws_root).read_text().splitlines():
            if ln.strip():
                out.append(json.loads(ln))
    except (OSError, ValueError):
        pass
    return out[::-1]
