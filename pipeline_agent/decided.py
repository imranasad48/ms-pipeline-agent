"""Decisions of a person that have no record of their own (brief X6, fault 9): a load started although
its data is incomplete, a pipeline asked for, what was chosen on a finding. One line each, appended to
``<workspace>/policy/decisions.jsonl`` beside the policy's own history; the Decision record page reads
it with the others. Never changed, never removed."""
from __future__ import annotations

import datetime as dt
import json
from pathlib import Path

FILE = "decisions.jsonl"


def path(root) -> Path:
    return Path(root) / "policy" / FILE


def add(root, what: str, decision: str, decided: dict | None = None, **more) -> dict:
    decided = decided or {}
    rec = {"at": decided.get("decided_at") or dt.datetime.now().isoformat(timespec="seconds"), "what": what,
           "decision": decision, "by": decided.get("decided_by") or "unknown",
           "via": decided.get("decided_via") or "unknown", **{k: v for k, v in more.items() if v}}
    p = path(root)
    p.parent.mkdir(parents=True, exist_ok=True)
    with open(p, "a") as fh:
        fh.write(json.dumps(rec, ensure_ascii=False, default=str) + "\n")
    return rec


def read(root) -> list:
    out = []
    try:
        lines = path(root).read_text().splitlines()
    except OSError:
        return out
    for ln in lines:
        try:
            out.append(json.loads(ln))
        except ValueError:
            continue                                     # a line cut off while it was written
    return out
