"""<workspace>/assistant/record.jsonl: every question, answer, proposed action, confirmation and
refusal, one JSON object a line, appended. A conversation's thread is read back from it, so it
survives a restart; the decision record shows its confirmations as "through the assistant"."""
from __future__ import annotations

import datetime as dt
import json
import threading
from pathlib import Path

_LOCK = threading.Lock()


def path(root) -> Path:
    return Path(root) / "assistant" / "record.jsonl"


def write(root, entry: dict) -> dict:
    entry = {"at": dt.datetime.now().isoformat(timespec="seconds"), **entry}
    p = path(root)
    with _LOCK:
        p.parent.mkdir(parents=True, exist_ok=True)
        with open(p, "a", encoding="utf-8") as f:
            f.write(json.dumps(entry, default=str, ensure_ascii=False) + "\n")
    return entry


def read(root, conv: str = "") -> list:
    p = path(root)
    if not p.exists():
        return []
    out = []
    with open(p, encoding="utf-8") as f:
        for line in f:
            try:
                x = json.loads(line)
            except ValueError:
                continue
            if not conv or x.get("conv") == conv:
                out.append(x)
    return out


def card(root, conv: str, card_id: str) -> tuple[dict | None, dict | None]:
    """(the proposed card, its confirmation if there is one)."""
    prop = done = None
    for x in read(root, conv):
        if x.get("card_id") != card_id:
            continue
        if x.get("type") == "proposed":
            prop = x
        elif x.get("type") == "confirmed":
            done = x
    return prop, done


def decisions(root) -> list:
    """The confirmations, for the decision record: [{at, what, who}]."""
    return [{"at": x.get("at"), "what": x.get("title", "") + (": " + x["result"] if x.get("result") else ""),
             "who": x.get("by") or ""} for x in read(root) if x.get("type") == "confirmed"]
