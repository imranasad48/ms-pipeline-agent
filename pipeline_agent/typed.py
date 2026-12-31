"""What a person typed, kept before anything else is done with it (brief AC2, stage 1).

A button can fail for a reason nobody foresaw; the words behind it were then gone, and with them what the person knew.
So every form and command that carries a person's own words writes them down first, in ``state/typed.jsonl``, one line
per form: when, who, by which form, the words, and what they were about. The form's end is written behind it: taken
in, or not and why. A form that was not taken in is offered again with its words still in it (``left``).
"""
from __future__ import annotations

import datetime as dt
import json
import secrets
import threading
from pathlib import Path

WORDS = ("text", "note", "instruction", "message", "reason", "when", "prompt", "q", "see_text")      # never a key, a path or a password
ABOUT = ("pipeline_id", "source_id", "incident_id", "proposal_id", "action", "period", "day", "table", "key", "rule_id")
NOT_WORDS = ("/setup/draft",)              # a field that is still being typed: the setup keeps those itself
_lock = threading.Lock()


def file(root) -> Path:
    return Path(root) / "state" / "typed.jsonl"


def _one(v) -> str:
    return str((v[0] if v else "") if isinstance(v, (list, tuple)) else v if v is not None else "").strip()


def _write(root, rec: dict) -> None:
    f = file(root)
    f.parent.mkdir(parents=True, exist_ok=True)
    with _lock, open(f, "a", encoding="utf-8") as fh:
        fh.write(json.dumps(rec, ensure_ascii=False) + "\n")


def keep(root, path: str, form: dict, who: str = "", channel: str = "dashboard") -> str:
    """Write down the words of a form; its number, or "" when it carries none (or there is no workspace)."""
    if root is None or path in NOT_WORDS:
        return ""
    words = {k: t for k in WORDS if (t := _one(form.get(k)))}
    if not words:
        return ""
    n = secrets.token_hex(6)
    _write(root, {"id": n, "at": dt.datetime.now().isoformat(timespec="seconds"), "who": who, "channel": channel, "form": path,
                  "about": {k: t for k in ABOUT if (t := _one(form.get(k)))}, "words": words})
    return n


def ended(root, n: str, error: str = "") -> None:
    """How the form ended: "" = taken in, else what the person was told."""
    if n:
        _write(root, {"id": n, "ended": dt.datetime.now().isoformat(timespec="seconds"), "error": str(error)[:500]})


def read(root) -> list:
    """Every form with a person's words, oldest first, with how it ended (``ended`` None: it was cut off)."""
    out: dict = {}
    try:
        lines = file(root).read_text(encoding="utf-8").splitlines()
    except (OSError, TypeError):
        return []
    for ln in lines:
        try:
            r = json.loads(ln)
        except ValueError:
            continue
        if "words" in r:
            out[r["id"]] = {**r, "ended": None, "error": ""}
        elif r.get("id") in out:
            out[r["id"]].update(ended=r["ended"], error=r["error"])
    return list(out.values())


def left(root, path: str, **about) -> dict | None:
    """The last form of this kind about this thing, when it was NOT taken in; None when it was, or there is none."""
    mine = [r for r in read(root) if r["form"] == path and all(r["about"].get(k) == v for k, v in about.items())]
    return mine[-1] if mine and (mine[-1]["error"] or not mine[-1]["ended"]) else None
