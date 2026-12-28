"""What somebody said is normal (brief X8, D2). A finding closed as "no change needed" -- by a person, by the
agent, by the comparison that needs no agent, or by a rule that only records -- says its delivery was right,
so the limits of that check take it in (detection/limits.py, ``accepted``). One line each in
``<workspace>/policy/normal.jsonl``, never changed: taking one back is a line of its own. The Rules page
lists them with the way to undo each; the decision record shows both."""
from __future__ import annotations

import datetime as dt
import json
from pathlib import Path

FILE = "normal.jsonl"


# the checks that have a limit an accepted delivery can move; any other finding is only closed
MOVES = ("volume.row_count", "nulls.spike", "value_range.out_of_bounds", "duplicates.row", "hygiene.padding",
         "hygiene.format_drift", "schema.layout")
# how a file is laid out (the order of its columns, its header row, its sheet): one answer for all three
LAYOUT = "schema.layout"
LAYOUTS = ("schema.column_order", "schema.header_row_shift", "schema.sheet_renamed")


def subject(check_id: str) -> str:
    """The check id an answer is written under."""
    return LAYOUT if str(check_id) in LAYOUTS else str(check_id)


def moves(check_id: str) -> bool:
    return subject(check_id).split(":", 1)[0] in MOVES


def path(root) -> Path:
    return Path(root) / "policy" / FILE


def _read(root) -> list:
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


def _add(root, rec: dict) -> dict:
    p = path(root)
    p.parent.mkdir(parents=True, exist_ok=True)
    with open(p, "a") as fh:
        fh.write(json.dumps(rec, ensure_ascii=False, default=str) + "\n")
    return rec


def key(source: str, check_id: str, period: str) -> str:
    return f"{source}|{check_id}|{period}"


def accept(root, inc: dict, by: str, how: str, shas: dict | None = None) -> dict | None:
    """One finding's delivery is normal for its check. Said once: a second time changes nothing. ``shas``: what
    was in its files, so that another file of the same name is not covered by the answer."""
    if root is None or not moves(inc["check_id"]):
        return None
    inc = {**inc, "check_id": subject(inc["check_id"])}
    k = key(inc["source_id"], inc["check_id"], inc["period"])
    files = inc.get("files") or json.loads(inc.get("affected_files_json") or "[]")
    old = active(root).get(k)
    if old is not None and old.get("shas") == {f: s for f, s in (shas or {}).items() if s}:
        return None
    return _add(root, {"op": "accept", "key": k, "source": inc["source_id"], "check_id": inc["check_id"],
                       "period": inc["period"], "files": files, "shas": {f: s for f, s in (shas or {}).items() if s}, "incident": inc.get("incident_id"),
                       "by": by, "how": how, "at": dt.datetime.now().isoformat(timespec="seconds")})


def undo(root, k: str, by: str) -> dict:
    rec = active(root).get(k)
    if rec is None:
        raise ValueError("this is not in the list of what is normal any more")
    return _add(root, {"op": "undo", "key": k, "source": rec["source"], "check_id": rec["check_id"],
                       "period": rec["period"], "by": by, "at": dt.datetime.now().isoformat(timespec="seconds")})


def active(root) -> dict:
    """{key: record} of what counts as normal now, oldest first."""
    out: dict = {}
    for r in _read(root):
        if r.get("op") == "accept":
            out[r["key"]] = r
        elif r.get("op") == "undo":
            out.pop(r.get("key"), None)
    return out


def history(root) -> list:
    return _read(root)


def by_source(root) -> dict:
    """{source: {check id: {file: [period, what was in it | None]}}} for detection."""
    out: dict = {}
    for r in active(root).values():
        d = out.setdefault(r["source"], {}).setdefault(r["check_id"], {})
        for f in r.get("files") or []:
            f = f.split("#", 1)[0]
            d[f] = [r["period"], (r.get("shas") or {}).get(f)]
    return out
