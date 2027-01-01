"""What is worth knowing, as a person is told it (brief X9, C4): the lines of detection/notable.py kept in the
state store (table ``notes``), and which kinds the owner has switched off (``<workspace>/policy/notable.jsonl``,
one line per change, never changed). A kind that is off is still recorded and counted; it is only not told."""
from __future__ import annotations

import datetime as dt
import json
from pathlib import Path

from .detection.notable import EMPTIER, KINDS, ROWS_HIGH, ROWS_LOW, STOPPED, UNREAD_EMPTY, UNREAD_STOPPED, VALUE_HIGH

FILE = "notable.jsonl"
SHOWN = 12                       # names of columns in one line; the rest is a count


def path(root) -> Path:
    return Path(root) / "policy" / FILE


def history(root) -> list:
    """Every switch, oldest first."""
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


def off(root) -> set:
    now: dict = {}
    for r in history(root):
        now[r.get("kind")] = r.get("told")
    return {k for k, told in now.items() if told is False}


def switch(root, kind: str, told: bool, by: str) -> bool:
    """Tell about a kind, or not. False when it is so already."""
    if kind not in KINDS:
        raise ValueError(f"there is no such kind: {kind}")
    if told == (kind not in off(root)):
        return False
    p = path(root)
    p.parent.mkdir(parents=True, exist_ok=True)
    with open(p, "a") as fh:
        fh.write(json.dumps({"kind": kind, "told": told, "by": by, "at": dt.datetime.now().isoformat(timespec="seconds"),
                             "change": f"“{KINDS[kind]}” is {'told again' if told else 'no longer told'} as worth knowing"},
                            ensure_ascii=False) + "\n")
    return True


def all_notes(db) -> list:
    """Every line kept, newest first (a store from before this table: none)."""
    from .state import read_only
    rows = read_only(db, "SELECT * FROM notes ORDER BY at DESC, source_id, period, kind, col")
    return [{**json.loads(r["data_json"]), "source_id": r["source_id"], "period": r["period"], "kind": r["kind"],
             "column": r["col"], "at": r["at"], "key": f"note:{r['source_id']}:{r['period']}:{r['kind']}:{r['col']}"} for r in rows]


def told(db, root) -> list:
    no = off(root)
    return [n for n in all_notes(db) if n["kind"] not in no]


def counts(db) -> dict:
    out: dict = {}
    for n in all_notes(db):
        out[n["kind"]] = out.get(n["kind"], 0) + 1
    return out


def _num(x) -> str:
    x = float(x)
    return f"{x:,.0f}" if x == int(x) else f"{x:,.4f}".rstrip("0").rstrip(".")


def _named(cols: list) -> str:
    return ", ".join(cols[:SHOWN]) + (f" and {len(cols) - SHOWN:,} more" if len(cols) > SHOWN else "")


def says(n: dict, source: str, column: str = "", period: str = "") -> tuple:
    """(title, one sentence) of one line. Every number comes from the record."""
    where = f"{source}, {period or n['period']}"
    if n["kind"] in (ROWS_LOW, ROWS_HIGH):
        text = f"{where}: {_num(n['value'])} rows; usual is about {_num(n['usual'])}"
        b = n.get("before")
        if b:
            pct = round(100 * abs(n["value"] - b) / b)
            text += f", and the delivery before had {_num(b)}" + (f" ({pct}% {'fewer' if n['value'] < b else 'more'} now)" if pct else "")
    elif n["kind"] == STOPPED:
        cols = n["columns"]
        one, more = len(cols) == 1, f" and {len(cols) - SHOWN:,} more" if len(cols) > SHOWN else ""
        text = (f"{where}: the file does not have {'the column' if one else f'{len(cols):,} columns:'} {', '.join(cols[:SHOWN])}{more}, which the "
                f"delivery before still had. {'It' if one else 'They'} may be missing, so the file is loaded without {'it' if one else 'them'}")
    elif n["kind"] == UNREAD_STOPPED:
        cols = n["columns"]
        text = (f"{where}: the file does not have {'the column' if len(cols) == 1 else f'{len(cols):,} columns:'} {_named(cols)}, which the delivery "
                f"before still had. No table uses {'it' if len(cols) == 1 else 'them'}")
    elif n["kind"] == EMPTIER:
        cols = n["columns"]
        text = (f"{where}: more values are empty than in any delivery before in {', '.join(f'{c} ({100 * n['shares'][c][1]:.0f}% now, {100 * n['shares'][c][0]:.0f}% in the one before)' for c in cols[:SHOWN])}"
                + (f" and {len(cols) - SHOWN:,} more columns" if len(cols) > SHOWN else "") + ". Limits of its own come with more deliveries")
    elif n["kind"] == UNREAD_EMPTY:
        cols = n["columns"]
        was, now = n["shares"][cols[0]]
        text = (f"{where}: {_named(cols)} {'has' if len(cols) == 1 else 'have'} far more empty values than in any delivery before ({cols[0]}: "
                f"{100 * now:.0f}% are empty, before {100 * was:.0f}%). No table uses {'it' if len(cols) == 1 else 'them'}")
    else:
        edge = "largest" if n["kind"] == VALUE_HIGH else "smallest"
        text = (f"{where}: {column or n['column']} reached {_num(n['value'])}, the {edge} in the {_num(n['deliveries'] + 1)} "
                f"deliveries so far (before: {_num(n['before'])})")
    return KINDS[n["kind"]], text + ". No check speaks against it; nothing was held or changed."
