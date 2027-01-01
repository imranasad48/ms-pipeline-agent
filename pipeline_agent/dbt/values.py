"""The books on values (brief AC2, stage 2): what the system made of the delivered text while it typed it.

The raw layer keeps every value as it came. The cleaned layer reads it as the type of its column, and in doing so can
make something else of it: a word is read as "no value", white space is cut, a number loses its leading zeros, a day is
written another way. Every kind of change is counted, column by column, by the engine that does the typing, over the
rows that a load cleans, and added up over the deliveries. The counts are kept with the cleaned table, are shown on the
page of the source and of every table that reads it, and the owner can answer: this word is a value, or it is none.

    {"rows": rows typed, "columns": {stored name: {kind: {"n": cells, "e": an example}, "word": {word: cells}}},
     "partly": true when some of its rows were never counted, "uncounted": true when none could be}

The query is the macro ``pa_values_read`` (lib/macros/pa_values.sql), asked beside the tests of the cleaned table."""
from __future__ import annotations

import json

from ..runtime import metadata as M

DDL = """
CREATE TABLE IF NOT EXISTS _pa_cleaned_values (
  table_name TEXT PRIMARY KEY, doc_json TEXT NOT NULL, run_id TEXT, recorded_at TEXT);
"""
MOST = 20_000                          # lines one source can give: every column times every kind stays far below it
WORD, ROWS = "word", "rows"
# what is lost, first; then what is only written another way. (kind, what was done to so many values)
KINDS = {WORD: "read as “no value”", "blank": "held white space only, and are empty now",
         "digits": "have more digits than a number keeps, so the last ones are not exact", "clock": "had a time of day, and only the day is kept",
         "zeros": "lost their leading zeros or plus sign", "unit": "were worked out in the column's own unit",
         "cut": "lost the white space around them", "written": "are written another way, and mean the same",
         "zone": "were given the offset of the source's time zone"}
LOSES = (WORD, "blank", "digits", "clock", "zeros")


def book(rows: list) -> dict:
    """The answer of the query as the books keep it. ``rows``: [{"pa_col", "pa_kind", "pa_was", "pa_n"}]."""
    out: dict = {"rows": 0, "columns": {}}
    for r in rows:
        col, kind, n = str(r.get("pa_col") or ""), str(r.get("pa_kind") or ""), int(r.get("pa_n") or 0)
        if kind == ROWS:
            out["rows"] = n
        elif n and kind in KINDS:
            have = out["columns"].setdefault(col, {})
            if kind == WORD:
                words = have.setdefault(WORD, {})
                words[str(r.get("pa_was"))] = words.get(str(r.get("pa_was")), 0) + n
            else:
                old = have.get(kind) or {"n": 0, "e": r.get("pa_was")}
                have[kind] = {"n": old["n"] + n, "e": old["e"]}
    return out


UNCOUNTED = {"uncounted": True}


def add_up(new: dict | None, before: dict | None) -> dict | None:
    """The books of a cleaned table that only took in new rows: what was done to the earlier ones still stands. Rows that
    nobody counted (they were there before the books, or the counting failed) are said to be missing, never left out silently."""
    new = new or UNCOUNTED
    if not before or before.get("uncounted"):
        return new if new.get("uncounted") else {**new, "partly": True}
    if new.get("uncounted"):
        return {**before, "partly": True}
    out = json.loads(json.dumps(before))
    out["rows"] = int(before.get("rows") or 0) + int(new.get("rows") or 0)
    for col, kinds in (new.get("columns") or {}).items():
        have = out["columns"].setdefault(col, {})
        for kind, got in kinds.items():
            if kind == WORD:
                words = have.setdefault(WORD, {})
                for w, n in got.items():
                    words[w] = words.get(w, 0) + n
            else:
                old = have.get(kind) or {"n": 0, "e": got["e"]}
                have[kind] = {"n": old["n"] + got["n"], "e": old["e"]}
    return out


def record(source_id: str, run_id: str, doc: dict | None, at: str) -> list:
    """None: nothing was asked, and nothing is said rather than something that is not so any more."""
    if doc is None:
        return ["DELETE FROM _pa_cleaned_values WHERE table_name=?", [source_id]]
    return ["INSERT OR REPLACE INTO _pa_cleaned_values VALUES (?,?,?,?)", [source_id, json.dumps(doc, ensure_ascii=False, sort_keys=True), run_id, at]]


def of(cleaned_store, source_id: str) -> dict | None:
    from .onlynew import _row
    r = _row(cleaned_store, "_pa_cleaned_values", "SELECT * FROM _pa_cleaned_values WHERE table_name=?", (source_id,))
    return {**json.loads(r["doc_json"]), "recorded_at": r["recorded_at"]} if r else None


def of_warehouse(warehouse, source_id: str) -> dict | None:
    from ..contracts import kinds as K
    return of(M.storage(warehouse).sibling(K.CLEANED), source_id)


def lines(doc: dict, only=None) -> list:
    """[(stored name, kind, the word or an example, cells)], what is lost first and the most cells first."""
    order, out = list(KINDS), []
    for col, kinds in (doc.get("columns") or {}).items():
        if only is not None and col not in only:
            continue
        for kind, got in kinds.items():
            out += [(col, kind, w, n) for w, n in got.items()] if kind == WORD else [(col, kind, got["e"], got["n"])]
    return sorted(out, key=lambda x: (order.index(x[1]) if x[1] in order else len(order), -x[3], x[0], str(x[2])))


def said(kind: str, was, n: int) -> str:
    """One line in plain words, without the column."""
    from ..dashboard.ui.words import count
    if kind == WORD:
        return f"{count(n, 'value')} “{was}” {'is' if n == 1 else 'are'} read as “no value”"
    text = KINDS[kind]
    if n == 1:
        for a, b in (("have ", "has "), ("were ", "was "), ("are ", "is "), ("held ", "held "), ("their ", "its "), ("them", "it")):
            text = text.replace(a, b)
    return f"{count(n, 'value')} {text}" + (f" (for example “{str(was)[:40]}”)" if was not in (None, "") and kind != "blank" else "")
