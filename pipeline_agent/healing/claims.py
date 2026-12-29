"""What a fix says it changes, and what is held against it (brief X9, A2 and A3).

A source is read by several tables, and one fix answers for all of them. The agent states in decision.json,
per table, which columns the fix adds and which columns get other values:

    "tables": {"<pipeline id>": {"columns_added": ["..."], "columns_changed": ["..."]}}

Nothing here trusts that statement: each table is built from the same files as it is and with the fix, and
the difference must be exactly what was stated. A table that is not named must stay the same, row for row. A
person who presses "Load it" chooses the tables themselves; a chosen table must gain the column."""
from __future__ import annotations

from pathlib import Path

from . import triage as T

EMPTY = {"columns_added": [], "columns_changed": []}


def stated(decision: dict | None) -> dict | None:
    """None when the agent stated nothing at all; else {pipeline id: {"columns_added": [...], "columns_changed": [...]}} as the agent wrote it (anything that
    is not of that form is left out, so what it would have allowed is not allowed)."""
    out = {}
    tables = (decision or {}).get("tables")
    if tables is None:
        return None
    for pid, c in (tables.items() if isinstance(tables, dict) else ()):
        if isinstance(c, dict):
            out[str(pid)] = {k: [str(x) for x in c.get(k) or []] if isinstance(c.get(k) or [], list) else [] for k in EMPTY}
    return out


def warnings(decision: dict | None) -> list:
    got = (decision or {}).get("warnings") or []
    return [" ".join(str(x).split()) for x in ([got] if isinstance(got, str) else got if isinstance(got, list) else [])
            if str(x).strip()]


def decisions(decision: dict | None) -> list:
    """What only the owner can decide, as the agent wrote it."""
    return warnings({"warnings": (decision or {}).get("decisions")})


def chosen(case) -> list:
    """The tables a person chose for a new column when they pressed "Load it" (nothing: none was named)."""
    out: list = []
    for t in case.targets or [case.incident]:
        for pid in t.get("instruction_tables") or []:
            if pid not in out:
                out.append(pid)
    return out


def against(before_db: Path, after_db: Path, table: str, ignore=(), claim: dict | None = None,
            any_new: bool = False) -> dict:
    """Is the difference between two builds of a table exactly the claimed one? {"ok", "why", "equal", "missing",
    "unsaid", "gone", "lost", "new", "columns_added"}. ``any_new``: a person chose this table for a new column, so
    a column more is what they asked for, whatever it is called (the column proof judges what it holds)."""
    a, b = T.table_rows(before_db, table, ignore), T.table_rows(after_db, table, ignore)
    if a is None or b is None:
        return {"ok": False, "equal": False, "why": f"the table {table} was not built " + ("as it is" if a is None else "with the change")}
    claim = {**EMPTY, **(claim or {})}
    extra, gone = [c for c in b[0] if c not in a[0]], [c for c in a[0] if c not in b[0]]
    low = {str(c).lower() for c in claim["columns_added"]}
    unsaid = [] if any_new else [c for c in extra if c.lower() not in low]
    missing = [c for c in claim["columns_added"] if c.lower() not in {x.lower() for x in b[0]}]
    free = {str(c).lower() for c in claim["columns_changed"]}
    keep = [c for c in a[0] if c in b[0] and c.lower() not in free]
    ia, ib = [a[0].index(c) for c in keep], [b[0].index(c) for c in keep]
    lost, new = T.unmatched([tuple(r[i] for i in ia) for r in a[1]], [tuple(r[i] for i in ib) for r in b[1]])
    rec = {"equal": not (extra or gone or lost or new), "rows_a": len(a[1]), "rows_b": len(b[1]), "columns_added": extra,
           "missing": missing, "unsaid": unsaid, "gone": gone, "lost": len(lost), "new": len(new),
           "only_in_a": len(lost), "only_in_b": len(new)}
    bad = ([f"it has the column(s) {', '.join(unsaid)}, which the fix did not say it adds"] if unsaid else []) \
        + ([f"it does not have the column(s) {', '.join(missing)}, which the fix says it adds"] if missing else []) \
        + ([f"it loses the column(s) {', '.join(gone)}"] if gone else []) \
        + ([f"{len(lost)} row(s) it has now would be gone or hold other values, and {len(new)} would be new"] if lost or new else [])
    added = [c for c in extra if c not in unsaid]
    return {**rec, "ok": not bad, "why": f"its table {table} differs from what was said: " + "; ".join(bad) if bad else
            "the same table with and without the change" if rec["equal"] else
            (f"its table {table} gains " + ", ".join(added) if added else f"its table {table} has the stated new values")
            + (" as said" if not any_new else "") + ", and every other value stays as it is"}
