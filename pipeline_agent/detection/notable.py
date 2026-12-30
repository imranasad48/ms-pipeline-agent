"""Worth knowing (brief X9, C4): what is unusual in a delivery and still valid. Deterministic, from the same
history the limits come from (recent.py): a number of rows inside its limits but further from what is usual, or
from the delivery before, than the source's own ups and downs go; and a value of a column that is the largest or
the smallest of every delivery so far; and a column that may be missing, that the delivery before still filled and
this one does not have: allowed, and the end of something all the same (brief AC, stage 1). It is told as one line and is never a finding: no status, no hold, no agent
run, and no count of data faults takes it in. What a check raised about the same thing is not said again here."""
from __future__ import annotations

from .. import roles as ROLES
from . import recent as RC

ROWS_LOW, ROWS_HIGH, VALUE_HIGH, VALUE_LOW = "rows_low", "rows_high", "value_high", "value_low"
STOPPED = "column_stopped"
KINDS = {ROWS_LOW: "Fewer rows than usual", ROWS_HIGH: "More rows than usual",
         VALUE_HIGH: "The largest value so far", VALUE_LOW: "The smallest value so far",
         STOPPED: "A column stopped coming"}


def of_delivery(spec, ctx, profiles, findings) -> list:
    """[{kind, column, file, ...numbers}] of one period of a source, at most one line per kind and column."""
    raised = {f.check_id for f in findings}
    out: dict = {}
    for p in profiles:
        if not p.readable:
            continue
        rel = p.rel
        if "volume.row_count" not in raised:
            b = RC.bands(ctx, spec, "rows", "volume.row_count", lambda f: f["rows"], RC.min_need(ctx, spec, "rows")).get(rel)
            side = b.notable(p.row_count) if b is not None else None
            if side:
                kind = ROWS_LOW if side == "low" else ROWS_HIGH
                note = {"kind": kind, "column": "", "file": rel, "value": p.row_count, "usual": round(b.usual),
                        "before": None if b.previous is None else round(b.previous), "deliveries": b.periods}
                old = out.get((kind, ""))
                if old is None or abs(note["value"] - note["usual"]) > abs(old["value"] - old["usual"]):
                    out[(kind, "")] = note
        if gone := _stopped(spec, ctx, p):
            out[(STOPPED, "")] = {"kind": STOPPED, "column": "", "file": rel, "columns": gone}
        for col, (kind, value, was, n) in _records(spec, ctx, rel).items():
            if not ROLES.has_range(ctx.cfg(spec), spec, col[0]):
                continue                                        # a new highest number comes with every delivery
            if f"value_range.out_of_bounds:{col[0]}" in raised:
                continue
            old = out.get((kind, col[0]))
            if old is None or (value > old["value"]) == (kind == VALUE_HIGH):
                out[(kind, col[0])] = {"kind": kind, "column": col[0], "file": rel, "value": value, "before": was, "deliveries": n}
    return list(out.values())


def _stopped(spec, ctx, p) -> list:
    """The columns this file may lack and lacks, and the file before it still had with values."""
    from .checks.schema import said_of_columns
    may = said_of_columns(ctx, spec)[0]
    before = None
    for _, _, r, f in RC.history(spec, ctx) if may else ():
        if r == p.rel:
            break
        before = f
    else:
        return []                                               # no file with a place in the history
    had = (before or {}).get("nulls") or {}
    return [c for c in spec.expected_schema if c in may and c not in p.columns and had.get(c, 1) < 1]


def _records(spec, ctx, rel: str) -> dict:
    """{(column, side): (kind, value, the extreme until then, deliveries before)} of one file."""
    k = ("records", spec.fingerprint)
    if k not in ctx.limits:
        seen: dict = {}
        every: dict = {}
        need = RC.min_need(ctx, spec, "low")
        for _, _, r, f in RC.history(spec, ctx):
            for col, (lo, hi) in (f.get("ranges") or {}).items():
                old = seen.get(col)
                if old is not None and old[2] >= need and old[0] != old[1]:        # a column that never moved has no record
                    if hi > old[1]:
                        every.setdefault(r, {})[(col, "high")] = (VALUE_HIGH, hi, old[1], old[2])
                    if lo < old[0]:
                        every.setdefault(r, {})[(col, "low")] = (VALUE_LOW, lo, old[0], old[2])
                seen[col] = (lo, hi, 1) if old is None else (min(lo, old[0]), max(hi, old[1]), old[2] + 1)
        ctx.limits[k] = every
    return ctx.limits[k].get(rel, {})
