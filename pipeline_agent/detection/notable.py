"""Worth knowing (brief X9, C4): what is unusual in a delivery and still valid. Deterministic, from the same
history the limits come from (recent.py): a number of rows inside its limits but further from what is usual, or
from the delivery before, than the source's own ups and downs go; and a value of a column that is the largest or
the smallest of every delivery so far; and a column that may be missing, that the delivery before still filled and
this one does not have: allowed, and the end of something all the same (brief AC, stage 1); and a column no table loads
that comes without values all at once, or stops coming; and, while a source is too new for limits of its own, a column with
more empty values than limits would let pass (brief AC2, stage 2). It is told as one line and is never a finding: no status, no hold, no agent
run, and no count of data faults takes it in. What a check raised about the same thing is not said again here."""
from __future__ import annotations

from .. import roles as ROLES
from . import recent as RC

ROWS_LOW, ROWS_HIGH, VALUE_HIGH, VALUE_LOW = "rows_low", "rows_high", "value_high", "value_low"
STOPPED, UNREAD_EMPTY, UNREAD_STOPPED = "column_stopped", "unread_empty", "unread_stopped"
EMPTIER = "more_empty"
KINDS = {ROWS_LOW: "Fewer rows than usual", ROWS_HIGH: "More rows than usual",
         VALUE_HIGH: "The largest value so far", VALUE_LOW: "The smallest value so far",
         STOPPED: "A column stopped coming", UNREAD_EMPTY: "A column no table uses lost its values",
         UNREAD_STOPPED: "A column no table uses stopped coming", EMPTIER: "More empty values than so far"}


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
        if more := _emptier(spec, ctx, p, raised):
            out[(EMPTIER, "")] = {"kind": EMPTIER, "column": "", "file": rel, "columns": list(more), "shares": more}
        for kind, cols in _unread(spec, ctx, p, raised).items():
            if cols:
                out[(kind, "")] = {"kind": kind, "column": "", "file": rel, **cols}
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


def _emptier(spec, ctx, p, raised) -> dict:
    """{column: [share of empty values in the delivery before, now]}: no limits are learned for it yet, and more is empty than
    the usual margin over every delivery so far. A finding begins further out (``previous``); a source that delivers four
    times a year would otherwise say nothing of it for two years."""
    from .checks.volume_nulls import learned_value, null_threshold
    if not p.row_count:
        return {}
    cfg, out = ctx.cfg(spec), {}
    was = [f["nulls"] for _, f, _ in RC.before(spec, ctx, p.rel) if f.get("nulls")]
    learned, _ = learned_value(cfg, spec, "null_rates")
    for c in p.columns:
        shares = [f[c] for f in was if c in f]
        if c not in spec.expected_schema or not shares or c in ((learned or {}).get("rates") or {}) or f"nulls.spike:{c}" in raised or RC.band(
                ctx, spec, "nulls", f"nulls.spike:{c}", p.rel, lambda f, c=c: (f.get("nulls") or {}).get(c), 0,
                spec.null_tolerance.get(c, cfg["nulls"]["abs_delta"])) is not None:
            continue
        now = p.null_counts.get(c, 0) / p.row_count
        if now > null_threshold(max(shares), p.row_count, cfg, spec, c):
            out[c] = [shares[-1], now]
    return out


def _unread(spec, ctx, p, raised) -> dict:
    """The columns no table loads that break from every delivery before this one: far more of their values are empty, or the
    column is not there any more. Said once: the delivery after it has this one before it."""
    was, cfg = [f for _, f, _ in RC.before(spec, ctx, p.rel)], ctx.cfg(spec)
    if not was or not p.row_count or "schema.columns_changed" in raised:
        return {}
    empty, gone = {}, []
    for c, last in (was[-1].get("beside") or {}).items():
        shares = [f["beside"][c] for f in was if c in (f.get("beside") or {})]
        if c in spec.expected_schema or last == 1:
            continue
        if c not in p.columns:
            gone.append(c)
            continue
        now, top = p.null_counts.get(c, 0) / p.row_count, max(shares)
        noise = cfg["nulls"]["z"] * (top * (1 - top) / p.row_count) ** 0.5
        if now > top and (now > top + max(cfg["previous"]["null_points"], noise) or now == 1 and top ** p.row_count < cfg["previous"]["chance"]):
            empty[c] = [last, now]
    return {UNREAD_EMPTY: {"columns": list(empty), "shares": empty} if empty else {},
            UNREAD_STOPPED: {"columns": gone} if gone else {}}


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
