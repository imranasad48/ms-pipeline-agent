"""Value-range family: numeric columns outside their bounds.

Only columns the contract lists under ``ranges`` are checked. Per column:
  learn: true   the envelope learned from the history (`pa learn`, robust extremes) widened by
                ``margin`` of the value on each side; a column that never varied has no envelope
                (bounding it would flag the genuine events that set it);
  min/max       declared hard bounds (inclusive), min_exclusive/max_exclusive (exclusive),
                intersected with the learned envelope.
One value outside is enough to trip (``max_violation_rate`` 0): range violations are physically or
commercially impossible values, not noise. A silent unit change shifts every value out of the
envelope.
"""
from __future__ import annotations

from collections import defaultdict

from ... import roles as ROLES
from .. import recent as RC
from ..manifest import SourceSpec
from ..readers import FileProfile
from ..status import column_learned
from .common import as_number, emit
from .context import Context

NUMERIC = ("int64", "float64")


def column_bounds(spec: SourceSpec, col: str, cfg: dict, ctx: Context | None = None, rel: str | None = None):
    """(lo, lo_exclusive, hi, hi_exclusive, origin, learned entry) or None if nothing bounds it."""
    r = spec.ranges.get(col)
    if not r:
        return None
    lo = hi = None
    lo_x = hi_x = False
    origin = []
    learned = None
    if r.get("learn") and ROLES.has_range(cfg, spec, col):
        e, _ = column_learned(cfg, spec, "value_ranges", col)
        m = cfg["value_range"]["margin"]
        followed = _followed(spec, col, ctx, rel, (e or {}).get("periods", 0)) if rel else None
        if followed is not None:
            e = followed
        if e and e["min"] != e["max"]:
            learned = e
            lo, hi = e.get("lo", e["min"] - m * abs(e["min"])), e.get("hi", e["max"] + m * abs(e["max"]))
            origin.append("the deliveries before it" if followed is not None else "learned")
    for key, excl in (("min", False), ("min_exclusive", True)):
        if key in r and (lo is None or r[key] >= lo):
            lo, lo_x = r[key], excl
            origin.append("declared")
    for key, excl in (("max", False), ("max_exclusive", True)):
        if key in r and (hi is None or r[key] <= hi):
            hi, hi_x = r[key], excl
            origin.append("declared")
    if lo is None and hi is None:
        return None
    return lo, lo_x, hi, hi_x, "+".join(dict.fromkeys(origin)), learned


def _followed(spec, col: str, ctx, rel: str, periods: int) -> dict | None:
    """The envelope from the deliveries before this file (recent.py): {min, max, lo, hi}, or None."""
    cid = f"value_range.out_of_bounds:{col}"
    got = [RC.band(ctx, spec, side, cid, rel, lambda f, i=i: (f.get("ranges") or {}).get(col, (None, None))[i], periods)
           for i, side in ((0, "low"), (1, "high"))]
    if None in got:
        return None
    return {"min": got[0].base_lo, "max": got[1].base_hi, "lo": got[0].lo, "hi": got[1].hi}


def _outside(v: float, lo, lo_x, hi, hi_x) -> bool:
    return ((lo is not None and (v < lo or (lo_x and v == lo)))
            or (hi is not None and (v > hi or (hi_x and v == hi))))


def check_value_range(spec: SourceSpec, profiles: list[FileProfile], ctx: Context) -> list:
    cfg = ctx.cfg(spec)
    max_rate = cfg["value_range"]["max_violation_rate"]
    bounds, per = {}, {}
    for c in spec.ranges:
        for p in profiles:
            if p.readable and p.records and (b := column_bounds(spec, c, cfg, ctx, p.rel)):
                per[c, p.rel] = b
                bounds.setdefault(c, b)
        if c not in bounds:
            e, _ = column_learned(cfg, spec, "value_ranges", c)
            ctx.stats.evaluate("value_range.constant_column" if e and e["min"] == e["max"]
                               else "warming_up:value_range")
    hits: dict = defaultdict(dict)
    for p in profiles:
        if not p.readable or not p.records:
            continue
        for col in bounds:
            if col not in p.columns or (col, p.rel) not in per:
                continue
            lo, lo_x, hi, hi_x, _, learned = per[col, p.rel]
            ctx.stats.evaluate("value_range.column")
            n = bad = 0
            examples = []
            worst, lowest, highest = 0.0, float("inf"), float("-inf")
            for r in p.records:
                v = as_number(r.get(col))
                if v is None:
                    continue
                n += 1
                if _outside(v, lo, lo_x, hi, hi_x):
                    bad += 1
                    lowest, highest = min(lowest, v), max(highest, v)
                    if len(examples) < 3:
                        examples.append(v)
                elif learned:
                    # share of the widening margin consumed (0 = inside the learned envelope,
                    # 1.0 = on the trip point)
                    if v > learned["max"] and hi > learned["max"]:
                        worst = max(worst, (v - learned["max"]) / (hi - learned["max"]))
                    elif v < learned["min"] and learned["min"] > lo:
                        worst = max(worst, (learned["min"] - v) / (learned["min"] - lo))
            if n and bad / n > max_rate:
                bounds[col] = per[col, p.rel]            # the limits the finding is reported against
                hits[col][p.rel] = {"out_of_bounds": bad, "of": n, "examples": examples, "lowest": lowest, "highest": highest}
            elif learned:
                ctx.stats.utilisation("value_range(margin used)", worst, 1.0)

    def expected(col):
        lo, lo_x, hi, hi_x, origin, _ = bounds[col]
        out = {"min": lo, "max": hi, "derived_from": origin}
        if lo_x:
            out["min_exclusive"] = True
        if hi_x:
            out["max_exclusive"] = True
        return out

    def row_rule(col):
        lo, lo_x, hi, hi_x, _, _ = bounds[col]
        rule = {"rule": "out_of_range", "column": col}
        if lo is not None:
            rule["min_exclusive" if lo_x else "min"] = lo
        if hi is not None:
            rule["max_exclusive" if hi_x else "max"] = hi
        return rule

    return [emit(ctx, spec, "value_range", f"value_range.out_of_bounds:{col}",
                 "value_range.out_of_bounds", col in spec.key_columns, expected(col), per_file,
                 rule=row_rule(col))
            for col, per_file in sorted(hits.items())]
