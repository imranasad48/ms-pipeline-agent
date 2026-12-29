"""Out-of-order family, from the contract's ``ordering: {time_column, within_period, sorted}``.

within_period: every timestamp falls inside the file's window -- the window the file itself
declares (JSON reader.window_start_path / window_end_path), else the period its name carries (a
daily file = that day, an hourly page = that hour). sorted: inside one file the time column must
not go backwards (``max_descents`` allowed).
"""
from __future__ import annotations

import datetime as dt

from ..manifest import SourceSpec
from ..readers import FileProfile
from .common import emit, parse_ts
from .context import Context


def _window(p: FileProfile):
    if p.window:
        return p.window
    return p.slot.start, p.slot.end


def check_ordering(spec: SourceSpec, profiles: list[FileProfile], ctx: Context) -> list:
    cfg = ctx.cfg(spec)["out_of_order"]
    if not spec.ordering:
        return []
    col = spec.ordering["time_column"]
    within, ordered = spec.ordering.get("within_period", False), spec.ordering.get("sorted", False)
    slack = dt.timedelta(minutes=cfg["window_slack_minutes"])
    outside, descending = {}, {}
    for p in profiles:
        if not p.readable or not p.records:
            continue
        ctx.stats.evaluate("out_of_order.file")
        times = [parse_ts(r.get(col)) for r in p.records]
        times = [t for t in times if t is not None]
        lo, hi = _window(p) if within else (None, None)
        if lo and hi:
            bad = [t for t in times if t < lo - slack or t >= hi + slack]
            if bad:
                outside[p.rel] = {"outside_window": len(bad), "of": len(times),
                                  "window": [lo.isoformat(), hi.isoformat()],
                                  "example": bad[0].isoformat(),
                                  "minutes_before": round(max((lo - min(bad)).total_seconds() / 60, 0), 3),
                                  "minutes_after": round(max((max(bad) - hi).total_seconds() / 60, 0), 3)}
        descents = sum(b < a for a, b in zip(times, times[1:])) if ordered else 0
        if descents > cfg["max_descents"]:
            descending[p.rel] = {"descents": descents, "of": len(times)}
    out = []
    if outside:
        out.append(emit(ctx, spec, "out_of_order", f"ordering.out_of_window:{col}",
                        "ordering.out_of_window", False,
                        {"within": "declared file window", "slack_minutes": cfg["window_slack_minutes"]},
                        outside, rule={"rule": "misfiled", "column": col}))
    if descending:
        out.append(emit(ctx, spec, "out_of_order", f"ordering.non_monotonic:{col}",
                        "ordering.non_monotonic", False,
                        {"max_descents_per_file": cfg["max_descents"]}, descending,
                        rule={"rule": "order", "column": col}))
    return out
