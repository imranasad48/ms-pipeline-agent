"""Series family: per-entity time series (contract ``series: {entity_column, time_column,
value_columns}``) -- reporting gaps and flat-lined values.

Cadence: the reporting interval is learned per source from the history (`pa learn`). An entity
whose consecutive readings are further apart than ``gap_multiple`` x interval has dropped out.
Entities learned as *always on* (reporting across the whole period in nearly every period) are also
checked at the edges of the period, so an entity missing from the file entirely shows up as silence.
Flatline: ``flatline_min_run`` or more consecutive identical values of a watched value column from
one entity. Until the interval is learned the family is warming up (detection/status.py).
"""
from __future__ import annotations

import datetime as dt
from collections import defaultdict

from ... import roles as ROLES
from ..manifest import SourceSpec
from ..readers import FileProfile
from ..status import learned_value
from .common import emit, parse_ts
from .context import Context


def check_series(spec: SourceSpec, profiles: list[FileProfile], ctx: Context) -> list:
    if not spec.series:
        return []
    cfg = ctx.cfg(spec)
    scfg = cfg["series"]
    learned, _ = learned_value(cfg, spec, "series")
    if learned is None:
        ctx.stats.evaluate("warming_up:series")
        return []
    interval = learned["interval_minutes"]
    limit = dt.timedelta(minutes=interval * scfg["gap_multiple"])
    always_on = set(learned.get("always_on_entities", []))
    ent_col, time_col = spec.series["entity_column"], spec.series["time_column"]
    # only a measurement can be stuck: the reading of a meter may stand still for hours
    value_cols = [c for c in spec.series.get("value_columns") or [] if ROLES.can_be_stuck(cfg, spec, c)]
    min_run = scfg["flatline_min_run"]
    gaps, flats = {}, defaultdict(dict)
    for p in profiles:
        if not p.readable or not p.records or p.slot.start is None:
            continue
        per_ent: dict = defaultdict(list)
        for r in p.records:
            t = parse_ts(r.get(time_col))
            if t is not None and r.get(ent_col) is not None:
                per_ent[r[ent_col]].append((t, r))
        for ent in sorted(always_on - set(per_ent), key=str):
            gaps.setdefault(p.rel, {})[ent] = {"no_readings_all_period": True}
        for ent, rows in sorted(per_ent.items(), key=lambda kv: str(kv[0])):
            rows.sort(key=lambda x: x[0])
            ctx.stats.evaluate("series.cadence_gap")
            times = [t for t, _ in rows]
            span = [(a, b) for a, b in zip(times, times[1:])]
            if ent in always_on:
                # the last on-time reading sits one interval before the period end, so measure the
                # closing silence from the moment the *next* reading was due
                span = ([(p.slot.start, times[0])] + span
                        + [(times[-1] + dt.timedelta(minutes=interval), p.slot.end)])
            worst = max(((b - a) for a, b in span), default=dt.timedelta(0))
            ctx.stats.utilisation("series.cadence_gap", worst.total_seconds(), limit.total_seconds())
            if worst > limit:
                a, b = max(span, key=lambda ab: ab[1] - ab[0])
                gaps.setdefault(p.rel, {})[ent] = {
                    "gap_minutes": round(worst.total_seconds() / 60),
                    "from": a.isoformat(), "to": b.isoformat()}
            for col in value_cols:
                ctx.stats.evaluate("series.flatline")
                run = best = 0
                prev = object()
                for _, r in rows:                  # longest run of identical non-null values
                    v = r.get(col)
                    run = run + 1 if (v is not None and v == prev) else 1
                    prev = v
                    best = max(best, run)
                ctx.stats.utilisation("series.flatline", best, min_run)
                if best >= min_run:
                    flats[col].setdefault(p.rel, {})[ent] = {"identical_readings_in_a_row": best}
    out = []
    if gaps:
        out.append(emit(ctx, spec, "series", "series.cadence_gap", "series.cadence_gap", False,
                        {"max_gap_minutes": round(limit.total_seconds() / 60),
                         "interval_minutes": interval},
                        {f: {"entities": d} for f, d in gaps.items()}))
    for col, per_file in sorted(flats.items()):
        out.append(emit(ctx, spec, "series", f"series.flatline:{col}", "series.flatline", False,
                        {"min_run_flagged": min_run, "column": col},
                        {f: {"entities": d} for f, d in per_file.items()},
                        rule={"rule": "frozen_run", "columns": [col], "entity_column": ent_col,
                              "time_column": time_col, "min_run": min_run}))
    return out
