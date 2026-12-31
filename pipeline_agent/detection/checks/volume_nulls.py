"""Volume/null family: row counts and per-column null rates vs values learned from the history
(`pa learn`). Without a usable learned value the check is warming up (detection/status.py).

A limit needs a history; what is obvious does not (brief AC2, stage 2). From the second delivery on each one is put
beside the ones before it (``rows_break``, ``null_break``): a column that had values and is empty in every row is told
at any time, a number of rows or a share of empty values that breaks from all before it while no limits are learned."""
from __future__ import annotations

import math
from collections import defaultdict

from .. import recent as RC
from ..config import resolve_severity
from ..incidents import Finding
from ..manifest import SourceSpec
from ..readers import FileProfile
from ..status import learned_value
from .context import Context


def row_count_band(spec: SourceSpec, cfg: dict) -> tuple[int, int] | None:
    """Allowed rows per file: the learned [min,max] widened by margin and slack (None: warming up)."""
    vcfg = cfg["volume"]
    learned, _ = learned_value(cfg, spec, "row_count")
    if not learned:
        return None
    lo, hi = learned["min"], learned["max"]
    slack = vcfg["row_count_abs_slack"]
    return (max(0, math.floor(lo * (1 - vcfg["row_count_margin"])) - slack),
            math.ceil(hi * (1 + vcfg["row_count_margin"])) + slack)


def band_for(spec: SourceSpec, ctx: Context, rel: str) -> tuple:
    """(lo, hi, basis) for one file: from the deliveries before it, else the learned values."""
    cfg = ctx.cfg(spec)
    learned, _ = learned_value(cfg, spec, "row_count")
    b = RC.band(ctx, spec, "rows", "volume.row_count", rel, lambda f: f["rows"], (learned or {}).get("periods", 0))
    if b is not None:
        return max(0, math.floor(b.lo)), math.ceil(b.hi), b
    band = row_count_band(spec, cfg)
    return (*band, None) if band else (None, None, None)


def null_threshold(baseline: float, n: int, cfg: dict, spec: SourceSpec, col: str) -> float:
    """Highest acceptable null rate for a file of n rows (contract null_tolerance wins)."""
    ncfg = cfg["nulls"]
    delta = spec.null_tolerance.get(col, ncfg["abs_delta"])
    stderr = math.sqrt(baseline * (1 - baseline) / n) if n else 0.0
    return baseline + max(delta, ncfg["z"] * stderr)


def _said(spec: SourceSpec, ctx: Context, p: FileProfile, check_id: str) -> bool:
    """Did somebody say about this very delivery that it is right?"""
    return p.rel.split("#", 1)[0] in RC.accepted(ctx, spec, check_id)


def rows_break(spec: SourceSpec, ctx: Context, p: FileProfile) -> tuple | None:
    """(fewest, most, rows of the delivery before) when the number of rows breaks from every delivery so far; an hour is put
    beside the same hour of the days before."""
    was = [(f["rows"], hour) for _, f, hour in RC.before(spec, ctx, p.rel)]
    mine = p.slot.start.hour if spec.cadence == "hourly" and p.slot.start else None
    was = [n for n, hour in was if hour == mine]
    if not was or not p.row_count or _said(spec, ctx, p, "volume.row_count"):
        return None                                            # a file without rows has a finding of its own (freshness)
    cfg, n = ctx.cfg(spec), p.row_count
    lo, hi = min(was) / cfg["previous"]["rows_times"], max(was) * cfg["previous"]["rows_times"]
    near = min(was) if n < lo else max(was)
    if lo <= n <= hi or abs(n - near) <= cfg["nulls"]["z"] * math.sqrt(n + near) + cfg["volume"]["row_count_abs_slack"]:
        return None                                            # small numbers differ that much by chance
    return max(0, math.floor(lo)), math.ceil(hi), was[-1]


def null_break(spec: SourceSpec, ctx: Context, p: FileProfile, col: str, limits: bool) -> tuple | None:
    """(share of empty values before, the most that passes) when a column breaks from the deliveries so far. ``limits``: its
    learned limits judge it, and only what is empty in every row is looked at here."""
    cfg, cid = ctx.cfg(spec), f"nulls.spike:{col}"
    was = [(r, f["nulls"][col]) for r, f, _ in RC.before(spec, ctx, p.rel) if col in (f.get("nulls") or {})]
    had, rate, said = [x for _, x in was if x < 1], p.null_counts.get(col, 0) / p.row_count, spec.null_tolerance.get(col, 0.0)
    if not had or rate <= said or _said(spec, ctx, p, cid):
        return None
    if rate == 1:
        bare = [r.split("#", 1)[0] for r, x in was if x == 1]
        if len(bare) >= cfg["limits"]["ordinary_min"] or set(bare) & RC.accepted(ctx, spec, cid):
            return None                                        # it is so now and then, or somebody said that it may be
        return (had[-1], max(had)) if max(had) ** p.row_count < cfg["previous"]["chance"] else None
    top = max(x for _, x in was)
    most = null_threshold(top, p.row_count, {"nulls": {**cfg["nulls"], "abs_delta": cfg["previous"]["null_points"]}}, spec, col)
    return (had[-1], most) if not limits and rate > most else None


def check_volume_nulls(spec: SourceSpec, profiles: list[FileProfile],
                       ctx: Context) -> list[Finding]:
    """One finding per out-of-band row count and per column with a null-rate spike."""
    cfg = ctx.cfg(spec)
    limits = {p.rel: band_for(spec, ctx, p.rel) for p in profiles if p.readable}
    if limits and all(b[0] is None for b in limits.values()):
        ctx.stats.evaluate("warming_up:volume.row_count")
    lo = hi = usual = None
    nulls, _ = learned_value(cfg, spec, "null_rates")
    baselines = nulls["rates"] if nulls else {}
    judged = False
    row_hits = {}
    null_hits = defaultdict(dict)
    thresholds = {}
    for p in profiles:
        if not p.readable:
            continue
        a, z, b = limits[p.rel]
        if a is None and (off := rows_break(spec, ctx, p)):
            row_hits[p.rel] = p.row_count
            lo, hi, usual = off
        if a is not None:
            ctx.stats.evaluate("volume.row_count")
            if p.row_count < a or p.row_count > z:
                row_hits[p.rel] = p.row_count
                lo, hi, usual = a, z, round(b.usual) if b is not None else None
            else:
                ctx.stats.utilisation("volume.row_count(hi)", p.row_count, z)
                if a > 0:
                    ctx.stats.utilisation("volume.row_count(lo)", a, max(p.row_count, 1))
        if not p.row_count:
            continue
        for col in p.columns:
            if col not in spec.expected_schema:
                continue
            nb = RC.band(ctx, spec, "nulls", f"nulls.spike:{col}", p.rel, lambda f, col=col: (f.get("nulls") or {}).get(col),
                         nulls["periods"] if col in baselines else 0,
                         spec.null_tolerance.get(col, cfg["nulls"]["abs_delta"]))
            known = nb is not None or col in baselines
            rate = p.null_counts.get(col, 0) / p.row_count
            if off := null_break(spec, ctx, p, col, known):
                null_hits[col][p.rel] = {"null_rate": round(rate, 4), "rows": p.row_count}
                thresholds[col] = off
            if not known:
                continue
            judged = True
            base = min(max(nb.base_hi, 0.0), 1.0) if nb is not None else baselines[col]
            thr = max(null_threshold(base, p.row_count, cfg, spec, col), nb.hi if nb is not None else 0.0)
            ctx.stats.evaluate("nulls.spike")
            if rate > thr:
                null_hits[col][p.rel] = {"null_rate": round(rate, 4), "rows": p.row_count}
                thresholds[col] = (base, thr)
            elif thr > base:
                ctx.stats.utilisation("nulls.spike", max(rate - base, 0.0), thr - base)

    if not judged and any(p.readable and p.row_count for p in profiles):
        ctx.stats.evaluate("warming_up:nulls.spike")
    findings = []
    if row_hits:
        ctx.stats.fire("volume.row_count")
        findings.append(Finding(
            spec.source_id, "volume.row_count", "volume_nulls",
            resolve_severity(cfg, "volume.row_count"),
            {"rows_per_file": {"min": lo, "max": hi}, **({"usual_rows": usual} if usual is not None else {})},
            {"files_affected": len(row_hits), "per_file_rows": row_hits}, list(row_hits)))
    for col, per_file in sorted(null_hits.items()):
        base, thr = thresholds[col]
        ctx.stats.fire("nulls.spike")
        findings.append(Finding(
            spec.source_id, f"nulls.spike:{col}", "volume_nulls",
            resolve_severity(cfg, "nulls.spike", col in spec.key_columns),
            {"baseline_null_rate": round(base, 6), "max_null_rate": min(round(thr, 4), 0.9999)},
            {"files_affected": len(per_file), "per_file": per_file,
             "row_rule": {"rule": "null", "column": col}}, list(per_file)))
    return findings
