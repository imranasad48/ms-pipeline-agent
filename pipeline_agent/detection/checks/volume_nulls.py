"""Volume/null family: row counts and per-column null rates vs values learned from the history
(`pa learn`). Without a usable learned value the check is warming up (detection/status.py)."""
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
            if nb is None and col not in baselines:
                continue
            judged = True
            base = min(max(nb.base_hi, 0.0), 1.0) if nb is not None else baselines[col]
            thr = max(null_threshold(base, p.row_count, cfg, spec, col), nb.hi if nb is not None else 0.0)
            rate = p.null_counts.get(col, 0) / p.row_count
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
            {"baseline_null_rate": round(base, 6), "max_null_rate": round(thr, 4)},
            {"files_affected": len(per_file), "per_file": per_file,
             "row_rule": {"rule": "null", "column": col}}, list(per_file)))
    return findings
