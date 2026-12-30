"""`pa learn`: every learned value, from the workspace's own data history -- which may contain bad
periods (there is no clean copy). One file per source, <workspace>/learned/<source_id>.yaml, with
provenance (data root, date span, periods read, method) for each value.

A *period* is one readable expected file (an hour's page for an hourly source, a day's file, a
week's sheet); a static source has exactly one. Each value records how many periods it was learned
from; a check that uses it stays "warming up" below ``learning.min_periods`` (detection/status.py).

Estimators and how much contamination each tolerates (thresholds in config.yaml `learning:`):

row_count       per-period row counts -> robust extremes: on a signed log1p scale, periods beyond
                median - fence_k x sd_low or median + fence_k x sd_high are set aside as
                contamination; the band is [min, max] of the rest. sd_low / sd_high = 1.4826 x the
                median distance to the median of the periods below / above it (a double MAD, so a
                skewed history -- quiet weekends, a long tail -- keeps its genuine tail periods),
                each floored at fence_min_scale and, for counts, at 1/sqrt(median count + 1) (a
                count's own sampling noise, which dominates for sources of a few rows per file).
                Tolerates contamination on one side in fewer than
                a quarter of all periods (half of that side) when it lies outside the fence (with
                the defaults: a factor of about e^(6 x 0.05) = 1.35 or more away from the typical
                period, further when the history itself varies more); contamination inside the
                fence widens the band at most to the fence.
value_ranges    the same robust extremes, applied to the per-period minimum (lower bound) and the
                per-period maximum (upper bound) of each `ranges: {learn: true}` column. Same
                tolerance: a unit change, sentinel values or a sign flip in under half the periods is
                set aside; a shift smaller than the fence widens the envelope.
null_rates      median over periods of each column's null rate. Tolerates up to half the periods
                having any null rate at all.
closed_sets     a value joins the set only if seen in >= closed_set_min_periods periods (default 2):
                a bad value that occurs in a single period (a typo, an orphan id) is never learned;
                one recurring in two or more periods is. The set counts as closed only if at most
                closed_set_max_new_share of its values first appeared in the last third of the
                history; otherwise it is still growing and the check does not apply.
series          reporting interval = median of every entity's consecutive timestamp gaps (tolerates
                up to half the gaps being wrong); always-on entities = those reporting across the
                whole period in >= always_on_share of periods (tolerates dropouts in up to 1 - that
                share of the periods, default 10%).
text_hygiene    per text column (checks/hygiene.py): the largest per-period share of values with
                whitespace around them, on the same fence (per thousand values), so a padded period
                among clean ones is set aside, not learned. A column has a vocabulary when at most
                vocabulary_max_values values recur (seen in >= closed_set_min_periods periods) and
                make up >= vocabulary_min_coverage of everything it held; identifiers and free text
                have none. With a vocabulary: the largest share of values that are a known value
                written in another case, spacing or separators.
unchanged_runs  snapshot sources: the longest run of consecutive periods with identical content.
                No tolerance: a stale stretch in the history raises it (used only when the contract
                says max_unchanged_periods: learned).
"""
from __future__ import annotations

import datetime as dt
import math
import statistics
from collections import defaultdict
from pathlib import Path

import yaml

from .checks.common import as_number, parse_ts
from .. import roles as ROLES
from .readers import CONTENT_FORMATS, cached_profile
from .schedule import due_dates, expected_files

METHODS = {
    "roles": "from each column's type and values, file by file (roles.py)",
    "nested": "columns whose values are nested (a group or a list) in every row of almost every file",
    "beside": "delivered columns the contract does not name, there from the first file on and in almost every file",
    "row_count": "robust extremes of per-period row counts (median/MAD fence on signed log1p)",
    "value_ranges": "robust extremes of per-period minima and maxima (median/MAD fence on signed log1p)",
    "null_rates": "median of per-period null rates",
    "closed_sets": "values seen in >= closed_set_min_periods periods; closed if few values are new late",
    "series": "median gap between an entity's readings; always-on = whole-period coverage in most periods",
    "unchanged_runs": "longest run of consecutive periods with identical content",
    "text_hygiene": "per text column: largest per-period share of padded values (contaminated periods set "
                    "aside); a vocabulary when few values recur and cover the column, with the largest "
                    "share of values written differently from it",
}


def _slog(x: float) -> float:
    return math.copysign(math.log1p(abs(x)), x)


def robust_extremes(values: list, k: float, floor: float) -> tuple:
    """(lo, hi, excluded indexes) of ``values`` after setting aside fence outliers: a double MAD
    fence on the signed log1p scale, one spread per side of the median (module doc)."""
    if not values:
        return None, None, []
    ys = [_slog(v) for v in values]
    med = statistics.median(ys)
    low = max(1.4826 * statistics.median([med - y for y in ys if y <= med]), floor)
    high = max(1.4826 * statistics.median([y - med for y in ys if y >= med]), floor)
    keep = [i for i, y in enumerate(ys) if med - k * low <= y <= med + k * high]
    kept = [values[i] for i in keep]
    excluded = [i for i in range(len(values)) if i not in set(keep)]
    return min(kept), max(kept), excluded


def learning_dates(spec, data_root: Path, cache: dict | None = None) -> list:
    """Business dates to profile for a source: every due date with a file (static: one date)."""
    if not spec.dated:
        return [dt.date.today()]
    return due_dates(spec, data_root, cache)


def _num(v: float):
    return round(v, 6) if isinstance(v, float) else v


def learn_source(spec, ctx, dates=None, exclude=(), refers=()) -> dict:
    """The learned document for one source (no I/O besides reading its files). ``exclude``: source
    periods (as the runtime names them: a day, an ISO week) with a confirmed incident; they are
    left out, so a period a human confirmed as bad is never learned as normal."""
    from .watch import period_key
    exclude = set(exclude or ())
    lcfg = ctx.config["learning"]
    k, floor = lcfg["fence_k"], lcfg["fence_min_scale"]
    tokens = ctx.config["nulls"]["null_tokens"]
    dates = list(dates) if dates is not None else learning_dates(spec, ctx.data_root, ctx.cache)
    periods: list = []                          # (date, profile) of readable files
    expected = 0
    excluded = sorted({period_key(spec, d) for d in dates} & exclude) if spec.dated else []
    for d in dates:
        if spec.dated and period_key(spec, d) in exclude:
            continue
        for slot in expected_files(spec, d, ctx.data_root, cache=ctx.cache):
            expected += 1
            p = cached_profile(slot, spec, tokens, ctx.cache)
            if p.readable:
                periods.append((d, p))
    used = [d for d, _ in periods]
    doc: dict = {
        "source_id": spec.source_id,
        "contract_fingerprint": spec.fingerprint,
        "learned_at": dt.datetime.now().isoformat(timespec="seconds"),
        "provenance": {
            "data_root": str(ctx.data_root),
            # an undated (static) source has no history: its one period is the file as it is now
            "date_span": ([min(used).isoformat(), max(used).isoformat()] if used and spec.dated
                          else None),
            "business_dates": len(set(used)) if spec.dated else 0,
            "periods_expected": expected,
            "periods_read": len(periods),
            "unreadable_or_missing": expected - len(periods),
            **({"excluded_confirmed_incident_periods": excluded} if excluded else {}),
        },
        "values": {},
    }
    if not spec.dated and periods:
        prof = periods[0][1]
        doc["provenance"]["static_file"] = prof.rel
        if prof.mtime is not None:
            doc["provenance"]["file_modified"] = prof.mtime.isoformat(timespec="seconds")
    if spec.format not in CONTENT_FORMATS or not periods:
        return doc
    vals = doc["values"]
    rels = [p.rel for _, p in periods]

    # ---- what each column is (roles.py)
    vals["roles"] = {"columns": ROLES.learned(spec, [p for _, p in periods if p.row_count], ctx.config, refers),
                     "periods": len(periods), "method": METHODS["roles"]}

    # ---- columns that hold nested values: the contract calls them text, as the raw layer keeps them
    held: dict = defaultdict(list)
    for _, p in periods:
        for col, b in p.bad_values.items():
            if b["non_null"] and spec.expected_schema.get(col) == "string":
                held[col].append(b.get("nested", 0) == b["non_null"])
    nested = {c: {"periods": len(h)} for c, h in sorted(held.items()) if sum(h) >= lcfg["always_on_share"] * len(h)}
    if nested:
        vals["nested"] = {"columns": nested, "periods": len(periods), "method": METHODS["nested"]}

    # ---- delivered columns the contract does not name although they were there from the first file on
    files = [set(p.columns) for _, p in periods if p.columns]
    beside = {c: {"periods": len(files)} for c in sorted(files[0] - set(spec.expected_schema), key=str)
              if sum(c in f for f in files) >= lcfg["always_on_share"] * len(files)} if files else {}
    if beside:
        vals["beside"] = {"columns": beside, "periods": len(periods), "method": METHODS["beside"]}

    # ---- row counts
    counts = [p.row_count for _, p in periods]
    # a count carries its own sampling noise (Poisson-like: sd of log n ~ 1/sqrt(n)); a source of
    # a few rows per file must not have its ordinary 1-row and 3-row files fenced out
    count_floor = max(floor, 1 / math.sqrt(statistics.median(counts) + 1))
    lo, hi, ex = robust_extremes(counts, k, count_floor)
    vals["row_count"] = {"min": lo, "max": hi, "periods": len(counts),
                         "set_aside": [rels[i] for i in ex], "method": METHODS["row_count"]}

    # ---- null rates (files with rows)
    rates: dict = defaultdict(list)
    for _, p in periods:
        if p.row_count:
            for col in spec.expected_schema:
                if col in p.columns:
                    rates[col].append(p.null_counts.get(col, 0) / p.row_count)
    if rates:
        n = max(len(v) for v in rates.values())
        vals["null_rates"] = {"rates": {c: _num(statistics.median(v)) for c, v in sorted(rates.items())},
                              "periods": n, "method": METHODS["null_rates"]}

    # ---- value ranges
    learn_cols = [c for c, r in spec.ranges.items() if r.get("learn")]
    if learn_cols:
        out = {}
        for col in learn_cols:
            mins, maxs, where = [], [], []
            for _, p in periods:
                xs = [x for r in p.records if (x := as_number(r.get(col))) is not None]
                if xs:
                    mins.append(min(xs))
                    maxs.append(max(xs))
                    where.append(p.rel)
            if not mins:
                continue
            lo, _, ex_lo = robust_extremes(mins, k, floor)
            _, hi, ex_hi = robust_extremes(maxs, k, floor)
            # only periods beyond the outer side would have widened the envelope: a period whose
            # maximum is unusually LOW is fenced out of the maxima but never moves the upper bound
            aside = [i for i in ex_lo if mins[i] < lo] + [i for i in ex_hi if maxs[i] > hi]
            out[col] = {"min": _num(lo), "max": _num(hi), "periods": len(mins),
                        "set_aside": sorted({where[i] for i in aside})}
        vals["value_ranges"] = {"columns": out, "method": METHODS["value_ranges"]}

    # ---- closed value sets
    if spec.closed_sets:
        min_seen = 1 if not spec.dated else lcfg["closed_set_min_periods"]
        out = {}
        for col in spec.closed_sets:
            seen: dict = defaultdict(int)
            first: dict = {}
            for i, (_, p) in enumerate(periods):
                for v in {r.get(col) for r in p.records if r.get(col) not in (None, "")}:
                    seen[v] += 1
                    first.setdefault(v, i)
            values = sorted((v for v, n in seen.items() if n >= min_seen), key=str)
            late = [v for v in values if first[v] >= len(periods) * 2 / 3] if spec.dated else []
            share = len(late) / len(values) if values else 0.0
            out[col] = {"values": values, "closed": bool(values) and share <= lcfg["closed_set_max_new_share"],
                        "new_in_last_third": len(late), "dropped_rare": len(seen) - len(values),
                        "periods": len(periods)}
        vals["closed_sets"] = {"columns": out, "method": METHODS["closed_sets"]}

    # ---- how text values are written (checks/hygiene.py)
    from .checks.hygiene import Known, is_padded, text_columns, text_values
    out = {}
    min_seen = 1 if not spec.dated else lcfg["closed_set_min_periods"]
    for col in text_columns(spec):
        per = [(p.rel, text_values(p.records, col, tokens)) for _, p in periods]
        per = [(rel, tv) for rel, tv in per if tv]
        if not per:
            continue

        def top(rates: list) -> tuple:
            # the fence works on counts; shares are judged per thousand values
            _, hi, ex = robust_extremes([r * 1000 for r in rates], k, floor)
            return _num(hi / 1000), [per[i][0] for i in ex if rates[i] * 1000 > hi]

        rate, aside = top([sum(map(is_padded, tv)) / len(tv) for _, tv in per])
        entry = {"padded_rate": rate, "periods": len(per), "set_aside": aside}
        seen: dict = defaultdict(int)
        total = 0
        occurrences: dict = defaultdict(int)
        for _, tv in per:
            total += len(tv)
            for v in tv:
                occurrences[v.strip()] += 1
            for v in {v.strip() for v in tv}:
                seen[v] += 1
        known = sorted(v for v, n in seen.items() if n >= min_seen)
        covered = sum(occurrences[v] for v in known) / total
        if known and len(known) <= lcfg["vocabulary_max_values"] and covered >= lcfg["vocabulary_min_coverage"]:
            kn = Known(known)
            drift = []
            for _, tv in per:
                d, _ = kn.classify(tv, 10 ** 9)
                drift.append(sum(1 for v in tv if v.strip() in d) / len(tv))
            rate, aside = top(drift)
            entry.update(known=known, drift_rate=rate, drift_set_aside=aside)
        out[col] = entry
    if out:
        vals["text_hygiene"] = {"columns": out, "method": METHODS["text_hygiene"]}

    # ---- series behaviour
    if spec.series:
        ent, tcol = spec.series["entity_column"], spec.series["time_column"]
        gaps, edges, days = [], defaultdict(list), 0
        for _, p in periods:
            if p.slot.start is None:
                continue
            days += 1
            per: dict = defaultdict(list)
            for r in p.records:
                t = parse_ts(r.get(tcol))
                if t is not None and r.get(ent) is not None:
                    per[r[ent]].append(t)
            for e, ts in per.items():
                ts.sort()
                gaps.extend((b - a).total_seconds() / 60 for a, b in zip(ts, ts[1:]))
                edges[e].append(((ts[0] - p.slot.start).total_seconds() / 60,
                                 (p.slot.end - ts[-1]).total_seconds() / 60))
        if gaps:
            gaps.sort()
            interval = gaps[len(gaps) // 2]
            need = lcfg["always_on_share"] * days
            always = sorted((e for e, ed in edges.items()
                             if sum(a <= interval and b <= 2 * interval for a, b in ed) >= need), key=str)
            vals["series"] = {"interval_minutes": round(interval, 3), "always_on_entities": always,
                              "periods": days, "method": METHODS["series"]}

    # ---- unchanged runs (snapshot delivery)
    if spec.delivery == "snapshot" and spec.dated:
        longest = run = 0
        prev = None
        for _, p in periods:
            run = run + 1 if (prev is not None and p.content_hash and p.content_hash == prev) else 0
            longest = max(longest, run)
            prev = p.content_hash
        vals["unchanged_runs"] = {"longest": longest, "periods": len(periods),
                                  "method": METHODS["unchanged_runs"]}
    return doc


def learn(manifests, ctx, only: set | None = None, exclude: dict | None = None) -> dict:
    """source_id -> learned document for every (or the named) source of the contracts.
    ``exclude``: {source_id: {periods with a confirmed incident}} (lifecycle.confirmed_periods)."""
    out: dict = {}
    refers: dict = {}                           # source -> its columns that are one side of a reference
    for m in manifests:
        for r in m.references:
            for sid, col in (r.child, *r.parents):
                refers.setdefault(sid, set()).add(col)
    for m in manifests:
        for spec in m.sources:
            if spec.source_id in out or (only and spec.source_id not in only):
                continue
            out[spec.source_id] = learn_source(spec, ctx, exclude=(exclude or {}).get(spec.source_id, ()),
                                               refers=refers.get(spec.source_id, ()))
    return out


def write(docs: dict, learned_dir: Path) -> list:
    learned_dir = Path(learned_dir)
    learned_dir.mkdir(parents=True, exist_ok=True)
    paths = []
    for sid, doc in sorted(docs.items()):
        p = learned_dir / f"{sid}.yaml"
        p.write_text("# Learned by `pa learn` from the workspace's data history (see detection/learn.py).\n"
                     + yaml.safe_dump(doc, sort_keys=False, allow_unicode=True))
        paths.append(p)
    return paths
