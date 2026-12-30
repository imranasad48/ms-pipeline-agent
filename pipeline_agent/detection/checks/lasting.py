"""Two checks that look along the deliveries of a source (brief AC, stage 7). Both judge a file against the files
before it, with numbers read once per file (recent.py), and neither says why.

series.steps_missing   A source whose records come at an even step (every hour, every day) has a place for every step
                       of its period. A step without a record is missing, also when each file alone looks whole
                       and each series in it has gaps of its own. What one delivery in ten left out before is
                       ordinary for the source (``steps.usual_share``).
mix.changed            The shares of the values of a category. A file whose shares lie further from what was usual
                       than any file before it, by ``mix.least_change`` of all its rows at the least, is told at its own
                       delivery. The deliveries after it that are like it are the same change and are not told again.
"""
from __future__ import annotations

import datetime as dt
import statistics
from collections import Counter

from ... import moments as MO
from ... import roles as ROLES
from .. import recent as RC
from .common import emit, parse_ts

HOLES_KEPT = 20                      # stretches written out per file; the number of steps is of all of them


# ------------------------------------------------------------------ what is read from one file
def _when(spec, col: str, v):
    t = parse_ts(v)
    if t is None and v is not None and spec.written_as.get(col):
        t = parse_ts(MO.read(v, spec.written_as[col]))
    return t


def _clock(v) -> dt.timedelta | None:
    s = str(v).strip()
    if not MO.CLOCK.fullmatch(s):
        return None
    half = s[-2:].lower() if s[-1:] in "mM" else ""
    xs = [int(x) for x in s.rstrip("aApPmM ").replace(".", ":").split(":")]
    h = xs[0] % 12 + (12 if half == "pm" else 0) if half else xs[0]
    return dt.timedelta(hours=h, minutes=xs[1] if len(xs) > 1 else 0, seconds=xs[2] if len(xs) > 2 else 0)


def _moments(p, spec) -> dict:
    """{column, or "date + clock": every distinct moment of it}"""
    out: dict = {}
    dates = [c for c, t in spec.expected_schema.items() if t in ("date", "datetime") and c in p.columns]
    for c in dates:
        out[c] = {t for r in p.records if (t := _when(spec, c, r.get(c))) is not None}
    for c in dates:                                     # the day in one column and the hour in another
        if not out[c] or any(t.hour or t.minute for t in out[c]):
            continue
        for k, t in spec.expected_schema.items():
            if t != "string" or k not in p.columns:
                continue
            pairs = [(d, h) for r in p.records if (d := _when(spec, c, r.get(c))) is not None
                     and r.get(k) not in (None, "") and (h := _clock(r[k])) is not None]
            filled = sum(1 for r in p.records if r.get(k) not in (None, ""))
            if pairs and len(pairs) == filled:
                out[f"{c} + {k}"] = {d + h for d, h in pairs}
                break
    return out


def _exists(t: dt.datetime, zone) -> bool:
    """Does the clock of the source's zone show this time at all (the hour a clock change leaves out is not missing)?"""
    if not zone or zone == MO.UNKNOWN:
        return True
    from zoneinfo import ZoneInfo
    z = ZoneInfo(str(zone))
    return t.replace(tzinfo=z).astimezone(dt.timezone.utc).astimezone(z).replace(tzinfo=None) == t


def facts(p, spec, cfg: dict) -> dict:
    """{"mix": {column: {value: rows}}, "steps": {column: {...}}} of one readable file."""
    out: dict = {"mix": {}, "steps": {}}
    most = cfg["mix"]["max_values"]
    for c, t in spec.expected_schema.items():
        if t not in ("string", "bool") or c not in p.columns:
            continue
        n: Counter = Counter()
        for r in p.records:
            v = r.get(c)
            if v is not None and str(v).strip():
                n[str(v).strip()] += 1
                if len(n) > most:
                    break
        if n and len(n) <= most:
            out["mix"][c] = dict(n)
    lo, hi = p.slot.start, p.slot.end
    for c, seen in _moments(p, spec).items():
        ts = sorted(seen)
        if len(ts) < cfg["steps"]["min_steps"]:
            continue
        gaps = Counter((b - a).total_seconds() for a, b in zip(ts, ts[1:]))
        step, times = min(gaps.items(), key=lambda kv: (-kv[1], kv[0]))
        if step < 60:
            continue                                   # by the second: nobody expects a record at each
        one = dt.timedelta(seconds=step)
        holes = [(a + one, b - one, round((b - a) / one) - 1) for a, b in zip(ts, ts[1:]) if (b - a).total_seconds() >= 1.5 * step]
        if lo is not None and ts[0] - lo >= one and ts[0] < hi:
            holes.insert(0, (ts[0] - one * ((ts[0] - lo) // one), ts[0] - one, (ts[0] - lo) // one))
        if hi is not None and hi - ts[-1] > one and ts[-1] > lo:
            n = -((ts[-1] - hi) // one) - 1
            holes += [(ts[-1] + one, ts[-1] + one * n, n)] if n > 0 else []
        holes = [h for h in holes if not (h[2] == 1 and not _exists(h[0], spec.time_zone))]
        out["steps"][c] = {"minutes": step / 60, "even": times / sum(gaps.values()), "seen": len(ts),
                           "missing": int(sum(h[2] for h in holes)),
                           "holes": [[a.isoformat(), b.isoformat(), int(n)] for a, b, n in
                                     sorted(holes, key=lambda h: -h[2])[:HOLES_KEPT]]}
    return out


# ------------------------------------------------------------------ the two checks
def _before(ctx, spec, rel: str, most: int) -> tuple:
    """(the facts of this file, of the newest ``most`` files before its period)"""
    hist = RC.history(spec, ctx)
    at = next((i for i, x in enumerate(hist) if x[2] == rel), None)
    if at is None:
        return None, []
    day, hour = hist[at][:2]
    bad = RC._bad(ctx, spec)
    return hist[at][3], [x[3] for x in hist[:at] if (x[0], x[1] or 0) < (day, hour or 0) and x[2] not in bad][-most:]


def _window(ctx, spec) -> int:
    w = ctx.cfg(spec)["limits"]["window"]
    return w.get(spec.cadence, w["other"])


def steps_of(cfg: dict, before: list) -> str | None:
    """The column whose moments come at an even step in the files so far: the finest one, None when there is none."""
    s, best = cfg["steps"], None
    for c in {c for f in before for c in (f.get("steps") or {})}:
        xs = [f["steps"][c] for f in before if c in (f.get("steps") or {})]
        if len(xs) < max(s["min_periods"], s["even_share"] * len(before)) or statistics.median(x["even"] for x in xs) < s["even_share"]:
            continue
        m = Counter(x["minutes"] for x in xs).most_common(1)[0]
        if m[1] >= s["even_share"] * len(xs) and (best is None or m[0] < best[0]):
            best = (m[0], c)
    return best[1] if best else None


def check_steps(spec, profiles, ctx) -> list:
    if not spec.dated or spec.series:                  # a declared series is looked at one by one (series.py)
        return []
    cfg, hits, limit = ctx.cfg(spec), {}, {}
    for p in profiles:
        if not p.readable or not p.records:
            continue
        mine, before = _before(ctx, spec, p.rel, _window(ctx, spec))
        col = steps_of(cfg, before) if mine else None
        if col is None:                                # no even step to expect; that can be said once enough files were seen
            if len(before) < cfg["steps"]["min_periods"]:
                ctx.stats.evaluate("warming_up:series.steps_missing")
            continue
        ctx.stats.evaluate("series.steps_missing")
        xs = [f["steps"][col] for f in before if col in (f.get("steps") or {})]
        step = Counter(x["minutes"] for x in xs).most_common(1)[0][0]
        got = (mine.get("steps") or {}).get(col)
        if got is None or got["minutes"] != step:
            continue                                    # too few moments to see a step in: the number of rows says it
        gone = sorted(x["missing"] for x in xs)
        usual = gone[min(len(gone) - 1, int(cfg["steps"]["usual_share"] * len(gone)))]
        if got["missing"] > usual:
            limit.setdefault(col, (step, 0))
            limit[col] = (step, max(limit[col][1], usual))
            hits.setdefault(col, {})[p.rel] = {"missing": got["missing"], "of": got["missing"] + got["seen"], "stretches": got["holes"]}
    return [emit(ctx, spec, "series", f"series.steps_missing:{col}", "series.steps_missing", False,
                 {"every_minutes": limit[col][0], "usual_missing": limit[col][1], "column": col}, per)
            for col, per in sorted(hits.items())]


def shares(counts: dict) -> dict:
    n = sum(counts.values())
    return {k: v / n for k, v in counts.items()}


def apart(a: dict, b: dict) -> float:
    """The share of the rows that would have to hold another value for the two to be alike (0..1)."""
    return sum(abs(a.get(k, 0.0) - b.get(k, 0.0)) for k in {*a, *b}) / 2


def usual_mix(per: list) -> dict:
    """The usual share of every value: the median over the files, brought to a whole."""
    out = {k: statistics.median(x.get(k, 0.0) for x in per) for k in {k for x in per for k in x}}
    n = sum(out.values())
    return {k: v / n for k, v in out.items() if v} if n else {}


def _allowed(cfg: dict, per: list, usual: dict, rows: int) -> float:
    """How far a file of so many rows may lie from the usual mix: as far as the files before it, with room, never
    less than what is worth telling, nor than chance alone does to so few rows. The greatest of the three, not their
    sum: the files before it were moved by chance too, and a file taken for usual widens the limit for the next."""
    m = cfg["mix"]
    chance = sum((v * (1 - v) / rows) ** 0.5 for v in usual.values()) / 2
    return max(m["least_change"], m["beyond"] * max(apart(x, usual) for x in per), m["z"] * chance)


def changes(files: list, cfg: dict) -> dict:
    """{file: (how far, allowed, usual shares, shares)} of the files whose mix changed, walked from the oldest on.
    ``files``: [(file, {value: rows})]. A file like the one a change was told for goes with that change: once
    ``mix.min_periods`` files say the same, it is what is usual. One that is like before ends it."""
    m, out, old, new, limit = cfg["mix"], {}, [], [], 0.0
    for rel, counts in files:
        now, rows = shares(counts), sum(counts.values())
        if len(old) < m["min_periods"]:
            old.append(now)
            continue
        usual = usual_mix(old[-m["newest"]:])
        far, allowed = apart(now, usual), _allowed(cfg, old[-m["newest"]:], usual, rows)
        if far <= allowed:
            old, new = [*old, now], []
            continue
        if new and apart(now, usual_mix(new)) <= max(limit, allowed):
            new.append(now)
            if len(new) >= m["min_periods"]:
                old, new = new, []
            continue
        out[rel], new, limit = (far, allowed, usual, now), [now], allowed
    return out


def check_mix(spec, profiles, ctx) -> list:
    if not spec.dated:
        return []
    cfg, m, hits, exp, judged = ctx.cfg(spec), ctx.cfg(spec)["mix"], {}, {}, False
    here = {p.rel: p for p in profiles if p.readable}
    if not here:
        return []
    bad = RC._bad(ctx, spec)
    hist = [x for x in RC.history(spec, ctx) if x[2] not in bad and x[3]["rows"] >= m["min_rows"]]
    for col in spec.expected_schema:
        if ROLES.role(cfg, spec, col)[0] != ROLES.CATEGORY:
            continue
        k = ("mix", spec.fingerprint, col)
        if k not in ctx.limits:
            files = [(rel, f["mix"][col]) for _, _, rel, f in hist if (f.get("mix") or {}).get(col)]
            ctx.limits[k] = (changes(files, cfg), {rel for rel, _ in files[m["min_periods"]:]})
        got, looked = ctx.limits[k]
        for rel in here:
            if rel not in looked:
                continue
            judged = True
            ctx.stats.evaluate("mix.changed")
            if rel in got:
                far, allowed, usual, now = got[rel]
                hits.setdefault(col, {})[rel] = {"share_changed": round(far, 4), "rows": here[rel].row_count,
                                                 "allowed": round(allowed, 4), "shares": {v: round(x, 4) for v, x in sorted(now.items())}}
                exp[col] = usual
    if not judged:
        ctx.stats.evaluate("warming_up:mix.changed")
    return [emit(ctx, spec, "mix", f"mix.changed:{col}", "mix.changed", False,
                 {"usual_shares": {v: round(x, 4) for v, x in sorted(exp[col].items())}, "column": col}, per)
            for col, per in sorted(hits.items())]
