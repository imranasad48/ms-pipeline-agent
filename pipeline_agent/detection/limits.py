"""What is normal for one more delivery, from the accepted deliveries before it (brief X8, D1).

A limit learned once on a first delivery is wrong as soon as the data grows, and one tiny or huge early
file can set it to nothing. Here every limit of a period is worked out from the deliveries before that
period, in order, each judged by the limits of its own time:

* a delivery outside its limits is set aside (it does not move the limits) until a person or an agent says
  it was right; then it counts (``accepted``), and values up to it stay normal for the length of the window;
* the limits are the robust extremes of the newest ``window`` deliveries (learn.robust_extremes: a double
  MAD fence, so no single delivery sets them), widened by the margin of the check;
* growth: they always reach the newest delivery plus one more ordinary step in the direction it moves;
* a floor and a ceiling: whatever the window held, a count below ``floor_share`` of the usual level of the
  newest ``level_window`` deliveries is outside (a halving is noticed), unless:
* it is ordinary: a tenth of the window's deliveries (and three at least) were that far below, or
* rhythm: deliveries at the same place in the month or the year, or on the same weekday, were as far from
  the level of their own time (at least ``rhythm_min`` of them, all agreeing).

Pure functions of numbers and dates: no file is read and nothing is remembered here.
"""
from __future__ import annotations

import calendar
import datetime as dt
import math
import statistics
from dataclasses import dataclass, replace


def slog(x: float) -> float:
    return math.copysign(math.log1p(abs(x)), x)


def unslog(y: float) -> float:
    return math.copysign(math.expm1(min(abs(y), 700.0)), y)


@dataclass(frozen=True)
class Point:
    day: dt.date
    value: float
    ref: str = ""               # the file, or the period, the value comes from
    span: int = 1               # days the delivery covers (a week's file: 7), ending the day before `day` if > 1
    hour: int | None = None     # a file per hour


EVERY = ("every delivery", 0)


def phases(p: Point) -> tuple:
    """Where in the week, the month and the year a delivery lies."""
    last = p.day - dt.timedelta(days=1) if p.span > 1 else p.day
    out = []
    if p.hour is not None:
        out.append(("hour", p.hour))
    if p.span == 1:
        out.append(("weekday", p.day.weekday()))
    days = [last - dt.timedelta(days=i) for i in range(p.span)]
    ends = [d for d in days if d.day == calendar.monthrange(d.year, d.month)[1]]
    if ends:
        out.append(("month end", 0))
        out.append(("end of month", ends[0].month))
    elif p.span == 1:
        out.append(("day of month", last.day))
    else:
        out.append(("week of month", (last.day - 1) // 7))
    out.append(("time of year", (last.timetuple().tm_yday - 1) // 7))
    return tuple(out)


@dataclass(frozen=True)
class Rule:
    """How the limits of one kind of number behave (config.yaml ``limits:``)."""
    scale: str = "log"          # log: counts and amounts (ratios matter); share: 0..1 (differences matter)
    margin: float = 0.25        # widening of the extremes on each side, a share of the value (log) or points (share)
    slack: float = 0.0          # and at least this much
    window: int = 90            # the newest deliveries the extremes come from
    level_window: int = 8       # the newest deliveries that say what is usual now
    floor_share: float = 0.0    # > 0: below this share of the usual level is outside, whatever the window held
    fence_k: float = 6.0
    fence_min_scale: float = 0.05
    noise: bool = False         # a count: its own sampling noise widens the fence
    rhythm_min: int = 2
    rhythm_days: int = 800
    side: str = "both"          # both | high | low
    relative: bool = False      # scale share: the margin is a share of the limit itself, not points


@dataclass(frozen=True)
class Band:
    """The limits of one delivery and what they rest on. ``usual``: the level of the newest deliveries."""
    lo: float | None
    hi: float | None
    usual: float
    periods: int
    basis: str = ""
    set_aside: tuple = ()
    base_lo: float | None = None        # the extremes themselves, before the margin
    base_hi: float | None = None

    def outside(self, v: float) -> bool:
        return (self.lo is not None and v < self.lo) or (self.hi is not None and v > self.hi)


def _spread(devs: list, floor: float) -> float:
    return max(1.4826 * statistics.median(devs), floor) if devs else floor


def _fence(ys: list, k: float, floor: float) -> list:
    """Indexes of ``ys`` inside a double median-distance fence."""
    med = statistics.median(ys)
    low = _spread([med - y for y in ys if y <= med], floor)
    high = _spread([y - med for y in ys if y >= med], floor)
    return [i for i, y in enumerate(ys) if med - k * low <= y <= med + k * high]


def _step(ys: list) -> float:
    """One more ordinary step in the direction the newest values move: 0 unless most of them move the
    same way."""
    steps = [b - a for a, b in zip(ys, ys[1:])]
    if len(steps) < 3:
        return 0.0
    med = statistics.median(steps)
    same = sum(1 for s in steps if s * med > 0)
    return med if med and same >= 0.75 * len(steps) else 0.0


def _scales(rule: Rule) -> tuple:
    return (slog, unslog) if rule.scale == "log" else ((lambda x: x), (lambda y: y))


def base_of(before: list, rule: Rule, kept: frozenset, places: dict) -> dict:
    """What the accepted points ``before`` a delivery say, whatever its place in the week or the month.
    ``kept``: refs somebody said are right; the fence never sets them aside. ``places``: {phase: [(day,
    distance from the level of its time), ...]} of every accepted point."""
    to, back = _scales(rule)
    recent = before[-rule.window:]
    ys = [to(p.value) for p in recent]
    floor = rule.fence_min_scale
    if rule.noise:
        floor = max(floor, 1 / math.sqrt(max(statistics.median(p.value for p in recent), 0) + 1))
    inside = set(_fence(ys, rule.fence_k, floor)) | {i for i, p in enumerate(recent) if p.ref in kept}
    vals = [recent[i].value for i in sorted(inside)]
    lo, hi = min(vals), max(vals)
    newest = ys[-rule.level_window:]
    level, step = statistics.median(newest), _step(newest)
    basis = []
    # growth: the newest delivery and one more step
    if step:
        nxt = back(ys[-1] + step)
        if nxt > hi or nxt < lo:
            basis.append("growth")
        lo, hi = min(lo, nxt), max(hi, nxt)

    dips = [d for _, d in places.get(EVERY, ())][-rule.window:] if rule.floor_share else []
    ordinary = sum(1 for d in dips if d < math.log(rule.floor_share)) >= max(3, 0.1 * len(dips)) if dips else False
    return {"lo": lo, "hi": hi, "level": level, "basis": basis, "floor": bool(rule.floor_share) and not ordinary,
            "aside": tuple(p.ref for i, p in enumerate(recent) if i not in inside), "periods": len(before)}


def band_at(base: dict, at: Point, rule: Rule, places: dict) -> Band:
    """The limits of the delivery ``at``."""
    _, back = _scales(rule)
    lo, hi, level, basis = base["lo"], base["hi"], base["level"], list(base["basis"])

    def wide(v: float, up: bool) -> float:
        m = rule.margin * abs(v) if rule.scale == "log" or rule.relative else rule.margin
        return v + max(m, 0) + rule.slack if up else v - m - rule.slack
    low, high = wide(lo, False), wide(hi, True)
    # rhythm: what the same place in the week, month or year was, seen from the level of its own time
    seen_low = seen_high = None
    for ph in phases(at):
        old = [d for day, d in places.get(ph, ()) if (at.day - day).days <= rule.rhythm_days][-4:]
        if len(old) < rule.rhythm_min:
            continue
        if max(old) < 0:
            seen_low = min(old) if seen_low is None else min(seen_low, min(old))
        if min(old) > 0:
            seen_high = max(old) if seen_high is None else max(seen_high, max(old))
    if seen_high is not None and (r := wide(back(level + seen_high), True)) > high:
        high = r
        basis.append("rhythm")
    if seen_low is not None and (r := wide(back(level + seen_low), False)) < low:
        low = r
        basis.append("rhythm")
    if base["floor"]:
        usual = back(level)
        least = rule.floor_share * usual - rule.slack
        if seen_low is not None:
            least = min(least, wide(back(level + seen_low), False))
        if least > low:
            low = least
            basis.append("floor")
    return Band(low if rule.side != "high" else None, high if rule.side != "low" else None, back(level), base["periods"],
                "+".join(basis) or "window", base["aside"], lo, hi)


def walk(points: list, rule: Rule, accepted=frozenset(), min_periods: int = 7, first=None, bad=frozenset()) -> dict:
    """{ref: Band | None} for every point, each judged by what was accepted before it. ``accepted``: refs
    somebody said are right. ``first``: the last day of the first history; its deliveries all count (the fence
    sets the odd ones aside). ``bad``: refs a person confirmed to be faults: they never count."""
    accepted = frozenset(accepted)
    out: dict = {}
    before: list = []
    places: dict = {}
    to = slog if rule.scale == "log" else (lambda x: x)
    level = None
    pts = sorted(points, key=lambda p: (p.day, -1 if p.hour is None else p.hour, p.ref))
    base, base_day = None, None
    for p in pts:
        b = None
        if len(before) >= min_periods:
            if base is None or p.hour is None or base_day != p.day:
                base, base_day = base_of(before, rule, accepted, places), p.day       # an hour's file: once a day
            b = band_at(base, p, rule, places)
        if b is not None and p.ref in accepted and b.outside(p.value):       # said to be right: no limit speaks against it
            b = replace(b, lo=None if b.lo is None else min(b.lo, p.value), hi=None if b.hi is None else max(b.hi, p.value),
                        basis=b.basis + "+accepted")
        out[p.ref] = b
        if p.ref in bad and p.ref not in accepted:
            continue
        aside = b is not None and b.outside(p.value) and p.ref not in accepted and (first is None or p.day > first)
        if len(before) >= 3:
            if level is None or p.hour is None or len(before) % 6 == 0:
                level = statistics.median([to(q.value) for q in before[-rule.level_window:]])
            # a month's end or a time of the year that comes back is known by coming back, answered or not; a
            # weekday or an hour is not: a fault that lasts for weeks would make itself normal
            for ph in phases(p) if aside else (EVERY, *phases(p)):
                if not aside or ph[0] not in ("weekday", "hour"):
                    places.setdefault(ph, []).append((p.day, to(p.value) - level))
        if aside:
            continue
        before.append(p)
    return out
