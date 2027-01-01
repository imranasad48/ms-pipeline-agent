"""What is normal for one more delivery, from the accepted deliveries before it (brief X8, D1).

A limit learned once on a first delivery is wrong as soon as the data grows, and one tiny or huge early
file can set it to nothing. Here every limit of a period is worked out from the deliveries before that
period, in order, each judged by the limits of its own time:

* a delivery outside its limits is set aside (it does not move the limits). When a person or an agent says it
  was right (``accepted``) the limits of the deliveries after it reach exactly to its value, on its side only and
  for the length of the window; it moves nothing else (brief X9, C2);
* the limits are the robust extremes of the newest ``window`` deliveries (learn.robust_extremes: a double
  MAD fence, so no single delivery sets them), widened by the margin of the check;
* growth: they always reach the newest delivery plus one more ordinary step in the direction it moves;
* the source's own ups and downs (``moves``, brief X9, C3): how far each delivery lay from the level of its time
  says how far one ordinarily lies from it. A delivery further from the level of the newest ``level_window`` than
  ``fence_k`` such distances is outside, whatever the window held, unless:
* it is ordinary: ``ordinary_share`` of the window's deliveries (and ``ordinary_min`` at least) were as far off in
  the same direction, or
* rhythm: deliveries at the same place in the month or the year, or on the same weekday, were as far from the
  level of their own time (at least ``rhythm_min`` of them, all agreeing). A departure counts from the level on
  both sides of it: one the level followed was a new level, not a rhythm.

``usual_lo`` and ``usual_hi`` say how far ``notable_k`` ordinary distances reach: a delivery beyond them and inside
the limits is right and still worth knowing (notable.py).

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
    span: int = 1               # days the delivery covers (a week's file: 7, ending the day before `day`; longer ones begin on it)
    hour: int | None = None     # a file per hour


EVERY = ("every delivery", 0)
YEARLY = ("time of year", "end of month")       # places that come back once a year: known, and still worth a line


def phases(p: Point) -> tuple:
    """Where in the week, the month and the year a delivery lies."""
    if p.span > 7:                                       # a file of a month, a quarter or a year: only the time of the year tells
        return (("time of year", p.day.month),) if p.span < 365 else ()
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
    moves: bool = False         # judged by the source's own ups and downs as well (module doc)
    notable_k: float = 3.5      # ordinary distances from the usual level that are worth knowing
    ordinary_share: float = 0.1     # what this share of the window's deliveries did is ordinary
    ordinary_min: int = 3           # and at least this many of them
    fence_k: float = 6.0
    fence_min_scale: float = 0.05
    noise: bool = False         # a count: its own sampling noise widens the fence
    rhythm_min: int = 2
    rhythm_days: int = 800
    rhythm_last: int = 4        # the newest of them that say how far
    growth_share: float = 0.75  # the newest deliveries have a direction when this share of their steps go one way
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
    usual_lo: float | None = None       # beyond these a delivery is worth knowing (rows of a file only)
    usual_hi: float | None = None
    previous: float | None = None       # the delivery before, and how far one ordinarily moves from it
    step_lo: float | None = None
    step_hi: float | None = None

    def notable(self, v: float) -> str | None:
        """"low" or "high" when ``v`` is inside its limits (or not) and further from what is usual than the source's
        own ups and downs go: from the level, or in one step from the delivery before (a step back is none)."""
        if self.usual_lo is None:
            return None
        if v < self.usual_lo or v > self.usual_hi:
            return "low" if v < self.usual_lo else "high"
        if self.step_lo is not None and abs(slog(v) - slog(self.usual)) > abs(slog(self.previous) - slog(self.usual)):
            if v < min(self.step_lo, self.usual) or v > max(self.step_hi, self.usual):
                return "low" if v < self.previous else "high"
        return None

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


def _step(ys: list, share: float) -> float:
    """One more ordinary step in the direction the newest values move: 0 unless ``share`` of them move the
    same way."""
    steps = [b - a for a, b in zip(ys, ys[1:])]
    if len(steps) < 3:
        return 0.0
    med = statistics.median(steps)
    same = sum(1 for s in steps if s * med > 0)
    return med if med and same >= share * len(steps) else 0.0


def level_after(newest: list, share: float) -> float:
    """What the next value ordinarily is: the middle of the newest ones, each carried on by the step they
    ordinarily move (0 without a direction), so that a steady growth is not taken for ups and downs."""
    step = _step(newest, share)
    return statistics.median([y + step * (len(newest) - i) for i, y in enumerate(newest)] if step else newest)


def _scales(rule: Rule) -> tuple:
    return (slog, unslog) if rule.scale == "log" else ((lambda x: x), (lambda y: y))


def ups_and_downs(level: float, dists: list, rule: Rule, floor: float, k: float) -> tuple:
    """How far below and above the level a delivery ordinarily lies: ``k`` of the source's own usual distances,
    and further where ``ordinary_share`` of its deliveries went further."""
    if not dists:
        return None, None
    s = _spread([abs(d) for d in dists], floor)
    need = max(rule.ordinary_min, math.ceil(rule.ordinary_share * len(dists)))
    down, up = -k * s, k * s
    if len(dists) >= need:
        xs = sorted(dists)
        down, up = min(down, xs[need - 1]), max(up, xs[-need])      # at least `need` deliveries went as far
    return level + down, level + up


def base_of(before: list, rule: Rule, places: dict) -> dict:
    """What the points ``before`` a delivery say, whatever its place in the week or the month. ``places``: {phase:
    [(day, value, level before it, ...), ...]} of every point that counts."""
    to, back = _scales(rule)
    recent = before[-rule.window:]
    ys = [to(p.value) for p in recent]
    floor = rule.fence_min_scale
    if rule.noise:
        floor = max(floor, 1 / math.sqrt(max(statistics.median(p.value for p in recent), 0) + 1))
    inside = set(_fence(ys, rule.fence_k, floor))
    vals = [recent[i].value for i in sorted(inside)]
    lo, hi = min(vals), max(vals)
    newest = ys[-rule.level_window:]
    level, step = level_after(newest, rule.growth_share), _step(newest, rule.growth_share)
    basis = []
    # growth: the newest delivery and one more step
    if step:
        nxt = back(ys[-1] + step)
        if nxt > hi or nxt < lo:
            basis.append("growth")
        lo, hi = min(lo, nxt), max(hi, nxt)
    out = {"lo": lo, "hi": hi, "level": level, "basis": basis, "fence": (None, None), "usual": (None, None), "moved": None,
           "aside": tuple(p.ref for i, p in enumerate(recent) if i not in inside), "periods": len(before)}
    if rule.moves:
        dists = [d for _, d in places.get(EVERY, ())][-rule.window:]
        out["fence"] = ups_and_downs(level, dists, rule, floor, rule.fence_k)
        out["usual"] = ups_and_downs(level, dists, rule, floor, rule.notable_k)
        steps = [abs(b - a) for a, b in zip(ys, ys[1:])]
        if len(steps) >= rule.level_window:
            s = rule.notable_k * _spread(steps, floor)
            out["moved"] = (ys[-1], ys[-1] - s, ys[-1] + s)
    return out


def returned(before_n: list, after_n: list, value: float) -> float:
    """How far ``value`` lay from the level on both sides of it: the smaller distance, and none when they differ in
    direction (the level followed it: that was a change of level)."""
    a = value - statistics.median(before_n)
    if not after_n:
        return a
    b = value - statistics.median(after_n)
    return 0.0 if a * b <= 0 else (a if abs(a) < abs(b) else b)


def band_at(base: dict, at: Point, rule: Rule, places: dict, said=()) -> Band:
    """The limits of the delivery ``at``. ``said``: the values somebody said were right although they lay outside."""
    _, back = _scales(rule)
    lo, hi, level, basis = base["lo"], base["hi"], base["level"], list(base["basis"])

    def wide(v: float, up: bool) -> float:
        m = rule.margin * abs(v) if rule.scale == "log" or rule.relative else rule.margin
        return v + max(m, 0) + rule.slack if up else v - m - rule.slack
    low, high = wide(lo, False), wide(hi, True)
    # rhythm: what the same place in the week, month or year was, seen from the level of its own time
    seen_low = seen_high = None
    short_low = short_high = None                       # the same without the places that come back once a year
    for ph in phases(at):
        old = [d for day, d in places.get(ph, ()) if (at.day - day).days <= rule.rhythm_days][-rule.rhythm_last:]
        if len(old) < rule.rhythm_min:
            continue
        # most of them say which way this place goes: one of them may have been another place too (a month's end)
        if sum(1 for d in old if d < 0) * 2 > len(old):
            seen_low = min(old) if seen_low is None else min(seen_low, min(old))
            if ph[0] not in YEARLY:
                short_low = min(old) if short_low is None else min(short_low, min(old))
        if sum(1 for d in old if d > 0) * 2 > len(old):
            seen_high = max(old) if seen_high is None else max(seen_high, max(old))
            if ph[0] not in YEARLY:
                short_high = max(old) if short_high is None else max(short_high, max(old))
    rhythm_low = None if seen_low is None else wide(back(level + seen_low), False)
    rhythm_high = None if seen_high is None else wide(back(level + seen_high), True)
    f_lo, f_hi = base["fence"]
    if f_lo is not None and (f := back(f_lo) - rule.slack) > low:
        low = f
        basis.append("moves")
    if f_hi is not None and (f := back(f_hi) + rule.slack) < high:
        high = f
        basis.append("moves")
    if rhythm_high is not None and rhythm_high > high:
        high = rhythm_high
        basis.append("rhythm")
    if rhythm_low is not None and rhythm_low < low:
        low = rhythm_low
        basis.append("rhythm")
    for v in said:
        if v < low or v > high:
            low, high = min(low, v), max(high, v)
            basis.append("accepted")
    u_lo, u_hi = base["usual"]
    if u_lo is not None:
        u_lo, u_hi = back(u_lo) - rule.slack, back(u_hi) + rule.slack
        u_lo = u_lo if short_low is None else min(u_lo, wide(back(level + short_low), False))
        u_hi = u_hi if short_high is None else max(u_hi, wide(back(level + short_high), True))
    prev, s_lo, s_hi = (back(x) for x in base["moved"]) if base["moved"] else (None, None, None)
    if prev is not None:
        s_lo = s_lo - rule.slack if short_low is None else min(s_lo - rule.slack, u_lo)
        s_hi = s_hi + rule.slack if short_high is None else max(s_hi + rule.slack, u_hi)
    return Band(low if rule.side != "high" else None, high if rule.side != "low" else None, back(level), base["periods"],
                "+".join(dict.fromkeys(basis)) or "window", base["aside"], lo, hi, u_lo, u_hi, prev, s_lo, s_hi)


def walk(points: list, rule: Rule, accepted=frozenset(), min_periods: int = 7, first=None, bad=frozenset()) -> dict:
    """{ref: Band | None} for every point, each judged by what was accepted before it. ``accepted``: refs
    somebody said are right. ``first``: the last day of the first history; its deliveries all count (the fence
    sets the odd ones aside). ``bad``: refs a person confirmed to be faults: they never count."""
    accepted = frozenset(accepted)
    out: dict = {}
    before: list = []
    said: list = []                 # (how many counted before it, its value): right, and outside its limits
    places: dict = {}
    open_: list = []                # departures whose level after them is not full yet: [value, before, after, entries, point]
    to = slog if rule.scale == "log" else (lambda x: x)
    newest: list = []
    pts = sorted(points, key=lambda p: (p.day, -1 if p.hour is None else p.hour, p.ref))
    base, base_day = None, None
    for p in pts:
        b = None
        if len(before) >= min_periods:
            if base is None or p.hour is None or base_day != p.day:
                base, base_day = base_of(before, rule, places), p.day       # an hour's file: once a day
            right = [v for n, v in said if len(before) - n < rule.window]
            b = band_at(base, p, rule, places, right)
        outside = b is not None and b.outside(p.value)
        if outside and p.ref in accepted:                                   # said to be right: no limit speaks against it
            out[p.ref] = replace(b, lo=None if b.lo is None else min(b.lo, p.value),
                                 hi=None if b.hi is None else max(b.hi, p.value), basis=b.basis + "+accepted")
        else:
            out[p.ref] = b
        if p.ref in bad and p.ref not in accepted:
            continue
        aside = outside and (p.ref in accepted or first is None or p.day > first)
        y = to(p.value)
        if len(before) >= 3:
            entry = [y, list(newest), [], [], p]
            # a month's end or a time of the year that comes back is known by coming back, answered or not; a
            # weekday or an hour is not: a fault that lasts for weeks would make itself normal
            for ph in phases(p) if aside else (EVERY, *phases(p)):
                if not aside or ph[0] not in ("weekday", "hour"):
                    lst = places.setdefault(ph, [])
                    lst.append((p.day, y - level_after(newest, rule.growth_share)))
                    if ph is not EVERY and ph[0] not in ("weekday", "hour"):
                        entry[3].append((lst, len(lst) - 1))
            if entry[3]:
                open_.append(entry)
        if aside:
            if p.ref in accepted:
                said.append((len(before), p.value))
            continue
        for e in open_:
            if e[4] is not p:                   # a delivery is no neighbour of its own
                e[2].append(y)
            for lst, i in e[3]:
                lst[i] = (lst[i][0], returned(e[1], e[2], e[0]))
        open_ = [e for e in open_ if len(e[2]) < rule.level_window]
        before.append(p)
        newest = (newest + [y])[-rule.level_window:]
    return out
