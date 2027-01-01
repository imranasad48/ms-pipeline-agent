"""When a table's refresh was really due, for the running service's stale-table check
(run_health.load_stale, brief X2 stage 1).

The old check measured the time from the newest load to the end of the *wall-clock* day before and
called a table stale after 36 hours, whatever its schedule and whatever the workspace clock said. A
weekly table was then "stale" five days a week, and on a replaying workspace, whose clock is frozen
and to which no new file can ever be due, it was stale for ever.

A refresh is due for two reasons, and each is judged on the clock it lives on:

  data      a dated source (not an irregular one) had a period come due. Its due moment is the
            contract's schedule (period start + available_after_hours) on the WORKSPACE clock
            (clock.py). Live, that is the wall clock. In replay the clock stands still: what is due
            by the frozen time became due, on the wall clock, no later than the moment the clock
            was set (``set_at``); nothing comes due after it until someone moves the clock.
  schedule  the pipeline's own Airflow schedule (contract ``orchestration.schedule``, a cron in
            UTC as Airflow reads it) ticked. Airflow runs on the wall clock in either mode, so a
            pipeline that should run every day and did not is stale on a replaying workspace too.
            Only a pipeline with a source that has no period of its own (static, irregular) is held
            to its ticks: a pipeline fed only by dated sources has nothing new to load at a tick
            unless a period came due, which the data rule covers.

The table is stale when it has not been refreshed (newest row or last successful run) since the
latest moment a refresh was due, once that moment is more than the grace (``max_load_lag_hours``)
past -- counted from the first tick of the pipeline's own schedule at or after the data came due,
because a load can only happen at a tick.
"""
from __future__ import annotations

import datetime as dt
from zoneinfo import ZoneInfo

from ..contracts import periods as P

UTC = dt.timezone.utc
PRESETS = {"@hourly": "0 * * * *", "@daily": "0 0 * * *", "@midnight": "0 0 * * *", "@weekly": "0 0 * * 0",
           "@monthly": "0 0 1 * *", "@yearly": "0 0 1 1 *", "@annually": "0 0 1 1 *"}
_RANGES = ((0, 59), (0, 23), (1, 31), (1, 12), (0, 7))


class Cron:
    """A five-field cron expression (numbers, *, lists, ranges, steps; day of week 0 or 7 = Sunday)."""

    def __init__(self, expr: str):
        text = PRESETS.get(str(expr).strip(), str(expr).strip())
        parts = text.split()
        if len(parts) != 5:
            raise ValueError(f"not a cron expression: {expr!r}")
        self.sets = [self._field(p, lo, hi) for p, (lo, hi) in zip(parts, _RANGES)]
        if 7 in self.sets[4]:
            self.sets[4] = (self.sets[4] - {7}) | {0}
        self.dom_any, self.dow_any = parts[2] == "*", parts[4] == "*"

    @staticmethod
    def _field(p: str, lo: int, hi: int) -> set:
        out = set()
        for item in p.split(","):
            rng, _, step = item.partition("/")
            if rng == "*":
                a, b = lo, hi
            elif "-" in rng:
                a, b = (int(x) for x in rng.split("-", 1))
            else:
                a = b = int(rng)
                if step:
                    b = hi
            out.update(range(a, b + 1, int(step) if step else 1))
        if not out or min(out) < lo or max(out) > hi:
            raise ValueError(f"cron field out of range: {p!r}")
        return out

    def _day_ok(self, d: dt.date) -> bool:
        dom, dow = d.day in self.sets[2], (d.isoweekday() % 7) in self.sets[4]
        if self.dom_any or self.dow_any:            # cron: both restricted -> either matches
            return dom and dow
        return dom or dow

    def _on_day(self, d: dt.date) -> list:
        if d.month not in self.sets[3] or not self._day_ok(d):
            return []
        return [dt.datetime(d.year, d.month, d.day, hh, mm, tzinfo=UTC)
                for hh in sorted(self.sets[1]) for mm in sorted(self.sets[0])]

    def latest(self, at: dt.datetime, days: int = 400) -> dt.datetime | None:
        """The latest tick at or before ``at`` (aware)."""
        at = at.astimezone(UTC)
        for k in range(days):
            d = at.date() - dt.timedelta(days=k)
            ticks = [t for t in self._on_day(d) if t <= at]
            if ticks:
                return ticks[-1]
        return None

    def next(self, at: dt.datetime, days: int = 400) -> dt.datetime | None:
        """The first tick at or after ``at`` (aware)."""
        at = at.astimezone(UTC)
        for k in range(days):
            d = at.date() + dt.timedelta(days=k)
            ticks = [t for t in self._on_day(d) if t >= at]
            if ticks:
                return ticks[0]
        return None


def cron_of(schedule) -> Cron | None:
    """The pipeline's Airflow schedule as a Cron; None for no schedule ("@once", None, unreadable)."""
    if schedule in (None, "", "None", "@once") or not isinstance(schedule, str):
        return None
    try:
        return Cron(schedule)
    except (ValueError, TypeError):
        return None


def data_due(spec, now: dt.datetime) -> dt.datetime | None:
    """The latest moment (naive, workspace time) a period of this dated source came due, at or
    before ``now``; None for a source without an arrival time (static, irregular, or no
    available_after_hours)."""
    after = getattr(spec, "available_after_hours", None)
    cad = getattr(spec, "cadence", "static")
    if after is None or cad not in P.SCHEDULED:
        return None
    lag = dt.timedelta(hours=float(after))
    t = now - lag                                       # the latest period start that is due by now
    if cad == "hourly":
        start = t.replace(minute=0, second=0, microsecond=0)
    elif span := P.SPAN.get(cad):
        start = dt.datetime.combine(P.begins(t.date(), span), dt.time.min)
    elif cad == "daily":
        start = dt.datetime.combine(t.date(), dt.time.min)
    else:                                               # weekly: due at midnight of its weekday
        wd = getattr(spec, "weekday", None)
        wd = 0 if wd is None else int(wd)
        day = t.date() - dt.timedelta(days=(t.date().weekday() - wd) % 7)
        start = dt.datetime.combine(day, dt.time.min)
    return start + lag


def refresh_due(manifest, schedule, clock, tz: str, grace_hours: float,
                wall_now: dt.datetime | None = None) -> dict | None:
    """The latest moment the table should have been refreshed by, as far as it has passed by the
    grace: {"due_at", "deadline", "why", ...} (aware UTC datetimes), or None when nothing was due
    whose grace has passed (then the table cannot be stale)."""
    wall_now = (wall_now or dt.datetime.now(UTC)).astimezone(UTC)
    zone = ZoneInfo(tz or "UTC")
    grace = dt.timedelta(hours=float(grace_hours))
    cron = cron_of(schedule)
    candidates = []                                     # (due_at, deadline, why)

    # data: the latest period of a dated source that came due on the workspace clock
    work_now = clock.now()
    dues = [d for s in getattr(manifest, "sources", ()) if (d := data_due(s, work_now)) is not None]
    if dues:
        latest = max(dues)
        if clock.replay:
            # frozen: everything due by the frozen time was due at the latest when the clock was set
            try:
                set_at = dt.datetime.fromisoformat(str(clock.set_at)).replace(tzinfo=zone)
            except ValueError:
                set_at = None
            due_at = set_at.astimezone(UTC) if set_at else None
            why = f"data due by the workspace clock ({latest.isoformat(sep=' ')}), which was set then"
            if due_at is not None and due_at <= wall_now:
                candidates.append((due_at, ((cron.next(due_at) if cron else None) or due_at) + grace, why))
        else:
            # live: for each source, the latest period whose grace (from the first tick after it came
            # due) has passed; an earlier period stands in while the newest is still within its grace
            for s in getattr(manifest, "sources", ()):
                d = data_due(s, work_now)
                for _ in range(400):
                    if d is None:
                        break
                    due_at = d.replace(tzinfo=zone).astimezone(UTC)
                    deadline = ((cron.next(due_at) if cron else None) or due_at) + grace
                    if deadline <= wall_now:
                        candidates.append((due_at, deadline, f"data due at {d.isoformat(sep=' ')} (workspace time)"))
                        break
                    d = data_due(s, d - dt.timedelta(seconds=1))

    # schedule: a pipeline with a source that has no period of its own loads at its ticks
    undated = any(data_due(s, work_now) is None for s in getattr(manifest, "sources", ())) or not dues
    if cron and undated:
        tick = cron.latest(wall_now - grace)
        if tick is not None:
            candidates.append((tick, tick + grace, f"scheduled run at {tick.isoformat(sep=' ')} (UTC)"))
    if not cron and not dues:
        # no schedule and no dated source: the old rule, a load within the grace of each day's end
        day_end = dt.datetime.combine(wall_now.date(), dt.time.min, tzinfo=UTC)
        candidates.append((day_end - grace, day_end, "no schedule: once a day"))

    passed = [c for c in candidates if c[1] <= wall_now]
    if not passed:
        return None
    due_at, deadline, why = max(passed, key=lambda c: c[0])
    return {"due_at": due_at, "deadline": deadline, "why": why, "clock": "replay" if clock.replay else "live",
            "workspace_now": work_now.isoformat(sep=" "), "wall_now": wall_now}
