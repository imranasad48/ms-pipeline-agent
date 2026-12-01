"""Calendar logic: which files SHOULD exist for a business date, and when -- from the contract's
``schedule`` and the date tokens of its ``path_pattern`` (pipeline_agent/contracts/periods.py).

    hourly     24 files per business date, one per hour; due at hour start + available_after_hours
    daily      one file per business date; due at midnight + available_after_hours
    weekly     one file on the business date whose weekday is ``weekday``; due at that day's
               midnight + available_after_hours; its period is the ISO week containing that day
    irregular  whatever files exist whose name carries the business date (none expected);
               due at period start + available_after_hours when declared
    static     the same single file every day; no period, no arrival time
"""
from __future__ import annotations

import datetime as dt
from dataclasses import dataclass
from pathlib import Path

from ..contracts import periods as P
from .manifest import SourceSpec

DATA_ROOT_VAR = P.DATA_ROOT_VAR
_HOUR, _DAY, _WEEK = dt.timedelta(hours=1), dt.timedelta(days=1), dt.timedelta(days=7)


@dataclass(frozen=True)
class ExpectedFile:
    """One file the calendar says must exist (whether or not it does)."""

    path: Path
    rel: str                         # path relative to data root (+ '#table'), used in incidents
    table: str | None                # sqlite table, if any
    available_at: dt.datetime | None  # naive local time, like file mtimes
    start: dt.datetime | None = None   # first instant the file covers (naive local)
    end: dt.datetime | None = None     # first instant it no longer covers


def relative_pattern(spec: SourceSpec) -> str:
    return P.relative(spec.path_pattern)


def _slot(spec: SourceSpec, data_root: Path, rel: str, start, end, due_midnight=None):
    table = spec.table
    base = due_midnight if due_midnight is not None else start
    avail = (base + dt.timedelta(hours=spec.available_after_hours)
             if base is not None and spec.available_after_hours is not None else None)
    return ExpectedFile(Path(data_root) / rel, rel + (f"#{table}" if table else ""), table,
                        avail, start, end)


def _week_start(day: dt.date) -> dt.datetime:
    return dt.datetime.combine(day - dt.timedelta(days=day.weekday()), dt.time.min)


def listing(spec: SourceSpec, data_root: Path, cache: dict | None = None) -> list:
    """[(rel, FilePeriod)] of the files present for a dated source (cached per run if given)."""
    key = ("listing", spec.fingerprint, str(data_root))
    if cache is not None and key in cache:
        return cache[key]
    out = P.list_matches(spec.path_pattern, data_root)
    if cache is not None:
        cache[key] = out
    return out


def expected_files(spec: SourceSpec, business_date: dt.date, data_root: Path,
                   cfg: dict | None = None, cache: dict | None = None) -> list[ExpectedFile]:
    """The concrete files due on a date (see the module doc)."""
    pat = relative_pattern(spec)
    midnight = dt.datetime.combine(business_date, dt.time.min)
    if spec.cadence == "static":
        return [_slot(spec, data_root, pat, None, None)]
    if spec.cadence == "daily":
        return [_slot(spec, data_root, P.render(pat, P.values_for(business_date)),
                      midnight, midnight + _DAY)]
    if spec.cadence == "hourly":
        return [_slot(spec, data_root, P.render(pat, P.values_for(business_date, h)),
                      midnight + h * _HOUR, midnight + (h + 1) * _HOUR) for h in range(24)]
    if spec.cadence == "weekly":
        if business_date.weekday() != spec.weekday:
            return []
        start = _week_start(business_date)
        return [_slot(spec, data_root, P.render(pat, P.values_for(business_date)),
                      start, start + _WEEK, due_midnight=midnight)]
    if spec.cadence == "irregular":
        out = []
        for rel, per in listing(spec, data_root, cache):
            if per.day != business_date:
                continue
            start = midnight + (per.hour or 0) * _HOUR
            out.append(_slot(spec, data_root, rel, start, start + (_HOUR if per.hour is not None else _DAY)))
        return out
    raise ValueError(f"{spec.source_id}: unknown cadence {spec.cadence!r}")


def due_date(spec: SourceSpec, per: P.FilePeriod) -> dt.date | None:
    """The business date on which a file with this period is checked (None if never)."""
    if spec.cadence == "weekly":
        if per.iso_week is not None:
            return dt.date.fromisocalendar(per.iso_week[0], per.iso_week[1], spec.weekday + 1)
        return per.day if per.day is not None and per.day.weekday() == spec.weekday else None
    return per.day


def due_dates(spec: SourceSpec, data_root: Path, cache: dict | None = None) -> list:
    """Sorted business dates for which this dated source has at least one file present."""
    if not spec.dated:
        return []
    return sorted({d for _, per in listing(spec, data_root, cache)
                   if (d := due_date(spec, per)) is not None})


def history_window(manifests, data_root: Path, mode: str = "complete",
                   cache: dict | None = None) -> tuple[dt.date, dt.date]:
    """Business-date window of the data history, from the contracts' file patterns.

    complete  the span every scheduled source (hourly/daily/weekly) covers: from the latest first
              due date to the earliest last due date. Used by calibration: replaying it never asks
              for a file before its source's history began or after it ended.
    any       from the earliest first due date to the latest last due date of any dated source.
    Raises ValueError if no dated source has files.
    """
    spans = []
    seen = set()
    for m in manifests:
        for s in m.sources:
            if s.fingerprint in seen or not s.dated:
                continue
            seen.add(s.fingerprint)
            if mode == "complete" and s.cadence == "irregular":
                continue
            ds = due_dates(s, data_root, cache)
            if ds:
                spans.append((ds[0], ds[-1]))
    if not spans:
        raise ValueError(f"no dated source has files under {data_root}")
    if mode == "complete":
        lo, hi = max(a for a, _ in spans), min(b for _, b in spans)
        if lo > hi:
            raise ValueError(f"the dated sources under {data_root} share no common span")
        return lo, hi
    return min(a for a, _ in spans), max(b for _, b in spans)


def period_step(spec: SourceSpec) -> dt.timedelta:
    return _WEEK if spec.cadence == "weekly" else _DAY


def preceding_files(spec: SourceSpec, business_date: dt.date, data_root: Path,
                    cfg: dict | None = None, cache: dict | None = None) -> list:
    """For each file expected on ``business_date``: (file, the file one period before it).

    Hourly -> the previous hour (hour 0 looks at yesterday's hour 23); daily -> yesterday;
    weekly -> last week; irregular -> the previous file present. Static: no previous period.
    """
    today = expected_files(spec, business_date, data_root, cache=cache)
    if not spec.dated or not today:
        return []
    if spec.cadence == "irregular":
        files = [rel for rel, _ in listing(spec, data_root, cache)]
        pairs = []
        for f in today:
            rel = f.rel.split("#", 1)[0]
            i = files.index(rel) if rel in files else -1
            if i > 0:
                prev_rel = files[i - 1]
                pairs.append((f, _slot(spec, data_root, prev_rel, None, None)))
        return pairs
    before = expected_files(spec, business_date - period_step(spec), data_root, cache=cache)
    combined = before + today
    return [(f, combined[len(before) + i - 1]) for i, f in enumerate(today)
            if len(before) + i - 1 >= 0]


def history_slots(spec: SourceSpec, business_date: dt.date, periods: int, data_root: Path,
                  cache: dict | None = None) -> list:
    """Expected files, oldest first, ending with ``business_date``'s, covering >= periods + 1 periods."""
    if spec.cadence == "irregular":
        files = [rel for rel, per in listing(spec, data_root, cache) if per.day and per.day <= business_date]
        return [_slot(spec, data_root, rel, None, None) for rel in files[-(periods + 1):]]
    step = period_step(spec)
    days = (periods // 24 + 2) if spec.cadence == "hourly" else periods + 1
    slots = []
    for k in range(days, -1, -1):
        slots += expected_files(spec, business_date - k * step, data_root, cache=cache)
    return slots
