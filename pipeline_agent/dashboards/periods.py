"""The first and the last period of a chart over time (brief X7, 1.2). A week the data covers only from
its Friday, or up to its Wednesday, draws a jump or a collapse that did not happen.

Judged from two things, never from a name: the data's own dates (the first and last day found in each
day, week or month of the table's time column, without the chart's filters: a rare thing does not make a
week incomplete) and the workspace's day.

  first   its days begin later than those of every other period do
  last    its days end sooner than those of every other period do; or it still runs on the workspace's
          day, and its days end sooner than is usual, or on a day that is not over
A weekly count made each Monday is whole once its Monday has come. When nothing whole would be left,
everything is shown and that is said. Only a chart marked ``group.whole`` is treated so (definition.py
``whole_periods``): a dashboard accepted before the mark existed shows what its owner accepted.
"""
from __future__ import annotations

import datetime as dt
from statistics import median


def bucket_start(day: dt.date, grain: str) -> dt.date:
    if grain == "week":
        return day - dt.timedelta(days=day.weekday())
    return day.replace(day=1) if grain == "month" else day


def bucket_end(start: dt.date, grain: str) -> dt.date:
    """The last day of the day, week or month that starts on ``start``."""
    if grain == "week":
        return start + dt.timedelta(days=6)
    if grain == "month":
        return (start.replace(day=28) + dt.timedelta(days=4)).replace(day=1) - dt.timedelta(days=1)
    return start


def judge(edges: list, grain: str, today: dt.date, today_over: bool) -> dict:
    """``edges``: [(period's first day, first day with data, last day with data)] in order.
    {"first", "last": the period left out at each end or None, "range": (first, last) day to keep or None
    when nothing is left out, "kept": True when they are incomplete and shown all the same}."""
    out = {"first": None, "last": None, "range": None, "kept": False}
    if not edges:
        return out
    late = [(a - s).days for s, a, _ in edges]
    left = [(bucket_end(s, grain) - b).days for s, _, b in edges]
    s, _, b = edges[-1]
    running = s <= today and (bucket_end(s, grain) > today or (bucket_end(s, grain) == today and not today_over))
    if len(edges) > 1:
        if late[0] > max(late[1:]):
            out["first"] = edges[0][0]
        if left[-1] > max(left[:-1]) or (running and left[-1] > median(left[:-1])):
            out["last"] = s
    if running and b >= today and not today_over:
        out["last"] = s
    if not (out["first"] or out["last"]):
        return out
    whole = [x for x in edges if x[0] not in (out["first"], out["last"])]
    if not whole:
        return {**out, "kept": True}
    return {**out, "range": (whole[0][0] if out["first"] else edges[0][0], bucket_end(whole[-1][0], grain))}


def clip(edges: list, grain: str, rng: tuple) -> tuple:
    """A range of days a person picked, moved in to whole periods where it cuts one that has data on the
    other side of the cut. The range as it is when no whole period would be left."""
    a, b = rng
    lo, hi = a, b
    for s, first, last in edges:
        end = bucket_end(s, grain)
        if s < a <= end and first < a:
            lo = end + dt.timedelta(days=1)
        if s <= b < end and last > b:
            hi = s - dt.timedelta(days=1)
    return (lo, hi) if lo <= hi else (a, b)


def _day(x: dt.date) -> str:
    return f"{x.day} {x:%B %Y}"


def said(got: dict, grain: str) -> str:
    """One line for under the chart, "" when nothing is left out."""
    a, b = got.get("first"), got.get("last")
    if not (a or b):
        return ""
    of = {"week": "from {}", "month": "{}", "day": "{}"}[grain]
    name = lambda x: of.format(f"{x:%B %Y}" if grain == "month" else _day(x))          # noqa: E731
    if got.get("kept"):
        which = f"The first and the last {grain} are" if a and b and a != b else f"The {'first' if a else 'last'} {grain} is"
        return which + " not complete: the data does not cover the whole of it." if "is" in which.split() else \
            which + " not complete: the data does not cover the whole of them."
    both = [f"the first {grain} ({name(a)})" if a else "", f"the last ({name(b)})" if a and b else f"the last {grain} ({name(b)})" if b else ""]
    both = [x for x in both if x]
    text = " and ".join(both)
    return f"{text[0].upper()}{text[1:]} {'are' if len(both) > 1 else 'is'} left out, because the data does not cover {'them' if len(both) > 1 else 'it'} whole."


def always(grain: str) -> str:
    """The same for a chart read again and again (Grafana's own line under it): true whatever is loaded."""
    return f"A first or last {grain} that the data does not cover whole is left out."
