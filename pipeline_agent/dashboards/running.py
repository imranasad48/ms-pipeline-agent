"""May this be added up? (brief X9, E1.) Part of the "reconciles" check of a NEW chart (checks.py), worked out from the
table's own rows; no name is read and no AI is asked.

A running total holds, in every row, all that came before it: the amount so far, a meter, a level. Two totals made of
one are wrong although every group adds up:

* the running total itself, added over several days: each day counts all the days before it again;
* its changes from one day to the next, added over all days, when they no longer lead to the total that stands on
  the latest day (a member of the table that was renamed starts again with its full total as its first change).

What a running total is: the table's contract names one time column and the columns that identify a member
(its unique key). Between one row of a member and its next

* another number of the row is exactly the difference, in ``running.agree_share`` of the rows that moved; or
* it moved and did not fall, in ``running.agree_share`` of them;

and there are at least ``running.moves_min`` such rows. A table without such a key cannot be judged, and the check says so.
"""
from __future__ import annotations

from dataclasses import replace

from ..runtime.storage.charts import compile_chart
from .fmt import number as _n


def _q(engine, alias: str, cols: list) -> list:
    return [engine.col(alias, c) for c in cols]


def moves(table: str, day: str, who: list, col: str, others: list, catalog: dict, engine) -> tuple:
    """The one statement: (sql, names) counting, over each member's row after row, how often ``col`` rose and fell,
    and for every other number how often it is the change of ``col``, or ``col`` the change of it."""
    engine = replace(engine, zone=str(catalog.get("timezone") or "UTC"))
    info = catalog["tables"][table]["columns"][day]
    order = engine.day_of(engine.col("b", day), info.get("type", ""))
    part = ("PARTITION BY " + ", ".join(_q(engine, "b", who)) + " ") if who else ""
    cols = [col, *others]
    inner = ", ".join(f"{engine.col('b', c)} AS v{i}, {engine.col('b', c)} - LAG({engine.col('b', c)}) OVER ({part}ORDER BY {order}) AS d{i}"
                      for i, c in enumerate(cols))
    same = lambda a, b: f"ABS({a} - {b}) <= 0.000001 * (1 + ABS({b}))"      # noqa: E731  (the same number, as a computer keeps it)
    out = ["SUM(CASE WHEN d0 > 0 THEN 1 ELSE 0 END)", "SUM(CASE WHEN d0 < 0 THEN 1 ELSE 0 END)"]
    for i in range(1, len(cols)):
        out += [f"SUM(CASE WHEN d0 <> 0 OR (d0 = 0 AND v{i} <> 0) THEN 1 ELSE 0 END)",
                f"SUM(CASE WHEN (d0 <> 0 OR v{i} <> 0) AND {same(f'v{i}', 'd0')} THEN 1 ELSE 0 END)",
                f"SUM(CASE WHEN d{i} <> 0 OR (d{i} = 0 AND v0 <> 0) THEN 1 ELSE 0 END)",
                f"SUM(CASE WHEN (d{i} <> 0 OR v0 <> 0) AND {same('v0', f'd{i}')} THEN 1 ELSE 0 END)"]
    return f"SELECT {', '.join(f'{x} AS n{i}' for i, x in enumerate(out))} FROM (SELECT {inner} FROM {engine.table(table)} AS b) AS m"


def relation(got: list, others: list, limits: dict) -> tuple:
    """(is it a running total, the running total it is the change of or None) from the counts of ``moves``."""
    share, least = float(limits["agree_share"]), float(limits["moves_min"])
    n = [float(x or 0) for x in got]
    enough = lambda of, hits: of >= least and hits >= share * of        # noqa: E731
    level, change_of = enough(n[0] + n[1], n[0]), None
    for i, c in enumerate(others):
        a, b, x, y = n[2 + 4 * i: 6 + 4 * i]
        level = level or enough(a, b)
        if change_of is None and enough(x, y):
            change_of = c
    return level and change_of is None, change_of


def judge(chart: dict, catalog: dict, engine, select, total) -> tuple:
    """(passed, what to say) for a chart that adds up a column. ``total``: the chart's own total."""
    m = chart.get("measure") or {}
    col, t = str(m.get("column") or ""), chart.get("table")
    if m.get("kind") != "sum" or m.get("times") or "." in col:
        return True, ""
    tab = catalog["tables"][t]
    cols = tab["columns"]
    limits = catalog.get("limits") or {}
    if not limits:
        return True, ""
    name = lambda c: f"“{cols[c].get('name') or c}”"                 # noqa: E731
    keys = [k for k in tab.get("keys") or [] if sum(cols.get(c, {}).get("kind") == "time" for c in k) == 1 and all(c in cols for c in k)]
    if not keys:
        if any(i["kind"] == "time" for i in cols.values()) and not tab.get("keys"):
            return True, f"it could not be checked whether {name(col)} is a running total: no check says what identifies a row"
        return True, ""                                            # one row a member: nothing goes from day to day
    key = min(keys, key=len)
    day = next(c for c in key if cols[c]["kind"] == "time")
    who = [c for c in key if c != day]
    others = [c for c, i in cols.items() if i["kind"] == "number" and c != col and c not in key]
    level, change_of = relation(select(moves(t, day, who, col, others, catalog, engine), [], [t])["rows"][0], others, limits)
    g = chart.get("group") or {}
    on = [f for f in chart.get("filters") or [] if f.get("column") == day]
    if level:
        one_day = any(f.get("op") == "=" for f in on) or (g.get("by") == "time" and g.get("column") == day and (g.get("grain") or "day") == "day")
        if one_day:
            return True, ""
        return False, (f"it adds up {name(col)} over several days, and {name(col)} is a running total: every day already holds all that "
                       f"came before it. Take one day (a filter {day!r} = \"latest\"), or draw it by day")
    if change_of and not on and g.get("by") != "time":
        one = {**chart, "measure": {"kind": "sum", "column": change_of}, "group": None, "kind": "number",
               "filters": [*(chart.get("filters") or []), {"column": day, "op": "=", "value": "latest"}]}
        q = compile_chart(one, catalog, engine)
        stands = select(q.sql, q.params, q.tables)["rows"][0][0]
        if stands is not None and total is not None and abs(float(total) - float(stands)) > float(limits["sum_tolerance"]) * max(1.0, abs(float(stands))):
            return False, (f"{name(col)} is the change of {name(change_of)} from one day to the next. Added up, the changes give {_n(total, 'sum')}, and "
                           f"{name(change_of)} stands at {_n(stands, 'sum')} on the latest day: the changes do not lead to it. For the total, show "
                           f"{name(change_of)} on the latest day (a filter {day!r} = \"latest\")")
    return True, ""
