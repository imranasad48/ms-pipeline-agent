"""A chart of a dashboard, as ONE read-only SELECT for the workspace's engine (brief X3, stage 2).

A chart is structured (pipeline_agent/dashboards/definition.py), never SQL: one ready table of the
workspace, optionally joined to the reference tables its reference checks already point to (the
links the data map draws), a measure, an optional grouping (by a time column per day, week or month,
or by a category column with an optional top N), simple filters, and a kind. This module is the ONLY
place that turns one into SQL, and the storage layer runs it (``Storage.select``) on the LIVE READY
layer only: the single entry to the warehouse stays where it was.

Every value from a definition reaches the statement as a query parameter; every name (table, column)
is taken from the catalog of the live ready tables and quoted, never from the definition's text.

    q = compile_chart(chart, catalog, engine)       # engine: storage.chart_engine()
    q.sql, q.params                                 # the chart's rows
    q.check["total"]                                # the same measure, not grouped (reconciliation)
    q.check["grouped_all"]                          # every group (no top N), reduced to one row
    q.check["base"]                                 # the table's own row count and the measure
                                                    # column's non-empty values

``catalog``: {"tables": {table: {"name", "rows", "columns": {column: {"name", "kind"}}}},
"links": [{"from", "column", "to", "to_column"}], "today": "YYYY-MM-DD", "timezone": <IANA name>}. ``today``: the workspace's
day (clock.py), which "today", "today-7" or "today+30" in a filter on a time column stands for: it is
worked out each time a chart is read, never when it was drawn up. "latest" and "latest-7" stand for the newest day
the column itself has (none after ``today``): what is there, whatever the clock says. ``kind``: number, time, text (what a column can
be used for), worked out by dashboards/catalog.py.
"""
from __future__ import annotations

import datetime as dt
import re
from dataclasses import dataclass, field, replace

MEASURES = ("count", "count_distinct", "sum", "avg", "median", "min", "max", "share")
NUMERIC_MEASURES = ("sum", "avg", "median")
OPS = {"=": "=", "!=": "<>", ">": ">", ">=": ">=", "<": "<", "<=": "<=", "is empty": "IS NULL", "is not empty": "IS NOT NULL"}
GRAINS = ("day", "week", "month")
VERSION = 3                                        # raised when a definition's numbers can come out differently (kept rows are read again)
ROW_LIMIT = 500                                    # a chart never has more rows than this
TOP_LIMIT = 50


DAY = re.compile(r"^\s*\d{4}-\d{2}-\d{2}\s*$")
TODAY = re.compile(r"^\s*today\s*(?:([+-])\s*(\d{1,4})\s*(?:days?|d)?)?\s*$", re.I)


def day_value(value, today: str | None) -> str | None:
    """"today", "today-7", "today+30" as that day (ISO text); None when it says no such thing."""
    m = TODAY.match(str(value if value is not None else ""))
    if not m:
        return None
    d = dt.date.fromisoformat(str(today)[:10]) if today else dt.date.today()
    n = int(m.group(2) or 0)
    return (d + dt.timedelta(days=-n if m.group(1) == "-" else n)).isoformat()


LATEST = re.compile(r"^\s*latest\s*(?:-\s*(\d{1,4})\s*(?:days?|d)?)?\s*$", re.I)


def latest_back(value) -> int | None:
    """"latest" -> 0, "latest-7" -> 7: that many days before the newest day the data has (brief X9, E1); None when
    it says no such thing."""
    m = LATEST.match(str(value if value is not None else ""))
    return int(m.group(1) or 0) if m else None


def uses_today(chart: dict) -> bool:
    """Does what this chart shows depend on the day it is read?"""
    if (chart.get("group") or {}).get("whole"):                 # whether its last period is over
        return True
    conds = list(chart.get("filters") or []) + [(chart.get("measure") or {}).get("where") or {}]
    return any(isinstance(c, dict) and (TODAY.match(str(c.get("value") if c.get("value") is not None else ""))
                                        or latest_back(c.get("value")) is not None) for c in conds)


class ChartError(ValueError):
    """A chart that cannot be made into a statement (the reason, in plain words)."""


# a time that says its offset (no dot in it: the storage reads what stands between backticks as a table's name)
OFFSET = r"[0-9]:[0-9][0-9][^ ]*(Z|[+-][0-9][0-9]:?[0-9][0-9])$"
ZONE = re.compile(r"^[A-Za-z][A-Za-z0-9_+/-]{0,60}$")                   # an IANA name; anything else is UTC


def pa_day(value, zone: str) -> str | None:
    """The day (YYYY-MM-DD) of a time kept as text, in ``zone``: what the local file's charts call, and
    what BigQuery works out with DATE(…, zone)."""
    from zoneinfo import ZoneInfo
    if value is None:
        return None
    try:
        t = dt.datetime.fromisoformat(str(value).strip())
    except ValueError:
        return None
    return (t.astimezone(ZoneInfo(zone)) if t.tzinfo else t).date().isoformat()


class pa_median:
    """The middle value of a group, worked out from its rows: what the local file's charts call (brief AC2, stage 2). Of an even
    number of rows, halfway between the two in the middle, as BigQuery's PERCENTILE_CONT(x, 0.5) gives it."""

    def __init__(self):
        self.values: list = []

    def step(self, value) -> None:
        if isinstance(value, (int, float)):
            self.values.append(value)

    def finalize(self):
        import statistics
        return statistics.median(self.values) if self.values else None


@dataclass
class Engine:
    """Where a chart's statement runs: ``dialect`` "sqlite" or "bigquery", and how a live ready
    table is named there."""
    dialect: str
    project: str = ""
    dataset: str = ""
    prefix: str = ""
    zone: str = "UTC"                              # the workspace's time zone (the catalog's "timezone")

    def table(self, t: str) -> str:
        if self.dialect == "bigquery":
            return f"`{self.project}.{self.dataset}.{self.prefix}{t}`"
        return '"' + t.replace('"', '""') + '"'

    def col(self, alias: str, c: str) -> str:
        if self.dialect == "bigquery":
            return f"{alias}.`{c}`"
        return f'{alias}."' + c.replace('"', '""') + '"'

    def param(self, i: int) -> str:
        return f"@p{i}" if self.dialect == "bigquery" else f":p{i}"      # named: the order in the text does not matter

    def _day(self, expr: str, kind: str) -> str:
        """The calendar day a time falls on IN THE WORKSPACE'S ZONE. An instant (a timestamp, or text with
        an offset, "…T02:00:00+05:00") is read in that zone; a time without an offset is already local.
        Read in UTC, a delivery at two in the morning counted for the day before (brief X6)."""
        zone = self.zone if ZONE.match(self.zone or "") else "UTC"
        if self.dialect == "bigquery":
            if kind == "date":
                return expr
            if kind == "datetime":
                return f"DATE({expr})"
            if kind == "timestamp":
                return f"DATE({expr}, '{zone}')"
            return f"DATE(SAFE_CAST({expr} AS TIMESTAMP), IF(REGEXP_CONTAINS({expr}, r'{OFFSET}'), '{zone}', 'UTC'))"
        return f"pa_day({expr}, '{zone}')"

    def bucket(self, expr: str, grain: str, kind: str) -> str:
        d = self._day(expr, kind)
        if self.dialect == "bigquery":
            return {"day": f"CAST({d} AS STRING)", "week": f"CAST(DATE_TRUNC({d}, WEEK(MONDAY)) AS STRING)",
                    "month": f"CAST(DATE_TRUNC({d}, MONTH) AS STRING)"}[grain]
        return {"day": d, "week": f"date({d}, 'weekday 0', '-6 days')", "month": f"strftime('%Y-%m-01', {d})"}[grain]

    def back(self, day: str, n: int) -> str:
        """``n`` days before a day kept as text YYYY-MM-DD."""
        if not n:
            return day
        return f"CAST(DATE_SUB(CAST({day} AS DATE), INTERVAL {int(n)} DAY) AS STRING)" if self.dialect == "bigquery" else f"date({day}, '-{int(n)} days')"

    def day_of(self, expr: str, kind: str) -> str:
        """The calendar day of a time column, as text YYYY-MM-DD (for a time range)."""
        return f"CAST({self._day(expr, kind)} AS STRING)" if self.dialect == "bigquery" else self._day(expr, kind)


@dataclass
class Compiled:
    sql: str
    params: list                                   # [(name, value)]: name is p0, p1, ... (BigQuery)
    tables: list                                   # the live ready tables it reads
    columns: list                                  # the names of the result's columns
    check: dict = field(default_factory=dict)      # name -> (sql, params)


def _resolve(ref: str, chart: dict, catalog: dict) -> tuple:
    """(alias, table, column, info) of a column reference: "col" of the chart's table, or
    "ref_table.col" of a joined reference table."""
    base = chart["table"]
    tables = catalog["tables"]
    ref = str(ref or "")
    if "." in ref:
        t, c = ref.split(".", 1)
        joins = list(chart.get("joins") or [])
        if t not in joins:
            raise ChartError(f"the column {ref!r} is of a table the chart does not join")
        alias = f"j{joins.index(t)}"
    else:
        t, c, alias = base, ref, "b"
    info = ((tables.get(t) or {}).get("columns") or {}).get(c)
    if info is None:
        raise ChartError(f"the table {t!r} has no column {c!r}")
    return alias, t, c, info


def _link(base: str, ref: str, catalog: dict) -> dict:
    links = [x for x in catalog.get("links") or [] if x["from"] == base and x["to"] == ref]
    if not links:
        raise ChartError(f"{base!r} does not point to {ref!r}: a chart joins only a reference table its checks name")
    return links[0]


def period_edges(chart: dict, catalog: dict, engine: Engine) -> Compiled:
    """For a chart over time: each period with the first and last day found in it, over every row of the
    table (the chart's filters left out). What dashboards/periods.py judges the first and last period by."""
    engine = replace(engine, zone=str(catalog.get("timezone") or "UTC"))
    g = chart.get("group") or {}
    alias, t, c, info = _resolve(g.get("column"), chart, catalog)
    expr, typ = engine.col(alias, c), info.get("type", "")
    day = engine.day_of(expr, typ)
    label = engine.bucket(expr, g.get("grain") or "day", typ)
    if (g.get("grain") or "day") == "day":                    # only its two ends say anything about days
        one = f"SELECT {{0}}({day}) AS a, {{0}}({day}) AS b, {{0}}({day}) AS c FROM {engine.table(t)} AS {alias} WHERE {day} IS NOT NULL"
        sql = one.format("MIN") + " UNION ALL " + one.format("MAX")
    else:
        sql = (f"SELECT {label} AS a, MIN({day}) AS b, MAX({day}) AS c FROM {engine.table(t)} AS {alias} "
               f"WHERE {day} IS NOT NULL GROUP BY 1 ORDER BY 1 LIMIT {ROW_LIMIT + 1}")
    return Compiled(sql=sql, params=[], tables=[t], columns=["period", "first", "last"])


def newest_day(ref: str, chart: dict, catalog: dict, engine: Engine) -> Compiled:
    """The newest day in a time column, and the newest that is not after the workspace's day."""
    engine = replace(engine, zone=str(catalog.get("timezone") or "UTC"))
    _, t, c, info = _resolve(ref, chart, catalog)
    day = engine.day_of(engine.col("l", c), info.get("type", ""))
    return Compiled(sql=f"SELECT MAX({day}) AS a, MAX(CASE WHEN {day} <= {engine.param(0)} THEN {day} END) AS b FROM {engine.table(t)} AS l",
                    params=[("p0", str(day_value("today", catalog.get("today"))))], tables=[t], columns=["newest", "latest"])


def newest_value(ref: str, chart: dict, catalog: dict, engine: Engine) -> Compiled:
    """The largest value of a column that says which delivery a row is of (a year, a number, a day)."""
    _, t, c, info = _resolve(ref, chart, catalog)
    expr = engine.col("l", c)
    if info["kind"] == "time":
        expr = replace(engine, zone=str(catalog.get("timezone") or "UTC")).day_of(expr, info.get("type", ""))
    return Compiled(sql=f"SELECT MAX({expr}) AS a FROM {engine.table(t)} AS l", params=[], tables=[t], columns=["newest"])


def compile_chart(chart: dict, catalog: dict, engine: Engine, day_range: tuple | None = None) -> Compiled:
    """The chart's statement and the statements its checks run. ``day_range``: (first, last) day,
    "YYYY-MM-DD", applied to the chart's time grouping (a chart grouped by time only)."""
    tables = catalog["tables"]
    engine = replace(engine, zone=str(catalog.get("timezone") or "UTC"))
    base = chart.get("table")
    if base not in tables:
        raise ChartError(f"{base!r} is not a ready table of this workspace")
    params: list = []

    def p(v) -> str:
        params.append((f"p{len(params)}", v))
        return engine.param(len(params) - 1)

    def condition(alias: str, c: str, info: dict, op: str, val, table: str) -> str:
        """One comparison of a column with a value, for a filter or a share."""
        expr = engine.col(alias, c)
        if op in ("is empty", "is not empty"):
            return f"{expr} {OPS[op]}"
        if info["kind"] == "number":
            if latest_back(val) == 0:              # the newest delivery, where its year or its number stands in a column
                return f"{expr} {OPS[op]} (SELECT MAX({engine.col('l', c)}) FROM {engine.table(table)} AS l)"
            try:
                val = float(val) if "." in str(val) else int(val)
            except (TypeError, ValueError):
                raise ChartError(f"the filter on {c!r} compares a number with {val!r}") from None
            return f"{expr} {OPS[op]} {p(val)}"
        if info["kind"] == "time":
            n = latest_back(val)
            if n is not None:                      # the newest day the table has, and none that is still to come
                mine = engine.day_of(engine.col("l", c), info.get("type", ""))
                newest = f"(SELECT MAX({mine}) FROM {engine.table(table)} AS l WHERE {mine} <= {p(str(day_value('today', catalog.get('today'))))})"
                return f"{engine.day_of(expr, info.get('type', ''))} {OPS[op]} {engine.back(newest, n)}"
            day = day_value(val, catalog.get("today"))
            if day is not None or engine.dialect == "bigquery" or DAY.match(str(val)):
                return f"{engine.day_of(expr, info.get('type', ''))} {OPS[op]} {p(day or str(val))}"
        return f"CAST({expr} AS {'STRING' if engine.dialect == 'bigquery' else 'TEXT'}) {OPS[op]} {p(str(val))}"

    # FROM and the joins (each one a link the data map draws)
    frm = f"{engine.table(base)} AS b"
    read = [base]
    for i, ref in enumerate(chart.get("joins") or []):
        if ref not in tables:
            raise ChartError(f"{ref!r} is not a ready table of this workspace")
        ln = _link(base, ref, catalog)
        frm += (f" LEFT JOIN {engine.table(ref)} AS j{i} ON {engine.col('b', ln['column'])} = "
                f"{engine.col(f'j{i}', ln['to_column'])}")
        read.append(ref)

    # WHERE: the filters
    conds = []
    for f in chart.get("filters") or []:
        alias, ft, c, info = _resolve(f.get("column"), chart, catalog)
        op = str(f.get("op") or "")
        if op not in OPS:
            raise ChartError(f"{op!r} is not a comparison a filter can make")
        conds.append(condition(alias, c, info, op, f.get("value"), ft))

    # the measure
    m = chart.get("measure") or {}
    kind = m.get("kind")
    if kind not in MEASURES:
        raise ChartError(f"{kind!r} is not a measure")
    if kind == "count":
        value, n = "COUNT(*)", "COUNT(*)"
        mcol = None
    elif kind == "share":
        w = m.get("where") or {}
        alias, wt, c, info = _resolve(w.get("column"), chart, catalog)
        op = str(w.get("op") or "")
        if op not in OPS:
            raise ChartError(f"{op!r} is not a comparison a share can count")
        if info["kind"] == "number" and op not in ("is empty", "is not empty"):
            try:
                float(w.get("value"))
            except (TypeError, ValueError):
                raise ChartError(f"the share compares the number column {c!r} with {w.get('value')!r}") from None
        cond = condition(alias, c, info, op, w.get("value"), wt)
        value = f"100.0 * SUM(CASE WHEN {cond} THEN 1 ELSE 0 END) / NULLIF(COUNT(*), 0)"
        n, mcol = "COUNT(*)", None
    else:
        alias, _, c, info = _resolve(m.get("column"), chart, catalog)
        if kind in NUMERIC_MEASURES + ("min", "max") and info["kind"] != "number" and not (
                kind in ("min", "max") and info["kind"] == "time"):
            raise ChartError(f"the {kind} of {c!r} needs a number column")
        expr = engine.col(alias, c)
        if m.get("times"):                         # a total of one number times another (a price difference, a quantity)
            if kind != "sum":
                raise ChartError("only a sum multiplies its column by another")
            a2, _, c2, i2 = _resolve(m["times"], chart, catalog)
            if i2["kind"] != "number":
                raise ChartError(f"{c2!r} is not a number column, so nothing can be multiplied by it")
            expr = f"{expr} * {engine.col(a2, c2)}"
        if m.get("with"):                          # what the number is one of: the number and these together are one thing
            if kind != "count_distinct":
                raise ChartError("only a count of different things names what they are counted together with")
            text = "STRING" if engine.dialect == "bigquery" else "TEXT"
            also = [_resolve(w, chart, catalog) for w in m["with"]]
            expr = " || '|' || ".join(f"CAST({x} AS {text})" for x in [*(engine.col(a, k) for a, _, k, _ in also), expr])
        mcol = expr
        value = {"median": f"pa_median({expr})", "count_distinct": f"COUNT(DISTINCT {expr})", "sum": f"SUM({expr})", "avg": f"AVG({expr})",
                 "min": f"MIN({expr})", "max": f"MAX({expr})"}[kind]
        n = f"COUNT({expr})"

    # the grouping
    g = chart.get("group") or {}
    label = None
    if g:
        alias, _, c, info = _resolve(g.get("column"), chart, catalog)
        expr = engine.col(alias, c)
        if g.get("by") == "time":
            if info["kind"] != "time":
                raise ChartError(f"{c!r} is not a time column, so it cannot be grouped by day, week or month")
            grain = g.get("grain") or "day"
            if grain not in GRAINS:
                raise ChartError(f"{grain!r} is not day, week or month")
            label = engine.bucket(expr, grain, info.get("type", ""))
            if day_range:
                conds.append(f"{engine.day_of(expr, info.get('type', ''))} >= {p(str(day_range[0]))}")
                conds.append(f"{engine.day_of(expr, info.get('type', ''))} <= {p(str(day_range[1]))}")
        elif g.get("by") == "category":
            label = f"CAST({expr} AS {'STRING' if engine.dialect == 'bigquery' else 'TEXT'})"
        else:
            raise ChartError("a chart is grouped by time or by category")
    where = (" WHERE " + " AND ".join(conds)) if conds else ""

    out_cols = (["group", "value"] if label else ["value"])
    at_once = frm, where, value, n                  # what the figure over all rows is asked of
    if kind == "median" and engine.dialect == "bigquery":       # there a middle value is worked out beside the rows
        inner = lambda by: (f"(SELECT {by or 'NULL'} AS g, {mcol} AS x, PERCENTILE_CONT({mcol}, 0.5) OVER ("                 # noqa: E731
                            f"{'PARTITION BY ' + by if by else ''}) AS m FROM {frm}{where}) AS q")
        at_once = inner(""), "", "ANY_VALUE(q.m)", "COUNT(q.x)"
        frm, where, value, n, label, mcol = inner(label), "", "ANY_VALUE(q.m)", "COUNT(q.x)", "q.g" if label else None, "q.x"
    if label:
        top = g.get("top")
        if g.get("by") == "time":
            order, limit = "1", ROW_LIMIT + 1
        else:
            order = "2 DESC, 1"
            limit = min(int(top), TOP_LIMIT) if top else ROW_LIMIT + 1
        sql = (f"SELECT {label} AS grp, {value} AS value FROM {frm}{where} GROUP BY 1 ORDER BY {order} "
               f"LIMIT {int(limit)}")
        # every group (no top N), reduced to one row: how many, their sum, smallest, largest, and the
        # sum of each group's value times its rows with the sum of those rows (a weighted average)
        grouped_all = (f"SELECT COUNT(*) AS n_groups, SUM(value) AS sum_v, MIN(value) AS min_v, MAX(value) AS max_v, "
                       f"SUM(value * n) AS sum_vn, SUM(n) AS sum_n FROM (SELECT {label} AS grp, {value} AS value, "
                       f"{n} AS n FROM {frm}{where} GROUP BY 1) AS g")
    else:
        sql = f"SELECT {value} AS value FROM {frm}{where}"
        grouped_all = ""
    total = f"SELECT {at_once[2]} AS value, {at_once[3]} AS n FROM {at_once[0]}{at_once[1]}"
    nonempty = f"COUNT({mcol})" if mcol else "COUNT(*)"
    base_sql = (f"SELECT (SELECT COUNT(*) FROM {engine.table(base)}) AS table_rows, {nonempty} AS filled "
                f"FROM {frm}{where}")
    check = {"total": (total, list(params)), "base": (base_sql, list(params))}
    if grouped_all:
        check["grouped_all"] = (grouped_all, list(params))
    return Compiled(sql=sql, params=list(params), tables=read, columns=out_cols, check=check)
