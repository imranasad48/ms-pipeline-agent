"""The fixed checks every chart passes before anyone sees it (brief X3, stage 2). No AI here: a chart
that fails one is dropped from the draft with the reason, and never drawn.

CHECKS, in order (the first that fails stops the rest):
  valid        the definition is valid, and every table and column exists with a type that fits its use
  scan         on BigQuery, a dry run first: a chart that would scan more than MAX_SCAN_BYTES is refused
  runs         its one statement runs read-only and returns at least one row and no more than ROW_LIMIT
  filled       the measured column is not entirely empty
               (a new draft also: a condition "= today-1" on a column that never goes past today is refused, for it
               shows nothing until that day's data is there; "latest" is what it means. Brief X9, E1)
  reconciles   the numbers agree: the groups of a grouped chart add up to the total worked out separately
               (a minimum or maximum: the smallest or largest group is the total; an average or share:
               the groups weighted by their rows give the total; distinct values: no group has more than
               the total, and the groups together have at least as many); a count never exceeds the
               table's row count; a share is between 0 and 100; a figure that stands for a group of rows is not
               added up or averaged once more, and a number that is only part of what names a row is not counted
               alone (again.py); a running total is not added over days, nor its changes when they do not lead to
               it (running.py)

They are asked of a draft, and again after every load of the chart's tables (agent.py ``follow``).

``run(chart, catalog, live)`` -> {"passed", "checks": [{"id", "said", "passed", "detail"}], "columns",
"rows", "sql", "params", "tables", "bytes_scanned", "reason"}.
"""
from __future__ import annotations

import datetime as dt
import math
import time

from ..runtime.storage import ScanTooLarge
from ..runtime.storage.charts import OPS, ROW_LIMIT, TODAY, ChartError, compile_chart, latest_back, newest_day, newest_value, period_edges
from ..dashboard.ui.words import count as _count
from . import again as AG
from . import definition as D
from . import periods as PD
from . import running as RT
from .fmt import number as _n

MAX_SCAN_BYTES = 100 * 1000 * 1000                 # 100 MB a chart may scan on BigQuery
TOLERANCE = 1e-6

CHECKS = (
    ("valid", "The definition is valid, and every table and column exists with a type that fits its use"),
    ("scan", f"It scans no more than {MAX_SCAN_BYTES // 1_000_000} MB (BigQuery: a dry run first)"),
    ("runs", f"Its query runs read-only and returns between 1 and {ROW_LIMIT} rows"),
    ("filled", "The measured column is not entirely empty"),
    ("reconciles", "Its numbers reconcile: the groups add up to the total, a count is never more than the "
                   "table's rows, a share is between 0 and 100, no average or running total is added up, and what is counted names one thing"),
)
SAID = dict(CHECKS)


def _num(v):
    if v is None:
        return None
    try:
        return float(v)
    except (TypeError, ValueError):
        return None


def _close(a, b) -> bool:
    if a is None or b is None:
        return a is None and b is None
    return math.isclose(a, b, rel_tol=1e-9, abs_tol=TOLERANCE * max(1.0, abs(a), abs(b)))


def reconcile(chart: dict, total_row: list, base_row: list, groups: list | None) -> tuple:
    """(passed, detail) of the numbers. ``total_row``: [value, n] of the ungrouped measure;
    ``base_row``: [table rows, filled]; ``groups``: [groups, sum, smallest, largest, sum of value x
    rows, sum of rows] over every group (no top N), or None for a chart that is not grouped."""
    kind = (chart.get("measure") or {}).get("kind")

    def f(v):
        return _n(v, kind) if v is not None else "no value"
    total = _num(total_row[0])
    rows = _num(base_row[0])
    if kind in ("count", "count_distinct") and total is not None and rows is not None and total > rows + TOLERANCE:
        return False, f"it counts {f(total)}, more than the {_count(int(rows), 'row')} of the table"
    if kind == "share" and total is not None and not -TOLERANCE <= total <= 100 + TOLERANCE:
        return False, f"its share is {f(total)}, not between 0% and 100%"
    if groups is None:
        return True, "a single figure: " + f(total)
    n_groups, s, lo, hi, svn, sn = (_num(x) for x in groups)
    if kind == "share" and ((lo is not None and lo < -TOLERANCE) or (hi is not None and hi > 100 + TOLERANCE)):
        return False, "a group's share is not between 0 and 100"
    if kind in ("count", "sum"):
        ok = _close(s or 0.0, total or 0.0)
        n = int(n_groups or 0)
        lead = "the one group adds" if n == 1 else f"the {n:,} groups add"
        return ok, f"{lead} up to {f(s or 0)}; the total is {f(total or 0)}"
    if kind in ("min", "max"):
        pick = lo if kind == "min" else hi
        return _close(pick, total), (f"the {'smallest' if kind == 'min' else 'largest'} group is {f(pick)}; "
                                     f"the total is {f(total)}")
    if kind == "median":
        ok = total is None and hi is None or None not in (lo, hi, total) and lo - TOLERANCE <= total <= hi + TOLERANCE
        return ok, f"the groups' middle values go from {f(lo)} to {f(hi)}; that of all rows is {f(total)}"
    if kind in ("avg", "share"):
        got = (svn / sn) if sn else None
        return _close(got, total), f"the groups weighted by their rows give {f(got)}; the total is {f(total)}"
    if kind == "count_distinct":
        ok = total is not None and (hi or 0) <= total + TOLERANCE and total <= (s or 0) + TOLERANCE
        return ok, f"the largest group has {f(hi or 0)}, the groups together {f(s or 0)}; the total is {f(total)}"
    return True, ""


def whole_only(chart: dict, catalog: dict, live, select, day_range: tuple | None) -> tuple:
    """(the days the chart covers, the line that says what is left out, "" for nothing) of a chart that
    leaves out a first and last period the data does not cover whole (periods.py)."""
    g = chart.get("group") or {}
    grain = g.get("grain") or "day"
    q = period_edges(chart, catalog, live.chart_engine())
    got = select(q.sql, q.params, q.tables)
    if got.get("cut_off"):                                       # more periods than a chart may show: not judged
        return day_range, ""
    day = dt.date.fromisoformat
    edges = sorted({tuple(day(str(v)[:10]) for v in r) for r in got["rows"] if all(r)})
    today = day(str(catalog.get("today") or dt.date.today())[:10])
    res = PD.judge(edges, grain, today, bool(catalog.get("today_over")))
    rng = res["range"]
    if day_range:
        a, b = (day(str(x)[:10]) for x in day_range)
        lo, hi = PD.clip(edges, grain, (a, b)) if grain != "day" else (a, b)
        if rng:
            lo, hi = max(lo, rng[0]), min(hi, rng[1])
        rng = (lo, hi) if lo <= hi else (a, b)
    return (tuple(x.isoformat() for x in rng) if rng else None), PD.said(res, grain)


def days_named(chart: dict, catalog: dict, live, select, drafting: bool) -> tuple:
    """(what is wrong, the line that says which day "latest" is, "" for none) of the conditions on a time column."""
    cols = D._cols_of(chart, catalog)
    errs, said = [], []
    for c in [*(chart.get("filters") or []), (chart.get("measure") or {}).get("where") or {}]:
        ref, val = str(c.get("column") or ""), str(c.get("value") if c.get("value") is not None else "")
        if (cols.get(ref) or {}).get("kind") != "time" or c.get("op") not in OPS or str(c.get("op")).startswith("is "):
            continue
        clock = drafting and c.get("op") == "=" and TODAY.match(val)
        if latest_back(val) is None and not clock:
            continue
        q = newest_day(ref, chart, catalog, live.chart_engine())
        newest, latest = select(q.sql, q.params, q.tables)["rows"][0]
        if clock and newest is not None and str(newest) <= str(catalog.get("today") or dt.date.today())[:10]:
            back = TODAY.match(val)
            errs.append(f"the condition on {ref!r} asks for {val!r} by the clock, and shows nothing until that day's data is there: "
                        "write \"latest\", the newest day the data has" + (f" (or \"latest-{back.group(2)}\")" if back.group(1) == "-" else ""))
        elif latest_back(val) is not None and latest:
            day = dt.date.fromisoformat(str(latest)[:10])
            said.append(f"The latest day in the data is {day.day} {day:%B %Y}.")
    return errs, " ".join(dict.fromkeys(said))


def _day_in_words(val: str) -> list:
    """"2027-03-05" as a sentence would say it."""
    try:
        d = dt.date.fromisoformat(val[:10])
    except ValueError:
        return []
    return [f"{d.day} {d:%B %Y}", f"{d:%B} {d.day}, {d.year}", f"{d.day} {d:%b %Y}"]


def stands_still(chart: dict, catalog: dict, live, select, drafting: bool) -> list:
    """What is wrong with a condition that names one delivery (its year, its day): the chart goes on showing that one when the
    next has come. Right when its title or sentence says which one it shows. A chart in use is wrong only once there is a
    newer one (brief AC2, stage 2)."""
    from ..dbt.figures import PERIOD, ROW
    cols, errs, words = D._cols_of(chart, catalog), [], f"{chart.get('title') or ''} {chart.get('sentence') or ''}"
    for c in chart.get("filters") or []:
        ref, val = str(c.get("column") or ""), str(c.get("value") if c.get("value") is not None else "")
        info = cols.get(ref) or {}
        if c.get("op") != "=" or info.get("made") != ROW or (info.get("of") or ["", ""])[1] not in PERIOD or latest_back(val) is not None or TODAY.match(val) \
                or val in words or any(x in words for x in _day_in_words(val)):
            continue
        q = newest_value(ref, chart, catalog, live.chart_engine())
        newest = str(select(q.sql, q.params, q.tables)["rows"][0][0])
        if drafting or newest != val:
            name = f"“{info.get('name') or ref}”"
            errs.append(f"it shows {name} {val} only and does not say so" + (f", and the newest is {newest}" if newest != val else
                        ", and goes on showing that one when the next has come") + AG.HINT + f'write "latest" as the value of {ref!r}, or name {val} in its sentence when it is meant to stay')
    return errs


def run(chart: dict, catalog: dict, live, day_range: tuple | None = None, max_bytes: int = MAX_SCAN_BYTES,
        label: str = "dashboards", drafting: bool = False, after_load: bool = False) -> dict:
    """Every check, in order; the chart's rows when they all pass. ``drafting``: a chart being drawn
    up now (it may not write today's date as a fixed one). ``after_load``: a chart in use, read again: whether its
    figures may be added up is asked as strictly as of a draft. ``unasked`` in the answer: the storage gave none, so
    nothing is known about the chart."""
    out = {"passed": False, "checks": [], "columns": [], "rows": [], "sql": "", "params": [], "tables": [],
           "bytes_scanned": 0, "bytes_billed": 0, "reason": "", "seconds": 0.0, "groups": None, "total": None, "left_out": "", "unasked": False}
    started = time.monotonic()

    def done(cid, ok, detail=""):
        out["checks"].append({"id": cid, "said": SAID[cid], "passed": bool(ok), "detail": detail})
        if not ok and not out["reason"]:
            out["reason"] = detail or SAID[cid]
        return ok

    errs = D.chart_errors(chart, catalog) or (D.fixed_days(chart, catalog) if drafting else [])
    q = None

    def select(sql, params, tables=None):
        r = live.select(sql, params, tables or q.tables, row_limit=ROW_LIMIT, max_bytes=max_bytes, label=label)
        out["bytes_scanned"] += int(r.get("dry_run_bytes") or r.get("bytes_processed") or 0)
        out["bytes_billed"] += int(r.get("bytes_billed") or 0)
        return r
    if not errs and (chart.get("group") or {}).get("whole"):
        try:
            day_range, out["left_out"] = whole_only(chart, catalog, live, select, day_range)
        except Exception as ex:                                  # noqa: BLE001  (the chart's own checks say what is wrong)
            print(f"[charts] the ends of {chart.get('title')!r} could not be judged: {type(ex).__name__}: {str(ex)[:160]}")
    if not errs:
        try:
            errs, said = days_named(chart, catalog, live, select, drafting)
            out["left_out"] = " ".join(x for x in (out["left_out"], said) if x)
            if not errs and (drafting or after_load):
                errs = stands_still(chart, catalog, live, select, drafting)
        except Exception as ex:                                  # noqa: BLE001  (as above)
            print(f"[charts] the days of {chart.get('title')!r} could not be judged: {type(ex).__name__}: {str(ex)[:160]}")
    if not errs:
        try:
            q = compile_chart(chart, catalog, live.chart_engine(), day_range)
        except ChartError as ex:
            errs = [str(ex)]
    if not done("valid", not errs, "; ".join(errs)):
        out["seconds"] = round(time.monotonic() - started, 2)
        return out
    out.update(sql=q.sql, params=q.params, tables=q.tables)
    try:
        main = select(q.sql, q.params)
    except ScanTooLarge as ex:
        done("scan", False, f"it would scan {ex.scanned / 1e6:,.1f} MB, more than {ex.limit / 1e6:,.0f} MB")
        out["bytes_scanned"] = ex.scanned
        out["seconds"] = round(time.monotonic() - started, 2)
        return out
    except Exception as ex:                                          # noqa: BLE001
        done("scan", True, "")
        out["unasked"] = True
        done("runs", False, f"its query did not run: {type(ex).__name__}: {str(ex)[:200]}")
        out["seconds"] = round(time.monotonic() - started, 2)
        return out
    done("scan", True, f"{out['bytes_scanned'] / 1e6:,.2f} MB scanned" if out["bytes_scanned"] else
         "a local file: nothing is billed")
    rows = main["rows"]
    if not done("runs", 1 <= len(rows) and not main.get("cut_off"),
                _count(len(rows), "row") if rows and not main.get("cut_off") else
                "it returned no row" if not rows else f"it returned more than {ROW_LIMIT} rows"):
        out["seconds"] = round(time.monotonic() - started, 2)
        return out
    out["columns"], out["rows"] = list(q.columns), rows          # "group" and "value": the names the reports use
    try:
        base = select(*q.check["base"])["rows"][0]
        total = select(*q.check["total"])["rows"][0]
        groups = select(*q.check["grouped_all"])["rows"][0] if "grouped_all" in q.check else None
    except Exception as ex:                                          # noqa: BLE001
        out["unasked"] = True
        done("filled", False, f"its checks could not run: {type(ex).__name__}: {str(ex)[:200]}")
        out["seconds"] = round(time.monotonic() - started, 2)
        return out
    out["total"], out["groups"] = total[0], int(_num(groups[0]) or 0) if groups else None      # over every group, no top N
    if not done("filled", (_num(base[1]) or 0) > 0, _count(int(_num(base[1]) or 0), "value") + " to measure"):
        out["seconds"] = round(time.monotonic() - started, 2)
        return out
    ok, detail = reconcile(chart, total, base, groups)
    if ok:
        ok, why = AG.judge(chart, catalog, total, groups)
        detail = detail if ok else why
    if ok and (drafting or after_load):
        try:
            ok, more = RT.judge(chart, catalog, live.chart_engine(), select, _num(total[0]))
        except Exception as ex:                                      # noqa: BLE001  (never passed over in silence)
            out["unasked"] = after_load
            ok, more = False, f"it could not be checked whether this may be added up: {type(ex).__name__}: {str(ex)[:160]}"
        detail = more if not ok else "; ".join(x for x in (detail, more) if x)
    done("reconciles", ok, detail)
    out["passed"] = all(c["passed"] for c in out["checks"]) and len(out["checks"]) == len(CHECKS)
    out["seconds"] = round(time.monotonic() - started, 2)
    return out


def kept_checks(ch: dict, r: dict) -> dict:
    """What a draft keeps of a chart's checks (``run``'s result)."""
    return {"passed": r["passed"], "results": r["checks"], "sql": r["sql"], "params": r["params"],
            "tables": r["tables"], "bytes_scanned": r["bytes_scanned"], "bytes_billed": r["bytes_billed"],
            "first_rows": r["rows"][:8], "columns": r["columns"], "rows": len(r["rows"]), "groups": r["groups"],
            "left_out": r["left_out"], "seconds": r["seconds"],
            # the first and last day a chart over time shows (Grafana's default time range)
            "span": ([str(r["rows"][0][0]), str(r["rows"][-1][0])]
                     if (ch.get("group") or {}).get("by") == "time" and r["rows"] else None)}


def try_dashboard(doc: dict, catalog: dict, live, label: str = "dashboards") -> dict:
    """Every chart of a draft through the checks: the draft keeps the charts that pass (with their
    results) and lists the ones dropped with the reason. Returns the draft."""
    kept, dropped = [], []
    for i, ch in enumerate(doc.get("charts") or []):
        ch = D.whole_periods(ch)
        ch.setdefault("id", f"c{i + 1}")
        r = run(ch, catalog, live, label=label, drafting=True)
        ch["checks"] = kept_checks(ch, r)
        (kept if r["passed"] else dropped).append(ch if r["passed"] else {"chart": ch, "reason": r["reason"]})
    return {**doc, "charts": kept, "dropped": list(doc.get("dropped") or []) + dropped}
