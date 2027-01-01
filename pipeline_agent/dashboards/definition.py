"""A dashboard definition (brief X3, stage 2), kept in the workspace and validated against SCHEMA.

    <workspace>/dashboards/<id>.json     one dashboard: a draft, or live (accepted by a person)
    <workspace>/dashboards/record.jsonl  every run of the dashboard agent, and every accept, change
                                         and removal
    <workspace>/dashboards/cache/        the rows of a chart, kept until its tables' next load

A dashboard has a title, one plain sentence and up to MAX_CHARTS charts. A chart is STRUCTURED, not
SQL (runtime/storage/charts.py turns it into one SELECT):

    {"id", "title", "sentence",                     the sentence says what it shows, in friendly names
     "table": <a ready table>,
     "joins": [<a reference table the table's checks point to>],          optional
     "measure": {"kind": count | count_distinct | sum | avg | median | min | max | share,
                 "column": <column>,                not for count or share
                 "with": [<column>, ...],           optional, count_distinct only: what the column names a thing together with
                 "times": <a second number column>,       optional, sum only: the total of column x times
                 "where": {"column", "op", "value"}},                      share only
     "group": {"by": "time", "column", "grain": day | week | month}
            | {"by": "category", "column", "top": N},                      optional
     "filters": [{"column", "op", "value"}],        optional; op is one of charts.OPS
     "kind": number | line | bars | table}

A value compared with a time column is a day ("2026-10-01"), or "today", "today-7", "today+30": the
workspace's day at the moment the chart is read (charts.day_value). ``fixed_days`` refuses, in a new
draft, today's date written as a fixed one: it would be wrong tomorrow. "latest" and "latest-7" are the newest
day the column has, and seven days before it (charts.latest_back): what the data holds, whether or not today's came;
"latest" in a number column is its largest value (the year of the newest delivery).

A column of a joined table is written "<table>.<column>". AI decides WHAT a chart shows; it never
writes the query (charts.py does), never decides whether a chart may be shown (checks.py does).
"""
from __future__ import annotations

import datetime as dt
import json
import re
import uuid
from pathlib import Path

from ..runtime.storage.charts import GRAINS, MEASURES, OPS, TOP_LIMIT, day_value, latest_back

MAX_CHARTS = 10
KINDS = ("number", "line", "bars", "table")
STATES = ("draft", "live")
MAX_TEXT = 300

SCHEMA = {
    "type": "object", "required": ["title", "sentence", "charts"],
    "properties": {
        "title": {"type": "string", "maxLength": 120}, "sentence": {"type": "string", "maxLength": MAX_TEXT},
        "charts": {"type": "array", "maxItems": MAX_CHARTS, "items": {
            "type": "object", "required": ["title", "sentence", "table", "measure", "kind"],
            "properties": {
                "id": {"type": "string"}, "title": {"type": "string", "maxLength": 120},
                "sentence": {"type": "string", "maxLength": MAX_TEXT}, "table": {"type": "string"},
                "joins": {"type": "array", "items": {"type": "string"}},
                "measure": {"type": "object", "required": ["kind"], "properties": {
                    "kind": {"enum": list(MEASURES)}, "column": {"type": "string"}, "times": {"type": "string"}, "with": {"type": "array", "maxItems": 3, "items": {"type": "string"}},
                    "where": {"type": "object", "properties": {"column": {"type": "string"}, "op": {"enum": list(OPS)},
                                                               "value": {}}}}},
                "group": {"type": "object", "properties": {"by": {"enum": ["time", "category"]}, "column": {"type": "string"},
                                                           "grain": {"enum": list(GRAINS)},
                                                           "top": {"type": "integer", "minimum": 1, "maximum": TOP_LIMIT}}},
                "filters": {"type": "array", "maxItems": 5, "items": {"type": "object", "properties": {
                    "column": {"type": "string"}, "op": {"enum": list(OPS)}, "value": {}}}},
                "kind": {"enum": list(KINDS)}}}}}}


class DefinitionError(ValueError):
    pass


def _cols_of(chart: dict, catalog: dict) -> dict:
    """{reference: column info} of every column the chart may name."""
    t = catalog["tables"].get(chart.get("table")) or {}
    out = {c: i for c, i in (t.get("columns") or {}).items()}
    for j in chart.get("joins") or []:
        for c, i in ((catalog["tables"].get(j) or {}).get("columns") or {}).items():
            out[f"{j}.{c}"] = i
    return out


def chart_errors(chart: dict, catalog: dict) -> list:
    """What is wrong with one chart, in plain words ([] when it is valid): the definition's shape,
    every table and column exists, and each column's kind fits its use."""
    out = []
    if not isinstance(chart, dict):
        return ["a chart is not a set of fields"]
    for k in ("title", "sentence"):
        v = chart.get(k)
        if not isinstance(v, str) or not v.strip():
            out.append(f"it has no {k}")
        elif len(v) > MAX_TEXT:
            out.append(f"its {k} is longer than {MAX_TEXT} characters")
    if chart.get("kind") not in KINDS:
        out.append(f"{chart.get('kind')!r} is not a kind of chart ({', '.join(KINDS)})")
    t = chart.get("table")
    if t not in catalog["tables"]:
        return out + [f"{t!r} is not a ready table of this workspace"]
    linked = {x["to"] for x in catalog.get("links") or [] if x["from"] == t}
    for j in chart.get("joins") or []:
        if j not in linked:
            out.append(f"{t!r} does not point to {j!r}, so it cannot be joined (only the links the data map draws)")
    if out:
        return out
    cols = _cols_of(chart, catalog)

    def col(ref, need=None, what="column"):
        info = cols.get(str(ref or ""))
        if info is None:
            out.append(f"there is no column {ref!r} in {t!r}" + (" or the tables it joins" if chart.get("joins") else ""))
            return None
        if need and info["kind"] not in need:
            out.append(f"{ref!r} holds {info['kind']}, not {' or '.join(need)}, so it cannot be the {what}")
        return info
    m = chart.get("measure") or {}
    k = m.get("kind")
    if k not in MEASURES:
        out.append(f"{k!r} is not a measure ({', '.join(MEASURES)})")
    elif k in ("sum", "avg", "median"):
        col(m.get("column"), ("number",), f"{k} measured")
    elif k in ("min", "max"):
        col(m.get("column"), ("number", "time"), f"{k} measured")
    elif k == "count_distinct":
        col(m.get("column"))
    elif k == "share":
        w = m.get("where") or {}
        if w.get("op") not in OPS:
            out.append("a share needs a condition: a column, a comparison and a value")
        else:
            info = col(w.get("column"))
            if info and info["kind"] == "number" and w.get("op") not in ("is empty", "is not empty"):
                try:
                    float(w.get("value"))
                except (TypeError, ValueError):
                    out.append(f"the share compares the number column {w.get('column')!r} with {w.get('value')!r}")
    if m.get("with"):
        if k != "count_distinct" or not isinstance(m["with"], list):
            out.append("only a count of different things names the columns they are counted together with, as a list")
        else:
            for x in m["with"]:
                col(x)
    if m.get("times"):
        if k != "sum":
            out.append("only a sum multiplies its column by another")
        col(m.get("times"), ("number",), "column it is multiplied by")
    g = chart.get("group")
    if g:
        if g.get("by") == "time":
            col(g.get("column"), ("time",), "time it is grouped by")
            if g.get("grain", "day") not in GRAINS:
                out.append(f"{g.get('grain')!r} is not day, week or month")
            if chart.get("kind") not in ("line", "table", "bars"):
                out.append("a chart over time is a line, bars or a table")
        elif g.get("by") == "category":
            col(g.get("column"), ("text", "number"), "category it is grouped by")
            top = g.get("top")
            if top is not None and (not isinstance(top, int) or not 1 <= top <= TOP_LIMIT):
                out.append(f"top N is a whole number from 1 to {TOP_LIMIT}")
            if chart.get("kind") == "line":
                out.append("a line is drawn over time: group by a time column")
        else:
            out.append("a chart is grouped by time or by category")
        if chart.get("kind") == "number":
            out.append("a single number is not grouped")
    elif chart.get("kind") in ("line", "bars"):
        out.append(f"a {chart.get('kind')} chart needs a grouping")
    for f in chart.get("filters") or []:
        if not isinstance(f, dict) or f.get("op") not in OPS:
            out.append("a filter is a column, a comparison and a value")
            continue
        info = col(f.get("column"))
        if info and info["kind"] == "number" and f.get("op") not in ("is empty", "is not empty") and latest_back(f.get("value")) != 0:
            try:
                float(f.get("value"))
            except (TypeError, ValueError):
                out.append(f"the filter compares the number column {f.get('column')!r} with {f.get('value')!r}")
    if len(chart.get("filters") or []) > 5:
        out.append("a chart has at most 5 filters")
    return out


def whole_periods(chart: dict) -> dict:
    """The chart, marked to leave out a first and last period the data does not cover whole (periods.py).
    Every new draft's charts over time are; one accepted before the mark existed is not, until its owner
    accepts a version that is."""
    g = chart.get("group") or {}
    return {**chart, "group": {**g, "whole": True}} if g.get("by") == "time" else dict(chart)


def fixed_days(chart: dict, catalog: dict) -> list:
    """The conditions of a chart that name the present day as a fixed date (the workspace's day, or
    the day this computer shows): in plain words, what to write instead."""
    now = {str(catalog.get("today") or ""), dt.date.today().isoformat()}
    out = []
    for c in list(chart.get("filters") or []) + [(chart.get("measure") or {}).get("where") or {}]:
        if isinstance(c, dict) and str(c.get("value") or "")[:10] in now and _cols_of(chart, catalog).get(
                str(c.get("column") or ""), {}).get("kind") == "time":
            out.append(f"the condition on {c.get('column')!r} names {c['value']} as if it were a fixed date; write \"today\" "
                       "(or \"today-7\", \"today+30\"), which is the workspace's day each time the chart is read")
    return out


def errors(doc: dict, catalog: dict) -> list:
    """What is wrong with the dashboard as a whole (its charts are judged one by one, by checks.py)."""
    out = []
    if not isinstance(doc, dict):
        return ["a dashboard is not a set of fields"]
    for k in ("title", "sentence"):
        if not isinstance(doc.get(k), str) or not doc[k].strip():
            out.append(f"the dashboard has no {k}")
    charts = doc.get("charts")
    if not isinstance(charts, list) or not charts:
        out.append("the dashboard has no chart")
    elif len(charts) > MAX_CHARTS:
        out.append(f"a dashboard has at most {MAX_CHARTS} charts")
    return out


# ------------------------------------------------------------------ the store in the workspace
def tables_read(doc: dict) -> set:
    """The tables a dashboard's charts read: each chart's table and the tables it joins."""
    return {t for c in doc.get("charts") or [] for t in [c.get("table"), *(c.get("joins") or [])] if t}


def using(root, table: str) -> list:
    """The dashboards, live or waiting as drafts, whose charts read ``table`` (newest first)."""
    return [d for d in all_(root) if d.get("status") in ("live", "draft") and table in tables_read(d)]


def folder(root) -> Path:
    return Path(root) / "dashboards"


def slug(text: str) -> str:
    return re.sub(r"[^a-z0-9]+", "-", str(text or "").lower()).strip("-")[:40] or "dashboard"


def new_id(title: str) -> str:
    return f"{slug(title)}-{uuid.uuid4().hex[:6]}"


def path_of(root, did: str) -> Path:
    if not re.fullmatch(r"[a-z0-9-]{1,60}", str(did or "")):
        raise DefinitionError(f"{did!r} is not a dashboard id")
    return folder(root) / f"{did}.json"


def load(root, did: str) -> dict | None:
    try:
        return json.loads(path_of(root, did).read_text())
    except (OSError, ValueError, DefinitionError):
        return None


def all_(root) -> list:
    out = []
    for f in sorted(folder(root).glob("*.json")):
        try:
            d = json.loads(f.read_text())
        except (OSError, ValueError):
            continue
        if isinstance(d, dict) and d.get("id") == f.stem:
            out.append(d)
    return sorted(out, key=lambda d: str(d.get("made_at") or ""), reverse=True)


def save(root, doc: dict) -> dict:
    f = path_of(root, doc["id"])
    f.parent.mkdir(parents=True, exist_ok=True)
    tmp = f.with_suffix(".tmp")
    tmp.write_text(json.dumps(doc, indent=1, ensure_ascii=False, default=str))
    tmp.replace(f)
    return doc


def remove(root, did: str) -> None:
    f = path_of(root, did)
    gone = folder(root) / "removed"
    gone.mkdir(parents=True, exist_ok=True)
    if f.exists():
        f.replace(gone / f"{did}.{dt.datetime.now():%Y%m%d%H%M%S}.json")      # kept, never in use again


def record(root, entry: dict) -> dict:
    """Append one entry to <workspace>/dashboards/record.jsonl."""
    entry = {"at": dt.datetime.now().isoformat(timespec="seconds"), **entry}
    f = folder(root) / "record.jsonl"
    f.parent.mkdir(parents=True, exist_ok=True)
    with open(f, "a") as h:
        h.write(json.dumps(entry, ensure_ascii=False, default=str) + "\n")
    return entry


def read_record(root, limit: int = 200) -> list:
    f = folder(root) / "record.jsonl"
    try:
        lines = f.read_text().splitlines()
    except OSError:
        return []
    out = []
    for ln in lines[-limit:]:
        try:
            out.append(json.loads(ln))
        except ValueError:
            continue
    return out[::-1]
