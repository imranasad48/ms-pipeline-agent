"""How a chart's numbers and headings are written (brief X4, stage 1): ONE set of rules, used by the
draft page, the list page, the checks' own words and the Grafana panels.

    number(v, measure_kind)     a share: a percentage with a % sign and at most two decimals (9.66%);
                                a whole number: thousands separators (3,758); any other number: at most
                                two decimals (1,882.78); never a raw float
    grafana_field(measure_kind) the same rule as Grafana's unit and decimals (unit "locale" writes the
                                thousands separators; "percent" adds the % sign)
    headings(chart, catalog)    (grouping heading, measure heading) of a grouped table or a chart's
                                axes: the grouping's friendly name (Week, Warehouse) and the measure's
                                name, never "Group" or "Value"
    week_stamp(day, tz)         a time group's first day as an instant at midnight in the workspace's
                                time zone, so Grafana shows the same day the draft shows
"""
from __future__ import annotations

import datetime as dt
import math
import re

WHOLE_MEASURES = ("count", "count_distinct")
GRAIN_WORDS = {"day": "Day", "week": "Week", "month": "Month"}


def _as_float(v):
    if v is None or isinstance(v, bool):
        return None
    if isinstance(v, (int, float)):
        return float(v)
    try:
        return float(str(v).strip())
    except (TypeError, ValueError):
        return None


def _trim(text: str) -> str:
    """'9.50' -> '9.5', '12.00' -> '12': at most two decimals, no trailing zeros."""
    if "." in text:
        text = text.rstrip("0").rstrip(".")
    return text


def number(v, measure_kind: str | None = None) -> str:
    """One value as a person reads it (see the module's rules). Text is returned as it is."""
    if v is None:
        return ""
    if isinstance(v, str) and _as_float(v) is None:
        return v
    x = _as_float(v)
    if x is None:
        return str(v)
    if math.isnan(x) or math.isinf(x):
        return "not a number"
    if measure_kind == "share":
        return _trim(f"{x:,.2f}") + "%"
    if measure_kind in WHOLE_MEASURES or (float(x).is_integer() and abs(x) < 1e15):
        return f"{round(x):,}"
    return _trim(f"{x:,.2f}")


def grafana_field(measure_kind: str | None) -> dict:
    """Grafana's unit and decimals for a measure: the same rule as ``number``."""
    if measure_kind == "share":
        return {"unit": "percent", "decimals": 2}
    if measure_kind in WHOLE_MEASURES:
        return {"unit": "locale", "decimals": 0}
    return {"unit": "locale", "decimals": 2}


def _col_name(chart: dict, catalog: dict, ref: str) -> str:
    t, col = chart.get("table"), str(ref or "")
    if "." in col:
        t, col = col.split(".", 1)
    info = (((catalog.get("tables") or {}).get(t) or {}).get("columns") or {}).get(col) or {}
    return str(info.get("name") or col.replace("_", " ").strip().capitalize() or col)


def _in_a_sentence(name: str) -> str:
    """A column's name after another word: its first letter small, its units and initials as they are
    ("Highest temperature (C)" -> "highest temperature (C)", "SKU" stays "SKU")."""
    first = name.split(" ", 1)[0]
    return name if len(first) > 1 and first.isupper() else name[:1].lower() + name[1:]


SAYS_IT = {"max": ("highest", "largest", "maximum", "max", "latest"), "min": ("lowest", "smallest", "minimum", "min", "earliest"),
           "avg": ("average", "mean", "avg"), "sum": ("total",), "count_distinct": ()}
PLAIN_VALUE = re.compile(r"^[a-z]+(?:_[a-z]+)*$")


def category(v):
    """A category as a person reads it: "goods_receipt" -> "Goods receipt"; a code or a name as it is."""
    return v.replace("_", " ").capitalize() if isinstance(v, str) and PLAIN_VALUE.match(v) else v


def cut(chart: dict) -> str:
    """"the 20 largest of 37" when a chart shows only its largest groups, "" when it shows them all. A chart
    drawn up before the number of groups was kept says it when it is as long as its limit."""
    top = (chart.get("group") or {}).get("top")
    ck = chart.get("checks") or {}
    rows, groups = int(ck.get("rows") or 0), ck.get("groups")
    if not top or not rows or (groups is not None and int(groups) <= rows) or (groups is None and rows < int(top)):
        return ""
    return f"the {rows:,} largest" + (f" of {int(groups):,}" if groups else "")


def group_heading(chart: dict, catalog: dict) -> str:
    g = chart.get("group") or {}
    if g.get("by") == "time":
        return GRAIN_WORDS.get(g.get("grain") or "day", "Day")
    if g.get("by") == "category":
        return _col_name(chart, catalog, g.get("column"))
    return ""


def measure_heading(chart: dict, catalog: dict) -> str:
    """The measure's name: what the number is, from the definition (never the word "Value")."""
    m = chart.get("measure") or {}
    k = m.get("kind")
    if k == "count":
        return "Count"
    if k == "share":
        return "Share"
    name = _col_name(chart, catalog, m.get("column")) if m.get("column") else ""
    if name and name.split(" ", 1)[0].lower() in SAYS_IT.get(k, ()) and not m.get("times"):
        return name                                                 # "Highest temperature (C)", not "Largest highest …"
    col = _in_a_sentence(name)
    lead = {"count_distinct": "Different", "sum": "Total", "avg": "Average", "min": "Smallest",
            "max": "Largest"}.get(k, "")
    if m.get("times"):
        col += " × " + _in_a_sentence(_col_name(chart, catalog, m["times"]))
    return f"{lead} {col}".strip() or str(chart.get("title") or "")


def headings(chart: dict, catalog: dict) -> tuple:
    """(grouping heading, measure heading) of a chart."""
    return group_heading(chart, catalog), measure_heading(chart, catalog)


def tz_offset(day: dt.date, tz: str | None) -> str:
    """The workspace zone's offset at midnight of ``day``: "Z" for UTC, else "+05:00"."""
    from zoneinfo import ZoneInfo
    try:
        z = ZoneInfo(tz or "UTC")
    except Exception:                                               # noqa: BLE001
        z = ZoneInfo("UTC")
    off = dt.datetime.combine(day, dt.time()).replace(tzinfo=z).utcoffset() or dt.timedelta(0)
    if not off:
        return "Z"
    mins = int(off.total_seconds() // 60)
    sign = "+" if mins >= 0 else "-"
    mins = abs(mins)
    return f"{sign}{mins // 60:02d}:{mins % 60:02d}"


def day_stamp(day, tz: str | None, end: bool = False) -> str:
    """Midnight (or the day's last second) of a day in the workspace's zone, as an ISO instant."""
    d = day if isinstance(day, dt.date) else dt.date.fromisoformat(str(day)[:10])
    clock = "23:59:59.000" if end else "00:00:00.000"
    return f"{d.isoformat()}T{clock}{tz_offset(d, tz)}"


def week_stamp(day, tz: str | None) -> str:
    """A time group's first day, as Grafana should read it (see the module docstring)."""
    return day_stamp(day, tz)


def stamp_day(epoch_ms: float, tz: str | None) -> str:
    """The day an instant from Grafana falls on in the workspace's zone (YYYY-MM-DD)."""
    from zoneinfo import ZoneInfo
    try:
        z = ZoneInfo(tz or "UTC")
    except Exception:                                               # noqa: BLE001
        z = ZoneInfo("UTC")
    return dt.datetime.fromtimestamp(float(epoch_ms) / 1000.0, z).strftime("%Y-%m-%d")
