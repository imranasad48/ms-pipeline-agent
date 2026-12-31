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


SHORT_OVER = 12                                    # a single number written longer than this gets no readable size in its panel
SCALES = ((1e12, "trillion"), (1e9, "billion"), (1e6, "million"), (1e3, "thousand"))
CURRENCIES = frozenset("AED AUD BDT BRL CAD CHF CNY CZK DKK EGP EUR GBP HKD HUF IDR ILS INR JPY KES KRW KWD LKR MAD MXN MYR NGN NOK "
                       "NPR NZD OMR PHP PKR PLN QAR RON RUB SAR SEK SGD THB TND TRY TWD TZS UAH UGX USD VND ZAR".split())


def currency(chart: dict, catalog: dict | None = None) -> str:
    """The currency a chart's figure is in, when the chart's words or its column's name or meaning say one."""
    col = str((chart.get("measure") or {}).get("column") or "")
    info = ((((catalog or {}).get("tables") or {}).get(chart.get("table")) or {}).get("columns") or {}).get(col) or {}
    for text in (chart.get("title"), chart.get("sentence"), info.get("name"), info.get("meaning"), col.upper().replace("_", " ")):
        found = {w for w in re.findall(r"\b[A-Z]{3}\b", str(text or "")) if w in CURRENCIES}
        if len(found) == 1:
            return found.pop()
    return ""


def short(v, unit: str = "") -> str:
    """A long figure as a person says it: 15,853,420,133.25 -> "15.85 billion PKR"."""
    x = _as_float(v)
    if x is None or math.isnan(x) or math.isinf(x):
        return number(v)
    for size, word in SCALES:
        if abs(x) >= size * 0.99995:
            return " ".join(p for p in (_trim(f"{x / size:,.2f}"), word, unit) if p)
    return " ".join(p for p in (number(x), unit) if p)


def too_long(v, measure_kind: str | None = None) -> bool:
    """Is a single number, written whole, too long to be read in its panel?"""
    return _as_float(v) is not None and measure_kind != "share" and len(number(v, measure_kind)) > SHORT_OVER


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
           "avg": ("average", "mean", "avg"), "median": ("middle", "median", "typical"), "sum": ("total",), "count_distinct": ()}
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
    lead = {"count_distinct": "Different", "sum": "Total", "avg": "Average", "median": "Middle", "min": "Smallest",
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
