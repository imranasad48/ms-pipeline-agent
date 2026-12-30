"""How a source writes its dates and times, and whose clock they are (docs/columns.md, "Moments").

    written_as   {column: [pattern, ...]} of the declaration, for a date or datetime column whose files do not
                 write the year first. A pattern is made of the tokens below; every other sign stands for itself.
                 Text that is written year first (ISO) is always understood beside them.
    time_zone    whose clock a moment written WITHOUT an offset is: the name of a zone ("Europe/Paris", "UTC"), or
                 ``unknown`` when the owner cannot say. In the cleaned layer such a moment gets the offset its zone
                 had then, so that the wall clock stays readable and the instant is exact. With ``unknown``, or
                 nothing, it stays a wall clock, and no table may keep it as an instant (macro ``pa_instant``).

The same rules in SQL are ``pa_moment_text`` and ``pa_zoned`` (dbt/lib/macros/pa_types.sql), from what ``for_sql``
gives them. An hour the clock goes through twice is taken as the second one; an hour it leaves out is read with
the offset from before the change. Both are what the engines do.
"""
from __future__ import annotations

import datetime as dt
import re
from functools import lru_cache

UNKNOWN = "unknown"
MONTHS = ("jan", "feb", "mar", "apr", "may", "jun", "jul", "aug", "sep", "oct", "nov", "dec")
# token -> (what it says, the text it stands for); the longest first
TOKENS = (("YYYY", "Y", r"[0-9]{4}"), ("MMM", "N", r"[A-Za-z]{3}"), ("YY", "y", r"[0-9]{2}"), ("MM", "M", r"[0-9]{1,2}"),
          ("DD", "D", r"[0-9]{1,2}"), ("hh", "h", r"[0-9]{1,2}"), ("mm", "m", r"[0-9]{2}"), ("ss", "s", r"[0-9]{2}"),
          ("AP", "a", r"[AaPp][Mm]"))
_SPLIT = re.compile("(" + "|".join(t for t, _, _ in TOKENS) + ")")
_RX, _SAYS = {t: rx for t, _, rx in TOKENS}, {t: k for t, k, _ in TOKENS}
OFFSET = re.compile(r"(Z|[+-][0-9]{2}:?[0-9]{2})$")
CLOCK = re.compile(r"[0-9]{1,2}(:[0-9]{2}(:[0-9]{2})?|[.][0-9]{2}[.][0-9]{2})( ?[AaPp][Mm])?")      # not 1.25: a number


class PatternError(ValueError):
    pass


def _pieces(pattern: str) -> list:
    return [x for x in _SPLIT.split(pattern) if x]


def check(pattern: str, dtype: str) -> None:
    """Raise PatternError unless a pattern says a whole date (and nothing a date column cannot hold)."""
    says = [_SAYS[x] for x in _pieces(str(pattern)) if x in _SAYS]
    if set(pattern) & set("^[]\\'\"{}"):
        raise PatternError("may not hold brackets, quotes or backslashes")
    if len(set(says)) != len(says):
        raise PatternError("names a part of the date twice")
    if not ({"Y", "y"} & set(says)) or not ({"M", "N"} & set(says)) or "D" not in says:
        raise PatternError("needs a year (YYYY or YY), a month (MM or MMM) and a day (DD)")
    if {"Y", "y"} <= set(says) or {"M", "N"} <= set(says):
        raise PatternError("names a part of the date twice")
    if "h" not in says and {"m", "s", "a"} & set(says) or "s" in says and "m" not in says:
        raise PatternError("needs hh before mm, and mm before ss")
    if dtype not in ("date", "datetime"):
        raise PatternError("only a date or datetime column is written as a date")


def shape(pattern: str, keep: str = "") -> str:
    """The regular expression of a pattern, with the piece ``keep`` ("Y", "M", ...) as its only group. Written so
    that every engine reads it the same way: ranges and counts, no backslash."""
    out = []
    for x in _pieces(pattern):
        if x in _SAYS:
            out.append(f"({_RX[x]})" if _SAYS[x] == keep else _RX[x])
        else:
            out += [c if c.isalnum() or c == " " else f"[{c}]" for c in x]
    return "^" + "".join(out) + "$"


def for_sql(pattern: str) -> dict:
    """What the macro ``pa_moment_text`` needs of a pattern: {"shape": regex, "take": {piece: regex with one group}}"""
    says = [_SAYS[x] for x in _pieces(pattern) if x in _SAYS]
    return {"shape": shape(pattern), "take": {k: shape(pattern, k) for k in says}}


@lru_cache(maxsize=256)
def _rx(pattern: str):
    out = []
    for x in _pieces(pattern):
        out.append(f"(?P<{_SAYS[x]}>{_RX[x]})" if x in _SAYS else re.escape(x))
    return re.compile("".join(out))


def read(text, patterns) -> str | None:
    """The ISO text of a moment written in one of the patterns (``2027-03-01T18:00:00``; a pattern without a
    clock gives ``2027-03-01``). None when it is written in none of them, or is no date."""
    s = str(text).strip()
    for p in patterns:
        m = _rx(p).fullmatch(s)
        if not m:
            continue
        g = m.groupdict()
        try:
            year = int(g["Y"]) if g.get("Y") else (2000 if int(g["y"]) < 70 else 1900) + int(g["y"])
            month = MONTHS.index(g["N"].lower()) + 1 if g.get("N") else int(g["M"])
            day = dt.date(year, month, int(g["D"]))
            if g.get("h") is None:
                return day.isoformat()
            h = int(g["h"])
            if g.get("a"):
                if not 1 <= h <= 12:
                    return None
                h = h % 12 + (12 if g["a"].lower() == "pm" else 0)
            return dt.datetime.combine(day, dt.time(h, int(g.get("m") or 0), int(g.get("s") or 0))).isoformat()
        except ValueError:
            return None
    return None


# ------------------------------------------------------------------ the zone
def known(zone) -> bool:
    """Is this the name of a time zone?"""
    from zoneinfo import ZoneInfo
    try:
        ZoneInfo(str(zone))
        return bool(zone) and (str(zone) == "UTC" or "/" in str(zone))
    except Exception:                                          # noqa: BLE001  (no such zone, or no such file name)
        return False


def zones() -> list:
    from zoneinfo import available_timezones
    return sorted(z for z in available_timezones() if known(z) and not z.startswith(("Etc/", "posix", "right", "SystemV/")))


def with_offset(iso: str, zone) -> str:
    """An ISO moment without an offset, with the one its zone had then. Text with an offset, a date alone, and
    every text without a known zone stay as they are."""
    if not zone or zone == UNKNOWN or len(iso) <= 10 or OFFSET.search(iso[10:]):
        return iso
    from zoneinfo import ZoneInfo
    t, z = dt.datetime.fromisoformat(iso), ZoneInfo(str(zone))
    off = min(t.replace(tzinfo=z, fold=f).utcoffset() for f in (0, 1))
    m = round(off.total_seconds() / 60)
    return f"{iso}{'-' if m < 0 else '+'}{abs(m) // 60:02d}:{abs(m) % 60:02d}"


# ------------------------------------------------------------------ what a column of text is
# the ways of writing a date looked for (setup), each with and without a clock; the day and the month are told
# apart by the values: a pattern every value fits, where its mirror image does not
DATES = tuple(f"{a}{s}{b}{s}{y}" for y in ("YYYY", "YY") for s in ("/", ".", "-") for a, b in (("DD", "MM"), ("MM", "DD"))) \
    + ("YYYY/MM/DD", "YYYY.MM.DD", "YYYYMMDD", "DD MMM YYYY", "DD-MMM-YYYY", "DD-MMM-YY", "MMM DD, YYYY")
CLOCKS = ("", " hh:mm:ss", " hh:mm", " hh:mm:ss AP", " hh:mm AP", " hh.mm.ss", " hh.mm")


def _iso(v: str) -> bool:
    try:
        return len(v) >= 10 and v[4:5] == "-" and dt.datetime.fromisoformat(v) is not None
    except ValueError:
        return False


def written(values) -> dict | None:
    """How a column of text writes its dates: {"pattern", "clock": bool, "either": [the other pattern that fits as
    well: which number is the day no value says]}; None when it is no such column."""
    vals = list(dict.fromkeys(str(v).strip() for v in values if v is not None and str(v).strip()))
    if not vals:
        return None
    first = vals[0]
    fits = [p for d in DATES for c in CLOCKS if _rx(p := d + c).fullmatch(first) and all(read(v, (p,)) is not None for v in vals)]
    if not fits:
        return None
    return {"pattern": fits[0], "clock": "h" in fits[0], "either": fits[1:]}


def without_zone(values, dtype: str = "string") -> bool:
    """Do these values say a time of the day and not whose clock it is?"""
    vals = [str(v).strip() for v in values if v is not None and str(v).strip()]
    if not vals or dtype in ("int64", "float64", "bool", "date"):
        return False
    if dtype == "datetime" or all(_iso(v) for v in vals):
        return any(len(v) > 10 and not OFFSET.search(v[10:]) for v in vals)
    if all(CLOCK.fullmatch(v) for v in vals):
        return len(set(vals)) > 1
    got = written(vals)
    return bool(got and got["clock"])
