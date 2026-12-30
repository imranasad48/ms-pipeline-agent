"""File-name date tokens and periods: the one token spec shared by contracts, detection and the
dashboard catalog.

A contract's ``path_pattern`` names each file's period with explicit tokens, each in braces:

    {YYYY}  calendar year        {MM} month   {DD} day of month   {HH} hour (00-23)
    {GGGG}  ISO week-based year  {WW} ISO week number (01-53)

Examples: ``ledger/rentals_{YYYY}{MM}{DD}.csv``, ``feed/events_{YYYY}-{MM}-{DD}T{HH}.json``,
``reports/summary_{GGGG}-W{WW}.xlsx``, ``{YYYY}/{MM}/{DD}/dump.jsonl``. Tokens may appear anywhere in
the data-root-relative path (folders too); each at most once. Glob characters are not allowed: a file
name either carries its period in tokens or carries none (an undated source).

Which tokens a cadence needs (checked by the contract validator):

    hourly     {YYYY} {MM} {DD} {HH}
    daily      {YYYY} {MM} {DD}
    weekly     {GGGG} {WW}   or   {YYYY} {MM} {DD} (the file is named by its due date)
    irregular  {YYYY} {MM} {DD} [{HH}]
    static     none (period: none)

A token in small letters is a PART of the path that says something about its rows: in
``{station}/readings_{station}_{YYYY}-{MM}-{DD}.csv`` every folder is one station, and the source has a
column ``station`` with the folder's name. A part may stand more than once (each time with the same text);
the contract lists its known values (``parts``), so that a new one is told and never taken in unseen.

HOW A SOURCE WAS DELIVERED CHANGES. The contract's ``earlier`` says how its files were named and on which
day they came until a day; ``path_pattern`` and ``schedule`` say how it is now. Every file is judged by what
was so on the day its own name carries (``files``, ``place``): whoever asks which files a source has asks here.
"""
from __future__ import annotations

import datetime as dt
import itertools
import os
import re
from dataclasses import dataclass
from pathlib import Path

DATA_ROOT_VAR = "${DATA_ROOT}"
TOKEN_RE = re.compile(r"\{([A-Z]+)\}")
PART_RE = re.compile(r"\{([a-z][a-z0-9_]*)\}")
ANY_RE = re.compile(r"\{([A-Z]+|[a-z][a-z0-9_]*)\}")
BY_NAME, BY_DATE, BY_DAY, BY_PART = "name", "date", "day", "part"      # why a file has no place in a source
TOKENS = {"YYYY": r"\d{4}", "MM": r"\d{2}", "DD": r"\d{2}", "HH": r"\d{2}",
          "GGGG": r"\d{4}", "WW": r"\d{2}"}
GLOB_CHARS = set("*?[]")
CADENCES = ("hourly", "daily", "weekly", "irregular", "static")
DATED = ("hourly", "daily", "weekly", "irregular")
TOKEN_SETS = {
    "hourly": [{"YYYY", "MM", "DD", "HH"}],
    "daily": [{"YYYY", "MM", "DD"}],
    "weekly": [{"GGGG", "WW"}, {"YYYY", "MM", "DD"}],
    "irregular": [{"YYYY", "MM", "DD"}, {"YYYY", "MM", "DD", "HH"}],
    "static": [set()],
}


class PatternError(ValueError):
    """A path pattern that cannot be used (bad token, glob character, wrong tokens for the cadence)."""


def relative(pattern: str) -> str:
    """Strip the ``${DATA_ROOT}/`` prefix: the pattern relative to the data root."""
    return pattern.replace(DATA_ROOT_VAR, "").lstrip("/")


def tokens_of(pattern: str) -> list:
    return TOKEN_RE.findall(pattern)


def parts_of(pattern: str) -> list:
    """The parts of the path a pattern names, each once, in their order."""
    return list(dict.fromkeys(PART_RE.findall(pattern)))


def check_pattern(pattern: str, cadence: str) -> None:
    """Raise PatternError unless ``pattern`` is usable for ``cadence``."""
    rel = relative(pattern)
    if not rel:
        raise PatternError("empty path")
    bad = sorted(GLOB_CHARS & set(ANY_RE.sub("", rel)))
    if bad:
        raise PatternError(f"glob characters {''.join(bad)!r} are not allowed; name the period with "
                           "date tokens ({YYYY}, {MM}, {DD}, {HH}, {GGGG}, {WW})")
    toks = tokens_of(rel)
    unknown = [t for t in toks if t not in TOKENS]
    if unknown:
        raise PatternError(f"unknown token(s) {', '.join('{' + t + '}' for t in unknown)}; "
                           f"known: {', '.join('{' + t + '}' for t in TOKENS)}")
    dup = sorted({t for t in toks if toks.count(t) > 1})
    if dup:
        raise PatternError(f"token(s) used more than once: {', '.join(dup)}")
    if "{" in ANY_RE.sub("", rel) or "}" in ANY_RE.sub("", rel):
        raise PatternError("unbalanced braces, or a token that is neither a date token (capitals) nor a part of the "
                           "path (small letters, digits and underscores)")
    if cadence not in TOKEN_SETS:
        raise PatternError(f"unknown cadence {cadence!r}")
    if set(toks) not in TOKEN_SETS[cadence]:
        want = " or ".join("+".join(sorted(s, key=list(TOKENS).index)) or "none"
                           for s in TOKEN_SETS[cadence])
        raise PatternError(f"cadence {cadence} needs token(s) {want}; the pattern has "
                           f"{'+'.join(toks) or 'none'}")


def compile_pattern(pattern: str) -> re.Pattern:
    """Regex matching data-root-relative posix paths; named groups per token (``p_<name>`` for a part)."""
    rel = relative(pattern)
    out, pos, seen = [], 0, set()
    for m in ANY_RE.finditer(rel):
        out.append(re.escape(rel[pos:m.start()]))
        name = m.group(1)
        if name in TOKENS:
            out.append(f"(?P<{name}>{TOKENS[name]})")
        else:
            out.append(f"(?P=p_{name})" if name in seen else f"(?P<p_{name}>[^/]+?)")
            seen.add(name)
        pos = m.end()
    out.append(re.escape(rel[pos:]))
    return re.compile("".join(out))


def render(pattern: str, values: dict) -> str:
    """Fill the tokens and the parts of a (relative) pattern."""
    return ANY_RE.sub(lambda m: values[m.group(1)], relative(pattern))


def values_for(day: dt.date, hour: int | None = None) -> dict:
    g, w, _ = day.isocalendar()
    v = {"YYYY": f"{day.year:04d}", "MM": f"{day.month:02d}", "DD": f"{day.day:02d}",
         "GGGG": f"{g:04d}", "WW": f"{w:02d}"}
    if hour is not None:
        v["HH"] = f"{hour:02d}"
    return v


@dataclass(frozen=True)
class FilePeriod:
    """What a file name says about its period."""
    day: dt.date | None            # calendar day named (None for a pure ISO-week name)
    hour: int | None
    iso_week: tuple | None         # (ISO year, week) if named by week
    parts: tuple = ()              # ((part, its text), ...) of the path


def parse(pattern: str, rel_path: str, rx: re.Pattern | None = None) -> FilePeriod | None:
    """Period named by a data-root-relative path, None if it does not match or names no valid date."""
    m = (rx or compile_pattern(pattern)).fullmatch(rel_path)
    if not m:
        return None
    g = m.groupdict()
    try:
        day = dt.date(int(g["YYYY"]), int(g["MM"]), int(g["DD"])) if "YYYY" in g else None
        hour = int(g["HH"]) if "HH" in g else None
        if hour is not None and not 0 <= hour <= 23:
            return None
        week = None
        if "GGGG" in g:
            week = (int(g["GGGG"]), int(g["WW"]))
            dt.date.fromisocalendar(week[0], week[1], 1)     # validates the week number
    except ValueError:
        return None
    return FilePeriod(day, hour, week, tuple((k[2:], v) for k, v in g.items() if k.startswith("p_")))


def static_prefix(pattern: str) -> str:
    """Longest leading directory of the relative pattern with no token (where to start listing)."""
    rel = relative(pattern)
    first = ANY_RE.search(rel)
    head = rel if first is None else rel[:first.start()]
    return head.rsplit("/", 1)[0] if "/" in head else ""


def list_matches(pattern: str, data_root: Path, restricted=()) -> list:
    """[(relative posix path, FilePeriod)] of every file under the data root matching the pattern,
    sorted by the period they name. File names matching ``restricted`` globs are skipped by name, never opened."""
    from ..workspace import is_restricted
    root = Path(data_root)
    rx = compile_pattern(pattern)
    start = root / static_prefix(pattern)
    out = []
    if not start.is_dir():
        return out
    for dirpath, dirnames, filenames in os.walk(start):
        dirnames.sort()
        for name in sorted(filenames):
            if is_restricted(name, restricted):
                continue
            rel = Path(dirpath, name).relative_to(root).as_posix()
            per = parse(pattern, rel, rx)
            if per is not None:
                out.append((rel, per))
    out.sort(key=_in_order)
    return out


def _in_order(x) -> tuple:
    """In the order of what the names say: with the day or the month first, the names' own order is another. A
    name with a week number and one with a day (a source renamed) are compared by the day the week begins."""
    rel, per = x
    day = per.day or (dt.date.fromisocalendar(*per.iso_week, 1) if per.iso_week else dt.date.min)
    return day, -1 if per.hour is None else per.hour, rel


# ------------------------------------------------------------------ the files of one source
def due(per: FilePeriod, cadence: str, weekday: int | None) -> dt.date | None:
    """The day on which a file of this period is checked (None: never, by this schedule)."""
    if cadence == "weekly":
        if per.iso_week is not None:
            return dt.date.fromisocalendar(per.iso_week[0], per.iso_week[1], (weekday or 0) + 1)
        return per.day if per.day is not None and per.day.weekday() == weekday else None
    return per.day


def first_day(per: FilePeriod) -> dt.date | None:
    return per.day or (dt.date.fromisocalendar(*per.iso_week, 1) if per.iso_week else None)


def place(spec, rel: str, rxs: dict | None = None) -> tuple:
    """(FilePeriod | None, why not) of a path in a source (``SourceSpec``, detection/manifest.py): ("", "") as the
    reason when it has its place there. ``rxs``: compiled patterns, kept between calls."""
    rxs = {} if rxs is None else rxs
    why, seen = BY_NAME, None
    for since, until, s in spec.eras():
        if s.path_pattern not in rxs:
            rxs[s.path_pattern] = compile_pattern(s.path_pattern)
        rx = rxs[s.path_pattern]
        if not rx.fullmatch(rel):
            continue
        if not spec.dated:
            return None, ""
        per = parse(s.path_pattern, rel, rx)
        if per is None:
            why = BY_DATE if why == BY_NAME else why
            continue
        day = first_day(per)
        if (since is not None and day <= since) or (until is not None and day > until):
            continue                                     # named like the files of another time of this source
        if any(v not in (spec.parts.get(k) or ()) for k, v in per.parts):
            why, seen = BY_PART, per
            continue
        if due(per, s.cadence, s.weekday) is None:
            why, seen = BY_DAY, per
            continue
        return per, ""
    return seen, why


def files(spec, data_root: Path, restricted=(), undue: bool = False) -> list:
    """[(relative posix path, FilePeriod)] of the files of a dated source, in the order of their periods. A file
    named like them that has no place in the source (``place``) is none of them; ``undue``: with those that come
    on a day the source delivers nothing."""
    out, rxs, seen = [], {}, set()
    for _, _, s in spec.eras():
        for rel, _per in list_matches(s.path_pattern, data_root, restricted):
            if rel in seen:
                continue
            seen.add(rel)
            per, why = place(spec, rel, rxs)
            if per is not None and (not why or (undue and why == BY_DAY)):
                out.append((rel, per))
    out.sort(key=_in_order)
    return out


def combinations(spec, pattern: str) -> list:
    """[{part: text}] of every known combination of the parts of a pattern ([{}] without parts)."""
    names = parts_of(pattern)
    return [dict(zip(names, vals)) for vals in itertools.product(*(spec.parts.get(n) or () for n in names))]


# ------------------------------------------------------------------ inference (catalog)
# Most specific first. Each entry: regex on a name, the token template it becomes, granularity.
_INFER = [
    (re.compile(r"(?<!\d)(\d{4})-(\d{2})-(\d{2})T(\d{2})(?!\d)"), "{YYYY}-{MM}-{DD}T{HH}", "hour"),
    (re.compile(r"(?<!\d)(\d{4})-(\d{2})-(\d{2})(?!\d)"), "{YYYY}-{MM}-{DD}", "day"),
    (re.compile(r"(?<!\d)(\d{4})-W(\d{2})(?!\d)"), "{GGGG}-W{WW}", "week"),
    (re.compile(r"(?<!\d)(\d{4})W(\d{2})(?!\d)"), "{GGGG}W{WW}", "week"),
    (re.compile(r"(?<!\d)(\d{4})(\d{2})(\d{2})(\d{2})(?!\d)"), "{YYYY}{MM}{DD}{HH}", "hour"),
    (re.compile(r"(?<!\d)(\d{4})(\d{2})(\d{2})(?!\d)"), "{YYYY}{MM}{DD}", "day"),
]


def _plausible(kind: str, groups: tuple) -> bool:
    try:
        if kind == "week":
            dt.date.fromisocalendar(int(groups[0]), int(groups[1]), 1)
        else:
            dt.date(int(groups[0]), int(groups[1]), int(groups[2]))
            if kind == "hour" and not 0 <= int(groups[3]) <= 23:
                return False
        return 1900 <= int(groups[0]) <= 2999
    except ValueError:
        return False


def infer_pattern(name: str) -> tuple[str, str | None, str | None]:
    """(tokenised name, granularity 'hour'|'day'|'week'|None, the matched text) for one file name.
    Only the first plausible date in the name is tokenised."""
    for rx, template, kind in _INFER:
        for m in rx.finditer(name):
            if _plausible(kind, m.groups()):
                return name[:m.start()] + template + name[m.end():], kind, m.group(0)
    return name, None, None


# The day or the month first: which of the two is which, no single name can say (03-04-2027).
_YEAR_LAST = re.compile(r"(?<!\d)(\d{2})([-_. ]?)(\d{2})\2((?:19|20)\d{2})(?!\d)")


def year_last(name: str) -> tuple | None:
    """(start, end, first number, separator, second number, year) of a date that ends with its year, or None.
    Asked only of a name without a date the year of which comes first."""
    m = _YEAR_LAST.search(name)
    if not m or not (1 <= int(m.group(1)) <= 31 and 1 <= int(m.group(3)) <= 31):
        return None
    return m.start(), m.end(), int(m.group(1)), m.group(2), int(m.group(3)), int(m.group(4))


def order_of(pairs) -> tuple:
    """("day" | "month" | None, why not) from every (first, second, year) of one source's names: certain only
    when a number above 12 stands in one of the two places, and only in that one, and every name is a date."""
    pairs = list(pairs)
    a, b = any(x > 12 for x, _, _ in pairs), any(y > 12 for _, y, _ in pairs)
    if a and b:
        return None, "some of their names have the day first and others the month"
    if not a and not b:
        return None, ("their names have the year last, and none of them shows which number is the day and which the "
                      "month (no number is above 12)")
    first = "day" if a else "month"
    for x, y, year in pairs:
        try:
            dt.date(year, *((y, x) if first == "day" else (x, y)))
        except ValueError:
            return None, f"one of their names is no date ({x:02d}, {y:02d}, {year})"
    return first, ""


GRANULARITY_CADENCE = {"hour": "hourly", "day": "daily", "week": "weekly", None: "static"}
