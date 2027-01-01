"""The words of the everyday pages. Each status word has ONE meaning, on every page:

Something coming in (a source)
    on time        its latest file that was due arrived within its schedule
    late           its latest file arrived after its schedule allows, or is overdue now
    missing        a file that was due has not arrived
    incomplete     its latest file cannot be read whole
    arriving       a file is being written right now
    available      it has no schedule (a database that is simply there) and can be read
    needs you      something found in it waits for a person's decision

A cleaned table
    passed             every check of the cleaned table passed at its last load
    check failed       one of them failed at its last load
    N rows set aside   rows were kept out of it by a rule a person approved; they are kept
    not loaded yet     it has not been built

A ready-to-use table
    fresh           its last load succeeded and nothing holds it
    on hold         its loads are held until a person decides (a file is missing, or the table was changed)
    behind          its last load failed, so it holds what the load before left
    not loaded yet  it has never been loaded

A health question
    Good            nothing in it needs a look
    Needs a look    something in it is late, held, failing or waiting

Names shown to a person are the workspace's own (contracts, the dbt project): the package knows no
dataset. Where the workspace gives a title, that is used; otherwise the identifier is shown as
words (underscores become spaces).
"""
from __future__ import annotations

import datetime as dt
import re

ON_TIME, LATE, MISSING, INCOMPLETE, ARRIVING, AVAILABLE, NEEDS_YOU = (
    "on time", "late", "missing", "incomplete", "arriving", "available", "needs you")
PASSED, CHECK_FAILED, NOT_LOADED = "passed", "check failed", "not loaded yet"
FRESH, ON_HOLD, BEHIND = "fresh", "on hold", "behind"
BUILDING = "being built"                   # a job is making this table right now: nothing is wrong with it
LOADING = "loading new files"               # new files are here and their load is under way: not up to date yet, and nothing is wrong
GOOD, LOOK = "Good", "Needs a look"
NOT_MEASURED = "Not measured yet"          # nothing recorded to judge by (brief X1, F6): never "Good"

# which words are calm (green), which ask for attention (amber), which are neutral (grey)
CALM = {ON_TIME, AVAILABLE, PASSED, FRESH, GOOD}
QUIET = {ARRIVING, BUILDING, LOADING}


def needs_word(n: int) -> str:
    """The short form beside a status: "1 needs you", "3 need you"."""
    return f"{n} needs you" if n == 1 else f"{n} need you"


def tone(word: str) -> str:
    """The css class of a status word."""
    return "good" if word in CALM else "quiet" if word in QUIET else "warn"


def name(identifier, title: str | None = None) -> str:
    """How a source, a table or a column is called on a page."""
    if title and str(title).strip():
        return str(title).strip()
    s = re.sub(r"[_\s]+", " ", str(identifier or "").removeprefix("pipeline.")).strip()   # a finding about how a table is built
    return (s[:1].upper() + s[1:]) if s else ""


TYPES = {"string": "text", "str": "text", "text": "text", "int64": "whole number", "int": "whole number",
         "integer": "whole number", "float64": "number", "float": "number", "numeric": "number", "date": "date",
         "datetime": "date and time", "timestamp": "date and time", "bool": "yes or no", "boolean": "yes or no"}


def type_word(t) -> str:
    return TYPES.get(str(t or "").strip().lower(), str(t or "").strip().lower() or "not stated")


CADENCE = {"hourly": "hourly", "daily": "daily", "weekly": "weekly", "monthly": "monthly", "quarterly": "quarterly", "yearly": "yearly", "static": "always there"}


def cadence(c) -> str:
    return CADENCE.get(str(c or ""), str(c or "").replace("_", " ") or "no schedule")


def count(n: int, one: str, many: str | None = None) -> str:
    """THE way a count is said with its noun: "1 row", "3,758 rows" (brief X4, 4.5)."""
    return f"{n:,} {one if n == 1 else (many or one + 's')}"


def counted(n: int, one: str, verb_one: str, verb_many: str, many: str | None = None) -> str:
    """A count with its noun and a verb that agrees: "1 row is", "4 rows are"."""
    return f"{count(n, one, many)} {verb_one if n == 1 else verb_many}"


def parse_time(ts) -> dt.datetime | None:
    """A recorded time as a naive local datetime (UTC offsets are converted to this machine's zone)."""
    if isinstance(ts, dt.datetime):
        t = ts
    else:
        try:
            t = dt.datetime.fromisoformat(str(ts).strip().replace("Z", "+00:00").replace(" ", "T", 1))
        except (ValueError, TypeError):
            return None
    if t.tzinfo is not None:
        t = t.astimezone().replace(tzinfo=None)
    return t


class RealTime(dt.datetime):
    """The real clock's now, in a workspace that replays past data. "Today" there is the day its own
    clock stands at (clock.py), so a time of the real world (a load, a decision, a check) is never
    said with "today" or "yesterday": ``when``, ``day_word`` and the frame's kin write its date."""


def ago(ts, now: dt.datetime) -> str:
    """"4 minutes ago", "6 hours ago", "2 days ago"."""
    t = parse_time(ts)
    if t is None:
        return "not yet"
    s = max(0.0, (now - t).total_seconds())
    if s < 90:
        return "a moment ago"
    if s < 3600 * 1.5:
        return count(round(s / 60), "minute") + " ago"
    if s < 86400 * 1.5:
        return count(round(s / 3600), "hour") + " ago"
    return count(round(s / 86400), "day") + " ago"


def day_word(d: dt.date, today: dt.date, real: bool = False) -> str:
    """"Today", "Yesterday", else the date written out (always, with ``real``: see RealTime)."""
    n = 99 if real else (today - d).days
    return "Today" if n == 0 else "Yesterday" if n == 1 else d.strftime("%A, %d %B %Y").replace(" 0", " ")


def when(ts, now: dt.datetime) -> str:
    """"Today, 09:12", "Yesterday, 16:20", "12 December, 08:00"."""
    t = parse_time(ts)
    if t is None:
        return ""
    n = 99 if isinstance(now, RealTime) else (now.date() - t.date()).days
    day = "Today" if n == 0 else "Yesterday" if n == 1 else t.strftime("%d %B").lstrip("0")
    return f"{day}, {t:%H:%M}"


def duration(seconds) -> str:
    if seconds is None:
        return "not known yet"
    s = float(seconds)
    if s < 90:
        return f"{s:.0f} s"
    if s < 5400:
        return f"{s / 60:.0f} min"
    return f"{s / 3600:.1f} h"


def size(n) -> str:
    """Bytes as a person reads them."""
    if n is None:
        return "not known"
    n = float(n)
    for unit, f in (("TB", 1024 ** 4), ("GB", 1024 ** 3), ("MB", 1024 ** 2), ("KB", 1024)):
        if n >= f:
            v = n / f
            return f"{v:.0f} {unit}" if v >= 100 else f"{v:.1f} {unit}" if v >= 10 else f"{v:.2f} {unit}"
    return f"{n:.0f} bytes"


# things a plain page must never show: a test scans the plain pages for these (tests/dashboard/test_ui_plain.py)
INTERNAL_PATTERNS = (
    r"\binc_[0-9a-f]{6,}\b",                          # incident ids
    r"\bp-[0-9a-f]{6,}-\d{8,}\b",                     # proposal ids
    r"\bgrp_[0-9a-f]{6,}\b", r"\bba_[0-9a-f]{6,}\b",  # group and business-alert ids
    r"\b[jg]-\d{8}-\d{6}-[0-9a-f]{4,}\b",             # job ids
    r"\b(?:scheduled|arrival|manual|ready|pa_enable)__\d{4}",   # run ids
    r"\b_pa_[a-z_]+\b", r"\bbuild__\w+",              # the system's own tables and prefixes
    r"\b(?:proposal_ready|heal_queued|heal_failed|contained_pending|needs_human|condition_gone|no_change_needed|"
    r"fix_verified|resolved_by_person|contained_confirmed)\b",          # internal state names
    r"\bREADY_FOR_APPROVAL\b|\bTRIED_NOT_PROVEN\b|\bFAILED_VALIDATION\b|\bNO_CHANGE_NEEDED\b|\bCONTAIN_PENDING\b",
    r"\b(?:freshness|schema|nulls|value_range|referential|duplicates|hygiene|series|ordering|stale|run_health|"
    r"warehouse|person)\.[a-z_]+\b",                  # check ids
    r"(?<![\w.])/(?:Users|home|private|tmp|var)/[\w./-]+",       # file paths of this machine
    r"\$\{DATA_ROOT\}",
    r"\b(?:step|validate|detect|output|policy|contain|contain_pending|load_column|optional|shared|fix):[a-z_]\w*",
    # a proposal's own check keys (healing/verdict.py)
    r"\b(?:live|staged|pipelines|contracts)/[\w./-]+\.(?:py|sql|ya?ml)\b",   # the workspace's files, by path
    r"\b(?:validation|decision|case|baseline|redefined|preview_compare)\.json\b|\bdiff\.patch\b|\bproposal\.md\b",
    r"\bTARGET\b|\bREGRESSION\b|\bUNMASKED FAILURE\b|\bscope artifact\b|\bREDEFINED by\b",   # the verdict's notes
    r"\{\s*&quot;\w+&quot;\s*:|\{\s*\"\w+\"\s*:",                 # raw JSON
    # an exception's name, and words of the system's own making (brief X7, 4.1)
    r"\b[A-Z][A-Za-z]*(?:Error|Exception)\b", r"\b[Tt]riage\b|\bunpatched\b|\bheal job\b|\bapprovable\b|\bcounterfactual\b|\(columns: ",
    r"\b(?:int64|int32|bigint|float64|varchar|datetime64)\b",
    r"\bquotaExceeded\b|\brateLimitExceeded\b|\baccessDenied\b|\bForbidden: 40\d\b|\bErrno\b|Traceback",
    r"https?://(?!localhost\b|127\.0\.0\.1\b)[\w.-]+\.\w+/\S*",  # a link out of this dashboard (an error's help page)
)


W_QUARTER = ("first", "second", "third", "fourth")


def period_word(period) -> str:
    """A period as a person writes it: "14 August 2026", "14 August 2026, 10:00", else as it is."""
    if str(period or "") in ("files", "silence"):           # not a day: the finding says what it is about
        return ""
    from ...contracts.periods import span_of
    if (s := span_of(period)) is not None:
        return {"month": f"{s[1]:%B %Y}", "quarter": f"{W_QUARTER[(s[1].month - 1) // 3]} quarter of {s[1].year}", "year": str(s[1].year)}[s[0]]
    m = re.fullmatch(r"(\d{4})-(\d{2})-(\d{2})(?:T(\d{2})(?::?\d{2})?)?", str(period or ""))
    if not m:
        return str(period or "")
    try:
        d = dt.date(int(m[1]), int(m[2]), int(m[3]))
    except ValueError:
        return str(period)
    return f"{d.day} {d:%B %Y}" + (f", {m[4]}:00" if m[4] else "")


# a storage type, as a person says it (an everyday page never shows "int64")
TYPES = {"int64": "a whole number", "int32": "a whole number", "integer": "a whole number", "bigint": "a whole number",
         "float64": "a number", "float": "a number", "double": "a number", "numeric": "a number", "string": "text",
         "varchar": "text", "date": "a date", "timestamp": "a date and time", "datetime": "a date and time",
         "bool": "yes or no", "boolean": "yes or no"}
_CODED = r"\b(?:int64|int32|bigint|float64|varchar|datetime64)\b"    # the ones that are never a word of the language


def scrub(text) -> str:
    """Words written for an engineer (an agent's diagnosis, a refusal's reason), made fit for the
    plain view: internal references are replaced by what they stand for, never shown."""
    from ... import plain as P
    s = str(text or "")
    s = re.sub(r"\(?\b(?:inc|grp|ba)_[0-9a-f]{6,}\b\)?", "", s)
    s = re.sub(r"\bp-[0-9a-f]{6,}-\d{8,}\b", "the proposal", s)
    s = re.sub(r"\b[jg]-\d{8}-\d{6}-[0-9a-f]{4,}\b", "the job", s)
    s = re.sub(r"\b(?:scheduled|arrival|manual|ready|pa_enable)__\d{4}[\w:+.-]*", "a load", s)
    s = re.sub(r"\b_pa_[a-z_]+\b", "the system's record", s)
    s = re.sub(r"\bbuild__\w+", "a test table", s)
    s = re.sub(r"\b(proposal_ready|heal_queued|heal_failed|contained_pending|needs_human|condition_gone|"
               r"no_change_needed|fix_verified|resolved_by_person|contained_confirmed|READY_FOR_APPROVAL|TRIED_NOT_PROVEN|"
               r"FAILED_VALIDATION|NO_CHANGE_NEEDED|CONTAIN_PENDING)\b",
               lambda m: m.group(1).lower().replace("_", " "), s)
    s = re.sub(r"\b((?:freshness|schema|nulls|value_range|referential|duplicates|hygiene|series|ordering|stale|"
               r"run_health|warehouse|person)\.[a-z_]+)\b", lambda m: P.name(m.group(1)).lower(), s)
    s = re.sub(r"(?<![\w.])/(?:Users|home|private|tmp|var)/[\w./-]*?([\w.-]+)(?=[\s\"'`),;:]|$)", r"\1", s)
    s = re.sub(_CODED, lambda m: re.sub("^an? ", "", TYPES.get(m.group(0), "date and time")).replace(" ", "-", 1), s)
    s = s.replace("${DATA_ROOT}/", "").replace("${DATA_ROOT}", "")
    return re.sub(r"[ \t]{2,}", " ", s).replace(" .", ".").replace(" ,", ",").strip()
