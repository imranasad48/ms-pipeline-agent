"""How often a source comes: what its files show, what the owner says, and what is written down of it (brief AC2, stage 5).

Three places ask for it: the setup conversation (setup/survey.py, setup/agent.py), the contract that is written from it
(setup/landing.py, generation/told.py), and the page of a source, where the owner can say it again (healing/owner_says.py).

    told       {"cadence", "weekday", "said"}: what the owner states. ``cadence`` is one of periods.CADENCES but "static", or
               "once" (it came once, no other file is expected) or "replaced" (the same file is written again, under its name).
               ``said``: the owner's own words, kept as they were written.
    fits       why that cannot be right for the files that are here ("" when it can).
    schedule   the contract's ``schedule`` that says it. The names of the files decide what can be expected: files named by
               their month have a slot for every month. Files named by a day, which the owner says come every month, have no
               day they are due on; they are ``irregular`` with a limit of silence, and ``rhythm`` keeps what was said.
    in_words   what a page says, and where it knows it from.

Where no arrival was measured, a file of a month, a quarter or a year is expected once its period is over and a tenth of its
length more has passed: who delivers once a year does not deliver to the hour.
"""
from __future__ import annotations

import re

from .contracts import periods as P

ARRIVES = {"hourly": "every hour", "daily": "every day", "weekly": "every week", "monthly": "every month",
           "quarterly": "every quarter", "yearly": "every year",
           "irregular": "now and then, on no fixed schedule", "static": "it is simply there: no schedule",
           "once": "once: no other file is expected", "replaced": "now and then the same file, written again under its name"}
DAYS = ("Monday", "Tuesday", "Wednesday", "Thursday", "Friday", "Saturday", "Sunday")
STATED = (*P.SCHEDULED, "irregular", "once", "replaced")
NOBODY = "nobody"                       # ``said`` of a source with one file, when the owner was asked and did not answer
SPARE = 0.1                             # of the length of a period
AFTER = {"hourly": 2, "daily": 30, "weekly": 24,                    # hours after the period starts (weekly: after the due day starts)
         **{c: round(P.LONGEST[s] * (1 + SPARE)) * 24 for c, s in P.SPAN.items()}}
SAID_MAX = 300


def arrives(cadence: str, weekday: str | None = None) -> str:
    return ARRIVES[cadence] + (f", on {weekday}s" if weekday and cadence == "weekly" else "")


def after(cadence: str, hours) -> float:
    """Hours after the period's start by which a file is there: as it was measured, where that can be a delivery at all (files
    that were all copied here on one day show nothing), else the usual."""
    span = P.SPAN.get(cadence)
    most = 2 * P.LONGEST[span] * 24 if span else 21 * 24
    if not isinstance(hours, (int, float)) or not 0 <= hours <= most:
        return AFTER[cadence]
    return round(hours + SPARE * P.LONGEST[span] * 24, 1) if span else hours


def silence(cadence: str) -> int:
    """Days without a file after which a source of this rhythm, named by days, is said to be silent."""
    return round(P.LONGEST[P.SPAN[cadence]] * (1 + SPARE))


def _named(pattern: str) -> str | None:
    """The finest thing the files' names carry: hour, day, week, month, quarter, year, or None."""
    toks = set(P.tokens_of(pattern))
    return ("hour" if "HH" in toks else "day" if "DD" in toks else "week" if "WW" in toks else P.named_span(pattern)) if toks else None


_CARRY = {"hour": "an hour", "day": "a day", "week": "the number of a week", "month": "a month and no day",
          "quarter": "a quarter and no day", "year": "a year and nothing finer"}


def fits(told: dict, days: dict) -> str:
    """``days``: what the dates in the names show (setup/survey.py): granularity, files, missing, weekdays, most_in."""
    cad, gran, n = told.get("cadence"), days.get("granularity"), days.get("files") or 0
    if cad == "once":
        return f"there are {n:,} files of it" if n > 1 else ""
    if cad == "replaced":
        return "the names of its files carry a date, so each is a file of its own" if gran and n > 1 else ""
    if gran is None:
        return "the files carry no date, so nothing can be expected on a day"
    if span := P.SPAN.get(cad):
        if P.FINEST.index(gran) > P.FINEST.index(span):
            return f"the files' names carry {_CARRY[gran]}"
        most = (days.get("most_in") or {}).get(span) or 0
        return f"{most:,} of its files are of the same {span}" if most > 1 else ""
    if gran in P.MONTHS and cad != "irregular":
        return f"the files' names carry {_CARRY[gran]}"
    if cad == "hourly" and gran != "hour":
        return "the files' names carry no hour"
    if cad == "daily" and gran != "day":
        return "the files' names do not carry a day" if gran == "week" else "the files' names carry an hour"
    if cad == "daily" and days.get("missing"):
        return f"{days['missing']:,} days between the first and the last file have none"
    if cad == "weekly" and gran == "hour":
        return "the files' names carry an hour"
    if cad == "weekly" and gran == "day" and days.get("weekdays") not in ([], [told.get("weekday")]):
        return "the dates in the files' names fall on " + " and ".join(days["weekdays"])
    return ""


def schedule(told: dict, pattern: str, was: dict | None = None, hours=None) -> dict:
    """The contract's ``schedule`` of a source of this pattern that comes as told. ``was``: the schedule it has (its arrival
    hours and its tolerance stay where they still mean the same); ``hours``: the arrival that was measured."""
    cad, was = told.get("cadence") or "static", dict(was or {})
    gran = _named(pattern)
    said = {"said": str(told["said"])[:SAID_MAX]} if told.get("said") else {}
    if gran is None:
        return {"cadence": "static", "period": "none", **({"rhythm": cad} if cad in ("once", "replaced") else {}), **said}
    keep = {k: was[k] for k in ("lateness_tolerance_hours",) if k in was}
    if cad in P.SCHEDULED and set(P.tokens_of(pattern)) in P.TOKEN_SETS[cad]:
        h = was["available_after_hours"] if was.get("cadence") == cad and "available_after_hours" in was else after(cad, hours)
        day = told.get("weekday") if told.get("weekday") is not None else was.get("weekday")
        return {"cadence": cad, "period": "filename", "available_after_hours": h, **keep,
                **({"weekday": DAYS.index(day) if isinstance(day, str) else int(day or 0)} if cad == "weekly" else {}), **said}
    if cad in P.SPAN:
        return {"cadence": "irregular", "period": "filename", "max_silence_days": silence(cad), "rhythm": cad, **said}
    return {"cadence": "irregular", "period": "filename", **({"rhythm": "once"} if cad == "once" else {}),
            **({"max_silence_days": was["max_silence_days"]} if was.get("max_silence_days") and not was.get("rhythm") and cad != "once" else {}), **said}


def of_schedule(sch: dict) -> dict:
    """What a contract's ``schedule`` says, as ``told``."""
    cad = sch.get("rhythm") or sch.get("cadence") or "static"
    day = sch.get("weekday")
    return {"cadence": cad, "weekday": DAYS[int(day)] if cad == "weekly" and day is not None else None, "said": sch.get("said")}


def in_words(sch: dict, files: int | None = None) -> str:
    """How often a source comes, as its page says it, with where that is known from."""
    t = of_schedule(sch)
    text = arrives(t["cadence"], t["weekday"])
    if t["said"] == NOBODY:
        return (text if t["cadence"] != "static" else "one file is there") + ". Nobody has said whether another one comes" + (
            "; the name of its one file is all this rests on" if t["cadence"] != "static" else "")
    if t["said"]:
        return f"{text}. You said: “{t['said']}”"
    return text + (", as the name of its one file shows" if files == 1 and t["cadence"] in P.SCHEDULED else "")


# ------------------------------------------------------------------ the owner's words, read by rule
_DAY = "|".join(DAYS)
_EVERY = r"(?:every|each|once (?:a|an|per)|per|a)\s+"
_WORDS = (("hourly", rf"\bhourly\b|\b{_EVERY}hour\b"),
          ("daily", rf"\bdaily\b|\b{_EVERY}(?:working |business )?(?:day|morning|evening|night)\b"),
          ("weekly", rf"\bweekly\b|\b{_EVERY}week\b|\bevery (?:{_DAY})\b|\bon (?:{_DAY})s\b"),
          ("monthly", rf"\bmonthly\b|\b{_EVERY}month\b"),
          ("quarterly", rf"\bquarterly\b|\b{_EVERY}quarter\b|\bevery (?:three|3) months\b"),
          ("yearly", rf"\b(?:yearly|annual(?:ly)?)\b|\b{_EVERY}(?:year|season)\b|\bevery (?:twelve|12) months\b"),
          ("once", r"\b(?:came|comes|come|delivered|only|just) once\b(?! (?:a|an|per)\b)|\bnever (?:comes |come )?again\b"),
          ("irregular", r"\bnow and then\b|\birregular(?:ly)?\b|\bfrom time to time\b|\bno fixed\b"))


def read(text: str) -> dict | None:
    """What a sentence says of the rhythm, or None when it says none or more than one."""
    s = str(text or "")
    got = [c for c, rx in _WORDS if re.search(rx, s, re.I)]
    if len(got) != 1:
        return None
    day = [d for d in DAYS if re.search(rf"\b{d}s?\b", s, re.I)]
    return {"cadence": got[0], "weekday": day[0] if got[0] == "weekly" and len(day) == 1 else None}


def quoted(words, *texts) -> str:
    """The owner's words an agent quotes, when they stand in what the owner wrote (two words at least); else ""."""
    from .assumed import _plain
    w = _plain(words)
    return " ".join(str(words).split())[:SAID_MAX] if len(w.split()) >= 2 and any(w in _plain(t) for t in texts) else ""
