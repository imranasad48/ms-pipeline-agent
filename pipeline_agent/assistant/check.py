"""The rules on what the assistant says (brief X2, stage 3), applied to every reply before a person
sees it. The agent is not trusted: what does not hold is dropped, and what was dropped is recorded.

- Every figure in the answer must appear in a tool result of this conversation; a sentence with a
  figure that does not is left out.
- Every incident or proposal id it names must exist; a sentence naming one that does not is left out.
- A source chip must be a page a tool returned in this conversation; others are dropped.
- No link to anywhere outside the dashboard is kept.
- Every action goes through actions.check; one that does not hold is not shown as a card, and the
  answer says why (for the never-list, with the page where the person can do it).
- A figure must also AGREE with the page (brief X3, 1.1): a sentence whose count of tables up to
  date, files on time or things that need the person differs from what Home shows, or that says all
  tables are up to date while the same answer (or the page) has one behind, is left out
  (``contradictions``). A figure that is in some tool result is not enough on its own.
- A time is given the way the pages give it: a sentence with a raw timestamp ("2026-12-06 at 20:55",
  "2026-12-06T20:55") is left out (brief X3, 1.2).
- An answer left with nothing says plainly that it does not know."""
from __future__ import annotations

import json
import re

from . import actions as A

INC_RE = re.compile(r"\binc_[0-9a-f]{16}\b")
PROP_RE = re.compile(r"\bp-[0-9a-f]{8}-\d{14}\b")
URL_RE = re.compile(r"https?://\S+")
SENT_RE = re.compile(r"(?<=[.!?:])\s+(?=[A-Z0-9“\"(*])")
RAW_TIME = re.compile(r"\b\d{4}-\d{2}-\d{2}(?:T| at | )\d{1,2}:\d{2}")
DONT_KNOW = "I do not know: I could not find that in your data."


def _norm(n: str) -> str:
    n = n.replace(",", "")
    if "." in n:
        n = n.rstrip("0").rstrip(".") or "0"
    whole, dot, frac = n.partition(".")
    return (whole.lstrip("0") or "0") + dot + frac


ID_WORD = re.compile(r"\b(?=[\w-]*[A-Za-z])(?=[\w-]*\d)[\w-]+\b")


def figures_in(text: str) -> set:
    """The figures of a text, as plain numbers: thousands commas dropped, leading zeros dropped, and a
    date or time counted by its parts ("2026-12-18T03:33" gives 2026, 12, 18, 3 and 33), so a figure
    written another way ("18 December, 03:33") is the same figure. Digits inside an id (inc_56c0…,
    p-1a2b…) are not figures."""
    t = re.sub(r"(?<=\d)T(?=\d)", " ", str(text or ""))
    t = re.sub(r"(?<=\d),(?=\d{3}\b)", "", t)
    t = ID_WORD.sub(" ", t)
    return {_norm(m) for m in re.findall(r"\d+(?:\.\d+)?", t)}


def pages_in(results: list) -> set:
    """Every "page" value in the tool results (as the tools wrote them)."""
    out = set()

    def walk(x):
        if isinstance(x, dict):
            for k, v in x.items():
                if k == "page" and isinstance(v, str):
                    out.add(v)
                else:
                    walk(v)
        elif isinstance(x, list):
            for v in x:
                walk(v)
    for r in results:
        try:
            walk(json.loads(r["result"]))
        except (ValueError, KeyError, TypeError):
            continue
    return out


WORDNUM = {"no": 0, "none": 0, "zero": 0, "one": 1, "two": 2, "three": 3, "four": 4, "five": 5, "six": 6,
           "seven": 7, "eight": 8, "nine": 9, "ten": 10, "eleven": 11, "twelve": 12}
_N = r"(\d+|" + "|".join(WORDNUM) + r")"
TABLES_OF = re.compile(_N + r" of (?:the |your )?" + _N + r" (?:ready[- ]to[- ]use )?tables? (?:are |is )?(?:\w+ and )?up to date", re.I)
TABLES_ALL = re.compile(r"\b(?:all " + _N + r" (?:ready[- ]to[- ]use )?tables (?:are )?|every (?:ready[- ]to[- ]use )?table (?:is )?|"
                        r"all (?:of )?(?:the |your )?(?:ready[- ]to[- ]use )?tables (?:are )?)(?:loaded and )?up to date", re.I)
FILES_OF = re.compile(_N + r" of (?:the |your )?" + _N + r" files\b[^.;]*?\bon time", re.I)
FILES_ALL = re.compile(r"\ball " + _N + r" files\b[^.;]*?\bon time", re.I)
NEEDS = re.compile(r"\b" + _N + r" (?:things?|items?|decisions?) (?:needs?|waits?|are waiting|is waiting) (?:for )?you", re.I)
NOTHING_NEEDS = re.compile(r"\bnothing (?:needs|is waiting for) you\b", re.I)
BEHIND_WORDS = r"(?:is |are )?(?:behind|not up to date|on hold|held|stale|out of date|has not been loaded|never been loaded)"


def _num(x: str) -> int:
    return int(x) if x.isdigit() else WORDNUM[x.lower()]


def _page_figures(w) -> dict:
    """What Home shows (dashboard/ui/model.World: the single definitions the pages read)."""
    h = w.health
    return {"tables": h["storage"]["tables"], "up_to_date": h["storage"]["up_to_date"],
            "files_due": h["ingestion"].get("expected"), "on_time": h["ingestion"].get("on_time"),
            "needs": len(w.needs), "behind": {t["name"].lower() for t in w.not_up_to_date()},
            "names": {t["name"].lower(): t for t in w.tables}}


def _says_behind(sentence: str, names) -> set:
    """The table names a sentence says are not up to date ("Delivery performance is behind")."""
    low = sentence.lower()
    return {n for n in names if re.search(re.escape(n) + r"\W{0,3}(?:\w+\W+){0,2}" + BEHIND_WORDS, low)}


def contradictions(sentences: list, w) -> dict:
    """{index of a sentence: why} for every sentence whose figure disagrees with the page model, or
    with another sentence of the same answer (brief X3, 1.1)."""
    try:
        pg = _page_figures(w)
    except Exception:                                                      # noqa: BLE001
        return {}
    out = {}
    said_behind = set()
    for s in sentences:
        said_behind |= _says_behind(s, pg["names"])
    for i, s in enumerate(sentences):
        for m in TABLES_OF.finditer(s):
            a, b = _num(m.group(1)), _num(m.group(2))
            if (a, b) != (pg["up_to_date"], pg["tables"]):
                out[i] = f"says {a} of {b} tables are up to date; the page says {pg['up_to_date']} of {pg['tables']}"
            elif a == b and said_behind:
                out[i] = f"says every table is up to date while it also says {sorted(said_behind)[0]} is behind"
        for m in TABLES_ALL.finditer(s):
            n = m.group(1)
            if pg["up_to_date"] != pg["tables"] or (n and _num(n) != pg["tables"]):
                out[i] = f"says all tables are up to date; the page says {pg['up_to_date']} of {pg['tables']}"
            elif said_behind:
                out[i] = f"says every table is up to date while it also says {sorted(said_behind)[0]} is behind"
        for m in FILES_OF.finditer(s):
            a, b = _num(m.group(1)), _num(m.group(2))
            if pg["files_due"] is not None and (a, b) != (pg["on_time"], pg["files_due"]):
                out[i] = f"says {a} of {b} files on time; the page says {pg['on_time']} of {pg['files_due']}"
        for m in FILES_ALL.finditer(s):
            n = _num(m.group(1))
            if pg["files_due"] is not None and not (n == pg["files_due"] == pg["on_time"]):
                out[i] = f"says all {n} files on time; the page says {pg['on_time']} of {pg['files_due']}"
        for m in NEEDS.finditer(s):
            if _num(m.group(1)) != pg["needs"]:
                out[i] = f"says {m.group(1)} things need the person; the page says {pg['needs']}"
        if NOTHING_NEEDS.search(s) and pg["needs"]:
            out[i] = f"says nothing needs the person; the page says {pg['needs']}"
        wrong = {n for n in _says_behind(s, pg["names"]) if n not in pg["behind"]}
        if wrong:
            out[i] = f"says {sorted(wrong)[0]} is not up to date; the page says it is"
    return out


def vet(reply: dict, w, results: list, jobs=None) -> dict:
    """{"text", "sources": [(label, page)], "cards": [card], "refused": [(why, link)], "dropped": [why]}.
    ``results``: every tool result of this conversation so far (this turn's included)."""
    known = set()
    for r in results:
        known |= figures_in(r.get("result", ""))
    dropped, lines = [], []
    incs = {i["incident_id"] for i in w.incidents}
    props = {p.get("proposal_id") for p in (w.d.get("proposals") or [])}
    every = [x for line in str(reply.get("text") or "").split("\n") for x in SENT_RE.split(line) if x and x.strip()]
    clash = contradictions(every, w)
    k = -1
    for line in str(reply.get("text") or "").split("\n"):
        kept = []
        for s in [x for x in SENT_RE.split(line) if x and x.strip()]:
            k += 1
            if RAW_TIME.search(s):
                dropped.append("a raw timestamp: " + RAW_TIME.search(s).group(0))
                continue
            if k in clash:
                dropped.append("a figure that contradicts the page: " + clash[k])
                continue
            if URL_RE.search(s):
                s = URL_RE.sub("", s).rstrip()
                dropped.append("a link outside the dashboard")
            bad_ids = [x for x in INC_RE.findall(s) if x not in incs] + [x for x in PROP_RE.findall(s) if x not in props]
            if bad_ids:
                dropped.append("a sentence naming something that does not exist: " + ", ".join(bad_ids))
                continue
            loose = [n for n in figures_in(s) if n not in known]
            if loose:
                dropped.append("a sentence with a figure no tool gave: " + ", ".join(sorted(loose)))
                continue
            kept.append(s.strip())
        if kept and not (len(kept) == 1 and kept[0] in ("-", "*")):
            lines.append(" ".join(kept))
        elif not line.strip() and lines and lines[-1]:
            lines.append("")
    text = "\n".join(lines).strip()
    pages = pages_in(results)
    sources, seen = [], set()
    for src in reply.get("sources") or []:
        if not isinstance(src, dict):
            continue
        page, label = str(src.get("page") or ""), str(src.get("label") or "").strip()[:60]
        if page in pages and page not in seen:
            seen.add(page)
            sources.append((label or page, page))
        elif page:
            dropped.append(f"a link to a page no tool gave: {page[:80]}")
    cards, refused = [], []
    for act in (reply.get("actions") or [])[:3]:
        if not isinstance(act, dict):
            continue
        kind = str(act.get("kind") or "")
        try:
            cards.append(A.check(w, kind, act.get("args") if isinstance(act.get("args"), dict) else {}, jobs))
        except A.Refused as ex:
            refused.append((str(ex), A.NEVER[kind][1] if kind in A.NEVER else ""))
        except Exception as ex:                                            # noqa: BLE001
            refused.append((f"It could not be checked ({type(ex).__name__}).", ""))
    if not text and not cards:
        text = DONT_KNOW
    return {"text": text, "sources": sources, "cards": cards, "refused": refused, "dropped": dropped}
