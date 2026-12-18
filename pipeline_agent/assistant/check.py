"""The rules on what the assistant says (brief X2, stage 3), applied to every reply before a person
sees it. The agent is not trusted: what does not hold is dropped, and what was dropped is recorded.

- Every figure in the answer must appear in a tool result of this conversation; a sentence with a
  figure that does not is left out.
- Every incident or proposal id it names must exist; a sentence naming one that does not is left out.
- A source chip must be a page a tool returned in this conversation; others are dropped.
- No link to anywhere outside the dashboard is kept.
- Every action goes through actions.check; one that does not hold is not shown as a card, and the
  answer says why (for the never-list, with the page where the person can do it).
- An answer left with nothing says plainly that it does not know."""
from __future__ import annotations

import json
import re

from . import actions as A

INC_RE = re.compile(r"\binc_[0-9a-f]{16}\b")
PROP_RE = re.compile(r"\bp-[0-9a-f]{8}-\d{14}\b")
URL_RE = re.compile(r"https?://\S+")
SENT_RE = re.compile(r"(?<=[.!?:])\s+(?=[A-Z0-9“\"(*])")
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


def vet(reply: dict, w, results: list, jobs=None) -> dict:
    """{"text", "sources": [(label, page)], "cards": [card], "refused": [(why, link)], "dropped": [why]}.
    ``results``: every tool result of this conversation so far (this turn's included)."""
    known = set()
    for r in results:
        known |= figures_in(r.get("result", ""))
    dropped, lines = [], []
    incs = {i["incident_id"] for i in w.incidents}
    props = {p.get("proposal_id") for p in (w.d.get("proposals") or [])}
    for line in str(reply.get("text") or "").split("\n"):
        kept = []
        for s in [x for x in SENT_RE.split(line) if x and x.strip()]:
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
