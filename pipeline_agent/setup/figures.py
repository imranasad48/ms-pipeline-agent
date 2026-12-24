"""The figures in an agent's words: each must equal the thing it says it counts.

A sentence is shown when every figure in it is one of these; otherwise that sentence is left out
(and returned, so that the caller can say so). The sentence is judged, never the whole reply: a
refusal with one bad figure keeps the rest of its reasons.

    a count of something the system counts      "16 sources", "14 files", "all 13 columns": compared
    (sources, tables, files, rows, columns,     with the count itself, of the source the sentence
    links, repeats)                             names, or of the whole
    a value of the data                         a date, a number with letters ("WH-01"): it is there,
                                                whole, in the data that was read
    a number that is a value of a column        the sentence names the column, and the number is its
                                                lowest, highest or an example value
    a number the person wrote                   in their own words

"all 17 sources" beside 16 is corrected to 16: the count is known, and only one is possible.
"""
from __future__ import annotations

import re

_NUM = r"\d[\d,]*(?:\.\d+)?"
_TOKEN = re.compile(r"[A-Za-z0-9][\w\-./:,#]*")
WORDS = {w: i for i, w in enumerate("zero one two three four five six seven eight nine ten eleven twelve thirteen fourteen "
                                    "fifteen sixteen seventeen eighteen nineteen twenty".split())}
_NOUNS = {"source": "sources", "sources": "sources", "table": "tables", "tables": "tables", "file": "files", "files": "files",
          "row": "rows", "rows": "rows", "record": "rows", "records": "rows", "column": "columns", "columns": "columns",
          "link": "links", "links": "links", "pair": "groups", "pairs": "groups", "group": "groups", "groups": "groups"}
_COUNT = re.compile(rf"\b({_NUM}|{'|'.join(WORDS)})\b((?:\s+(?!of\b|and\b|or\b)[a-z\-]+){{0,2}}?)\s+({'|'.join(_NOUNS)})\b", re.I)
_OF = re.compile(rf"\b({_NUM}|{'|'.join(WORDS)})\s+of\s+(?:the\s+|its\s+|all\s+)?({_NUM})?((?:\s+[a-z\-]+){{0,2}}?)\s*\b({'|'.join(_NOUNS)})\b",
                 re.I)


def _n(text: str):
    t = text.lower().replace(",", "")
    return WORDS[t] if t in WORDS else float(t)


def tokens(text: str) -> set:
    return {t.rstrip(".,:;/-") for t in _TOKEN.findall(str(text)) if re.search(r"\d", t)}


def sentences(text: str) -> list:
    return [s for s in re.split(r"(?<=[.!?])\s+", str(text or "").strip()) if s]


class Counts:
    """What the system counted. ``sources``: {key: the surveyed source with facts and
    understanding}; ``about``: the source a reply is about; ``measured``: identity.measure results;
    ``tables``: how many tables were proposed; ``said``: the person's words; ``corpus``: the
    profile's text."""

    def __init__(self, sources: dict, about: str | None = None, measured=(), tables: int | None = None, said: str = "",
                 corpus: str = ""):
        self.sources, self.about, self.measured = sources, about, list(measured)
        self.n_tables, self.said = tables, tokens(said)
        self.values = tokens(corpus) | self.said
        for m in self.measured:
            for ex in m.get("examples") or []:
                self.values |= tokens(" ".join(" ".join(r) for r in ex["rows"])) | tokens(" ".join(ex["files"]))

    def named(self, sentence: str) -> list:
        """The sources a sentence names (by name or id); else the one the reply is about."""
        low = sentence.lower()
        out = []
        for k, s in self.sources.items():
            words = {str((s.get("understanding") or {}).get("name") or "").lower(), str(s.get("id") or "").replace("_", " ").lower()}
            if any(w and re.search(rf"\b{re.escape(w)}\b", low) for w in words):
                out.append(k)
        return out or ([self.about] if self.about in self.sources else [])

    def allowed(self, noun: str, sentence: str) -> set:
        if noun == "sources":
            return {len(self.sources)}
        if noun == "tables":
            return {self.n_tables} if self.n_tables is not None else set()
        if noun == "groups":
            return {m["groups"] for m in self.measured}
        out = set()
        keys = self.named(sentence)
        for k in keys:
            s = self.sources[k]
            f = s.get("facts") or {}
            if noun == "files":
                out |= {s.get("files")}
            elif noun == "columns":
                out |= {len(f.get("columns") or [])}
            elif noun == "links":
                out |= {len(f.get("links") or []), len((s.get("understanding") or {}).get("links") or [])}
            elif noun == "rows":
                if (s.get("files") or 99) <= 24:          # every file was read: the total is a count, not an estimate
                    out |= {f.get("rows_total")}
        if noun == "rows":
            for m in self.measured:
                out |= {m["rows"], m["shared"], m["groups"], m["shared"] - m["groups"]}
        if noun == "files" and not keys:
            out |= {sum(s.get("files") or 0 for s in self.sources.values())}
        return {float(x) for x in out if isinstance(x, (int, float))}

    def _column_values(self, sentence: str) -> set:
        low, out = sentence.lower(), set()
        for s in self.sources.values():
            cols = (s.get("understanding") or {}).get("columns") or {}
            for c in (s.get("facts") or {}).get("columns") or []:
                names = {c["name"].lower(), c["name"].replace("_", " ").lower(), str((cols.get(c["name"]) or {}).get("name") or "").lower()}
                if any(n and re.search(rf"\b{re.escape(n)}\b", low) for n in names):
                    out |= tokens(" ".join(str(x) for x in [c.get("min"), c.get("max"), *(c.get("examples") or [])] if x is not None))
        return out


def _sentence(text: str, known: Counts) -> str | None:
    """The sentence as it may be shown (a wrong count of all sources or tables put right), or None."""
    spans, fixes = [], []
    for m in _OF.finditer(text):
        ok = known.allowed(_NOUNS[m.group(4).lower()], text)
        for g in (1, 2):
            if m.group(g):
                if _n(m.group(g)) not in ok:
                    return None
                spans.append(m.span(g))
    for m in _COUNT.finditer(text):
        if any(a <= m.start(1) < b for a, b in spans):
            continue
        noun = _NOUNS[m.group(3).lower()]
        n, ok = _n(m.group(1)), known.allowed(noun, text)
        if n in ok:
            spans.append(m.span(1))
            continue
        if n == 1 and m.group(1).lower() == "one":        # "one row is one visit": not a count
            continue
        whole = noun in ("sources", "tables") and len(ok) == 1
        if whole and (n > max(ok) or re.search(r"\ball\s+(?:of\s+)?(?:the\s+)?$", text[:m.start(1)], re.I)):
            fixes.append((m.span(1), str(int(max(ok)))))
            spans.append(m.span(1))
            continue
        return None
    values = known._column_values(text)
    for t in _TOKEN.finditer(text):
        tok = t.group(0).rstrip(".,:;/-")
        if not re.search(r"\d", tok) or any(a < t.start() + len(tok) and t.start() < b for a, b in spans):
            continue
        if tok in known.said or tok in values:
            continue
        if not re.fullmatch(_NUM, tok) and tok in known.values:
            continue
        return None
    for (a, b), new in sorted(fixes, reverse=True):
        text = text[:a] + new + text[b:]
    return text


def checked(reply: str, known: Counts) -> tuple[str, list]:
    """(the reply as it may be shown, the sentences left out)."""
    kept, left = [], []
    for s in sentences(reply):
        good = _sentence(s, known)
        (kept if good is not None else left).append(good if good is not None else s)
    return " ".join(kept), left
