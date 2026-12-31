"""A change that waits for approval is brought forward when the table was changed in between (brief AC2, stage 1).

One delivery often brings two things to decide, and the change for each is worked out on the table as it was then. When
the first is approved, the second was made for files that are no longer there. So the second is put on top of what is in
use now, by a fixed rule: what each of the two changed, against the files both started from. Where they touch different
things (two columns, a check and a column) both stand; where they give the same place two contents, nobody can say which
is meant, and the change is worked out again (lifecycle.py ``worked_out_again``). The result is tried like any other
before it is installed: this only saves the person from being refused for having said yes twice.
"""
from __future__ import annotations

import difflib
import json
import re
import shutil
from pathlib import Path

import yaml

from .case import content, fingerprint

TOKEN = re.compile(r"\w+|[^\S\n]+|\n|.", re.S)
COUNTED = ("version",)                       # a number every change puts up by one


class Clash(Exception):
    """The two changes give one place two contents."""


def _edits(base: list, new: list) -> list:
    """[(from, to in base, what stands there instead)] in order."""
    m = difflib.SequenceMatcher(None, base, new, autojunk=False)
    return [(i1, i2, new[j1:j2]) for tag, i1, i2, j1, j2 in m.get_opcodes() if tag != "equal"]


def _same_words(a: list, b: list) -> bool:
    return [x for x in a if x.strip()] == [x for x in b if x.strip()]


def _more(words: list) -> bool:
    """Is what is put in one more entry of a list (it begins with a comma), or lines of its own?"""
    return next((x for x in words if x.strip()), "") == "," or "\n" in words


def text(base: str, live: str, mine: str) -> str:
    """``live`` with what ``mine`` changed of ``base``. What the two put in at one place stands one after the other, the
    one in use first; two changes of one line, which may be one expression, are a clash."""
    b = TOKEN.findall(base)
    line, n = [], 0                                    # the line each word of the base is in
    for t in [*b, ""]:
        line.append(n)
        n += t == "\n"
    first, second = _edits(b, TOKEN.findall(live)), _edits(b, TOKEN.findall(mine))
    out = []                                           # (from, to, what stands there)
    for x in first:
        for y in second:
            if x[:2] == y[:2] and _same_words(x[2], y[2]):
                continue
            if x[0] == x[1] == y[0] == y[1] and _more(x[2]) and _more(y[2]):
                continue
            if line[x[0]] <= line[max(y[0], y[1] - 1)] and line[y[0]] <= line[max(x[0], x[1] - 1)]:
                at = line[max(x[0], y[0])]
                raise Clash("“" + "".join(t for t, k in zip(b, line) if k == at).strip()[:80] + "”")
        out.append((x[0], x[1], 0, x[2]))
    out += [(y[0], y[1], 1, y[2]) for y in second if not any(x[:2] == y[:2] and _same_words(x[2], y[2]) for x in first)]
    done, at = [], 0
    for i, j, _who, words in sorted(out, key=lambda e: e[:3]):
        done += b[at:i] + words
        at = j
    return "".join(done + b[at:])


def _name(x) -> str | None:
    """What an entry of a list is known by, when it has a name."""
    return next((f"{k}={x[k]}" for k in ("id", "shared", "name") if isinstance(x.get(k), str)), None) if isinstance(x, dict) else None


def value(base, live, mine, where: str = ""):
    """The same for what a contract says: a mapping key by key, a list of named entries entry by entry."""
    if mine == base:
        return live
    if live == base:
        return mine
    if where in COUNTED and all(isinstance(v, int) for v in (live, mine)):
        return max(live, mine) + (live >= mine)
    if mine == live:
        return live
    if isinstance(live, dict) and isinstance(mine, dict) and (base is None or isinstance(base, dict)):
        base, out, none = base or {}, {}, object()
        for k in [*live, *(k for k in mine if k not in live)]:
            b, a, c = base.get(k, none), live.get(k, none), mine.get(k, none)
            if a is none or c is none:
                kept = c if a is none else a
                if b is none:
                    out[k] = kept                                      # one of them added it
                elif kept != b:
                    raise Clash(f"{where}.{k}".strip("."))             # one took it out, the other changed it
                continue
            out[k] = value(None if b is none else b, a, c, f"{where}.{k}".strip("."))
        return out
    if isinstance(live, list) and isinstance(mine, list) and (base is None or isinstance(base, list)):
        base = base or []
        key = lambda x: _name(x) or json.dumps(x, sort_keys=True, default=str)       # noqa: E731
        b, a, c = ({key(x): x for x in lst} for lst in (base, live, mine))
        if any(len(d) != len(lst) for d, lst in ((b, base), (a, live), (c, mine))):
            raise Clash(where)                                         # an entry that is there twice: which is meant?
        out = []
        for k in [*a, *(k for k in c if k not in a)]:
            if k in a and k in c:
                out.append(value(b.get(k), a[k], c[k], where))
            elif k not in b:
                out.append(a[k] if k in a else c[k])
            elif (a.get(k) if k in a else c[k]) != b[k]:
                raise Clash(where)
        return out
    raise Clash(where)


def one_file(rel: str, base: bytes, live: bytes, mine: bytes) -> bytes:
    b, a, c = (x.decode("utf-8") for x in (base, live, mine))
    if rel.endswith((".yaml", ".yml")):
        return yaml.safe_dump(value(*(yaml.safe_load(x) for x in (b, a, c))), sort_keys=False, allow_unicode=True, width=110).encode()
    return text(b, a, c).encode()


def bring(settings, root: Path) -> list:
    """Put the staged change of a proposal on top of the files in use now: the files that had moved ([] = none had).
    ``Clash`` when that has no one answer; then nothing is changed. The change as it was proposed is kept beside it."""
    root = Path(root)
    meta = json.loads((root / "case.json").read_text())
    moved = [r for r in meta["live_files"] if fingerprint(settings.live_path(r)) != meta["original_sha256"][r]]
    new = {}
    for r in moved:
        base, live, mine = content(root / "originals" / r), content(settings.live_path(r)), content(root / "staging" / r)
        if mine == base or mine == live:
            new[r] = live
        elif None in (base, live, mine):
            raise Clash(r)
        else:
            try:
                new[r] = one_file(r, base, live, mine)
            except (Clash, UnicodeDecodeError, yaml.YAMLError) as ex:
                raise Clash(f"{r}: {ex}") from None
    if not moved:
        return []
    if not (root / "as_proposed").exists():
        shutil.copytree(root / "staging", root / "as_proposed", ignore=shutil.ignore_patterns("case", "agent_out", "scratch", "__pycache__"))
    for r, got in new.items():
        for folder, what in ((root / "staging", got), (root / "originals", content(settings.live_path(r)))):
            if what is None:
                (folder / r).unlink(missing_ok=True)
            else:
                (folder / r).parent.mkdir(parents=True, exist_ok=True)
                (folder / r).write_bytes(what)
        meta["original_sha256"][r] = fingerprint(settings.live_path(r))
    meta["brought_forward"] = sorted({*(meta.get("brought_forward") or []), *moved})
    (root / "case.json").write_text(json.dumps(meta, indent=1))
    return moved
