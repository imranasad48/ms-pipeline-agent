"""What a correction really changed: the understanding before and after, compared field by field.
The setup says this, and never a fixed sentence."""
from __future__ import annotations

from .identity import in_words


def col(u: dict, column: str) -> str:
    return ((u.get("columns") or {}).get(column) or {}).get("name") or column


def _ident(u: dict) -> str:
    asked = u.get("asked") or {}
    if asked.get("answer") == "keep":
        return "nothing; each row counts as its own"
    if asked.get("answer") == "report":
        return in_words(asked["columns"], lambda c: col(u, c)) + ", and rows that share them are reported to you"
    if asked:
        return "not settled yet"
    return in_words(u.get("key") or [], lambda c: col(u, c)) or ("nothing; each row counts as its own" if u.get("key_confirmed")
                                                                 else "not known yet")


def _links(u: dict, names: dict) -> set:
    return {(ln["column"], ln["to"]) for ln in u.get("links") or []}


def _rhythm(u: dict) -> str:
    from .survey import arrives
    a = u.get("arrives")
    return arrives(a["cadence"], a.get("weekday")) if a else "not known" if u.get("rhythm_open") else "as its files show it"


def zone(u: dict) -> str:
    z = u.get("time_zone")
    return "not known" if not z or z == "unknown" else f"the clock of {z.replace('_', ' ')}"


def _cut(text: str) -> str:
    return str(text or "").strip().rstrip(".") or "nothing"


def between(before: dict, after: dict, names: dict | None = None) -> list:
    """[{"what", "now", "was"}] for one source. ``names``: {source key: its name}."""
    names, out = names or {}, []
    for field, what in (("name", "Its name"), ("row", "What one row is"), ("meaning", "What it is")):
        if (before.get(field) or "") != (after.get(field) or ""):
            out.append({"what": what, "now": _cut(after.get(field)), "was": _cut(before.get(field))})
    if (before.get("key") or [], before.get("asked") or {}) != (after.get("key") or [], after.get("asked") or {}):
        now, was = _ident(after), _ident(before)
        if now != was:
            out.append({"what": "What identifies a row", "now": now, "was": was})
    if (before.get("arrives") or None) != (after.get("arrives") or None):
        out.append({"what": "When it comes", "now": _rhythm(after), "was": _rhythm(before)})
    if (before.get("time_zone") or None) != (after.get("time_zone") or None):
        out.append({"what": "Whose clock its times are", "now": zone(after), "was": zone(before)})
    was, now = _links(before, names), _links(after, names)
    for c, to in sorted(was - now):
        out.append({"what": "Its link", "now": "none", "was": f"{col(before, c)} to {names.get(to) or to}"})
    for c, to in sorted(now - was):
        out.append({"what": "Its link", "now": f"{col(after, c)} to {names.get(to) or to}", "was": "none"})
    a, b = before.get("columns") or {}, after.get("columns") or {}
    for c in [*a, *[x for x in b if x not in a]]:
        x, y = a.get(c) or {}, b.get(c) or {}
        for field, what in (("name", "The name of the column"), ("meaning", "The meaning of the column")):
            if (x.get(field) or "") != (y.get(field) or ""):
                out.append({"what": f"{what} {x.get('name') or c}" if field == "meaning" else what,
                            "now": _cut(y.get(field)), "was": _cut(x.get(field) or (c if field == "name" else ""))})
    return out


def line(change: dict) -> str:
    return f"{change['what']}: {change['now']} (was {change['was']})"


def short(changes: list) -> str:
    """What was changed, without the before and after (the panel tells those): "its name and its link"."""
    seen = []
    for c in changes:
        what = c["what"][:1].lower() + c["what"][1:]
        if what not in seen:
            seen.append(what)
    return in_words(seen) if len(seen) < 4 else in_words([*seen[:2], f"{len(seen) - 2} more things"])


def told(changes: list, most: int = 6) -> str:
    said = "; ".join(line(c) for c in changes[:most])
    more = len(changes) - most
    return said + (f"; and {more} more change{'s' if more != 1 else ''}" if more > 0 else "")
