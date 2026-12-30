"""What a column of a source is, apart from any of its names (docs/columns.md).

A column has ONE permanent identity from the moment it is first seen. Its names are attributes of it:

    delivered   the names files give it, exactly as written. A renamed column has more than one:
                the contract's ``aliases`` maps each further name to the column
    stored      the name of the column the raw and the cleaned layer keep it in: an identifier every engine
                takes. Made by rule, unique within the source, never changed afterwards
    shown       what people call it (pipeline_agent/names.py)

THE IDENTITY of a declared column is its key in the source's ``expected_schema``: the name under which it
was first declared. Checks, row rules, learned values, answers and the table's models refer to that; a
rename adds a delivered name to the mapping and changes nothing else. A column no contract declares is
known by the name it was first delivered under, in the register the raw layer keeps (``REGISTER``).

THE RULE FOR STORED NAMES (``unique``). Letters, digits and underscores stay, every other sign becomes an
underscore (``plain``). Where that name is taken by another column of the source (names that differ only in
signs or case), the signs that are not mere separators are written out in words, and a number is added if
even that is taken. The first column keeps the plain name, so a column that comes later changes nobody's.

A column a file gives no name is called ``(no name)`` by the reader, a second one ``(no name) (2)``; a
name a header repeats is ``name (2)`` the second time (detection/readers.py: ``header_names``). So every
column of a file can be loaded, ignored, mapped and answered like any other.
"""
from __future__ import annotations

import datetime as dt
import re
import unicodedata

NAMELESS = "(no name)"
SEPARATORS = set(" ._-\t\r\n()[]{},;:'\"")           # signs that only part words: never written out
REGISTER = """
CREATE TABLE IF NOT EXISTS _pa_columns (
  source_id TEXT NOT NULL, delivered TEXT NOT NULL, stored TEXT NOT NULL, first_file TEXT, first_seen TEXT,
  PRIMARY KEY (source_id, delivered));
"""


# ------------------------------------------------------------------ the stored name
def plain(column) -> str:
    """The stored name a delivered name has when no other column claims it: itself when it is an identifier,
    else its letters and digits with every other character as an underscore."""
    text = str(column)
    if text.startswith(NAMELESS):
        text = "no name" + text[len(NAMELESS):].replace("(", "").replace(")", "")
    name = re.sub(r"[^A-Za-z0-9_]", "_", text)
    if not name or name[0].isdigit():
        name = "c_" + name
    return "c" + name if name.startswith("_") else name


def spelled(column) -> str:
    """The stored name with the signs that carry meaning written out by their own (Unicode) names."""
    out = []
    for ch in str(column):
        if ch.isascii() and (ch.isalnum() or ch in SEPARATORS):
            out.append(ch)
            continue
        said = re.sub(r"\b(SIGN|MARK|LETTER|LATIN|SMALL|CAPITAL|DIGIT)\b", " ", unicodedata.name(ch, f"U{ord(ch):X}"))
        out.append("_" + "_".join(re.findall(r"[A-Za-z0-9]+", said.lower())) + "_")
    return plain(re.sub(r"_{2,}", "_", re.sub(r"[^A-Za-z0-9_]", "_", "".join(out))).strip("_") or column)


def unique(column, taken) -> str:
    """The stored name of a new column when ``taken`` (any case) belong to others."""
    low = {str(t).lower() for t in taken}
    for name in (plain(column), spelled(column)):
        if name.lower() not in low:
            return name
    n = 2
    while f"{spelled(column)}_{n}".lower() in low:
        n += 1
    return f"{spelled(column)}_{n}"


def assign(delivered, known: dict) -> dict:
    """``known`` ({delivered: stored}) and every further delivered name with its own stored name, in order."""
    out = dict(known)
    for c in delivered:
        if c not in out:
            out[c] = unique(c, out.values())
    return out


# ------------------------------------------------------------------ what a declaration says
def other_delivered(source: dict) -> dict:
    """{declared column: [the other names files give it]}"""
    return {str(c): [str(n["name"]) if isinstance(n, dict) else n for n in ([ns] if isinstance(ns, (str, dict)) else ns)]
            for c, ns in (source.get("aliases") or {}).items()}


def units(source: dict) -> dict:
    """{other delivered name: (times, divided by)} of the names whose values are in another unit than the column's own,
    where an entry of ``aliases`` says so: {name: ..., divide_by: 1000}."""
    out = {}
    for ns in (source.get("aliases") or {}).values():
        for n in [ns] if isinstance(ns, dict) else ns if isinstance(ns, list) else []:
            if isinstance(n, dict) and (n.get("multiply_by") or n.get("divide_by")):
                out[str(n["name"])] = (float(n.get("multiply_by") or 1), float(n.get("divide_by") or 1))
    return out


def stored(source: dict) -> dict:
    """{declared column: its stored name} of a source's declaration. ``stored_names`` states the ones that
    are settled; the others follow the rule, in the order of the declaration."""
    said = {c: n for c, n in (source.get("stored_names") or {}).items() if c in (source.get("expected_schema") or {})}
    names = assign(source.get("expected_schema") or {}, said)
    return {c: names[c] for c in source.get("expected_schema") or {}}


def moved(new: dict, old: dict | None) -> list:
    """[(column, stored name it had, the one it would get)] a new declaration would change."""
    was, now = stored(old or {}), stored(new)
    return [(c, n, now[c]) for c, n in was.items() if c in now and now[c] != n]


def beside(source: dict) -> dict:
    """{declared column: stored name} where the two differ: what a page or an agent is told beside the name."""
    return {c: n for c, n in stored(source).items() if n != c}


# ------------------------------------------------------------------ the register of the raw layer
def register(store, source_id: str) -> dict:
    """{delivered name: stored name} of the source as the raw layer keeps it ({}: nothing recorded)."""
    def q(con):
        if not con.execute("SELECT 1 FROM sqlite_master WHERE name='_pa_columns'").fetchone():
            return {}
        return {r[0]: r[1] for r in con.execute(
            "SELECT delivered, stored FROM _pa_columns WHERE source_id=? ORDER BY rowid", (source_id,))}
    try:
        return store.read(q, timeout_s=30)
    except FileNotFoundError:
        return {}


def note(store, source_id: str, names: dict, first: dict | None = None) -> None:
    """Record names not on the register yet. What is on it stays as it is."""
    now = dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds")
    rows = [[source_id, d, s, (first or {}).get(d), now] for d, s in names.items()]
    if rows:
        store.execute([["INSERT OR IGNORE INTO _pa_columns VALUES (?,?,?,?,?)", rows, "many"]], ddl=REGISTER)


def before_the_register(source: dict, files: list) -> dict:
    """The register of a raw table that was landed before there was one: until then two spellings of one name
    in different files were one stored column, and stay so (nothing is landed again). ``files``: the column
    lists the landings recorded, oldest first."""
    from .detection.readers import header_names
    out: dict = {}
    for c in [*(source.get("expected_schema") or {}), *[n for ns in other_delivered(source).values() for n in ns],
              *[c for cols in files for c in cols]]:
        seen = header_names([c])[0]
        if seen not in out:
            name = plain(c)
            out[seen] = next((s for s in out.values() if s.lower() == name.lower()), name)
    return out


# ------------------------------------------------------------------ from raw to cleaned
def reading(source: dict, known: dict | None) -> dict:
    """How the cleaned table of a source reads its raw table: {"read": {cleaned name: [raw names, first that
    has a value wins]}, "extra": {raw name: cleaned name}} of what the plain rule does not already say
    (both empty for most sources). ``known``: the raw layer's register."""
    names, other, known = stored(source), other_delivered(source), known or {}
    if not known:                                          # nothing landed yet: there is nothing to tell apart
        return {"read": {}, "extra": {}}
    owned = {r.lower() for r in known.values()}
    read, used = {}, set()
    for c, name in names.items():
        usual = [name, *[r for r in dict.fromkeys(plain(n) for n in other.get(c, [])) if r.lower() != name.lower()]]
        rule = {c: name, **{n: plain(n) for n in other.get(c, [])}}
        actual = list(dict.fromkeys(known.get(d) or u for d, u in rule.items() if d in known or u.lower() not in owned))
        used |= {r.lower() for r in actual}
        if actual != usual and not (actual == [] and not [u for u in usual if u.lower() in owned]):
            read[name] = actual
    taken = {n.lower() for n in names.values()}
    extra = {}
    for d, raw in known.items():
        if raw.lower() in used:
            continue
        used.add(raw.lower())
        if raw.lower() in taken:
            extra[raw] = unique(d, taken)
        taken.add(extra.get(raw, raw).lower())
    return {"read": read, "extra": extra}


def of_raw(source: dict, known: dict | None) -> dict:
    """{raw name: declared column} for the raw names a declared column is read from under its own name, and
    {declared column: [raw names of its other delivered names]}: ("own", "also")."""
    names, known = stored(source), known or {}
    own = {known.get(c, n): c for c, n in names.items()}
    also = {c: [r for r in (known.get(n, plain(n)) for n in ns) if r not in own]
            for c, ns in other_delivered(source).items()}
    return {"own": own, "also": also}
