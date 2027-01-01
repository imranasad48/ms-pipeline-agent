"""What identifies a row of a connected source: measured on its files, never taken on trust.

    quantities     the columns of a set that hold a measured quantity (an amount, a weight, a count).
                   Two rows may hold the same quantity by chance and a corrected quantity makes the
                   same record look like another one, so a set that holds one identifies a row only
                   when the person says so.
    measure        every row of every file of a source, grouped by a set of columns: how many rows
                   share it with another row of the same date, and those rows themselves.

Nothing here knows a business: a column is judged by its type, its values, its links and its name's
own words (an id, a number, a code).
"""
from __future__ import annotations

import json
import re
from pathlib import Path

from .. import roles as RO
from ..contracts import periods as P
from ..profiling import profile as PR

SHOWN = 3                      # groups of contradicting rows kept to be shown
_NAMES_A_RECORD = {"id", "ids", "no", "nr", "num", "number", "code", "key", "ref", "reference", "seq", "sequence", "line",
                   "index", "position", "barcode", "ean", "gln", "gtin", "sku", "zip", "postcode", "phone", "version", "row",
                   "year", "quarter", "month", "week", "day", "hour", "period", "date", "time", "timestamp"}


def _words(name: str) -> list:
    s = re.sub(r"([a-z0-9])([A-Z])", r"\1 \2", str(name))
    return [w for w in re.split(r"[^A-Za-z0-9]+", s.lower()) if w]


def is_quantity(column: str, facts: dict) -> bool:
    """Does this column hold a measured quantity? A number that neither names a record (an id, a
    number, a code, a date part), nor points at another source, nor runs on without gaps."""
    c = next((x for x in facts.get("columns") or [] if x["name"] == column), None)
    if c is None or c.get("type") not in ("int64", "float64"):
        return False
    if c["type"] == "float64":
        return True
    if c.get("role") == RO.RUNNING:                      # what its values say it is (roles.py)
        return False
    if any(w in _NAMES_A_RECORD or re.fullmatch(r"(id|no|nr)\d*", w) for w in _words(column)):
        return False
    if any(ln["column"] == column for ln in facts.get("links") or []):
        return False
    lo, hi, n = c.get("min"), c.get("max"), c.get("distinct") or 0
    if [column] in (facts.get("keys") or []) and n >= 20 and isinstance(lo, (int, float)) and isinstance(hi, (int, float)) \
            and hi - lo + 1 <= n * 1.1:
        return False                                     # 1, 2, 3, …: a running number
    return True


def mentioned(column: str, name: str, text: str) -> bool:
    """Do a person's words name this column (its id or its friendly name, in any spelling)?"""
    flat = " " + " ".join(_words(text)) + " "
    return any(w and f" {' '.join(w)} " in flat for w in (_words(column), _words(name)))


def speaks_of(u: dict, text: str) -> bool:
    """Does a sentence written about no source in particular name this one, or what identifies its rows?"""
    flat = " " + " ".join(re.findall(r"\w+", str(text or "").lower())) + " "
    named = " ".join(re.findall(r"\w+", str(u.get("name") or "").lower()))
    cols = u.get("columns") or {}
    return bool(named) and f" {named} " in flat or any(mentioned(c, (cols.get(c) or {}).get("name") or c, text) for c in u.get("key") or [])


def quantities(columns: list, facts: dict) -> list:
    return [c for c in columns if is_quantity(c, facts)]


def first_key(facts: dict) -> list:
    """The key taken when nobody has chosen one: the first the profile found that holds no
    quantity; else the first (it is then asked about)."""
    keys = [list(k) for k in facts.get("keys") or []]
    return next((k for k in keys if not quantities(k, facts)), keys[0] if keys else [])


def measure(data_root, source: dict, columns: list, restricted=()) -> dict:
    """{"columns", "rows", "files", "shared" (rows that share the columns with another row of the
    same date), "groups", "identical" (groups whose rows are equal in every column), "empty" (rows
    where one of them is empty), "examples": [{"columns", "rows"}], "error"}."""
    from ..workspace import is_restricted
    f, root = source.get("facts") or {}, Path(data_root)
    out = {"columns": list(columns), "rows": 0, "files": 0, "shared": 0, "groups": 0, "identical": 0, "empty": 0,
           "examples": [], "error": ""}
    names = [c["name"] for c in f.get("columns") or []]
    pattern = f.get("pattern") or ""
    try:
        rel = P.relative(pattern)
        if P.tokens_of(rel):
            rx = P.compile_pattern(pattern)
            rels = [p.relative_to(root).as_posix() for p in sorted(root.rglob("*")) if p.is_file()]
            rels = [r for r in rels if rx.fullmatch(r) and not is_restricted(r, restricted)]
            pers = {r: P.parse(pattern, r, rx) for r in rels}
        else:
            rels, pers = [rel], {}
        spec = PR._spec(source["format"], pattern, {c: "string" for c in names}, f.get("reader") or {})
        tokens = PR._tokens()
        seen: dict = {}
        unread = 0
        for r in rels:
            got = PR._read(spec, root, r, tokens)
            if got.status != "ok":
                unread += 1
                continue
            out["files"] += 1
            day = str(PR._date_group(r, pers))
            for rec in got.records or []:
                out["rows"] += 1
                vals = [rec.get(c) for c in columns]
                out["empty"] += any(PR._null(v, tokens) for v in vals)
                seen.setdefault((day, json.dumps(vals, default=str)), []).append((r, rec))
    except Exception as ex:                               # noqa: BLE001  (said, never guessed)
        return {**out, "error": f"{type(ex).__name__}: {ex}"}
    if not out["files"]:
        return {**out, "error": "none of its files could be read"}
    out["unread"] = unread
    for group in seen.values():
        if len(group) < 2:
            continue
        out["groups"] += 1
        out["shared"] += len(group)
        out["identical"] += len({json.dumps([rec.get(c) for c in names], default=str) for _, rec in group}) == 1
        if len(out["examples"]) < SHOWN:
            out["examples"].append({"files": sorted({Path(r).name for r, _ in group}), "columns": names,
                                    "rows": [["" if rec.get(c) is None else str(rec.get(c)) for c in names]
                                             for _, rec in group[:5]]})
    return out


# ------------------------------------------------------------------ what is settled, and what is asked
def settled(source: dict) -> dict:
    """What a table may be built on: {"key": the identifier, "repeats": "" | "report" | "keep",
    "together": the columns some rows share though they are separate records}. An identifier that
    holds a quantity counts only once the person has said that it identifies a row; one the data
    contradicts counts only once the person has said what the contradicting rows are."""
    u, f = source.get("understanding") or {}, source.get("facts") or {}
    key, asked = list(u.get("key") or []), u.get("asked") or {}
    if asked.get("columns"):
        return {"key": [], "repeats": asked.get("answer") or "", "together": list(asked["columns"])}
    if quantities(key, f) and not u.get("key_confirmed"):
        return {"key": [], "repeats": "", "together": []}
    return {"key": key, "repeats": u.get("repeats") or "", "together": []}


def clock_columns(source: dict) -> list:
    """The columns of a source that say a time of day and not whose clock it is: measured, or named by the agent
    where a time is spread over several columns."""
    u, f = source.get("understanding") or {}, source.get("facts") or {}
    found = [c["name"] for c in f.get("columns") or [] if c.get("says_no_zone")]
    return found or list(u.get("zone_columns") or [])


def in_words(columns: list, name=lambda c: c) -> str:
    names = [name(c) for c in columns]
    return names[0] if len(names) == 1 else ", ".join(names[:-1]) + " and " + names[-1] if names else ""


def finding(m: dict, name=lambda c: c) -> str:
    """The measured fact that contradicts an identifier, in one sentence."""
    n, g = m["shared"], m["groups"]
    alike = ("They are the same in every column" if m["identical"] == g else
             "They differ in other columns" if not m["identical"] else f"{m['identical']:,} of these groups are the same in every column")
    return (f"In its {m['rows']:,} rows, {n:,} rows share their {in_words(m['columns'], name)} with another row"
            + (f" ({g:,} groups)" if g > 1 else "") + f". {alike}.")


def doubts(source: dict, name=lambda c: c) -> list:
    """What the person should look at before a table is built on this source: [{"kind", "text", "why" (the
    same in a few words, for its row)}]."""
    u, f = source.get("understanding") or {}, source.get("facts") or {}
    out, asked, key = [], u.get("asked") or {}, list(u.get("key") or [])
    if asked and not asked.get("answer"):
        out.append({"kind": "repeats" if asked.get("columns") else "open",
                    "text": (f"You said {in_words(asked['columns'], name)} identifies a row. " + finding(asked, name)
                             + " What are they?") if asked.get("columns") else
                    "You said this does not identify a row. Which columns do?",
                    "why": "rows share their identifier" if asked.get("columns") else "what identifies a row?"})
    if not key and not asked and not u.get("key_confirmed"):
        by_chance = next((k for k in f.get("keys") or [] if quantities(k, f)), None)
        out.append({"kind": "none", "why": "nothing identifies a row yet", "text": "I found nothing that identifies a row here."
                    + (f" No two rows share their {in_words(by_chance, name)} so far, but {in_words(quantities(by_chance, f), name)} is a "
                       "measured quantity, so that may be a coincidence." if by_chance else "")
                    + " Until it is known, a record that is delivered again with a correction counts as a new one. "
                      "Which columns identify a row?"})
    held = quantities(key, f)
    if held and not u.get("key_confirmed"):
        out.append({"kind": "quantity", "why": "identified by an amount", "text": f"{in_words(held, name)} is a measured quantity. That no two rows are alike "
                                                f"in {in_words(key, name)} so far may be a coincidence. Does it really identify a row?"})
    if times := clock_columns(source):
        if not u.get("zone_confirmed"):
            z = u.get("time_zone")
            out.append({"kind": "zone", "why": "whose clock are its times?",
                        "text": f"{in_words(times, name)} {'says a time' if len(times) == 1 else 'say a time'} and not whose clock it is. "
                        + (f"I take it as the clock of {z.replace('_', ' ')}" + (f": {u['zone_why'].rstrip('.')}" if u.get("zone_why") else "") + ". Is that right?"
                           if z else "Where does that clock stand? Until you say it, its times are kept as they are written, and none of them is "
                                     "compared with the time somewhere else.")})
    if f.get("columns") and source.get("files") == 1 and source.get("kind") != "table" and not (u.get("arrives") or u.get("rhythm_open") or u.get("rhythm_not")):
        from .. import rhythm as R
        from ..contracts import periods as P
        seen = (f.get("days") or {}).get("first")
        out.append({"kind": "alone", "why": "does another file come?", "text": "There is one file of it. " + (
            f"By the date in its name ({seen}) I take it that a new one comes {R.ARRIVES[f['cadence']]}. Is that right?"
            if seen and f.get("cadence") in P.SCHEDULED else "Did it come once, or is it written again from time to time?")})
    if u.get("rhythm_not"):
        out.append({"kind": "rhythm", "why": "how often does it come?", "text": u["rhythm_not"]})
    for c in f.get("columns") or []:
        words = set(_words(c["name"]))
        flag = c.get("type") == "bool" or (c.get("type") == "int64" and c.get("min") in (0, 1) and c.get("max") in (0, 1)
                                           and words & {"is", "has", "flag", "enabled", "certified", "active", "requires"})
        if flag and c.get("distinct") == 1 and (f.get("rows_total") or 0) >= 20:
            v = c.get("min") if c.get("min") is not None else (c.get("examples") or ["the same"])[0]
            v = int(v) if isinstance(v, float) and v.is_integer() else v
            out.append({"kind": "flag", "why": "a flag that never changes", "text": f"{name(c['name'])} is {v} in every row I read, so it cannot tell you anything yet."})
    return out
