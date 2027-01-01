"""A proposed change in plain words, for the review page with the engineer view off: what the fix
is meant to do, which parts of the pipeline it changes, how it was tried in the test area and what
came out, and how the table it would load compares with the table in use.

Everything here is read from the proposal's own records (validation.json, preview_compare.json,
redefined.json and the "In the test area" part of proposal.md), never from the agent's free text:
the agent writes for engineers, and what it wrote stays in the engineer view.
"""
from __future__ import annotations

import json
import re
from pathlib import Path

from ... import plain as P
from . import words as W

STEP = {"extract": "reading the delivered files", "transform": "building the table",
        "validate": "checking the table", "load": "loading the table"}


# ------------------------------------------------------------------ the records
def folders(paths, ws, proposal_id: str) -> list:
    """The proposal's folders: its working folder (which keeps the test area's records) and its
    tracked record, active or archived; those that exist."""
    bases = ([Path(ws.proposals_work)] if ws is not None and getattr(ws, "proposals_work", None) else [])
    bases.append(Path(paths.proposals).parent)
    return [d for b in bases for d in (b / proposal_id, b / "_archive" / proposal_id) if d.is_dir()]


def _json(p: Path):
    try:
        return json.loads(p.read_text())
    except (OSError, ValueError):
        return None


def _first(dirs: list, name: str) -> Path | None:
    return next((d / name for d in dirs if (d / name).is_file()), None)


def records(paths, ws, proposal_id: str) -> dict:
    """{"validation", "compare", "trial", "full_load_failed"} of one proposal ({} parts when absent).
    ``trial``: (rows as it is, rows with the fix) on the case's own files, None when not recorded."""
    dirs = folders(paths, ws, proposal_id)
    out = {"validation": None, "compare": None, "consequences": None, "second_look": None, "trial": None, "full_load_failed": False, "test_area": []}
    for key, name in (("validation", "validation.json"), ("compare", "preview_compare.json"), ("consequences", "consequences.json"),
                      ("second_look", "second_look.json")):
        f = _first(dirs, name)
        out[key] = _json(f) if f else None
    try:
        md = _first(dirs, "proposal.md").read_text()
    except (OSError, AttributeError):
        md = ""
    m = re.search(r"^## In the test area\n(.*?)(?=^## |\Z)", md, re.S | re.M)
    lines = [ln[2:].strip() for ln in (m.group(1).splitlines() if m else []) if ln.startswith("- ")]
    out["test_area"] = lines

    def rows(what):
        for ln in lines:
            x = re.search(rf"{what} loaded ([\d,]+) row|{what} loaded (no table)", ln)
            if x:
                return None if x.group(2) else int(x.group(1).replace(",", ""))
        return "?"
    a, b = rows("the pipeline as it is"), rows("the proposed pipeline")
    if a != "?" and b != "?":
        out["trial"] = (a, b)
    # what stopped the load of all the files with the fix, as recorded (False: it did not fail)
    out["full_load_failed"] = next((((re.search(r"\((.+)\)", ln) or [None, ""])[1]).rstrip(". ") or True for ln in lines
                                    if "could not be loaded from all the files" in ln or "full test load did not pass" in ln), False)
    return out


def decision(paths, ws, proposal_id: str) -> dict:
    """What the agent stated with its change (decision.json), {} when there is none."""
    dirs = folders(paths, ws, proposal_id)
    f = _first(dirs, "decision.json") or _first(dirs, "staging/agent_out/decision.json")
    got = _json(f) if f else None
    return got if isinstance(got, dict) else {}


# ------------------------------------------------------------------ what the fix is for
def purpose(inc: dict, contain: bool, pending: bool, table: str) -> str:
    """One sentence: what the change is meant to achieve, from the kind of finding."""
    if contain:
        return (f"The affected rows are kept out of {table}, with the reason, so the rest of the data loads. "
                + ("They stay set aside until you confirm they are wrong or release them into the table."
                   if pending else "You can look at them and release them later."))
    k, col = P.kind_of(inc.get("check_id") or ""), P.column_of(inc.get("check_id") or "")
    if k == "pipeline.own_clock":
        return f"{table} counts from this workspace's day instead of the warehouse's own date."
    if k == "schema.columns_changed":
        return f"{table} reads the files in their new layout, and the earlier ones as before."
    if k == "files.unplaced":
        return "The files that belong to no source get their place, and are loaded."
    if k == "schema.renamed" and "->" in col:
        old, new = col.split("->", 1)
        return f"{table} reads the column now delivered as “{new}” as the column it knows as “{old}”."
    if k == "schema.new_column" and col:
        return f"{table} loads the new column “{col}” as it is delivered."
    if k == "schema.missing_column" and col:
        return f"{table} loads without the column “{col}”, which the files no longer carry."
    if k == "schema.type_change" and col:
        return f"{table} reads the values of “{col}” in the form they now arrive in."
    return f"{table} loads again without what was seen getting in the way."


# ------------------------------------------------------------------ which parts change
def pipeline_of(f: str) -> str:
    """The pipeline a changed file belongs to ("" for a file several share)."""
    m = re.match(r"(?:contracts/([^/]+)\.ya?ml|pipelines/([^/]+)/)", f)
    return (m.group(1) or m.group(2)) if m else ""


def parts(files: list, first: str, table_of=None) -> list:
    """The parts of the pipeline the changed files are, in words (each once, in a stable order). ``first``: the
    table the fix was made for; ``table_of(pipeline)`` names the table of any other the fix changes."""
    said = []
    for f in files:
        f = re.sub(r"^(?:a|b|live|staged)/", "", str(f))
        table = (table_of(pipeline_of(f)) if table_of and pipeline_of(f) else "") or first
        if re.search(r"(^|/)shared/[^/]+\.ya?ml$", f):
            s = "what several tables expect of the sources they share"
        elif f.startswith("contracts/") or f.endswith((".yaml", ".yml")):
            s = f"what {table} expects of its sources, and the checks it must pass"
        elif "/tests/" in f:
            s = f"a check that {table} must pass"
        elif f.endswith((".py", ".sql")):
            s = f"the steps that build {table}"
        else:
            s = f"another file of the pipeline of {table}"
        if s not in said:
            said.append(s)
    return said


def changed_tables(files: list, first: str, table_of=None) -> str:
    """The tables whose own files the fix changes, named: a finding belongs to the first table that reads its
    source, and the fix may be for another one."""
    said = []
    for f in files:
        pid = pipeline_of(re.sub(r"^(?:a|b|live|staged)/", "", str(f)))
        name = (table_of(pid) if table_of and pid else "") or ""
        if name and name not in said:
            said.append(name)
    return joined(said) or first


def joined(items: list) -> str:
    items = [str(x) for x in items]
    return items[0] if len(items) == 1 else ", ".join(items[:-1]) + " and " + items[-1] if items else ""


# ------------------------------------------------------------------ the checks a fix rewrites
def _value(v) -> str:
    if isinstance(v, (list, tuple)):
        return joined([_value(x) for x in v]) or "nothing"
    if isinstance(v, dict):
        return "; ".join(f"{W.name(k).lower()} {_value(x)}" for k, x in v.items()) or "nothing"
    return "nothing" if v is None else f"“{v}”"


def _definition(text: str) -> dict | None:
    """A recorded definition (healing/redefined.py: JSON, then the code on the lines after)."""
    head = str(text or "").split("\n", 1)[0]
    if head == "(absent)":
        return None
    try:
        d = json.loads(head)
    except ValueError:
        return {}
    return d if isinstance(d, dict) else {}


# a check's settings, said in words (any other is named after its key)
SETTING = {"min": "the lowest allowed value", "max": "the highest allowed value", "columns": "the columns",
           "column": "the column", "values": "the allowed values", "pattern": "the expected form",
           "format": "the expected form", "expected_schema": "the expected columns",
           "optional_columns": "the columns that may be absent"}


def _type(v) -> str:
    """A declared type, as a person says it."""
    return W.TYPES.get(str(v).strip().lower(), "")


def _of_column(path: str, col: str, x, y) -> str:
    """A column's declared type or usual range that changed, in a sentence; "" when it is something else."""
    if path == SETTING["expected_schema"] and _type(x) and _type(y):
        return f"“{W.name(col)}” is expected as {_type(y)}, not as {_type(x)}"
    if path == "ranges" and y is None:
        return f"the usual range of “{W.name(col)}” is no longer checked"
    return ""


def _of_source(k: str, x, y) -> list | None:
    """How a source is delivered, when that changed, in sentences; None when it is something else."""
    from ... import moments as MO
    from ...contracts import periods as P
    from ...ledger import DAYS, as_it_came
    day = lambda s: DAYS[s["weekday"]] + "s" if isinstance(s, dict) and isinstance(s.get("weekday"), int) else ""      # noqa: E731
    if k == "path_pattern" and x and y:
        return [f"its files are named “{P.relative(y)}”, not “{P.relative(x)}”"]
    if k == "schedule" and isinstance(x, dict) and isinstance(y, dict) and any(x.get(f) != y.get(f) for f in ("cadence", "rhythm", "said")):
        from ... import rhythm as R
        was = {f: v for f, v in x.items() if f != "said"}
        out = [f"it comes {R.in_words(y)} (so far: {R.in_words(was)})"]
        if y.get("max_silence_days") != x.get("max_silence_days") and y.get("max_silence_days"):
            out.append(f"you are told when no file has come for {y['max_silence_days']} days")
        if y.get("cadence") in P.LONG:
            out.append(f"a file is late {y['available_after_hours'] / 24:,.0f} days after its {P.SPAN[y['cadence']]} begins")
        return out
    if k == "schedule" and isinstance(x, dict) and isinstance(y, dict) and x.get("weekday") != y.get("weekday") and day(y):
        rest = lambda s: {a: b for a, b in s.items() if a != "weekday"}                    # noqa: E731
        return [f"its files are expected on {day(y)}" + (f", not on {day(x)}" if day(x) else ""), *differences(rest(x), rest(y), "its schedule")]
    if k == "earlier":
        return [f"until {e['until']} it stays as it was: files {as_it_came(e)}"
            for e in y or [] if e not in (x or [])] or ["what is written down about its earlier files changes"]
    if k == "time_zone":
        return ["whose clock its times are is not known; they are kept as they are written" if not y or y == MO.UNKNOWN else
                f"its times are the clock of {y.replace('_', ' ')}"]
    if k == "written_as":
        return [f"the dates of “{c}” are written {' or '.join(v)}" for c, v in (y or {}).items() if v != (x or {}).get(c)] or \
            ["how its dates are written is no longer stated"]
    if k == "parts":
        return [f"“{v}” is a known {W.name(p).lower()}" for p, vs in (y or {}).items() for v in vs if v not in ((x or {}).get(p) or [])] + \
            [f"“{v}” is no longer a known {W.name(p).lower()}" for p, vs in (x or {}).items() for v in vs if v not in ((y or {}).get(p) or [])]
    return None


def differences(before: dict | None, after: dict | None, path: str = "") -> list:
    """What differs between two definitions, as short sentences."""
    out = []
    b, a = before or {}, after or {}
    for k in [k for k in list(b) + [k for k in a if k not in b] if k not in ("description", "code")]:
        x, y = b.get(k), a.get(k)
        if x == y:
            continue
        if not path and (of := _of_source(k, x, y)) is not None:
            out += of
            continue
        if k == "aliases" and isinstance(y, dict):          # {name it is known by: [other names it may arrive under]}
            for col, others in y.items():
                units = [o for o in (others if isinstance(others, list) else []) if isinstance(o, dict)
                         and o not in ((x or {}).get(col) or [] if isinstance(x, dict) else [])]
                for o in units:
                    by = f"multiplied by {o['multiply_by']:g}" if o.get("multiply_by") else f"divided by {o['divide_by']:g}" if o.get("divide_by") else "as it is"
                    out.append(f"“{o.get('name')}” is read as “{col}”, its values {by}")
                others = [o for o in others if not isinstance(o, dict)] if isinstance(others, list) else others
                new = [o for o in (others if isinstance(others, list) else [others])
                       if o not in ((x or {}).get(col) or [] if isinstance(x, dict) else [])]
                if new:
                    out.append(f"{_value(new)} is accepted as another name for “{col}”")
            continue
        said = _of_column(path, k, x, y)
        if said:
            out.append(said)
            continue
        inner = k in ("params", "parameters")          # a check's settings: said by their own names
        word = SETTING.get(k) or W.name(k).lower()
        name = path if inner else (f"{word} of {path}" if path and k in SETTING else f"{word} in {path}" if path else word)
        if isinstance(x, dict) and isinstance(y, dict):
            out += differences(x, y, name)
            continue
        name = name or "its settings"
        if isinstance(x, list) and isinstance(y, list):
            more = [v for v in y if v not in x]
            less = [v for v in x if v not in y]
            if more:
                out.append(f"{_value(more)} added to {name}")
            if less:
                out.append(f"{_value(less)} taken out of {name}")
            if not more and not less:
                out.append(f"{name}: the same items in another order")
        elif x is None or y is None:
            out.append(f"{name}: {'set to ' + _value(y) if x is None else 'removed'}")
        else:
            out.append(f"{name}: {_value(x)} becomes {_value(y)}")
    return out


def rewritten(red: dict, table: str, source_name, descriptions: dict, table_of=None) -> list:
    """[(the name to confirm, as the form sends it; what it is; [what changes])] for each check or
    source declaration the fix rewrites."""
    from ..render import redefined_names
    out = []
    names = redefined_names(red or {})
    for c in (red or {}).get("checks") or []:
        whole = c["id"]                                       # "pipeline/check" for a check of another table
        pid, _, cid = whole.rpartition("/")
        other = (table_of(pid) if table_of and pid else "") or ""
        cid, of = (cid, other) if other else (whole, table)
        b, a = _definition(c.get("before")), _definition(c.get("after"))
        desc = ((a or {}).get("description") or (b or {}).get("description") or descriptions.get(cid) or "")
        label = ("every check of " + of if cid == "*" else
                 f"The check of {of} “{desc or W.name(cid).lower()}”")
        change = c.get("change") or "changed"
        if change == "added":
            what = ["a new check"]
        elif change == "removed":
            what = ["the check is removed"]
        else:
            what = differences(b, a)
            code_b = "\n" in str(c.get("before") or "")
            code_a = "\n" in str(c.get("after") or "")
            if (code_b or code_a) and str(c.get("before")).split("\n", 1)[1:] != str(c.get("after")).split("\n", 1)[1:]:
                what.append("the way it is computed changes")
            what = what or ["its definition changes"]
        out.append((whole, label, what))
    for s in (red or {}).get("sources") or []:
        b, a = _definition(s.get("before")), _definition(s.get("after"))
        what = differences(b, a) or ["what it is expected to deliver changes"]
        out.append((f"source:{s['id']}", f"What {source_name(s['id'])} is expected to deliver", what))
    order = {n: i for i, n in enumerate(names)}
    return sorted(out, key=lambda x: order.get(x[0], len(order)))


# ------------------------------------------------------------------ how it was tested
def check_words(key: str, source_name, descriptions: dict) -> str:
    """One validation key of a proposal (healing/verdict.py) as words."""
    kind, _, rest = str(key).partition(":")
    if kind == "step":
        return STEP.get(rest, W.name(rest).lower())
    if kind == "validate":
        m = re.fullmatch(r"(raw|cleaned)\.(.+)\.(\w+)", rest)
        if m and m.group(3) == "lines_parsed":
            return f"every record of {source_name(m.group(2))} can be read"
        if m and m.group(3) == "types_hold":
            return f"the values of {source_name(m.group(2))} have the expected types"
        return f"the check “{descriptions.get(rest) or W.name(rest).lower()}”"
    if kind in ("detect", "output"):
        sid, _, cid = rest.partition(":")
        where = "in the delivered file of" if kind == "detect" else "in the table built from"
        return f"“{P.name(cid).lower()}” looked for again {where} {source_name(sid)}"
    if kind == "shown":
        return f"what was reported, as a check of the table (“{(descriptions.get(rest) or W.name(rest)).rstrip('. ')}”)"
    if kind == "added":
        return f"{check_words(rest, source_name, descriptions)}, when the new files are added to the table that is there"
    if kind in ("contain", "contain_pending"):
        return "exactly the affected rows are set aside, and no other"
    if kind == "fix":
        return "every changed value has a stated basis: the delivery's or your own"
    if kind == "load_column":
        col = rest.rsplit(".", 1)[-1] if "." in rest else ""
        return f"the new column{' “' + col + '”' if col else ''} is loaded as delivered and nothing else changes"
    if kind == "identifier":
        return f"two different records of {source_name(rest.rsplit(':', 1)[-1])} are both kept, and an exact copy is loaded once"
    if kind == "answer":
        sid, _, cid = rest.partition(":")
        return f"what was found in {source_name(sid)} (“{P.name(cid).lower()}”) is dealt with as you answered"
    if kind == "declared_key":
        return f"what identifies a row of {source_name(rest.rsplit(':', 1)[-1])} no longer takes different rows for the same"
    if kind == "clock":
        return "every step counts from this workspace's day"
    if kind == "whole_data":
        return "every check, on all the files"
    if kind == "policy":
        return "the rules every change must follow"
    if kind == "optional":
        return f"the column “{rest.split(':', 1)[0]}” may be absent from earlier files"
    if kind == "shared":
        return "every other table that reads the source stays as it is" if rest.endswith(":table_unchanged") else \
            "what several tables expect of a source they share stays as it is"
    if kind == "table":
        return "another table that reads the source loads with the change and passes its checks"
    if kind == "placed":
        return f"every file of {source_name(rest)} has its place, and none loses it"
    if kind == "mapped":
        sid, _, col = rest.partition(".")
        return f"what is read as “{W.name(col)}” of {source_name(sid)} holds what that column held"
    if kind == "owner":
        return f"what you said about {source_name(rest)} is written down exactly"
    if kind == "stated":
        return "the change does to the table what it was said to do, and nothing else"
    if kind == "contract":
        return "the description of the table can be read"
    return W.name(rest or kind).lower()


def _names(text: str, table_of) -> str:
    """The pipelines named in a recorded reason, by their tables' names."""
    s = W.scrub(text)
    for pid, name in sorted((table_of or {}).items(), key=lambda x: -len(x[0])):
        s = re.sub(rf"(?<![\w.]){re.escape(pid)}(?![\w])", lambda _: name, s)
    return s


def refused(v: dict, source_name, descriptions: dict, tables: dict | None = None) -> list:
    """Why a change that was tried is not offered: the true reasons, most telling first, as sentences somebody who
    never sees the system's files can answer with other words (brief X9, A4). ``tables``: {pipeline: table name}."""
    out, told = [], set()
    before, after, proofs = v.get("before") or {}, v.get("after") or {}, v.get("proofs") or {}
    bad = [*(v.get("regressions") or []), *(v.get("unresolved_targets") or []), *(v.get("unmasked_failures") or [])]
    say = lambda text: _names(str(text or ""), tables).rstrip(". ")                       # noqa: E731
    words = lambda k: check_words(k, source_name, descriptions)                           # noqa: E731
    steps = [k for k, r in after.items() if k.startswith("step:") and r == "fail"]
    for k in steps:
        out.append(f"With the change the load stops while {words(k)}: {say((v.get('errors_after') or {}).get(k) or 'no reason was recorded')}.")
        told.add(k)
    if steps:                                             # what comes after the step that stopped was never reached
        told |= {k for k in bad if after.get(k) != "fail"}
    added = proofs.get("added") or {}
    if added and not added.get("ok"):
        told |= {k for k in bad if k.startswith("added:")}
        out.append(f"Adding the new files to the table that is there still fails with the change: {say(added.get('why'))}.")
    for cid, p in (proofs.get("shown") or {}).items():
        told.add(f"shown:{cid}")
        if not p.get("ok"):
            out.append(f"The check that was to show the problem (“{say(p.get('says') or W.name(cid))}”) does not show it: {say(p.get('why'))}.")
    for pid, p in (proofs.get("shared") or {}).items():
        told.add(f"shared:{pid}:table_unchanged")
        if not p.get("ok"):
            out.append(f"It would also change the table {say(pid)}, and that was not part of the change: {say(p.get('why'))}.")
    for pid, p in (proofs.get("tables") or {}).items():
        told.add(f"table:{pid}")
        if not p.get("ok"):
            why = ("these do not come out right there: " + "; ".join(dict.fromkeys(words(k) for k in p["keys"][:6]))) if p.get("keys") else say(p.get("why"))
            out.append(f"For the table {say(pid)}, which reads the same source: {why}.")
    for name, label, prefix in (("column", "The new column", "load_column:"), ("identifier", "What identifies a record", "identifier"),
                                ("declared_key", "What identifies a row", "declared_key"),
                                ("optional", "A column that may be absent", "optional:"),
                                ("placed", "The files of the source", "placed:"), ("mapped", "Which column is which", "mapped:")):
        told |= {k for k in bad if k.startswith(prefix)} if proofs.get(name) else set()
        for _, p in (proofs.get(name) or {}).items():
            if isinstance(p, dict) and not p.get("ok"):
                out.append(f"{label}: {say(p.get('why'))}.")
    for name, label, prefix in (("stated", "What the change was said to do does not match what it does", "stated:"),
                                ("containment", "The rows it sets aside", "contain"), ("basis", "The values it changes", "fix:"),
                                ("whole", "On all the files", "whole_data")):
        p = proofs.get(name)
        told |= {k for k in bad if k.startswith(prefix)} if p else set()
        if p and not p.get("ok"):
            out.append(f"{label}: {say(p.get('why') or 'it is not what the finding selects')}.")
    msgs = {f"validate:{c.get('check_id')}": c for c in v.get("checks_after") or []}
    for k in dict.fromkeys(bad):
        if k in told:
            continue
        c = msgs.get(k) or {}
        more = f" ({W.count(int(c['failing_rows']), 'row')} fail it)" if c.get("failing_rows") else ""
        if k in (v.get("regressions") or []):
            out.append(f"It breaks what held before: {words(k)}{more}.")
        elif k in (v.get("unresolved_targets") or []):
            out.append(f"What had to come right did not: {words(k)}{more}.")
        else:
            out.append(f"It brought to light what could not be checked before: {words(k)}{more}.")
    for r in v.get("model_rules") or []:
        out.append(f"It breaks a rule every pipeline follows: {say(r)}.")
    own = [k for k in v.get("redefined_targets") or [] if not k.startswith("step:")]
    if not out and not v.get("target_keys") and own:         # something failed, but the change rewrites the rule it failed at
        one = len(own) == 1
        out.append(f"What failed before is a rule that the change itself rewrites: {'; '.join(words(k) for k in own[:4])}"
                   + (f" and {len(own) - 4} more" if len(own) > 4 else "") + f". That {"it passes" if one else "they pass"} now is therefore no proof: "
                   f"whether the {'rule is' if one else 'rules are'} right as rewritten is for you to decide.")
    if not out and not v.get("target_keys"):
        out.append("Nothing failed before the change, so the trial had nothing to show that the change repairs what was found"
                   + (". All the files load with it and every check of the tables passes." if v.get("outcome") == "TRIED_NOT_PROVEN" else "."))
    if v.get("stopped"):                                  # why no person can lift it either
        out.insert(0, f"It cannot be offered at all: {say(v['stopped'])}.")
    return list(dict.fromkeys(out))


def warned(dec: dict | None, tables: dict | None = None) -> list:
    """What the system wrote down as a warning about its own change, as it wrote it."""
    from ...healing.claims import stated, warnings
    out = [_names(x, tables) for x in warnings(dec)]
    if str((dec or {}).get("decision") or "") == "FIX" and stated(dec) is None:
        out.append("The system did not state which tables its change alters. Compare the tables below yourself.")
    return out


def decide(dec: dict | None, tables: dict | None = None) -> list:
    """What the system asked the owner to decide, as it wrote it."""
    from ...healing.claims import decisions
    return [_names(x, tables) for x in decisions(dec)]


def tested(v: dict | None, trial, source_name, descriptions: dict, full_load_failed: bool, tables: dict | None = None) -> list:
    """How the fix was tried in the test area and what came out, as sentences."""
    out = []
    if trial is not None:
        a, b = trial

        def n(x):
            return "could not load them" if x is None else "loaded " + W.count(x, "row")
        if a is None and b is None:
            out.append("On a copy of only the files where this was seen, neither the pipeline as it is nor the one with the fix can "
                       "finish a load" + (": some checks need the rest of the files." if (v or {}).get("excused") else "."))
        else:
            out.append(f"On a copy of the files where this was seen, the pipeline as it is {n(a)}; "
                       f"with the fix it {n(b)}.")
    if not v:
        return out or ["No test result is recorded."]
    before, after = v.get("before") or {}, v.get("after") or {}
    keys = set(before) | set(after)
    out.append(f"{W.count(len(keys), 'check')} ran on that copy, once without the fix and once with it.")
    targets = [k for k in v.get("target_keys") or []]
    if targets:
        said = []
        for k in targets:
            b, a = before.get(k), after.get(k)
            state = ("did not pass before and passes with the fix" if b != "pass" and a == "pass" else
                     "passes with the fix" if a == "pass" else "still does not pass with the fix")
            said.append(f"{check_words(k, source_name, descriptions)}: {state}")
        out.append("What had to come right: " + "; ".join(said) + ".")
    reg = v.get("regressions") or []
    out.append("No check that passed before fails with the fix." if not reg else
               f"{W.count(len(reg), 'check')} that passed before fail with the fix: "
               + "; ".join(check_words(k, source_name, descriptions) for k in reg) + ".")
    new = v.get("unmasked_failures") or []
    if new:
        out.append(f"{W.count(len(new), 'check')} that could not run before fail now: "
                   + "; ".join(check_words(k, source_name, descriptions) for k in new) + ".")
    red = v.get("redefined_targets") or []
    non = [k for k in v.get("non_evidence") or [] if k in keys]
    if red or non:
        out.append("Rules the fix itself changes are not counted as proof that it works.")
    if any(k.startswith("detect:") and before.get(k) == after.get(k) == "fail" for k in keys):
        out.append("The delivered file itself still shows what was seen: the fix changes how the file is read, "
                   "not the file.")
    art = v.get("scope_artifacts") or []
    if art:
        out.append(f"{W.count(len(art), 'check')} also fail on the copy without this problem's files, so they are "
                   "not caused by the fix and do not stop it.")
    proofs = v.get("proofs") or {}
    ad = proofs.get("added")
    if ad:
        out.append(f"The table was loaded without {W.count(len(ad.get('held') or []), 'file')}, which were then added to it, as they are in use. "
                   f"As the pipeline is, that fails: {_names(ad.get('before'), tables)}. "
                   + ("With the fix it passes." if ad.get("ok") else f"With the fix it still fails: {_names(ad.get('why'), tables)}."))
    for sid, p in (proofs.get("placed") or {}).items():
        out.append(f"The files of {source_name(sid)}: {W.scrub(p.get('why'))}.")
    for p in (proofs.get("mapped") or {}).values():
        out.append(f"{str(p.get('why') or '').rstrip('. ')}.")
    for cid, p in (proofs.get("shown") or {}).items():
        out.append(f"What was reported was turned into a check: “{(p.get('says') or W.name(cid)).rstrip('. ')}”. On all the files "
                   f"{W.scrub(p.get('why'))}. The check stays, so the problem cannot come back unseen.")
    cp = proofs.get("containment")
    if cp:
        n = sum(len(x) for d in (cp.get("expected") or {}).values() for x in d.values())
        q = sum(len(x) for d in (cp.get("quarantined") or {}).values() for x in d.values())
        out.append(f"The problem selects {W.count(n, 'row')} in the files; the fix set aside {W.count(q, 'row')}"
                   + (", exactly those." if cp.get("exact") else ", which are not the same rows."))
    for p in (proofs.get("stays") or {}).values():
        out.append(f"What was found is still in the file and in the tables after this change, and is meant to be: {W.scrub(p['why'])}.")
    bp = proofs.get("basis")
    if bp and bp.get("values_unchanged"):
        out.append("No value that was found unusual is changed by this: they load as they were delivered.")
    elif bp and bp.get("by_owner"):
        out.append(f"What becomes of the values that were found unusual is your word: {W.scrub(bp['why'])}.")
    elif bp:
        out.append(f"{W.count(int(bp.get('flagged_rows') or 0), 'row')} would load with other values. "
                   + ("The delivery states the basis for that." if bp.get("ok") else
                      "The delivery does not state the basis for that."))
    for name, p in (proofs.get("column") or {}).items():
        if isinstance(p, dict) and p.get("why"):
            out.append(f"The new column: {_names(p['why'], tables)}.")
    for pid, p in (proofs.get("shared") or {}).items():
        out.append(f"The table {_names(pid, tables)}, which reads the same source, was built with and without the change: "
                   f"{_names(p.get('why'), tables)}.")
    for sid, p in (proofs.get("identifier") or {}).items():
        if isinstance(p, dict) and p.get("why"):
            out.append(f"What identifies a record of {source_name(sid)} was tried with one more record that shares "
                       f"{joined(p.get('old') or [])} with a delivered one and differs in "
                       f"{joined(sorted((p.get('probe') or {}).get('differs') or {}) or [c for c in p.get('new') or [] if c not in (p.get('old') or [])])}, "
                       f"and with one exact copy: {W.scrub(p['why'])}.")
    for sid, p in (proofs.get("declared_key") or {}).items():
        out.append(f"What identifies a row of {source_name(sid)} was counted in the delivered files: {W.scrub(p['why'])}.")
    wp = proofs.get("whole")
    if wp:
        out.append("Then all the files were loaded with the fix: " + ("the tables pass the checks they have. A check "
                   "does not know whether the new figures are right: compare the tables before and after." if wp.get("ok") else
                                                                     "it did not pass every check."))
    for name, p in (proofs.get("optional") or {}).items():
        if isinstance(p, dict) and p.get("why"):
            out.append(f"The column “{name}”: {W.scrub(p['why'])}.")
    if full_load_failed:
        why = W.scrub(full_load_failed) if isinstance(full_load_failed, str) else ""
        out.append("Loading all the files with the fix did not succeed in the test area" + (f": {why}" if why else "")
                   + ". Approving tries that load again and refuses the change while it fails.")
    return out


# ------------------------------------------------------------------ compared with the table in use
def compared(cmp: dict | None, table: str) -> list:
    """How the table the fix would load compares with the table in use, as sentences."""
    if not cmp:
        return []
    if cmp.get("test_rows") is None:
        return [f"The fix was loaded from all the files in the test area, but it made no {table} table there."]
    t = int(cmp["test_rows"])
    if cmp.get("live_rows") is None:
        return [f"Loaded from all the files with the fix, {table} would have {W.count(t, 'row')}. There is no "
                f"{table} in use yet: approving creates it."]
    out = [f"Loaded from all the files with the fix, {table} would have {W.count(t, 'row')}; the table in use has "
           f"{W.count(int(cmp['live_rows']), 'row')}."]
    if cmp.get("identical"):
        return out + ["The two hold exactly the same rows and columns: approving does not change the data you use."]
    plus, minus = cmp.get("columns_added") or [], cmp.get("columns_removed") or []
    if plus:
        out.append(("A new column" if len(plus) == 1 else "New columns") + f": {joined(plus)}.")
    empty = [c for c in cmp.get("columns_empty") or [] if c in plus]
    if empty:
        out.append((f"{joined(empty)} would be empty in every row" if len(empty) == 1 else
                    f"{joined(empty)} would each be empty in every row")
                   + ": the files the table is built from today hold no value for " + ("it." if len(empty) == 1 else "them."))
    if minus:
        out.append(("A column that would disappear" if len(minus) == 1 else "Columns that would disappear")
                   + f": {joined(minus)}.")
    for x in cmp.get("columns_retyped") or []:
        out.append(f"{x['column']} would hold {x['now']} where it holds {x['was']} now" + (", with the same values." if x.get("same_values") else "."))
    on = " (compared on the columns both have)" if plus or minus else ""
    counts = [f"{W.count(int(cmp.get('added') or 0), 'row')} added", f"{W.count(int(cmp.get('removed') or 0), 'row')} removed"]
    keyed = "No column names a row" not in str(cmp.get("text") or "")
    if keyed:
        counts.append(f"{W.count(int(cmp.get('changed') or 0), 'row')} changed")
    out.append(f"Rows{on}: " + ", ".join(counts) + f", {W.count(int(cmp.get('same') or 0), 'row')} the same.")
    out += figures(cmp)
    if not keyed:
        out.append("No column names a row in this table, so a row with other values counts as one removed and one "
                   "added.")
    return out


def _num(v) -> str:
    return f"{v:,.0f}" if float(v).is_integer() or abs(v) >= 1000 else f"{v:,.4g}"


def figures(cmp: dict) -> list:
    """The key figures of a table before and after, as sentences: what one delivery brings, and for each column of
    numbers its total and whether the new rows hold values the table never held. A check says whether a rule holds;
    whether these are the numbers one expects is for a person to see."""
    out = []
    p = cmp.get("per_delivery") or {}
    if p:
        out.append(f"Rows per delivery: about {_num(round(p['rows_old']))} in each of the {W.count(p['old'], 'delivery', 'deliveries')} "
                   f"before, about {_num(round(p['rows_new']))} in " + ("the new one." if p["new"] == 1 else f"each of the {p['new']} new ones."))
    for f in cmp.get("figures") or []:
        new = f.get("new_rows") or 0
        far = [f"{f[k]:,} of the {new:,} new rows are {w} everything it held" for k, w in (("below", "below"), ("above", "above")) if f.get(k)]
        if f["total_live"] != f["total_test"] or far:
            out.append(f"{f['column']}: total {_num(f['total_live'])} now, {_num(f['total_test'])} with the fix"
                       + (f" ({' and '.join(far)}, {_num(f['min_live'])} to {_num(f['max_live'])})" if far else "") + ".")
    return out


def all_compared(cmp: dict | None, table: str, tables: dict | None = None) -> list:
    """[(table, its sentences)] for every table that reads the source, the one the fix was made for first."""
    if not cmp:
        return []
    out = [(table, compared(cmp, table))]
    for pid, c in (cmp.get("others") or {}).items():
        name = (tables or {}).get(pid) or W.name(pid)
        lines = compared(c, name) if c.get("test_rows") is not None else [str(c.get("text") or "It could not be compared.")]
        if not c.get("ok", True):
            lines.append(f"Its load of all the files with the fix did not pass: {_names(c.get('why'), tables)}.")
        out.append((name, lines))
    return out
