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
    out = {"validation": None, "compare": None, "trial": None, "full_load_failed": False, "test_area": []}
    for key, name in (("validation", "validation.json"), ("compare", "preview_compare.json")):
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
def parts(files: list, table: str) -> list:
    """The parts of the pipeline the changed files are, in words (each once, in a stable order)."""
    said = []
    for f in files:
        f = re.sub(r"^(?:a|b|live|staged)/", "", str(f))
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


def differences(before: dict | None, after: dict | None, path: str = "") -> list:
    """What differs between two definitions, as short sentences."""
    out = []
    b, a = before or {}, after or {}
    for k in [k for k in list(b) + [k for k in a if k not in b] if k not in ("description", "code")]:
        x, y = b.get(k), a.get(k)
        if x == y:
            continue
        if k == "aliases" and isinstance(y, dict):          # {name it is known by: [other names it may arrive under]}
            for col, others in y.items():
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


def rewritten(red: dict, table: str, source_name, descriptions: dict) -> list:
    """[(the name to confirm, as the form sends it; what it is; [what changes])] for each check or
    source declaration the fix rewrites."""
    from ..render import redefined_names
    out = []
    names = redefined_names(red or {})
    for c in (red or {}).get("checks") or []:
        cid = c["id"]
        b, a = _definition(c.get("before")), _definition(c.get("after"))
        desc = ((a or {}).get("description") or (b or {}).get("description") or descriptions.get(cid) or "")
        label = ("every check of " + table if cid == "*" else
                 f"The check of {table} “{desc or W.name(cid).lower()}”")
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
        out.append((cid, label, what))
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
    if kind in ("contain", "contain_pending"):
        return "exactly the affected rows are set aside, and no other"
    if kind == "fix":
        return "every changed value has a basis stated in the delivery"
    if kind == "load_column":
        col = rest.rsplit(".", 1)[-1] if "." in rest else ""
        return f"the new column{' “' + col + '”' if col else ''} is loaded as delivered and nothing else changes"
    if kind == "identifier":
        return f"two different records of {source_name(rest.rsplit(':', 1)[-1])} are both kept, and an exact copy is loaded once"
    if kind == "clock":
        return "every step counts from this workspace's day"
    if kind == "whole_data":
        return "every check, on all the files"
    if kind == "policy":
        return "the rules every change must follow"
    if kind == "optional":
        return f"the column “{rest.split(':', 1)[0]}” may be absent from earlier files"
    if kind == "shared":
        return f"{source_name(rest.split(':', 1)[0])} is unchanged"
    if kind == "contract":
        return "the description of the table can be read"
    return W.name(rest or kind).lower()


def tested(v: dict | None, trial, source_name, descriptions: dict, full_load_failed: bool) -> list:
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
    cp = proofs.get("containment")
    if cp:
        n = sum(len(x) for d in (cp.get("expected") or {}).values() for x in d.values())
        q = sum(len(x) for d in (cp.get("quarantined") or {}).values() for x in d.values())
        out.append(f"The problem selects {W.count(n, 'row')} in the files; the fix set aside {W.count(q, 'row')}"
                   + (", exactly those." if cp.get("exact") else ", which are not the same rows."))
    bp = proofs.get("basis")
    if bp:
        out.append(f"{W.count(int(bp.get('flagged_rows') or 0), 'row')} would load with other values. "
                   + ("The delivery states the basis for that." if bp.get("ok") else
                      "The delivery does not state the basis for that."))
    for name, p in (proofs.get("column") or {}).items():
        if isinstance(p, dict) and p.get("why"):
            out.append(f"The new column: {W.scrub(p['why'])}.")
    for sid, p in (proofs.get("identifier") or {}).items():
        if isinstance(p, dict) and p.get("why"):
            out.append(f"What identifies a record of {source_name(sid)} was tried with one more record that shares "
                       f"{joined(p.get('old') or [])} with a delivered one and differs in "
                       f"{joined(sorted((p.get('probe') or {}).get('differs') or {}) or [c for c in p.get('new') or [] if c not in (p.get('old') or [])])}, "
                       f"and with one exact copy: {W.scrub(p['why'])}.")
    wp = proofs.get("whole")
    if wp:
        out.append("Then all the files were loaded with the fix: " + ("every check passes." if wp.get("ok") else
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
    on = " (compared on the columns both have)" if plus or minus else ""
    counts = [f"{W.count(int(cmp.get('added') or 0), 'row')} added", f"{W.count(int(cmp.get('removed') or 0), 'row')} removed"]
    keyed = "No column names a row" not in str(cmp.get("text") or "")
    if keyed:
        counts.append(f"{W.count(int(cmp.get('changed') or 0), 'row')} changed")
    out.append(f"Rows{on}: " + ", ".join(counts) + f", {W.count(int(cmp.get('same') or 0), 'row')} the same.")
    if not keyed:
        out.append("No column names a row in this table, so a row with other values counts as one removed and one "
                   "added.")
    return out
