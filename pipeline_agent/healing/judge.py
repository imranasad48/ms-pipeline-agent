"""What counts against a change that was tried, and what does not (brief AC2, stage 3).

A change is TESTED when every table that reads the source builds and loads with it, the check that failed passes, and
the differences are the ones the change declares. Otherwise it is TRIED, with the exact objection, or FAILED. Tested
says nothing about whether the change is right for the business: what it costs stands beside it (consequences.py), and
another look at it (reviewer.py).

``settle`` takes out of what a trial holds against a change what is no fault of the change:

    the order of columns     a file is read by the names of its columns, so another order changes no value
    cells nobody could read  a value that does not fit its column is empty and never stops a load. Seen for the first time
                             because the file can be read now, it is a cost of loading the file, and is said as one
    what the owner said      their answer to a finding is a stated basis: a value they said how to read, a key they took
                             away, a column they said may be empty

``on_all_files`` does the same once every table was loaded from all the files: a check of the table that could not run
before, fails on the files of one period alone and passes on all of them, is no fault either."""
from __future__ import annotations

from ..assumed import told_keys
from ..dbt import unfit as UF
from .verdict import FAILED, READY

ORDER = "schema.column_order"
SAME_ROWS = "duplicates.row"
LISTS = ("unresolved_targets", "regressions", "unmasked_failures")


def answered(incident: dict) -> str:
    """What a person answered to this finding, in their words ("" when nobody did)."""
    return " ".join(str(incident.get("instruction") or "").split())


def _check(key: str) -> tuple:
    """(kind, source, check) of a key such as detect:<source>:<check>."""
    kind, _, rest = key.partition(":")
    sid, _, cid = rest.partition(":")
    return kind, sid, cid


def _why(key: str, proofs: dict, checks: list, newly: bool, own=()) -> str:
    """Why this is no objection ("" when it is one)."""
    kind, sid, cid = _check(key)
    if kind in ("detect", "output") and cid == ORDER:
        return "the columns come in another order, and they are read by their names"
    if kind in ("detect", "output") and cid == SAME_ROWS and ((proofs.get("declared_key") or {}).get(sid) or {}).get("by_owner"):
        return "rows that are alike in every column are kept, as the owner said"
    if newly and kind == "validate" and UF.is_unfit(key.partition(":")[2]):
        n = next((int(c.get("failing_rows") or 0) for c in checks if f"validate:{c.get('check_id')}" == key), 0)
        return UF.words(n, UF.source_of(key.partition(":")[2])) + ". It stops no load"
    if newly and kind == "validate" and key in told_keys(checks) and key not in own:          # a rule the change itself brings is confirmed with it
        return next(str(c["message"]) for c in checks if f"validate:{c.get('check_id')}" == key) + ", and you are told"
    return ""


def settle(d: dict, proofs: dict, checks: list, own=()) -> dict:
    """``d`` (verdict.decide) without what is no objection; {key: why} of what was taken out is in ``settled``. The
    verdict follows from what is left. The one thing a change has to put right is never taken out."""
    gone = {}
    for name in LISTS:
        for k in d[name]:
            if w := _why(k, proofs, checks, name == "unmasked_failures", own):
                if name != "unresolved_targets" or len(d["target_keys"]) > 1:
                    gone[k] = w
    return _without(d, gone)


def _without(d: dict, gone: dict) -> dict:
    if not gone:
        return {**d, "settled": d.get("settled") or {}}
    out = {**d, **{name: [k for k in d[name] if k not in gone] for name in LISTS},
           "target_keys": [k for k in d["target_keys"] if k not in gone], "settled": {**(d.get("settled") or {}), **gone}}
    ok = bool(out["target_keys"]) and not any(out[name] for name in LISTS)
    return {**out, "target_resolved": bool(out["target_keys"]) and not out["unresolved_targets"], "verdict": READY if ok else FAILED}


def on_all_files(v: dict, others: dict) -> dict:
    """The same with every table loaded from all the files, and passing there. ``others``: {table's pipeline: how its
    load went} (heal.compare_others)."""
    whole = "on the files of this period alone it does not hold, and with all the files it does"
    broke = told_keys(v.get("checks_after")) & set(v.get("non_evidence") or [])      # a limit of its own that rows break is broken by them in any load
    gone = {k: whole for k in v["unmasked_failures"] if k.startswith("validate:") and k not in broke}
    tables = (v.get("proofs") or {}).get("tables") or {}
    for o, p in tables.items():
        left = [k for k in p.get("keys") or [] if not (k.startswith("validate:") and k in (p.get("newly") or []))]
        if not p.get("ok") and p.get("keys") and not left and (others.get(o) or {}).get("ok"):
            p.update(ok=True, why="with the change it loads all the files and passes every check", keys=[])
            gone[f"table:{o}"] = whole
    return _without(v, gone)
