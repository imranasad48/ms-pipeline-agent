"""Converting a Python pipeline into a dbt pipeline (docs/dbt.md, `pa pipelines convert`).

The contract of the converted pipeline is not written by anybody: it is the old contract with
`kind: dbt` and without a load mode (``contract_text``), so every source declaration and every
check stays word for word. The generation agent writes only the models and one query per custom
check. The conversion is accepted when, in the test area, the table the dbt pipeline builds is the
table the Python pipeline keeps (``same_table``) and every check of the old contract has a
counterpart that ran and passed (``checks_kept``). A person then approves the switch."""
from __future__ import annotations

import math
from collections import Counter

import yaml

FLOAT_DIGITS = 12          # floats are compared to 12 significant digits (a sum taken in another order)


def contract_text(old_text: str) -> str:
    """The dbt contract of a Python pipeline's contract: the same document with `kind: dbt` and
    no load mode. References to shared sources stay references."""
    raw = yaml.safe_load(old_text)
    if not isinstance(raw, dict) or not isinstance(raw.get("destination"), dict):
        raise ValueError("the contract to convert is not a pipeline's contract")
    if raw.get("kind") == "dbt":
        raise ValueError("the pipeline is a dbt pipeline already")
    for k in ("quarantine", "steps"):
        if raw.get(k):
            raise ValueError(f"the contract has `{k}`, which a dbt pipeline cannot keep: it is not converted")
    out = {}
    for k, v in raw.items():                               # `kind` right after the id, the rest in its order
        out[k] = v
        if k == "pipeline_id":
            out["kind"] = "dbt"
    out.setdefault("kind", "dbt")
    out["destination"] = {k: v for k, v in raw["destination"].items() if k != "mode"}
    return yaml.safe_dump(out, sort_keys=False, allow_unicode=True, width=110)


def _norm(v):
    if isinstance(v, bool) or v is None:
        return v
    if isinstance(v, float):
        if math.isnan(v):
            return None
        return float(f"{v:.{FLOAT_DIGITS}g}")
    return v


def same_table(new, old, table: str, ignore=()) -> dict:
    """Is ``table`` in the storage ``new`` the table in ``old``: the same columns in the same
    order, the same kinds of type (each storage's types read as kinds), the same number of rows and
    the same rows whatever their order. {"equal", "rows_new", "rows_old", "differences": [text]}."""
    a, b = new.rows(table), old.rows(table)
    if a is None or b is None:
        side = "the converted pipeline's test load" if a is None else "the existing storage"
        return {"equal": False, "rows_new": len(a[1]) if a else None, "rows_old": len(b[1]) if b else None,
                "differences": [f"there is no table {table} in {side}"]}
    diffs = []
    ac, bc = [c for c in a[0] if c not in ignore], [c for c in b[0] if c not in ignore]
    if ac != bc:
        if sorted(ac) == sorted(bc):
            diffs.append(f"the columns are in another order: {', '.join(ac)} (existing: {', '.join(bc)})")
        else:
            if set(bc) - set(ac):
                diffs.append("columns missing: " + ", ".join(c for c in bc if c not in ac))
            if set(ac) - set(bc):
                diffs.append("columns the existing table does not have: " + ", ".join(c for c in ac if c not in bc))
    ak = {c: new.kind_of_type(t) for c, t in (new.info(table) or {}).get("columns") or []}
    bk = {c: old.kind_of_type(t) for c, t in (old.info(table) or {}).get("columns") or []}
    for c in [c for c in ac if c in bc]:
        if ak.get(c) != bk.get(c):
            diffs.append(f"column {c} is {ak.get(c)}; in the existing table it is {bk.get(c)}")
    if len(a[1]) != len(b[1]):
        diffs.append(f"{len(a[1]):,} row(s); the existing table has {len(b[1]):,}")
    shared = [c for c in ac if c in bc]
    ai, bi = [a[0].index(c) for c in shared], [b[0].index(c) for c in shared]
    ar = Counter(tuple(_norm(r[i]) for i in ai) for r in a[1])
    br = Counter(tuple(_norm(r[i]) for i in bi) for r in b[1])
    only_a, only_b = ar - br, br - ar
    if only_a or only_b:
        na, nb = sum(only_a.values()), sum(only_b.values())
        diffs.append(f"{na:,} row(s) are not in the existing table and {nb:,} row(s) of the existing table are "
                     "missing")
        # which columns differ, on rows paired by their position in each side's sorted remainder
        la, lb = sorted(only_a.elements(), key=repr), sorted(only_b.elements(), key=repr)
        if len(la) == len(lb):
            cols = Counter()
            for x, y in zip(la, lb):
                for c, u, w in zip(shared, x, y):
                    if u != w:
                        cols[c] += 1
            if cols and len(cols) <= max(3, len(shared) // 2):
                diffs.append("the values differ in: " + ", ".join(f"{c} ({n:,} row(s))" for c, n in cols.most_common()))
        for label, rows in (("only in the converted table", la[:3]), ("only in the existing table", lb[:3])):
            for r in rows:
                diffs.append(f"  {label}: " + ", ".join(f"{c}={v!r}" for c, v in zip(shared, r))[:600])
    return {"equal": not diffs, "rows_new": len(a[1]), "rows_old": len(b[1]), "differences": diffs}


def checks_kept(old_raw: dict, ran: list) -> list:
    """Why not every check of the old contract has a passing counterpart ([] = each has one).
    ``ran``: the check results of the converted pipeline's test load."""
    by_id = {c["check_id"]: c for c in ran}
    out = []
    for c in old_raw.get("validation_checks") or []:
        got = by_id.get(str(c["id"]))
        if got is None:
            out.append(f"the check {c['id']} ({c['type']}) did not run in the converted pipeline")
        elif not got.get("passed"):
            out.append(f"the check {c['id']} ({c['type']}) fails in the converted pipeline: "
                       f"{str(got.get('message') or '')[:300]}")
    return out
