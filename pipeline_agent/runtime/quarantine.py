"""The quarantine path: rows a contract's ``quarantine`` rules set aside instead of blocking the load.

A contract may declare, per source, row rules that CONTAIN (docs/contract.md, "Quarantine"):

    quarantine:
      - {id: temperature_out_of_range, source: readings, rule: out_of_range, column: temp_c,
         min: -40, max: 60, max_fraction: 0.05}

The extract phase evaluates every rule on the records of each file as read (the shared row rules,
contracts/rowrules.py), takes the selected rows out of what the transform sees and keeps them, with
the reason, the source file, its period and the original values. Nothing a pipeline module does can
reach a quarantined row, so a pipeline gains containment from its contract alone.

  * No rule is declared by default: a newly generated pipeline blocks. A rule is added by a
    proposal a human approves.
  * Every rule states ``max_fraction``: the largest share of ONE file's rows it may set aside. The
    validate phase reports one check per rule, ``quarantine_bound:<rule id>``, which fails (and
    the run with it: the live table is left as it was) when any file exceeds it. A flood is
    never quietly quarantined.
  * Lines a line-based reader could not parse are never skipped silently. They are always counted
    and kept with their raw text. Without an ``unparseable`` rule for their source the check
    ``unparseable_lines:<source id>`` fails the run (block); with one they are contained within
    its bound.
  * The load phase writes the rows set aside to ``_pa_quarantine`` in the same warehouse (the
    pipeline's previous quarantine rows are replaced: full refresh), and the extract phase records
    the count per rule in ``_pa_run_quarantine``.
"""
from __future__ import annotations

import hashlib
import json

from ..contracts import rowrules as RR

UNPARSEABLE = "unparseable"
BOUND, BLOCK = "quarantine_bound", "unparseable_lines"


def rules_of(raw: dict) -> list:
    return [r for r in raw.get("quarantine") or [] if isinstance(r, dict)]


def check_ids(raw: dict) -> list:
    """The ids of the checks the validate phase adds for the declared rules."""
    return [f"{BOUND}:{r['id']}" for r in rules_of(raw)]


def _select_rule(r: dict, spec) -> dict:
    """The contract rule as a row rule (contracts/rowrules.py)."""
    kind = r["rule"]
    if kind == "out_of_range":
        return {"rule": kind, "column": r["column"], **{k: r[k] for k in RR.BOUND_KEYS if k in r}}
    if kind in ("null", "orphan", "padded"):
        return {"rule": kind, "column": r["column"]}
    return {"rule": kind, "columns": list(r["columns"]), "min_run": r["min_run"],
            "entity_column": spec.series["entity_column"], "time_column": spec.series["time_column"]}


def known_as(f, spec) -> list:
    """The records of a file under the names the contract declares, which are the names its rules use: a
    column that came under a declared other name is that column (detection/readers.py)."""
    from ..detection.readers import as_declared, by_declared_names, without_markers
    recs, aliases = f.records or [], getattr(spec, "aliases", None)
    missing = getattr(spec, "missing_values", None)
    if recs and (getattr(spec, "units", None) or getattr(spec, "written_as", None)):
        cols = getattr(f, "columns", None) or list(dict.fromkeys(k for r in recs for k in r))
        return without_markers(as_declared(cols, recs, spec)[1], missing)
    if not aliases or not recs:
        return without_markers(recs, missing)
    cols = getattr(f, "columns", None) or list(dict.fromkeys(k for r in recs for k in r))
    return without_markers(by_declared_names(cols, recs, aliases)[1], missing)


def original(rec: dict) -> str:
    """A row as it is kept when it is set aside."""
    return json.dumps(rec, default=str, sort_keys=True)


def content(rec: dict) -> str:
    """What a row holds: a column it has no value in is the same as a column its file does not have."""
    return original({k: v for k, v in rec.items() if v is not None})


def _repeated(files: list, picked: dict, r: dict) -> None:
    """Every copy after the first of a record identical in every delivered column, across the source's files."""
    seen: dict = {}
    for f in sorted(files, key=lambda f: (str(f.period or ""), str(f.rel))):
        if f.status != "ok":
            continue
        for i, rec in enumerate(f.records or []):
            same = content(rec)
            if same in seen:
                picked.setdefault(id(f), {}).setdefault(i, (r, "the same in every column as " + (
                    f"record {seen[same][1] + 1} of this file" if seen[same][0] == f.rel else
                    f"record {seen[same][1] + 1} of {seen[same][0]}")))
            else:
                seen[same] = (f.rel, i)


def mark(rec: dict) -> str:
    """A short mark of what a row holds: its values, whatever its columns are called (a column may be known by its
    delivered or its declared name, and the raw table spells it a third way)."""
    said = sorted({str(v) for v in rec.values() if v is not None and str(v) != ""})
    return hashlib.sha1(json.dumps(said, ensure_ascii=False).encode()).hexdigest()[:16]


def _named(f, r: dict) -> dict:
    """The rows of one file a person named, each only while it is what the person saw: a file delivered anew
    with other rows in those places loads whole."""
    if str(f.rel) != r["file"] or f.status != "ok":
        return {}
    return {n - 1: f"row {n} of this file, left out by a person's decision" for n, same in zip(r["rows"], r["same"])
            if 0 < n <= len(f.records or []) and mark(f.records[n - 1]) == same}


def picks(r: dict, f, spec, tokens=(), parent_keys=None) -> dict:
    """{row: reason} for the rows one rule takes of one file. Every rule but ``repeated``, which looks at the
    other files too."""
    if r["rule"] == "named":
        return _named(f, r)
    if f.status != "ok" or not f.records:
        return {}
    kept = (getattr(spec, "read_as_values", None) or {}).get(r.get("column"), ())
    return RR.select(_select_rule(r, spec), known_as(f, spec), set(tokens) - set(kept) if kept else tokens, parent_keys=parent_keys)


def _parent_keys(r: dict, files: dict, specs: dict) -> set:
    keys = set()
    for p in r["parent"]:
        for f in files.get(p["source"], []):
            keys |= {rec.get(p["column"]) for rec in known_as(f, specs.get(p["source"])) if rec.get(p["column"]) is not None}
    return keys


def apply(raw: dict, specs: dict, files: dict, tokens=()) -> None:
    """Evaluate the contract's rules on the files as read (in place): selected rows leave
    ``records`` and are kept in ``quarantined``; unparseable lines are kept there too. Every rule is
    evaluated on the records as read, so one rule never changes what another selects."""
    picked: dict = {}                               # id(file) -> {row index: (rule, reason)}
    declared_unparseable = {r["source"]: r for r in rules_of(raw) if r["rule"] == UNPARSEABLE}
    for r in rules_of(raw):
        if r["rule"] == UNPARSEABLE:
            continue
        if r["rule"] == "repeated":
            _repeated(files.get(r["source"], []), picked, r)
            continue
        parents = _parent_keys(r, files, specs) if r["rule"] == "orphan" else None
        for f in files.get(r["source"], []):
            for i, why in picks(r, f, specs[r["source"]], tokens, parents).items():
                picked.setdefault(id(f), {}).setdefault(i, (r, why))
    for sid, fl in files.items():
        for f in fl:
            f.rows_as_read = len(f.records) + len(getattr(f, "corrupt", []) or [])
            out = []
            for line, text in getattr(f, "corrupt", []) or []:
                r = declared_unparseable.get(sid)
                out.append({"rule_id": r["id"] if r else f"{BLOCK}:{sid}", "rule": UNPARSEABLE,
                            "reason": f"line {line} is not a parsable record", "source_id": sid,
                            "source_file": f.rel, "period": f.period, "row": line, "original": text})
            mine = picked.get(id(f), {})
            for i in sorted(mine):
                r, why = mine[i]
                out.append({"rule_id": r["id"], "rule": r["rule"], "reason": why, "source_id": sid,
                            "source_file": f.rel, "period": f.period, "row": i,
                            "original": original(f.records[i])})
            if mine:
                f.records = [rec for i, rec in enumerate(f.records) if i not in mine]
                f.rows = len(f.records)
            f.quarantined = out


def entries(files: dict) -> list:
    return [q for fl in files.values() for f in fl for q in (getattr(f, "quarantined", None) or [])]


def tally(files: dict) -> list:
    """[{"source_id", "file", "rows": rows as read, "of_rule": {rule id: rows}}] of files whose rules were applied."""
    out = []
    for sid, fl in files.items():
        for f in fl:
            per: dict = {}
            for q in getattr(f, "quarantined", None) or []:
                per[q["rule_id"]] = per.get(q["rule_id"], 0) + 1
            out.append({"source_id": sid, "file": f.rel, "rows": getattr(f, "rows_as_read", f.rows), "of_rule": per})
    return out


def outcomes(raw: dict, files: dict) -> list:
    return outcomes_of(raw, tally(files))


def outcomes_of(raw: dict, tallies: list) -> list:
    """One record per declared rule, plus one per source with unparseable lines and no rule for
    them: rows set aside, files touched, the worst share of one file, the bound, within it or not."""
    out = []
    declared = rules_of(raw)
    by_rule: dict = {}
    for t in tallies:
        for rid, n in t["of_rule"].items():
            by_rule.setdefault(rid, {})[t["file"]] = [n, t["rows"]]
    for r in declared:
        per = by_rule.pop(r["id"], {})
        worst = max((n / max(of, 1) for n, of in per.values()), default=0.0)
        out.append({"rule_id": r["id"], "rule": r["rule"], "source_id": r["source"],
                    "rows": sum(n for n, _ in per.values()), "files": len(per), "worst_fraction": round(worst, 6),
                    "max_fraction": float(r["max_fraction"]), "within_bound": worst <= float(r["max_fraction"]),
                    "worst_file": max(per, key=lambda k: per[k][0] / max(per[k][1], 1)) if per else None,
                    **({"named": len(r["rows"])} if r["rule"] == "named" else {})})
    for rid, per in sorted(by_rule.items()):            # unparseable lines nobody declared a rule for
        worst = max((n / max(of, 1) for n, of in per.values()), default=0.0)
        out.append({"rule_id": rid, "rule": UNPARSEABLE, "source_id": rid.split(":", 1)[1],
                    "rows": sum(n for n, _ in per.values()), "files": len(per), "worst_fraction": round(worst, 6),
                    "max_fraction": None, "within_bound": False, "worst_file": sorted(per)[0]})
    return out


def check_results(raw: dict, files: dict) -> list:
    return check_results_of(raw, tally(files))


def check_results_of(raw: dict, tallies: list) -> list:
    """The validate phase's checks for the quarantine: the bound of every declared rule, and a
    failing check per source whose unparseable lines no rule contains."""
    from .checks import CheckResult
    res = []
    for o in outcomes_of(raw, tallies):
        total = sum(t["rows"] for t in tallies if t["source_id"] == o["source_id"])
        if o["max_fraction"] is None:
            res.append(CheckResult(o["rule_id"], BLOCK, False, total, o["rows"], [],
                                   f"{o['rows']} line(s) of {o['source_id']} could not be parsed (first file: "
                                   f"{o['worst_file']}); no quarantine rule contains unparseable lines of this "
                                   "source, so the load is blocked",
                                   "lines the reader cannot parse are never skipped silently"))
            continue
        ok = o["within_bound"]
        if ok and o.get("named", o["rows"]) != o["rows"]:
            res.append(CheckResult(
                f"{BOUND}:{o['rule_id']}", BOUND, True, total, 0, [],
                f"{o['named'] - o['rows']} of the {o['named']} row(s) a person left out are no longer in the file as they "
                "were: what the file holds in their place is loaded", f"rule {o['rule_id']}: rows a person named"))
            continue
        res.append(CheckResult(
            f"{BOUND}:{o['rule_id']}", BOUND, ok, total, 0 if ok else o["rows"], [],
            "" if ok else (f"rule {o['rule_id']} would set aside {o['worst_fraction']:.1%} of the rows of "
                           f"{o['worst_file']}, above its bound of {o['max_fraction']:.1%}: too many to contain"),
            f"rule {o['rule_id']} ({o['rule']}) sets aside at most {o['max_fraction']:.1%} of one file's rows"))
    return res
