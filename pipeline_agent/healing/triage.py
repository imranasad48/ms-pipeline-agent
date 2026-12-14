"""Deterministic triage and the deterministic proofs of healing validation. No LLM.

TRIAGE ("no change needed"). Before any agent runs, the incident's findings are tested against
what the pipeline actually produces:

    run A   the unpatched pipeline on the incident's data (the heal's baseline run)
    run B   the same pipeline on the same files, read WITHOUT the deviations the findings describe

Run B needs no clean copy: every finding that describes a deviation carries a row rule
(contracts/rowrules.py), and the rule has a counterfactual read: an extra column is left out, a
re-ordered file is read in time order, a repeated key is read once, a misfiled record is read in
the file of its own period, a file laid out differently or delivered at another time is read as it
is, and a flagged cell (null, orphan, out of range) takes the value of the same column in the
nearest record that is not flagged. The runner applies the rules between reading and everything
else (runtime/rewrite.py).

The incident needs no change when, and only when:
  1. every finding of the group has such a counterfactual,
  2. run A passes every phase and every check,
  3. run B passes every phase and every check, and
  4. the destination table of A equals that of B, row for row (as multisets; the load-time
     column is left out).
Then the deviation exists in the file and does not reach the destination. Any other result, also
"cannot tell", is "not triaged": the incident goes on to the agent or to a human. A finding about
rows that are absent, frozen, unparseable or of unknown true content has no counterfactual and
is never triaged away; nor is a run that fails.

The same building blocks give healing validation its proofs:
  * `output_status`: a finding's row rule evaluated on a destination table (is the damage in what
    the pipeline produced?);
  * `containment_proof`: a CONTAIN proposal sets aside exactly the rows the findings select, and
    the rest of the table is what the unpatched pipeline builds without those rows;
  * `optional_proof`: a column marked optional reaches no destination column and no check.
"""
from __future__ import annotations

import json
import sqlite3
from collections import Counter
from pathlib import Path

from ..contracts import rowrules as RR
from ..contracts import shared as SH
from .checks import trial as _trial
from .verdict import FAIL, PASS

COUNTERFACTUAL = ("layout", "arrival", "extra_column", "order", "repeat", "misfiled", "null", "orphan",
                  "out_of_range", "padded", "variant")
NO_CHANGE = "NO_CHANGE_NEEDED"


def rule_of(incident: dict) -> dict | None:
    try:
        rule = json.loads(incident.get("observed_json") or "{}").get("row_rule")
    except ValueError:
        return None
    return rule if isinstance(rule, dict) and rule.get("rule") else None


def files_of(incident: dict) -> list:
    return [f.split("#", 1)[0] for f in json.loads(incident.get("affected_files_json") or "[]")]


def triageable(incidents: list) -> bool:
    """Condition 1: every finding carries a rule with a counterfactual read."""
    return bool(incidents) and all((rule_of(i) or {}).get("rule") in COUNTERFACTUAL for i in incidents)


def plan(incidents: list) -> list:
    """The rewrite plan of run B (runtime/rewrite.py)."""
    return [{"op": "counterfactual", "source": i["source_id"], "files": files_of(i), "rule": rule_of(i)}
            for i in incidents]


# ------------------------------------------------------------------ tables
def table_rows(db: Path, table: str, ignore=()) -> tuple[list, list] | None:
    """(columns, rows) of a destination table, the ignored columns left out; None if it is absent."""
    from ..runtime.storage import open_storage
    got = open_storage(db).rows(table)
    if got is None:
        return None
    cols, rows = got
    keep = [i for i, c in enumerate(cols) if c not in ignore]
    return [cols[i] for i in keep], [tuple(r[i] for i in keep) for r in rows]


def compare(db_a: Path, db_b: Path, table: str, ignore=()) -> dict:
    """Are two builds of the destination the same rows (as multisets)?"""
    a, b = table_rows(db_a, table, ignore), table_rows(db_b, table, ignore)
    if a is None or b is None:
        return {"equal": False, "why": "a destination table is missing"}
    if a[0] != b[0]:
        return {"equal": False, "why": f"columns differ: {a[0]} vs {b[0]}"}
    ca, cb = Counter(map(repr, a[1])), Counter(map(repr, b[1]))
    only_a, only_b = sum((ca - cb).values()), sum((cb - ca).values())
    return {"equal": not only_a and not only_b, "rows_a": len(a[1]), "rows_b": len(b[1]),
            "only_in_a": only_a, "only_in_b": only_b}


def all_pass(results: dict) -> bool:
    return bool(results) and all(v == PASS for v in results.values())


def destination(contract_path: Path) -> tuple[str, tuple]:
    import yaml

    d = SH.load(contract_path)["destination"]
    return d["table"], tuple(c for c in [d.get("load_time_column")] if c)


# ------------------------------------------------------------------ triage
def plan_file(case) -> Path:
    """The file of the counterfactual read of the case's findings. Fixed by the findings alone, so
    the load that reads it may start before the unpatched run has ended; written only when its
    content changes (that load may be reading it)."""
    incs = case.targets or [case.incident]
    path = case.work / "triage_plan.json"
    text = json.dumps(plan(incs), indent=1, default=str)
    case.work.mkdir(parents=True, exist_ok=True)
    if not path.exists() or path.read_text() != text:
        path.write_text(text)
    return path


def triage(settings, case, baseline: dict, run_pipeline) -> dict:
    """The triage record of one case (written to the case and to the triage folder)."""
    incs = case.targets or [case.incident]
    rec = {"outcome": "not_triaged", "incident_ids": [i["incident_id"] for i in incs],
           "findings": [{"incident_id": i["incident_id"], "check_id": i["check_id"], "rule": rule_of(i),
                         "files": files_of(i)} for i in incs]}
    if not triageable(incs):
        missing = [i["check_id"] for i in incs if (rule_of(i) or {}).get("rule") not in COUNTERFACTUAL]
        return {**rec, "why": "no counterfactual read exists for: " + ", ".join(missing)}
    if not all_pass(baseline["pipeline"]):
        bad = sorted(k for k, v in baseline["pipeline"].items() if v != PASS)
        return {**rec, "why": "the unpatched pipeline does not pass on the incident's data: " + ", ".join(bad[:6])}
    plan_path = plan_file(case)
    res = run_pipeline(settings, case.originals, case.pipeline_id, case.steps, case.scoped_root, case.work,
                       "counterfactual", rewrite=plan_path)
    rec["counterfactual_run"] = res["results"]
    if not all_pass(res["results"]):
        return {**rec, "why": "the counterfactual run does not pass: "
                + "; ".join(f"{k}: {v}" for k, v in list((res.get("errors") or {}).items())[:3])}
    table, ignore = destination(case.originals / case.contract_rel)
    cmp_ = compare(_trial(settings, case.work, "baseline"), _trial(settings, case.work, "counterfactual"), table, ignore)
    rec["comparison"] = {"table": table, "ignored_columns": list(ignore), **cmp_}
    if not cmp_["equal"]:
        return {**rec, "why": "the destination differs from what the pipeline builds without the deviation: "
                              "the damage reaches the table"}
    return {**rec, "outcome": "no_change", "checks_passed": len(baseline["pipeline"]),
            "why": f"the unpatched pipeline passes all {len(baseline['pipeline'])} phases and checks and builds the "
                   f"same {cmp_['rows_a']} row(s) of {table} with and without the deviation: it does not reach "
                   "the destination"}


# ------------------------------------------------------------------ a finding on the destination
def _as_delivered(v) -> str:
    """A value as text, exactly (a whole number read as a float is the number); padding kept."""
    if isinstance(v, float) and v.is_integer():
        return str(int(v))
    return str(v)


def output_status(incident: dict, db: Path, table: str, tokens=(), parent_keys=None) -> str | None:
    """A finding's row rule evaluated on a destination table: FAIL when it selects a row, PASS when
    it selects none, None when the rule cannot be evaluated there (no rule, or its columns are not
    in the table). An orphan rule looks for its values in every column; the others need the
    columns they name.

    An orphan value is the value as delivered (detection compares it exactly). A delivered value
    with padding around it and the same value without the padding are one value to the row rule,
    so on a destination they cannot tell a key that was cleaned from one that was not: given the
    parent's keys (``parent_keys``), a value that is a listed orphan without its padding fails
    only when it is not a parent key; without them it fails (brief T2: a correct fix of padded keys
    could not be proven)."""
    rule = rule_of(incident)
    got = table_rows(db, table)
    if rule is None or got is None or rule["rule"] not in RR.ROW_RULES:
        return None
    cols, rows = got
    if rule["rule"] == "orphan":
        if rule.get("values") is None:
            return None
        if parent_keys is None:
            listed = {RR._key(v) for v in rule["values"]}
            return FAIL if any(v is not None and RR._key(v) in listed for r in rows for v in r) else PASS
        exact = {_as_delivered(v) for v in rule["values"]}
        unpadded = {RR._key(v) for v in rule["values"]} - exact
        known = {_as_delivered(k) for k in parent_keys}
        for r in rows:
            for v in r:
                if v is None:
                    continue
                e = _as_delivered(v)
                if e in exact or (e in unpadded and e not in known):
                    return FAIL
        return PASS
    need = {"out_of_range": [rule.get("column")], "null": [rule.get("column")],
            "frozen_run": [*(rule.get("columns") or []), rule.get("entity_column"), rule.get("time_column")],
            "repeat": rule.get("key") or [], "padded": [rule.get("column")],
            "variant": [rule.get("column")]}[rule["rule"]]
    if rule["rule"] == "repeat" and need == ["*"]:
        return None
    if any(c not in cols for c in need):
        return None
    records = [dict(zip(cols, r)) for r in rows]
    return FAIL if RR.select(rule, records, tokens) else PASS


# ------------------------------------------------------------------ containment
def expected_rows(settings, case) -> tuple[dict, list]:
    """{file: [record index or line number, ...]} the findings select in the case's files, read by
    the shared reader, and the checks that select nothing (they cannot be contained)."""
    from pipeline_agent.detection.manifest import load_manifest
    from pipeline_agent.detection.readers import profile_file
    from pipeline_agent.detection.schedule import _slot
    cfg = settings.detection_config()
    tokens = tuple(cfg["nulls"]["null_tokens"])
    specs = {s.source_id: s for s in load_manifest(case.originals / case.contract_rel, cfg).sources}
    out: dict = {}
    unselectable = []
    for inc in case.targets or [case.incident]:
        rule, spec = rule_of(inc), specs.get(inc["source_id"])
        if rule is None or spec is None or rule["rule"] not in (*RR.ROW_RULES, "unparseable"):
            unselectable.append(inc["check_id"])
            continue
        for rel in files_of(inc):
            path = case.scoped_root / rel
            if not path.exists():
                continue
            prof = profile_file(_slot(spec, case.scoped_root, rel, None, None), spec, tokens)
            if rule["rule"] == "unparseable":
                picked = list(prof.corrupt_lines)
            else:
                picked = sorted(RR.select(rule, prof.records, tokens))
            if picked:
                out.setdefault(prof.rel, {}).setdefault(rule["rule"] == "unparseable", set()).update(picked)
    return ({rel: {"lines" if k else "rows": sorted(v) for k, v in d.items()} for rel, d in out.items()},
            unselectable)


def quarantined(db: Path, pid: str) -> dict:
    """{file: {"rows": [...], "lines": [...]}} the patched run set aside."""
    out: dict = {}
    from ..runtime import storage as ST
    if not ST.exists(db):
        return out

    def q(con):
        if not con.execute("SELECT 1 FROM sqlite_master WHERE name='_pa_quarantine'").fetchone():
            return []
        return con.execute("SELECT source_file, rule, row FROM _pa_quarantine WHERE pipeline_id=?", (pid,)).fetchall()
    for rel, rule, row in ST.read(db, q):
        out.setdefault(rel, {}).setdefault("lines" if rule == "unparseable" else "rows", []).append(row)
    return {rel: {k: sorted(v) for k, v in d.items()} for rel, d in out.items()}


def containment_plan(settings, case) -> dict:
    """What a containment is compared with, fixed by the findings alone: {"want": the rows they
    select, "unselectable", "plan": the file of the counterfactual read that leaves exactly those
    rows out (None when they select none)}. The same every time it is asked for one case; the file
    is written only when its content changes (a load started ahead may be reading it)."""
    want, unselectable = expected_rows(settings, case)
    if not want:
        return {"want": want, "unselectable": unselectable, "plan": None}
    by_source: dict = {}
    for inc in case.targets or [case.incident]:
        for rel in files_of(inc):
            by_source.setdefault(inc["source_id"], set()).add(rel)
    ops = []
    for sid, rels in by_source.items():
        rows = {rel: want[rel].get("rows", []) for rel in want if rel.split("#", 1)[0] in rels}
        ops.append({"op": "drop_rows", "source": sid, "rows": rows,
                    "lines": any(want[rel].get("lines") for rel in rows)})
    plan_path = case.work / "contain_plan.json"
    text = json.dumps(ops, indent=1)
    if not plan_path.exists() or plan_path.read_text() != text:
        plan_path.write_text(text)
    return {"want": want, "unselectable": unselectable, "plan": plan_path}


def containment_proof(settings, case, run_pipeline) -> dict:
    """A CONTAIN proposal is proven when (a) the rows the patched run set aside are exactly the rows
    the findings select, and (b) the patched table equals what the UNPATCHED pipeline builds from
    the same files without those rows (so the good rows load and nothing else changed)."""
    made = containment_plan(settings, case)
    want, unselectable, plan_path = made["want"], made["unselectable"], made["plan"]
    got = quarantined(_trial(settings, case.work, "patched"), case.pipeline_id)
    rec = {"expected": want, "quarantined": got, "exact": bool(want) and want == got,
           "unselectable": unselectable}
    if not want:
        return {**rec, "ok": False, "why": "the findings select no rows: there is nothing to contain"}
    if want != got:
        return {**rec, "ok": False, "why": "the rows set aside are not exactly the rows the findings select"}
    res = run_pipeline(settings, case.originals, case.pipeline_id, case.steps, case.scoped_root, case.work,
                       "without_rows", rewrite=plan_path)
    rec["without_rows_run"] = res["results"]
    if not all_pass(res["results"]):
        return {**rec, "ok": False, "why": "the unpatched pipeline does not pass even without the selected rows: "
                                           "containing them does not make the load good"}
    table, ignore = destination(case.originals / case.contract_rel)
    cmp_ = compare(_trial(settings, case.work, "patched"), _trial(settings, case.work, "without_rows"), table, ignore)
    rec["comparison"] = {"table": table, **cmp_}
    return {**rec, "ok": cmp_["equal"],
            "why": ("exactly the selected rows are set aside and the rest of the table is unchanged" if cmp_["equal"]
                    else "the patched table is not the unpatched table minus the selected rows")}


# ------------------------------------------------------------------ a fix must not invent
VALUE_RULES = ("out_of_range", "null", "frozen_run")


def basis_proof(settings, case, basis: dict | None) -> dict | None:
    """A FIX for a finding about cell values (out of range, null, frozen) leaves the flagged rows in
    the table with other values than the delivery holds, or without them. That is ready for
    approval only when the delivery itself states why those rows differ: the agent names the column
    that says so (``basis: {column}``), and here it is checked that the column

      * is in the delivered records and is not a column the finding flags,
      * does not merely identify who or when (the source's entity and time columns), and
      * separates the rows: no value it takes on a flagged row occurs on an unflagged row.

    None when no finding of the case is about cell values (reading, naming, parsing and ordering
    are not value changes). What cannot be checked here, that the column really states the basis, is
    the approver's to judge: the proposal shows the column and its values."""
    from pipeline_agent.detection.manifest import load_manifest
    from pipeline_agent.detection.readers import profile_file
    from pipeline_agent.detection.schedule import _slot
    cfg = settings.detection_config()
    tokens = tuple(cfg["nulls"]["null_tokens"])
    specs = {s.source_id: s for s in load_manifest(case.originals / case.contract_rel, cfg).sources}
    flagged_cols, per_file, ident = set(), [], set()
    for inc in case.targets or [case.incident]:
        rule, spec = rule_of(inc), specs.get(inc["source_id"])
        if rule is None or spec is None or rule["rule"] not in VALUE_RULES:
            continue
        flagged_cols |= {c for c in [rule.get("column"), *(rule.get("columns") or [])] if c}
        ident |= {c for c in ((spec.series or {}).get("entity_column"), (spec.series or {}).get("time_column")) if c}
        for rel in files_of(inc):
            path = case.scoped_root / rel
            if not path.exists():
                continue
            prof = profile_file(_slot(spec, case.scoped_root, rel, None, None), spec, tokens)
            picked = set(RR.select(rule, prof.records, tokens))
            if picked:
                per_file.append((prof.rel, prof.records, picked))
    if not per_file:
        return None
    rec = {"flagged_columns": sorted(flagged_cols), "flagged_rows": sum(len(p) for _, _, p in per_file),
           "basis": basis, "ok": False}
    col = (basis or {}).get("column") if isinstance(basis, dict) else None
    if not col:
        return {**rec, "why": "the fix is for a finding about cell values, and the decision names no column of the "
                              "delivery that states the basis of the change (`basis: {column: ...}`)"}
    if col in flagged_cols:
        return {**rec, "why": f"{col} is the flagged column itself: it cannot be the basis for changing it"}
    if col in ident:
        return {**rec, "why": f"{col} says which entity or when, not why its values are to be read differently"}
    on, off = set(), set()
    for _, records, picked in per_file:
        if not any(col in r for r in records):
            return {**rec, "why": f"the delivery has no column {col}"}
        for i, r in enumerate(records):
            (on if i in picked else off).add(RR._key(r.get(col)))
    rec["values_on_flagged_rows"], shared = sorted(map(str, on))[:10], sorted(map(str, on & off))[:5]
    if shared:
        return {**rec, "why": f"{col} does not separate the flagged rows: {', '.join(shared)} also occur(s) on rows "
                              "that are not flagged, so the delivery does not state the basis there"}
    return {**rec, "ok": True, "why": f"{col} takes on the flagged rows only values no other row has "
                                      f"({', '.join(rec['values_on_flagged_rows'][:4])})"}


# ------------------------------------------------------------------ optional columns
def added_optional(case) -> list:
    """[(source id, column)] the staged contract marks optional and the live one does not."""
    import yaml
    old = yaml.safe_load((case.originals / case.contract_rel).read_text()).get("optional_columns") or {}
    staged = case.staging / case.contract_rel
    if not staged.exists():
        return []
    try:
        new = (yaml.safe_load(staged.read_text()) or {}).get("optional_columns") or {}
    except yaml.YAMLError:
        return []
    if not isinstance(new, dict):
        return []
    return sorted((s, c) for s, cols in new.items() for c in (cols if isinstance(cols, list) else [])
                  if c not in (old.get(s) or []))


def added_columns(case) -> list:
    """[(source id, column)] the staged contract declares in a source's expected_schema and the live
    one does not: columns the proposal starts loading."""
    try:
        old = {s["id"]: s.get("expected_schema") or {} for s in SH.load(case.originals / case.contract_rel)["sources"]}
        new = {s["id"]: s.get("expected_schema") or {} for s in SH.load(case.staging / case.contract_rel)["sources"]}
    except (OSError, KeyError, TypeError, ValueError):
        return []
    return sorted((sid, c) for sid, sch in new.items() for c in sch if sid in old and c not in old[sid])


def _text(v) -> str:
    """A cell as text, for comparing what a file delivers with what a table holds."""
    if isinstance(v, bool):
        return str(int(v))
    if isinstance(v, float) and v.is_integer():
        return str(int(v))
    return str(v).strip()


def column_proof(settings, case, run_pipeline=None) -> dict:
    """A proposal that starts loading a new column (the finding is that the column appeared) proves:
    the destination the patched pipeline builds is the one it built before, row for row, in every
    column it had; it has at least one column more; and what the added column(s) hold is what the
    files deliver in the new column, nothing else, and not nothing. {source.column: {ok, why}}.

    The records that carry the column may not reach the destination on the case data at all (they
    join to rows of a period outside it). Then the column is empty there whatever the pipeline
    does, and the proof is made with a probe: the patched pipeline is run again with a delivered
    value of the column written into every record of its source; every check must pass, the columns
    the destination had must still be unchanged, and the added column must hold that value and no
    other."""
    from pipeline_agent.detection.manifest import load_manifest
    from pipeline_agent.detection.readers import profile_file
    from pipeline_agent.detection.schedule import _slot
    added = set(added_columns(case))
    wanted = [(t["source_id"], t["check_id"].split(":", 1)[1], t) for t in case.targets or [case.incident]
              if t["check_id"].startswith("schema.new_column:")]
    wanted = [w for w in wanted if (w[0], w[1]) in added]
    if not wanted:
        return {}
    cfg = settings.detection_config()
    tokens = tuple(cfg["nulls"]["null_tokens"])
    specs = {s.source_id: s for s in load_manifest(case.originals / case.contract_rel, cfg).sources}
    table, ignore = destination(case.staging / case.contract_rel)
    old = table_rows(_trial(settings, case.work, "baseline"), table, ignore)
    new = table_rows(_trial(settings, case.work, "patched"), table, ignore)
    out = {}
    for sid, col, inc in wanted:
        name = f"{sid}.{col}"
        if old is None or new is None:
            out[name] = {"ok": False, "why": "a destination table is missing"}
            continue
        extra = [c for c in new[0] if c not in old[0]]
        if [c for c in old[0] if c not in new[0]] or not extra:
            out[name] = {"ok": False, "why": "the destination must keep every column it had and gain the new one "
                                             f"(had {old[0]}, has {new[0]})"}
            continue
        keep = [new[0].index(c) for c in old[0]]
        was, now = Counter(map(repr, old[1])), Counter(repr(tuple(r[i] for i in keep)) for r in new[1])
        if was != now:
            out[name] = {"ok": False, "why": "the columns the destination already had changed: "
                                             f"{sum((was - now).values())} row(s) lost, {sum((now - was).values())} new"}
            continue
        delivered, raw = set(), {}
        for rel in files_of(inc):
            path = case.scoped_root / rel
            if path.exists() and sid in specs:
                prof = profile_file(_slot(specs[sid], case.scoped_root, rel, None, None), specs[sid], tokens)
                for r in prof.records:
                    v = r.get(col)
                    if v is not None and _text(v) not in tokens and _text(v) != "":
                        delivered.add(_text(v))
                        raw.setdefault(_text(v), v)
        idx = [new[0].index(c) for c in extra]
        loaded = {_text(r[i]) for r in new[1] for i in idx if r[i] is not None and _text(r[i]) != ""}
        ok = loaded <= delivered and (bool(loaded) or not delivered)
        if delivered and not loaded and run_pipeline is not None:
            probe = sorted(delivered)[0]
            plan_path = case.work / f"column_probe_{len(out)}.json"
            plan_path.write_text(json.dumps([{"op": "fill_column", "source": sid, "column": col, "value": raw[probe]}]))
            tag = f"column_probe_{len(out)}"
            r = run_pipeline(settings, case.staging, case.pipeline_id, case.steps, case.scoped_root, case.work, tag,
                             rewrite=plan_path)
            got = table_rows(_trial(settings, case.work, tag), table, ignore) if all_pass(r["results"]) else None
            if got is not None and all(c in got[0] for c in new[0]):
                gkeep = [got[0].index(c) for c in old[0]]
                gidx = [got[0].index(c) for c in extra]
                same_old = Counter(repr(tuple(x[i] for i in gkeep)) for x in got[1]) == was
                filled = {_text(x[i]) for x in got[1] for i in gidx if x[i] is not None and _text(x[i]) != ""}
                if same_old and filled == {probe}:
                    out[name] = {"ok": True, "added_columns": extra, "delivered_values": len(delivered),
                                 "loaded_values": 0, "by_probe": True,
                                 "why": ("on this data no record that carries the column reaches the destination, so the "
                                         "column is empty here; with a delivered value written into every record of the "
                                         "source, every check passes, the columns the destination had are unchanged and "
                                         "the added column holds exactly that value")}
                    continue
        out[name] = {"ok": ok, "added_columns": extra, "delivered_values": len(delivered), "loaded_values": len(loaded),
                     "why": ("every column the destination had is unchanged, and the added column holds the delivered "
                             "values") if ok else
                            ("the added column is empty although the files deliver values" if not loaded else
                             "the added column holds values the files do not deliver: "
                             + ", ".join(sorted(loaded - delivered)[:5]))}
    return out


PROBE = {"string": "optional-column-probe", "int64": 1, "float64": 1.5, "bool": True,
         "date": "2000-01-01", "datetime": "2000-01-01T00:00:00"}


def optional_proof(settings, case, run_pipeline) -> dict:
    """A column the pipeline already read may be marked optional only if nothing uses it. The patched pipeline is run twice on
    the case data: with the column removed from EVERY file of its source, and with the column
    present in every record holding a probe value of its declared type. If both runs pass every
    check and build the same table, no destination column and no check depends on the column."""
    import yaml
    out = {}
    raw = SH.load(case.staging / case.contract_rel)
    table, ignore = destination(case.staging / case.contract_rel)
    schemas = {s["id"]: s.get("expected_schema") or {} for s in raw["sources"]}
    new = set(added_columns(case))
    for sid, col in added_optional(case):
        if (sid, col) in new:
            # a column this proposal starts loading: files from before it appeared do not have it.
            # Nothing used it before; that it is loaded as delivered is the column proof's to show.
            out[f"{sid}.{col}"] = {"ok": True, "why": "the column is new: earlier files do not have it"}
            continue
        runs = {}
        for name, op in (("absent", {"op": "drop_column", "source": sid, "column": col}),
                         ("present", {"op": "fill_column", "source": sid, "column": col,
                                      "value": PROBE.get(schemas.get(sid, {}).get(col), "optional-column-probe")})):
            plan_path = case.work / f"optional_{name}.json"
            plan_path.write_text(json.dumps([op]))
            runs[name] = run_pipeline(settings, case.staging, case.pipeline_id, case.steps, case.scoped_root,
                                      case.work, f"optional_{name}", rewrite=plan_path)
        if not all(all_pass(r["results"]) for r in runs.values()):
            bad = sorted(k for r in runs.values() for k, v in r["results"].items() if v != PASS)
            out[f"{sid}.{col}"] = {"ok": False, "why": "a check or phase depends on the column: " + ", ".join(bad[:4])}
            continue
        cmp_ = compare(_trial(settings, case.work, "optional_absent"), _trial(settings, case.work, "optional_present"),
                       table, ignore)
        out[f"{sid}.{col}"] = {"ok": cmp_["equal"], **cmp_,
                               "why": "no destination column and no check uses it (the table is the same with "
                                      "the column absent and with it filled)" if cmp_["equal"]
                               else "the destination changes with the column's values: it is used"}
    return out
