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

Run A and run B are made twice: on the files of the finding's period, and then, when they are equal
there, on ALL the files. A table is built from all of them, and a row of one period can push out a
row of another (brief X6, fault 7), so only the whole table can say that nothing needed to change.

The incident needs no change when, and only when:
  1. every finding of the group has such a counterfactual,
  2. run A passes every phase and every check,
  3. run B passes every phase and every check, and
  4. the destination table of A equals that of B, row for row (as multisets; the load-time
     column is left out), and
  5. the same four hold on all the files of the data root.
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
import re
import sqlite3
from collections import Counter
from decimal import Decimal
from pathlib import Path

from ..contracts import rowrules as RR
from ..contracts import shared as SH
from ..runtime.storage.samerows import unmatched
from .checks import trial as _trial
from .judge import answered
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
    from ..runtime.storage import open_storage
    from ..runtime.storage.samerows import differences      # a rounding of the arithmetic itself is no difference
    stores = [open_storage(db) for db in (db_a, db_b)]
    cols = [st.each(table, lambda cols, _rows: [c for c in cols if c not in ignore]) for st in stores]
    if None in cols:
        return {"equal": False, "why": "a destination table is missing"}
    if cols[0] != cols[1]:
        return {"equal": False, "why": f"columns differ: {cols[0]} vs {cols[1]}"}

    def side(st):
        def shown(names, rows, fn):
            at = [names.index(c) for c in cols[0]]
            return fn(tuple(r[i] for i in at) for r in rows)
        return lambda fn: st.each(table, lambda names, rows: shown(names, rows, fn))
    got = differences(*map(side, stores))
    return {"equal": not got["only_a"] and not got["only_b"], "rows_a": got["a"], "rows_b": got["b"],
            "only_in_a": got["only_a"], "only_in_b": got["only_b"]}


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


def triage(settings, case, baseline: dict, run_pipeline, same_so_far=None) -> dict:
    """The triage record of one case (written to the case and to the triage folder). ``same_so_far``: called
    when the trial slice is the same and only the whole table is left to compare (a load started ahead that is
    then unlikely to be needed is ended there, not left running beside the two loads of the whole table)."""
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
    if settings.data_root is None or not Path(settings.data_root).is_dir():
        return {**rec, "why": "the whole table could not be compared: there is no data root"}
    if same_so_far is not None:
        same_so_far()
    whole = whole_table(settings, case, plan_path, table, ignore, run_pipeline)
    rec["whole_table"] = whole
    used = in_use(settings, case, table, ignore) if whole["ok"] else None
    if used is not None:
        rec["in_use"] = used
    if not whole["ok"]:
        return {**rec, "why": whole["why"]}
    return {**rec, "outcome": "no_change", "checks_passed": len(baseline["pipeline"]),
            "why": f"the unpatched pipeline passes all {len(baseline['pipeline'])} phases and checks and builds the "
                   f"same {whole['rows_a']} row(s) of {table} from all the files with and without the deviation: it "
                   "does not reach the destination"}


def whole_table(settings, case, plan_path, table: str, ignore, run_pipeline) -> dict:
    """The unpatched pipeline on all the files, as they are and without the deviation: is the whole
    table the same? {"ok", "why", "rows_a", ...}."""
    from .checks import together
    a, b = together(
        settings,
        lambda: run_pipeline(settings, case.originals, case.pipeline_id, case.steps, settings.data_root, case.work,
                             "whole_as_delivered"),
        lambda: run_pipeline(settings, case.originals, case.pipeline_id, case.steps, settings.data_root, case.work,
                             "whole_without", rewrite=plan_path))
    for res, what in ((a, "from all the files as delivered"), (b, "from all the files without the deviation")):
        if not all_pass(res["results"]):
            bad = sorted(k for k, v in res["results"].items() if v != PASS)
            return {"ok": False, "why": f"the whole table could not be compared: it does not build {what} ("
                                        + ", ".join(bad[:4]) + ")"}
    cmp_ = compare(_trial(settings, case.work, "whole_as_delivered"), _trial(settings, case.work, "whole_without"),
                   table, ignore)
    return {**cmp_, "ok": cmp_["equal"],
            "why": "the whole table is the same" if cmp_["equal"] else
            "the whole table differs from what the pipeline builds without the deviation: the damage reaches the "
            f"table ({cmp_.get('only_in_b', 0)} row(s) are missing or changed)"}


def in_use(settings, case, table: str, ignore) -> dict | None:
    """How the whole table, rebuilt from all the files as delivered, compares with the table in use
    (brief X7, 1.1). Shown beside the proof and never part of it: a load that is held or still to
    come leaves the table in use behind the files. None when there is no live storage to read."""
    from ..runtime.storage import open_storage
    from ..runtime.storage import workspace as SW
    try:
        got = SW.compare(open_storage(_trial(settings, case.work, "whole_as_delivered")), open_storage(settings.warehouse_db),
                         table, ignore)
    except Exception as ex:                                       # noqa: BLE001  (evidence, not a gate)
        print(f"[triage] the table in use could not be read: {type(ex).__name__}: {str(ex)[:200]}")
        return None
    return {k: got.get(k) for k in ("test_rows", "live_rows", "added", "removed", "changed", "same", "identical")}


# ------------------------------------------------------------------ a finding on the destination
def _as_delivered(v) -> str:
    """A value as text, exactly (a whole number read as a float is the number); padding kept."""
    if isinstance(v, float) and v.is_integer():
        return str(int(v))
    return str(v)


def table_column(column, cols: list):
    """The column of a finished table that is the source's ``column``: the same name, or the one name that is
    the same but for capitals and separators. None when there is none, or more than one."""
    if column in cols:
        return column
    fold = lambda c: re.sub(r"[^a-z0-9]", "", str(c).lower())        # noqa: E731
    same = [c for c in cols if fold(c) and fold(c) == fold(column)]
    return same[0] if len(same) == 1 else None


def output_status(incident: dict, db: Path, table: str, tokens=(), parent_keys=None, delivered=()) -> str | None:
    """A finding's row rule evaluated on a destination table: FAIL when it selects a row, PASS when
    it selects none, None when the rule cannot be evaluated there (no rule, or its columns are not
    in the table). An orphan rule looks for its values in every column; the others need the
    columns they name.

    An orphan value is the value as delivered (detection compares it exactly). A delivered value
    with padding around it and the same value without the padding are one value to the row rule,
    so on a destination they cannot tell a key that was cleaned from one that was not: given the
    parent's keys (``parent_keys``), a value that is a listed orphan without its padding fails
    only when it is not a parent key; without them it fails (brief T2: a correct fix of padded keys
    could not be proven).

    The finished table may call the source's column by another name (brief X8, C1). A column whose name is
    the same but for capitals and separators is that column. A finding about how a value is written names
    the value itself (``delivered``: the flagged values as delivered), so without such a column the value is
    looked for in every column of the table, as an orphan is."""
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
    if any(c is None for c in need):
        return None
    named = {c: table_column(c, cols) for c in need}
    if any(v is None for v in named.values()):
        # a value written in a way that is wrong: is it, exactly as delivered, still anywhere in the table?
        wrong = {v for v in delivered if isinstance(v, str)}
        if rule["rule"] not in ("padded", "variant") or not wrong:
            return None
        return FAIL if any(isinstance(v, str) and v in wrong for r in rows for v in r) else PASS
    back = {v: k for k, v in named.items()}
    records = [dict(zip([back.get(c, c) for c in cols], r)) for r in rows]
    return FAIL if RR.select(rule, records, tokens) else PASS


def flagged_values(settings, case, incident: dict) -> list:
    """The values a finding about one column flags, as the case's files deliver them, one per flagged row."""
    from pipeline_agent.detection.manifest import load_manifest
    from pipeline_agent.detection.readers import profile_file
    from pipeline_agent.detection.schedule import _slot
    rule, out = rule_of(incident), []
    if rule is None or rule["rule"] not in RR.ROW_RULES or not rule.get("column"):
        return out
    cfg = settings.detection_config()
    tokens = tuple(cfg["nulls"]["null_tokens"])
    spec = next((s for s in load_manifest(case.originals / case.contract_rel, cfg).sources
                 if s.source_id == incident["source_id"]), None)
    for rel in files_of(incident) if spec else []:
        if (case.scoped_root / rel).exists():
            recs = profile_file(_slot(spec, case.scoped_root, rel, None, None), spec, tokens).records
            out += [recs[i].get(rule["column"]) for i in RR.select(rule, recs, tokens)]
    return [v for v in out if v is not None]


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
    if case.left_out:                                # a person named the rows: not the finding's rule, their list
        return {case.left_out["file"]: {"rows": sorted(n - 1 for n in case.left_out["rows"])}}, []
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


def values_left_alone(settings, case, run_pipeline) -> dict | None:
    """A job may cover a finding about values (a number outside its usual range) beside one about how the file
    is written (padding, a spelling). A fix of the second changes no value, and then no basis is asked for
    (brief X8, C1). Proven, not assumed: the patched table is exactly what the UNPATCHED pipeline builds from
    the same files read without the other findings' deviation, the flagged values being in them as delivered.
    None when there is no other finding, or none of them has such a read."""
    incs = case.targets or [case.incident]
    others = [i for i in incs if (rule_of(i) or {}).get("rule") not in VALUE_RULES]
    if not others or not triageable(others):
        return None
    path = case.work / "values_alone_plan.json"
    path.write_text(json.dumps(plan(others), indent=1, default=str))
    res = run_pipeline(settings, case.originals, case.pipeline_id, case.steps, case.scoped_root, case.work,
                       "values_alone", rewrite=path)
    if not _loaded(res):
        return None
    table, ignore = destination(case.originals / case.contract_rel)
    cmp_ = compare(_trial(settings, case.work, "patched"), _trial(settings, case.work, "values_alone"), table, ignore)
    if not cmp_["equal"]:
        return None
    return {"ok": True, "basis": None, "values_unchanged": True, "comparison": cmp_,
            "why": "the change leaves every flagged value as it was delivered: the table is the one the pipeline as it "
                   "is builds when only " + ", ".join(i["check_id"] for i in others) + " is undone"}


def values_still_there(settings, case, basis: dict | None) -> dict | None:
    """The same, where the pipeline as it was loads nothing to compare with (one of its steps or checks stopped
    it): every flagged value is, as often as it was delivered, in the column of that name of the patched table.
    Then the change neither altered nor removed one, and it is not a fix of the values. None when the agent says
    it changed them (a basis), when no other finding is in the case, or when one is not found there."""
    if basis:
        return None
    incs = [i for i in case.targets or [case.incident] if (rule_of(i) or {}).get("rule") in VALUE_RULES]
    table, _ = destination(case.originals / case.contract_rel)
    got = table_rows(_trial(settings, case.work, "patched"), table)
    if got is None or not incs or len(incs) == len(case.targets or [case.incident]):
        return None
    cols, rows = got
    seen = 0
    for i in incs:
        rule = rule_of(i)
        col = table_column(rule["column"], cols) if rule["rule"] == "out_of_range" and rule.get("column") else None
        flagged = flagged_values(settings, case, i)
        if col is None or not flagged:
            return None
        at = cols.index(col)
        have = Counter(RR._key(r[at]) for r in rows)
        if any(have[k] < n for k, n in Counter(RR._key(v) for v in flagged).items()):
            return None
        seen += len(flagged)
    return {"ok": True, "basis": None, "values_unchanged": True, "flagged_rows": seen,
            "why": f"the change leaves every flagged value as it was delivered: "
                   f"{seen} value(s) looked for, all in the table. What is changed is what stopped the load"}


def values_not_touched(case, basis: dict | None) -> dict | None:
    """The same, where the flagged values are ones no table can be searched for (empty ones, say): nothing the change
    rewrites reads a flagged column, or what is worked out from it, or decides which rows are kept (touched.py), and
    nothing it declares anew names one. It is then a fix of what stopped the load. None when the agent says it changed
    the values, when no other finding is in the case, or when this cannot be said."""
    import yaml

    from ..columns import plain, spelled
    from .touched import touches
    incs = [i for i in case.targets or [case.incident] if (rule_of(i) or {}).get("rule") in VALUE_RULES]
    if basis or not incs or len(incs) == len(case.targets or [case.incident]):
        return None
    cols = sorted({c for i in incs for c in [rule_of(i).get("column"), *(rule_of(i).get("columns") or [])] if c})
    if not cols:
        return None
    names = {x for c in cols for x in (c, plain(c), spelled(c)) if x}

    def declared(path: Path) -> Counter:                             # what a contract declares, not how it is written or explained
        doc = yaml.safe_load(path.read_text()) if path.is_file() else {}
        doc = {k: v for k, v in (doc or {}).items() if k not in ("change_log", "version", "description")}
        return Counter(ln.strip() for ln in yaml.safe_dump(doc, sort_keys=True, width=10 ** 6).splitlines())
    text = lambda p: p.read_text() if p.is_file() else ""             # noqa: E731
    mine = (case.staging / "pipelines" / case.pipeline_id).rglob("*")                       # with the files the change brings
    for r in sorted({*case.live_files, *(p.relative_to(case.staging).as_posix() for p in mine if p.is_file())}):
        old, new = case.originals / r, case.staging / r
        if text(old) == text(new) or "__pycache__" in r:
            continue
        if r.endswith(".sql"):
            if touches(text(old), text(new), names):
                return None
        elif r.startswith("contracts/"):
            a, b = declared(old), declared(new)
            rewritten = "\n".join([*(a - b), *(b - a)])
            if any(re.search(rf"(?<![A-Za-z0-9_]){re.escape(c)}(?![A-Za-z0-9_])", rewritten, re.I) for c in names):
                return None
        else:
            return None
    return {"ok": True, "basis": None, "values_unchanged": True, "why":
            f"nothing the change rewrites reads {', '.join(cols[:6])}{' or the others' if len(cols) > 6 else ''}, or decides which rows "
            "are kept: these values load as they were delivered, and what is changed is what stopped the load"}


ANSWER_KEY = "answer"


def stays_proof(case, claims: dict | None = None) -> dict:
    """{(source, check): why} of the findings about values that stay as they were delivered because the owner said so: the
    file still shows them after the change, and the table too, and that is no fault of it. The agent names the owner's
    words in its decision (``stays``), and they have to be words of their answer to the finding: nobody else can say so.
    Nothing of it holds when the change says itself that it takes rows out or gives a column other values; what it does
    without saying so is held against it by the comparison of the tables with and without it."""
    try:
        said = json.loads((case.staging / "agent_out" / "decision.json").read_text()).get("stays")
    except (OSError, ValueError, AttributeError):
        return {}
    plain = lambda t: " ".join(re.sub(r"[\"'“”‘’]", "", str(t or "")).lower().split()).strip(" .!")           # noqa: E731
    quote, out = plain(said), {}
    if any(c.get("rows_gone") or c.get("columns_changed") for c in (claims or {}).values() if c):
        return {}
    for inc in case.targets or [case.incident]:
        rule = rule_of(inc) or {}
        if len(quote.split()) >= 3 and rule.get("rule") in VALUE_RULES and quote in plain(answered(inc)):
            out[(inc["source_id"], str(inc["check_id"]))] = f"these values stay as they were delivered, as the owner said: “{' '.join(str(said).split())}”"
    return out


def basis_proof(settings, case, basis: dict | None) -> dict | None:
    """A FIX for a finding about cell values (out of range, null, frozen) leaves the flagged rows in
    the table with other values than the delivery holds, or without them. That is ready for
    approval only when the delivery itself states why those rows differ: the agent names the column
    that says so (``basis: {column}``), and here it is checked that the column

      * is in the delivered records and is not a column the finding flags,
      * does not merely identify who or when (the source's entity and time columns), and
      * separates the rows: no value it takes on a flagged row occurs on an unflagged row.

    What the owner answered to the finding is a stated basis too (brief AC2, stage 3): the page shows their words
    beside what the change does to the values.

    None when no finding of the case is about cell values (reading, naming, parsing and ordering
    are not value changes). What cannot be checked here, that the column really states the basis, is
    the approver's to judge: the proposal shows the column and its values."""
    from pipeline_agent.detection.manifest import load_manifest
    from pipeline_agent.detection.readers import profile_file
    from pipeline_agent.detection.schedule import _slot
    cfg = settings.detection_config()
    tokens = tuple(cfg["nulls"]["null_tokens"])
    specs = {s.source_id: s for s in load_manifest(case.originals / case.contract_rel, cfg).sources}
    flagged_cols, per_file, ident, said = set(), [], set(), []
    for inc in case.targets or [case.incident]:
        rule, spec = rule_of(inc), specs.get(inc["source_id"])
        if rule is None or spec is None or rule["rule"] not in VALUE_RULES:
            continue
        if words := answered(inc):                          # how these values are to be read is the owner's to say
            said.append(words)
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
        return {"ok": True, "basis": None, "by_owner": True, "why": f"the owner said how: “{said[0]}”"} if said else None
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


# ------------------------------------------------------------------ what identifies a row
def identifiers(contract_path: Path) -> dict:
    """{source id: the columns this contract says identify one of its records in the table}: the
    distinct columns the table has one row for, else the source's first declared key."""
    from ..contracts import kinds as K
    raw = SH.load(contract_path)
    by = {str(s["id"]): s for s in raw.get("sources") or []}
    out = {}
    for c in raw.get("validation_checks") or []:
        eq = (c.get("params") or {}).get("equals_distinct_of") if isinstance(c, dict) else None
        if isinstance(eq, dict) and K.one_row_per_record(by.get(str(eq.get("source"))), eq.get("columns") or []):
            out[str(eq["source"])] = [str(x) for x in eq["columns"]]
    return out


def _probe_rows(records: list, old: list, new: list) -> dict | None:
    """Two records made from the delivered ones, to ask a table what it keeps: ``other`` shares the
    ``old`` identifier with a delivered record and has another ``new`` one (its other columns are
    values delivered in the same file); ``copy`` repeats that record exactly. None when the
    delivered records hold no two values to make one from."""
    more = [c for c in new if c not in old]
    ident = lambda r, cols: tuple(RR._key(r.get(c)) for c in cols)    # noqa: E731
    have = {ident(r, new) for r in records}
    # one column at a time first, the one with the fewest values (who, when) before the others: when the old and
    # the new identifier share no column, taking them all from one other record only gives that record's own
    ways = [[c] for c in sorted(more, key=lambda c: len({RR._key(r.get(c)) for r in records}))] + [more]
    for base in records:
        if any(base.get(c) in (None, "") for c in [*old, *new]):
            continue
        for change in ways:
            for donor in records:
                other = {**base, **{c: donor.get(c) for c in change}}
                if any(other.get(c) in (None, "") for c in more) or ident(other, new) in have:
                    continue
                return {"base": base, "other": other, "copy": dict(base)}
    return None


def identifier_proof(settings, case, run_pipeline) -> dict:
    """A fix that changes what identifies a row changes the very checks that watch it, so those
    checks prove nothing. What must hold is stated by the finding (two different records share the
    old identifier) and by the new identifier: both records are in the table, and an exact copy of
    a record is still loaded once. It is asked of the pipelines themselves, with one record added to
    the case's files that shares the old identifier with a delivered one and differs in the new, and
    one exact copy: the pipeline as it is must fail the probe (it loses a record or refuses the
    files) and the patched one must hold exactly one row more. {source: {"ok", "why", ...}}."""
    from pipeline_agent.detection.manifest import load_manifest
    from pipeline_agent.detection.readers import profile_file
    from pipeline_agent.detection.schedule import _slot
    try:
        old, new = identifiers(case.originals / case.contract_rel), identifiers(case.staging / case.contract_rel)
    except (OSError, KeyError, TypeError, ValueError):
        return {}
    changed = [sid for sid in sorted(set(old) & set(new)) if set(old[sid]) != set(new[sid])]
    if not changed:
        return {}
    cfg = settings.detection_config()
    tokens = tuple(cfg["nulls"]["null_tokens"])
    specs = {s.source_id: s for s in load_manifest(case.originals / case.contract_rel, cfg).sources}
    table, ignore = destination(case.staging / case.contract_rel)
    out = {}
    for sid in changed:
        rec = {"old": old[sid], "new": new[sid], "ok": False}
        if set(new[sid]) <= set(old[sid]):
            out[sid] = {**rec, "why": "the new identifier has fewer columns than the old one: rows that were told "
                                      "apart would now count as one"}
            continue
        made, at = None, None
        for inc in case.targets or [case.incident]:
            if inc["source_id"] != sid:
                continue
            for rel in files_of(inc):
                if (case.scoped_root / rel).exists():
                    prof = profile_file(_slot(specs[sid], case.scoped_root, rel, None, None), specs[sid], tokens)
                    made, at = _probe_rows(prof.records, old[sid], new[sid]), prof.rel
                if made:
                    break
            if made:
                break
        if not made:
            out[sid] = {**rec, "why": "the finding's files hold no two records from which the new identifier could be "
                                      "tried"}
            continue
        plan = case.work / f"identifier_probe_{sid}.json"
        plan.write_text(json.dumps([{"op": "add_rows", "source": sid, "rows": {at: [made["other"], made["copy"]]}}],
                                   default=str))
        # the tables without the probe: the case's own loads; when the case's few files are not enough to
        # load the table at all (a check that needs the rest of the data), the same on all the files
        root, tags = case.scoped_root, {"was": "baseline", "now": "patched"}
        if any(table_rows(_trial(settings, case.work, t), table, ignore) is None for t in tags.values()):
            root, tags = settings.data_root, {"was": "identifier_whole_was", "now": "identifier_whole_now"}
            for side, files in (("was", case.originals), ("now", case.staging)):
                run_pipeline(settings, files, case.pipeline_id, case.steps, root, case.work, tags[side])
        base = table_rows(_trial(settings, case.work, tags["now"]), table, ignore)
        was = run_pipeline(settings, case.originals, case.pipeline_id, case.steps, root, case.work,
                           f"identifier_before_{sid}", rewrite=plan)
        now = run_pipeline(settings, case.staging, case.pipeline_id, case.steps, root, case.work,
                           f"identifier_after_{sid}", rewrite=plan)
        got = table_rows(_trial(settings, case.work, f"identifier_after_{sid}"), table, ignore) \
            if _loaded(now) else None
        old_base = table_rows(_trial(settings, case.work, tags["was"]), table, ignore)
        old_got = table_rows(_trial(settings, case.work, f"identifier_before_{sid}"), table, ignore) \
            if _loaded(was) else None
        rec.update(probe={"file": at, "shares": {c: made["base"].get(c) for c in old[sid]},
                          "differs": {c: [made["base"].get(c), made["other"].get(c)] for c in new[sid]
                                      if made["base"].get(c) != made["other"].get(c)}})
        if old_got is not None and old_base is not None and len(old_got[1]) == len(old_base[1]) + 1:
            out[sid] = {**rec, "why": "the pipeline as it is already keeps two records that share the old identifier: "
                                      "there is nothing for this change to repair"}
            continue
        if base is None or got is None:
            bad = sorted(k for k, v in now["results"].items() if v != PASS)
            out[sid] = {**rec, "why": "the patched pipeline does not load two records that share the old identifier: "
                                      + ", ".join(bad[:4])}
            continue
        lost, added = unmatched(base[1], got[1])
        ok = not lost and len(added) == 1
        out[sid] = {**rec, "ok": ok, "rows": len(base[1]), "rows_with_probe": len(got[1]),
                    "why": ("two records that share the old identifier and differ in the new one are both loaded, an "
                            "exact copy is loaded once, and every other row is unchanged; the pipeline as it is loses "
                            "one of them or refuses the file") if ok else
                           f"with one other record and one exact copy added, {len(lost)} row(s) are lost and "
                           f"{len(added)} added (it must lose none and add one)"}
    return out


def declared_key_proof(settings, case) -> dict:
    """A repeat finding answered by naming more columns in the source's declared key. The check under the new
    key is another check, so neither its passing nor its failing says anything by itself. What can be counted is:
    a row repeated under the wider key was repeated under the narrower one too, so nothing that held is broken;
    the columns that are added must tell rows apart that the old key took for the same; and what is still
    repeated stays a finding, with its count. {source: {"ok", "why", "old", "new", "repeats", "left",
    "old_check", "new_check"}}; a source whose key was not changed in answer to its finding is not in it."""
    from pipeline_agent.detection.manifest import load_manifest
    from pipeline_agent.detection.readers import profile_file
    from pipeline_agent.detection.schedule import _slot
    prefix, cfg = "duplicates.key:", settings.detection_config()
    try:
        was = {s.source_id: s for s in load_manifest(case.originals / case.contract_rel, cfg).sources}
        now = {s.source_id: s for s in load_manifest(case.staging / case.contract_rel, cfg).sources}
    except Exception:                                      # noqa: BLE001  (a contract that is not valid is refused elsewhere)
        return {}
    tokens, out = tuple(cfg["nulls"]["null_tokens"]), {}
    for inc in case.targets or [case.incident]:
        sid, cid = inc["source_id"], str(inc["check_id"])
        if not cid.startswith(prefix) or sid not in was or sid not in now or sid in out:
            continue
        before, after = [list(k) for k in was[sid].unique_keys], [list(k) for k in now[sid].unique_keys]
        old = next((k for k in before if "+".join(k) == cid[len(prefix):]), None)
        if old is None or old in after:
            continue
        rec = {"old": old, "new": None, "ok": False, "old_check": cid, "new_check": ""}
        new = next((k for k in after if k not in before and set(old) < set(k)), None)
        if new is None and set(map(tuple, after)) <= set(map(tuple, before)) and (words := answered(inc)):      # nothing else is put in its place
            out[sid] = {**rec, "ok": True, "by_owner": True, "why": f"the key {' + '.join(old)} is taken away, as the owner said "
                        f"(“{words}”). Nothing names a row of this source any more, so a row delivered twice is not noticed"}
            continue
        if new is None:
            out[sid] = {**rec, "why": f"the key {' + '.join(old)} is taken away and no key that holds it and more is "
                                      "put in its place: rows would be repeated and nothing would say so"}
            continue
        rows = []
        for rel in files_of(inc):
            if (case.scoped_root / rel).exists():
                prof = profile_file(_slot(now[sid], case.scoped_root, rel, None, None), now[sid], tokens)
                rows += prof.records or []

        def copies(key):
            seen = Counter(k for k in (RR.key_of(tuple(key), r) for r in rows) if k is not None)
            return sum(n - 1 for n in seen.values() if n > 1)
        n, left = copies(old), copies(new)
        ok = left < n
        out[sid] = {**rec, "new": new, "repeats": n, "left": left, "ok": ok, "new_check": prefix + "+".join(new),
                    "why": (f"of {n} row(s) that repeat {' + '.join(old)}, {n - left} are told apart by "
                            f"{' + '.join(c for c in new if c not in old)}; " + (
                                f"{left} are repeated under the new key too: they stay as delivered, and the finding stays open for them"
                                if left else "none is repeated under the new key"))
                    if ok else f"the added column(s) tell none of the {n} repeated row(s) apart"}
    return out


def _loaded(res: dict) -> bool:
    return (res.get("results") or {}).get("step:load") == PASS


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
    text = str(v).strip()
    # the same number however it is written ("13.0" in a file, 13 in the table; brief X8, C5). A code with a
    # leading zero is text, and so is what is no plain decimal number
    if re.fullmatch(r"[+-]?(?:0|[1-9]\d*)(?:\.\d+)?(?:[eE][+-]?\d+)?", text):
        try:
            d = Decimal(text)
        except ArithmeticError:
            return text
        d = d.normalize()
        return "0" if not d else format(d, "f")
    return text


def column_proof(settings, case, run_pipeline=None, claims: dict | None = None) -> dict:
    """A proposal that starts loading a new column (the finding is that the column appeared) proves, for EVERY
    table of the source that gains a column, that the table is the one it was, row for row, in every column it
    had, and that what the added column holds is what the files deliver in the new column, nothing else, and not
    nothing. The table(s) a person chose, and those the fix states it changes (healing/claims.py), must gain it;
    at least one must. That a table which gains none stays as it is is the proof of the other tables' to show.
    {source.column: {"ok", "why", "tables": {pipeline: {...}}}}.

    A table that could not be loaded with the new files before the change (they stopped the load) is compared on
    the files without them.

    The records that carry the column may not reach a table on the case data at all (they join to rows of a
    period outside it). Then the column is empty there whatever the pipeline does, and the proof is made with a
    probe: the patched pipeline is run again with a delivered value of the column written into every record of
    its source; every check must pass, the columns the table had must still be unchanged, and the added column
    must hold that value and no other."""
    from . import claims as CL
    added = set(added_columns(case))
    wanted = [(t["source_id"], t["check_id"].split(":", 1)[1], t) for t in case.targets or [case.incident]
              if t["check_id"].startswith("schema.new_column:")]
    wanted = [w for w in wanted if (w[0], w[1]) in added]
    if not wanted:
        return {}
    claims = claims or {}
    must = CL.chosen(case) or [p for p, c in claims.items() if c["columns_added"]]
    seen_as = {case.pipeline_id: case, **{o: case.of(o) for o in case.others}}
    out = {}
    for n, (sid, col, inc) in enumerate(wanted):
        per = {}
        for pid, one in seen_as.items():
            rec = _column_in(settings, one, sid, col, inc, run_pipeline, n)
            if rec["gains"] or pid in must:
                per[pid] = rec
        bad = {p: r for p, r in per.items() if not r["ok"]}
        why = ("; ".join(f"{p}: {r['why']}" for p, r in (bad or per).items()) if len(seen_as) > 1 else next(iter(per.values()))["why"]
               ) if per else "no table has the new column with the change"
        first = next(iter((bad or per).values()), {})
        out[f"{sid}.{col}"] = {**{k: v for k, v in first.items() if k not in ("ok", "why", "gains")}, "ok": bool(per) and not bad,
                               "why": why, "tables": {p: {k: r[k] for k in ("ok", "why", "gains")} for p, r in per.items()}}
    return out


def _before_and_after(settings, one, run_pipeline, table, ignore) -> tuple:
    """(the table as it is, with the change) on the same files: the case's, or, where the pipeline as it is
    cannot load those, the case's without the files the finding is about."""
    old = table_rows(_trial(settings, one.work, "baseline"), table, ignore)
    new = table_rows(_trial(settings, one.work, "patched"), table, ignore)
    if old is not None or new is None or run_pipeline is None or not settings.data_root:
        return old, new
    from .heal import files_without
    root = files_without(settings, one.work / "files_before", {f.split("#", 1)[0] for f in one.affected_files})
    for tag, stage in (("column_before", one.originals), ("column_after", one.staging)):
        run_pipeline(settings, stage, one.pipeline_id, one.steps, root, one.work, tag)
    return (table_rows(_trial(settings, one.work, "column_before"), table, ignore),
            table_rows(_trial(settings, one.work, "column_after"), table, ignore))


def _column_in(settings, one, sid: str, col: str, inc: dict, run_pipeline, n: int) -> dict:
    """The column proof for one table: {"ok", "why", "gains": the columns it has more}."""
    from pipeline_agent.detection.manifest import load_manifest
    from pipeline_agent.detection.readers import profile_file
    from pipeline_agent.detection.schedule import _slot
    cfg = settings.detection_config()
    tokens = tuple(cfg["nulls"]["null_tokens"])
    specs = {s.source_id: s for s in load_manifest(one.originals / one.contract_rel, cfg).sources}
    table, ignore = destination(one.staging / one.contract_rel)
    new = table_rows(_trial(settings, one.work, "patched"), table, ignore)
    was = table_rows(_trial(settings, one.work, "baseline"), table, ignore)
    if new is not None and was is not None and not [c for c in new[0] if c not in was[0]]:
        return {"ok": False, "gains": [], "why": f"the table does not gain the new column (it has {', '.join(new[0])})"}
    old, same_files = _before_and_after(settings, one, run_pipeline, table, ignore)
    if old is None or new is None or same_files is None:
        return {"ok": False, "gains": [], "why": "the table could not be built " + ("with the change" if new is None else
                                                                                      "without the new files, so there is nothing to compare it with")}
    extra = [c for c in new[0] if c not in old[0]]
    if [c for c in old[0] if c not in new[0]] or not extra:
        return {"ok": False, "gains": extra, "why": "the table must keep every column it had and gain the new one "
                                                    f"(it had {', '.join(old[0])}; it has {', '.join(new[0])})"}
    keep = [same_files[0].index(c) for c in old[0]]
    lost, fresh = unmatched(old[1], [tuple(r[i] for i in keep) for r in same_files[1]])
    if lost or fresh:
        return {"ok": False, "gains": extra, "why": "the columns the table already had changed: "
                                                    f"{len(lost)} row(s) lost, {len(fresh)} new"}
    delivered, raw = set(), {}
    for rel in files_of(inc):
        path = one.scoped_root / rel
        if path.exists() and sid in specs:
            prof = profile_file(_slot(specs[sid], one.scoped_root, rel, None, None), specs[sid], tokens)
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
        plan_path = one.work / f"column_probe_{n}.json"
        plan_path.write_text(json.dumps([{"op": "fill_column", "source": sid, "column": col, "value": raw[probe]}]))
        tag = f"column_probe_{n}"
        r = run_pipeline(settings, one.staging, one.pipeline_id, one.steps, one.scoped_root, one.work, tag, rewrite=plan_path)
        got = table_rows(_trial(settings, one.work, tag), table, ignore) if all_pass(r["results"]) else None
        if got is not None and all(c in got[0] for c in new[0]):
            gkeep, nkeep = [got[0].index(c) for c in old[0]], [new[0].index(c) for c in old[0]]
            gidx = [got[0].index(c) for c in extra]
            same_old = unmatched([tuple(x[i] for i in nkeep) for x in new[1]], [tuple(x[i] for i in gkeep) for x in got[1]]) == ([], [])
            filled = {_text(x[i]) for x in got[1] for i in gidx if x[i] is not None and _text(x[i]) != ""}
            if same_old and filled == {probe}:
                return {"ok": True, "gains": extra, "added_columns": extra, "delivered_values": len(delivered),
                        "loaded_values": 0, "by_probe": True,
                        "why": ("on this data no record that carries the column reaches the destination, so the "
                                "column is empty here; with a delivered value written into every record of the "
                                "source, every check passes, the columns the destination had are unchanged and "
                                "the added column holds exactly that value")}
    return {"ok": ok, "gains": extra, "added_columns": extra, "delivered_values": len(delivered), "loaded_values": len(loaded),
            "why": ("every column the destination had is unchanged, and the added column holds the delivered values") if ok else
                   ("the added column is empty although the files deliver values" if not loaded else
                    "the added column holds values the files do not deliver: " + ", ".join(sorted(loaded - delivered)[:5]))}


PROBE = {"string": "optional-column-probe", "int64": 1, "float64": 1.5, "bool": True,
         "date": "2000-01-01", "datetime": "2000-01-01T00:00:00"}


def optional_proof(settings, case, run_pipeline, patched: dict | None = None) -> dict:
    """A column the pipeline already read may be marked optional only if nothing uses it, or if the owner answered what
    becomes of it (then it is empty for the files without it; that the earlier rows stay is shown elsewhere). ``patched``:
    how each check went on the files as they are. The patched pipeline is run twice on
    the case data: with the column removed from EVERY file of its source, and with the column
    present in every record holding a probe value of its declared type. If both runs pass every
    check and build the same table, no destination column and no check depends on the column."""
    import yaml
    out = {}
    raw = SH.load(case.staging / case.contract_rel)
    table, ignore = destination(case.staging / case.contract_rel)
    schemas = {s["id"]: s.get("expected_schema") or {} for s in raw["sources"]}
    new = set(added_columns(case))
    failing = {k for k, v in (patched or {}).items() if v != PASS}         # what fails with the column as delivered says nothing of it
    said = {t["source_id"]: w for t in case.targets or [case.incident] if (w := answered(t)) and str(t["check_id"]).startswith(
        ("schema.columns_changed", "schema.missing_column"))}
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
        bad = sorted({k for r in runs.values() for k, v in r["results"].items() if v != PASS and k not in failing})
        if bad:
            out[f"{sid}.{col}"] = {"ok": False, "why": "a check or phase depends on the column: " + ", ".join(bad[:4])}
            continue
        cmp_ = compare(_trial(settings, case.work, "optional_absent"), _trial(settings, case.work, "optional_present"),
                       table, ignore)
        out[f"{sid}.{col}"] = {"ok": cmp_["equal"], **cmp_,
                               "why": "no destination column and no check uses it (the table is the same with "
                                      "the column absent and with it filled)" if cmp_["equal"]
                               else "the destination changes with the column's values: it is used"}
        if not cmp_["equal"] and sid in said:
            out[f"{sid}.{col}"].update(ok=True, by_owner=True, why=f"it is used, and it is empty for the files without it, as the owner said (“{said[sid]}”)")
    return out
