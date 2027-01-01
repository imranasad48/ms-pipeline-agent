"""What a proposed change has to show, where nothing had failed (brief AC, stage 4).

Every proposed change is tried in the test area, and there are three outcomes, never a silent refusal (judge.py):

  TESTED    (READY_FOR_APPROVAL in the records) every table that reads the source loads all the files with it, what failed
            passes, and what differs is what the change declares. It says nothing about whether the change is right for
            the business: what it costs stands beside it (consequences.py), and a second look at it (reviewer.py)
  TRIED     (TRIED_NOT_PROVEN in the records) the same, but there is an objection: it is shown word for word with the rows
            and figures of every table; a person can approve it in the Engineer view, by typing so
  FAILED    it does not build or load with every table, or breaks a rule no approval can lift: never approvable

Two faults no check sees by itself are made visible here:

  a fault of the table IN USE     the files load once and then no more. The pipeline is loaded from what was there
                                  and the new files are then added to it (generation/onemore.py)
  a problem a PERSON reports      what the person says is first turned into a check of the table (the agent writes
                                  it, and it is added to the contract). Rules then try it on the table as it is,
                                  where it must FAIL, and on the table with the change, where it must pass. The
                                  check stays
"""
from __future__ import annotations

import ast
import json
import shutil
from pathlib import Path

import yaml

from . import policy_rule as PR
from .verdict import FAIL, PASS

ADDED = "added:"                 # a phase or check of the load that adds the new files to the table that is there
SHOWN = "shown:"                 # a check the change brings, which has to fail without it
TYPED = "approve all the same"   # what a person types to approve a change there is an objection to
TYPED_BEFORE = "approve without proof"                   # what it was until brief AC2


def typed(words) -> bool:
    return " ".join(str(words or "").lower().split()) in (TYPED, TYPED_BEFORE)


# ------------------------------------------------------------------ the table as it is, plus the new files
def adds(settings, case, incident_failing: bool) -> list:
    """The files whose adding is to be tried ([]: it need not be): only when nothing failed on the case's files,
    for what a person reports and for a load that failed."""
    from ..generation import onemore as OM
    if incident_failing or not case.runtime or settings.data_root is None or not Path(settings.data_root).is_dir():
        return []
    if not any(str(t.get("check_family") or "") in ("person", "run_health") for t in case.targets or [case.incident]):
        return []
    contract = case.originals / case.contract_rel
    try:
        last = OM.newest(contract, settings.data_root, settings.detection_config(), settings.restricted_files)
        since = _since(settings, case, contract)
    except Exception as ex:                                    # noqa: BLE001  (said in the baseline, never a crash)
        print(f"[trial] adding a delivery was not tried: {type(ex).__name__}: {ex}")
        return []
    return since or last


def _since(settings, case, contract) -> list:
    """The files from the day of the finding on, when files of an earlier day are there to add them to."""
    from ..contracts import periods as P
    from ..detection.manifest import load_manifest
    out, before = [], False
    for s in load_manifest(contract, settings.detection_config()).sources:
        if not s.dated or s.delivery != "incremental":
            continue
        for rel, per in P.files(s, settings.data_root, settings.restricted_files):
            if per.day is None or case.day is None:
                return []
            if per.day >= case.day:
                out.append(rel)
            else:
                before = True
    return sorted(out) if before else []


def added_load(settings, case, files: Path, tag: str, held: list) -> dict:
    """The pipeline in ``files`` loaded without ``held``, which is then added to it. {"held", "results", "errors",
    "failing", "on"}: of the load that adds, or of the first one when that did not pass."""
    from ..generation import onemore as OM
    from ..generation.validate import run_staged
    from .checks import slot, trial
    work = case.work / f"{tag}_twice"
    shutil.rmtree(work, ignore_errors=True)
    work.mkdir(parents=True)

    def run(files, pid, root, area, sub, keep):
        with slot(settings):
            return run_staged(work, pid, root, settings.restricted_files, settings.python, trial=area, files=files, sub=f"{sub}_load",
                              keep=keep, cache=work / "cache")
    run.restricted = tuple(settings.restricted_files)
    got = OM.load_twice(Path(files), case.pipeline_id, settings.data_root, held, trial(settings, case.work, tag), work, run)
    shutil.rmtree(work, ignore_errors=True)
    res = got["more"] or got["first"]
    return {"held": held, "on": "added" if got["more"] else "first", "results": res.get("results") or {},
            "errors": res.get("errors") or {}, "failing": sorted(k for k, v in (res.get("results") or {}).items() if v == FAIL),
            "why": "" if OM.passed(res) else OM.why(res)}


def before_state(settings, case, baseline: dict) -> None:
    """Try the table as it is with the new files added, when the files alone show nothing. The result is part of the
    baseline: the agent reads it, and what failed there has to pass with the change."""
    from ..generation import onemore as OM
    failing = any(v == FAIL for v in baseline["pipeline"].values()) or any(v == FAIL for v in (baseline.get("output") or {}).values())
    held = adds(settings, case, failing)
    if not held:
        return
    print(f"[trial] the files alone show nothing; {len(held)} file(s) are added to the table loaded from the others")
    baseline["added"] = added_load(settings, case, case.originals, "added_before", held)
    print(f"[trial] adding them: {baseline['added']['why'] or 'passes'}")
    if baseline["added"]["failing"]:                    # the agent can try the same two loads (its own copies of the files)
        first, last = case.staging / "case" / "added" / "first", case.staging / "case" / "added" / "all"
        OM.files_without(settings.data_root, first, set(held), settings.restricted_files, own=True)
        OM.files_without(settings.data_root, last, set(), settings.restricted_files, own=True)
    for f in (case.root / "baseline.json", case.staging / "case" / "baseline.json"):
        f.write_text(json.dumps(baseline, indent=1))


def after_state(settings, case, baseline: dict, before: dict, after: dict) -> None:
    was = baseline.get("added") or {}
    if not was.get("failing"):
        return
    now = added_load(settings, case, case.staging, "added_after", was["held"])
    for k in set(was["results"]) | set(now["results"]):
        b, a = was["results"].get(k), now["results"].get(k)
        if b == FAIL or a == FAIL:
            before[ADDED + k], after[ADDED + k] = (FAIL if b == FAIL else b or PASS), a or FAIL
    return now


# ------------------------------------------------------------------ a check that shows what a person reports
def new_checks(red: dict) -> list:
    """The checks of the case's own table that the change brings."""
    return [c["id"] for c in (red or {}).get("checks") or [] if c.get("change") == "added" and "/" not in c["id"]]


def with_checks(case, ids: list) -> Path:
    """The pipeline as it is, with the change's new checks and nothing else of the change."""
    from ..contracts import shared as SH
    root = case.work / "with_check"
    shutil.rmtree(root, ignore_errors=True)
    shutil.copytree(case.originals, root)
    rel, pid = case.contract_rel, case.pipeline_id
    old, new = yaml.safe_load((root / rel).read_text()), yaml.safe_load((case.staging / rel).read_text())
    more = [c for c in new.get("validation_checks") or [] if str(c.get("id")) in ids]
    old["validation_checks"] = [*(old.get("validation_checks") or []), *more]
    (root / rel).write_text(yaml.safe_dump(old, sort_keys=False, allow_unicode=True, width=120))
    SH.copy_into((case.originals / rel).parent, (root / rel).parent)
    custom = [str(c["id"]) for c in more if c.get("type") == "custom"]
    if case.dbt:
        for cid in custom:
            src = case.staging / "pipelines" / pid / "tests" / f"{cid}.sql"
            if src.is_file():
                (root / "pipelines" / pid / "tests").mkdir(parents=True, exist_ok=True)
                shutil.copy2(src, root / "pipelines" / pid / "tests" / src.name)
    elif custom:
        code = (case.staging / "pipelines" / pid / "pipeline.py").read_text()
        tree = ast.parse(code)
        found = [ast.get_source_segment(code, n) for n in tree.body if isinstance(n, ast.FunctionDef) and any(
            isinstance(d, ast.Call) and isinstance(d.func, ast.Attribute) and d.func.attr == "check" and d.args
            and getattr(d.args[0], "value", None) in custom for d in n.decorator_list)]
        decorated = ["\n".join(code.splitlines()[min(d.lineno for d in n.decorator_list) - 1:n.end_lineno]) for n in tree.body
                     if isinstance(n, ast.FunctionDef) and ast.get_source_segment(code, n) in found]
        p = root / "pipelines" / pid / "pipeline.py"
        p.write_text(p.read_text().rstrip("\n") + "\n\n\n" + "\n\n\n".join(decorated) + "\n")
    return root


def shown_proof(settings, case, ids: list, run_pipeline) -> dict:
    """{check: {"before", "after", "ok", "why", "says"}} on all the files: does what the person reported show in the
    table as it is, and is it gone with the change?"""
    try:
        root = with_checks(case, ids)
        was = run_pipeline(settings, root, case.pipeline_id, case.steps, settings.data_root, case.work, "check_before")
    except Exception as ex:                                    # noqa: BLE001
        return {i: {"ok": False, "before": None, "after": None, "says": "",
                    "why": f"the check could not be tried on the table as it is ({type(ex).__name__}: {str(ex)[:200]})"} for i in ids}
    now = run_pipeline(settings, case.staging, case.pipeline_id, case.steps, settings.data_root, case.work, "check_after")
    by = lambda res: {str(c["check_id"]): c for c in res.get("checks") or []}                          # noqa: E731
    a, b = by(was), by(now)
    declared = {str(c.get("id")): c for c in (yaml.safe_load((case.staging / case.contract_rel).read_text()) or {}).get("validation_checks") or []}
    out = {}
    for i in ids:
        x, y = a.get(i), b.get(i)
        rec = {"before": None if x is None else PASS if x["passed"] else FAIL, "after": None if y is None else PASS if y["passed"] else FAIL,
               "says": str((declared.get(i) or {}).get("description") or ""), "rows_before": (x or {}).get("failing_rows"),
               "rows_after": (y or {}).get("failing_rows")}
        if rec["before"] is None:
            why = "it could not be tried on the table as it is: " + ("; ".join(f"{v}" for v in (was.get("errors") or {}).values())[:300]
                                                                      or "the load ended before the checks")
        elif rec["before"] == PASS:
            why = "it passes on the table as it is too, so it does not show what was reported"
        elif rec["after"] != PASS:
            why = "it fails on the table as it is, as it should, and still fails with the change" + (
                f": {y.get('message')}" if y else "")
        else:
            why = "it fails on the table as it is and passes with the change"
        out[i] = {**rec, "why": why, "ok": rec["before"] == FAIL and rec["after"] == PASS}
    return out


# ------------------------------------------------------------------ what no fix should fail for
def raise_versions(case) -> list:
    """A contract that was changed carries a higher version and a line in its log. Where the agent left that out,
    the system writes it: a right change is not refused for a number (the entry says what was found)."""
    done = []
    for rel in [r for r in case.live_files if r.startswith("contracts/") and r.count("/") == 1 and (case.staging / r).is_file()]:
        text = (case.staging / rel).read_text()
        try:
            old, new = yaml.safe_load((case.originals / rel).read_text()) or {}, yaml.safe_load(text) or {}
        except yaml.YAMLError:
            continue
        if old == new or not isinstance(new, dict) or (
                int(new.get("version") or 0) > int(old.get("version") or 0)
                and len(new.get("change_log") or []) > len(old.get("change_log") or [])):
            continue
        what = ", ".join(str(t.get("check_id")) for t in case.targets or [case.incident])
        try:
            (case.staging / rel).write_text(PR.stamped(text, int(old.get("version") or 1) + 1, f"changed for {what} ({case.proposal_id})",
                                                       len(old.get("change_log") or [])))
            done.append(rel)
        except (ValueError, TypeError, yaml.YAMLError):
            continue
    return done
