"""The full `heal` flow: case -> baseline -> agent -> validation -> proposal."""
from __future__ import annotations

import json
import shutil

import anyio


from . import agent as agent_mod
from .case import Case, assemble_case, sha256
from .checks import detection_failures, run_pipeline
from . import redefined as R
from .proposals import (manifest_policy, render_proposal, unified_diff, update_index,
                        changed_files)
from .settings import Settings
from .verdict import (ESCALATED, FAILED, FAIL, PASS, READY, decide, merge_detection,
                      select_targets, table_rows)


def _flat(res: dict) -> dict:
    return dict(res["results"])


def _live_snapshot(settings: Settings, case: Case) -> dict:
    """Hashes of live files + the answer-key-free guard targets, to prove the agent stayed in staging."""
    snap = {r: sha256(settings.live_path(r)) for r in case.live_files}
    for base in settings.live_dirs():
        if not base.is_dir():
            continue
        for p in sorted(base.rglob("*")):
            if p.is_file() and "__pycache__" not in p.parts and p.suffix in {".py", ".yaml"}:
                snap[str(p)] = sha256(p)
    return snap


_EMPTY_BY_SUFFIX = {".json": "[]\n", ".jsonl": "", ".ndjson": "", ".txt": ""}


def _emptied_content(path) -> str | None:
    """Zero-row stand-in for ``path`` (CSV keeps its header line), or None if the format is unknown."""
    if path.suffix == ".csv":
        with open(path, newline="") as fh:
            return fh.readline().rstrip("\r\n") + "\n"
    return _EMPTY_BY_SUFFIX.get(path.suffix)


def _reduced_content(path) -> str | None:
    """Smallest NON-empty stand-in for ``path``: header + first record (CSV), first line (JSONL),
    first element (JSON list). None if the format is unknown or there is no record to keep."""
    import csv
    import io
    if path.suffix == ".csv":
        with open(path, newline="") as fh:
            rows = [r for _, r in zip(range(2), csv.reader(fh))]
        if len(rows) < 2:
            return None
        buf = io.StringIO()
        csv.writer(buf, lineterminator="\n").writerows(rows)
        return buf.getvalue()
    if path.suffix in (".jsonl", ".ndjson"):
        first = next((ln for ln in path.read_text().splitlines() if ln.strip()), None)
        return None if first is None else first + "\n"
    if path.suffix == ".json":
        try:
            data = json.loads(path.read_text())
        except ValueError:
            return None
        return json.dumps(data[:1]) + "\n" if isinstance(data, list) and data else None
    return None


def _has_check_level_evidence(ctl: dict) -> bool:
    """False when validate crashed before printing any per-check result (``validate:(unparsed)``)."""
    return "validate:(unparsed)" not in ctl["results"]


def _control_cannot_run(baseline_res: dict, ctl: dict) -> bool:
    """True when the control failed a step the baseline PASSED: its input is gone."""
    return any(k.startswith("step:") and v == FAIL and baseline_res.get(k) == PASS
               for k, v in ctl["results"].items())


def run_baseline(settings: Settings, case: Case) -> dict:
    """Step 2: unpatched pipeline on the case data + detection checks."""
    res = run_pipeline(settings, case.originals, case.pipeline_id, case.steps,
                       case.scoped_root, case.work, "baseline")
    det = detection_failures(settings, case.originals / case.contract_rel, case.day)
    # CONTROL: same scope minus the incident's own files. Whatever fails here is an
    # artifact of the case being a partial slice, not of the incident or the patch.
    control_root = case.work / "control_root"
    shutil.rmtree(control_root, ignore_errors=True)
    shutil.copytree(case.scoped_root, control_root)
    for f in case.affected_files:
        (control_root / f.split("#", 1)[0]).unlink(missing_ok=True)
    ctl = run_pipeline(settings, case.originals, case.pipeline_id, case.steps,
                       control_root, case.work, "control")
    control_mode = "removed"
    if _control_cannot_run(res["results"], ctl):
        # The incident's files were the only files of their source, so removing them leaves the
        # pipeline nothing to read and the control says nothing about the downstream checks.
        # Fallback (deterministic): keep the files but empty them (zero rows; CSV header kept) and
        # rerun. Checks failing with the source emptied cannot be blamed on a patch. If that run
        # cannot execute either (unknown format, schema-sensitive extract) we keep the original
        # control and stay strict.
        emptied = case.work / "control_emptied_root"
        shutil.rmtree(emptied, ignore_errors=True)
        shutil.copytree(case.scoped_root, emptied)
        ok = True
        for f in case.affected_files:
            target = emptied / f.split("#", 1)[0]
            content = _emptied_content(target) if target.exists() else None
            if content is None:
                ok = False
                break
            target.write_text(content)
        if ok:
            ctl2 = run_pipeline(settings, case.originals, case.pipeline_id, case.steps,
                                emptied, case.work, "control_emptied")
            if not _control_cannot_run(res["results"], ctl2):
                ctl, control_mode = ctl2, "emptied_source"
                if not _has_check_level_evidence(ctl2):
                    # An empty source can crash the pipeline's own validate (e.g. NULL sums) before
                    # any check reports, leaving no check-level evidence. Retry with the smallest
                    # non-empty slice (header + first record); keep the emptied control otherwise.
                    reduced = case.work / "control_reduced_root"
                    shutil.rmtree(reduced, ignore_errors=True)
                    shutil.copytree(case.scoped_root, reduced)
                    contents = {}
                    for f in case.affected_files:
                        t = reduced / f.split("#", 1)[0]
                        c = _reduced_content(t) if t.exists() else None
                        if c is None:
                            contents = None
                            break
                        contents[t] = c
                    if contents:
                        for t, c in contents.items():
                            t.write_text(c)
                        ctl3 = run_pipeline(settings, case.originals, case.pipeline_id, case.steps,
                                            reduced, case.work, "control_reduced")
                        if (not _control_cannot_run(res["results"], ctl3)
                                and _has_check_level_evidence(ctl3)):
                            ctl, control_mode = ctl3, "reduced_source"
    baseline = {"pipeline": res["results"], "errors": res["errors"],
                "checks": [{k: c.get(k) for k in ("check_id", "check_type", "passed", "rows_checked", "failing_rows",
                                                  "message", "sample_json")} for c in res.get("checks") or []],
                "detection_failing": sorted(det),
                "control": ctl["results"], "control_mode": control_mode,
                "scope_artifacts": sorted(k for k, v in ctl["results"].items() if v == FAIL)}
    (case.root / "baseline.json").write_text(json.dumps(baseline, indent=1))
    (case.staging / "case" / "baseline.json").write_text(json.dumps(baseline, indent=1))
    return baseline


def run_validation(settings: Settings, case: Case, baseline: dict) -> dict:
    """Step 4: same checks on the staged (patched) copy; decide the verdict."""
    res = run_pipeline(settings, case.staging, case.pipeline_id, case.steps,
                       case.scoped_root, case.work, "patched")
    mrel = case.contract_rel
    after_failing = detection_failures(
        settings, (case.staging if (case.staging / mrel).exists() else case.originals) / mrel,
        case.day)
    db, da = merge_detection(baseline["pipeline"], after_failing, set(baseline["detection_failing"]))
    before, after = {**baseline["pipeline"], **db}, {**res["results"], **da}
    pol = manifest_policy(case.root, case.pipeline_id, mrel)
    pol_status = pol.pop("policy:manifest_versioned")
    before["policy:manifest_versioned"], after["policy:manifest_versioned"] = PASS, pol_status
    # A check the patch itself redefined never counts as evidence that the fix worked.
    red = redefined_by(case)
    non_evidence = R.non_evidence(red, set(before) | set(after))
    targets = select_targets(before, case.detection_keys)
    d = decide(before, after, targets, baseline.get("scope_artifacts", []),
               excuse_targets=baseline.get("control_mode") in ("emptied_source", "reduced_source"),
               non_evidence=non_evidence)
    if pol_status != PASS:
        d["verdict"] = FAILED
        d["regressions"] = sorted(d["regressions"] + ["policy:manifest_versioned"])
    out = {**d, "rows": table_rows(before, after, d["target_keys"], baseline.get("scope_artifacts", []), non_evidence),
           "before": before, "after": after, "redefined": red, "non_evidence": sorted(non_evidence),
           "checks_after": [{k: c.get(k) for k in ("check_id", "check_type", "passed", "rows_checked", "failing_rows",
                                                   "message")} for c in res.get("checks") or []],
           "errors_after": res["errors"], "errors_before": baseline["errors"]}
    (case.root / "validation.json").write_text(json.dumps(out, indent=1))
    return out


def redefined_by(case: Case) -> dict:
    """Every check definition the staged patch changed (healing/redefined.py)."""
    return R.redefined(case.originals, case.staging, case.pipeline_id, case.contract_rel,
                       [r for r in case.live_files if r.endswith(".py")])


def run_heal(settings: Settings, incident_id, agent_fn=None, on_case=None) -> tuple[Case, str]:
    """Run the whole flow for one incident, or for every incident of one group and pipeline (a list
    of ids: all of them are the heal's targets). `agent_fn(settings, case)` is injectable (tests use
    a fake); `on_case(case)` is called as soon as the proposal folder exists."""
    case = assemble_case(settings, incident_id)
    incident_id = case.incident["incident_id"]
    if on_case:
        on_case(case)
    print(f"[1/5] case assembled: {case.proposal_id}  ({case.pipeline_id}, "
          f"{', '.join(t['check_id'] for t in case.targets)})")
    baseline = run_baseline(settings, case)
    failing = [k for k, v in baseline["pipeline"].items() if v == FAIL]
    print(f"[2/5] baseline: failing={failing}  errors={baseline['errors']}")

    before_snap = _live_snapshot(settings, case)
    agent_fn = agent_fn or (lambda s, c: anyio.run(agent_mod.run_agent, s, c))
    print("[3/5] agent session ...")
    session = agent_fn(settings, case)
    violations = [k for k, v in _live_snapshot(settings, case).items() if before_snap.get(k) != v]

    decision = agent_mod.read_decision(case)
    diag_path = case.staging / "agent_out" / "diagnosis.md"
    diagnosis = diag_path.read_text() if diag_path.exists() else ""
    diff = unified_diff(settings, case.root)
    notes, validation = [], None

    if violations:
        verdict = FAILED
        notes.append(f"INTEGRITY VIOLATION: live files changed during the agent session: {violations}")
    elif not session.get("ok") or decision is None:
        verdict = FAILED
        notes.append(f"Agent session produced no decision ({session.get('error') or 'no decision.json'}).")
    elif decision["decision"] == "ESCALATE":
        verdict = ESCALATED
        if changed_files(settings, case.root):
            verdict = FAILED
            notes.append("Agent chose ESCALATE but also modified staged files.")
        (case.root / "validation.json").write_text(json.dumps({"skipped": "escalated"}))
        print("[4/5] validation skipped (ESCALATED)")
    else:
        print("[4/5] validating patched pipeline ...")
        validation = run_validation(settings, case, baseline)
        verdict = validation["verdict"]
        if not diff.strip():
            verdict = FAILED
            notes.append("Agent said FIX but staged files are identical to live.")
    red = (validation or {}).get("redefined") or (redefined_by(case) if diff.strip() else {})
    proposal = render_proposal(case, verdict, decision, diagnosis, diff, validation, notes, red)
    (case.root / "proposal.md").write_text(proposal)
    (case.root / "redefined.json").write_text(json.dumps(red, indent=1))
    update_index(settings, case.proposal_id, incident_id=incident_id,
                 incident_ids=[t["incident_id"] for t in case.targets],
                 group_id=case.incident.get("group_id"), occurrence=case.incident.get("group_occurrence"),
                 period=case.incident["period"], source_id=case.incident["source_id"],
                 pipeline_id=case.pipeline_id, check_id=case.incident["check_id"],
                 check_ids=[t["check_id"] for t in case.targets],
                 redefined_checks=R.names(red),
                 status=verdict, decision=(decision or {}).get("decision"),
                 created_at=json.loads((case.root / "case.json").read_text())["created_at"])
    print(f"[5/5] verdict: {verdict}  -> {case.root / 'proposal.md'}")
    return case, verdict
