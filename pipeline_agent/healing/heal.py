"""The full `heal` flow: case -> baseline -> agent -> validation -> proposal."""
from __future__ import annotations

import json
import shutil
import time
from pathlib import Path

import anyio


from . import agent as agent_mod
from .case import Case, assemble_case, sha256
from .checks import Ahead, at_once, can_wait, clean_trials, detection_failures, run_pipeline, slot
from .checks import trial as _trial
from . import redefined as R
from .proposals import (manifest_policy, render_proposal, unified_diff, update_index,
                        changed_files)
from .settings import Settings
from . import triage as T
from ..runtime import quarantine as Q
from .verdict import (BASIS_KEY, CLOCK_KEY, COLUMN_KEY, CONTAIN_KEY, CONTAINS, FIX, IDENTIFIER_KEY, SHARED_KEY, WHOLE_KEY,
                      carry_contained, DECISIONS, ESCALATED, FAILED, FAIL, NO_CHANGE, PASS, POLICY, READY, SKIPPED,
                      decide, excused_targets, merge_detection, select_targets, table_rows)


def shared_proof(settings: Settings, case: Case, old: Path, new: Path, run_pipeline) -> dict:
    """{pipeline: {"ok", "why", "sources"}} for every OTHER pipeline that reads a shared source whose
    declaration the proposal changed: it is built on the whole data root with the shared file as it
    is and as proposed (in the test area), and its destination table must be the same."""
    import yaml

    from ..contracts import shared as SH
    from .checks import trial
    a, b = (yaml.safe_load(p.read_text()) or {} for p in (old, new))
    decl = lambda d: {str(s["id"]): s for s in (d.get("sources") or []) if isinstance(s, dict) and s.get("id")}  # noqa: E731
    da, db = decl(a), decl(b)
    changed = {sid for sid in set(da) | set(db) if da.get(sid) != db.get(sid)}
    live_contracts = settings.live_path(case.contract_rel).parent
    out = {}
    for c in sorted(live_contracts.glob("*.yaml")):
        other = c.stem
        if other == case.pipeline_id:
            continue
        raw = yaml.safe_load(c.read_text()) or {}
        reads = sorted(set(SH.references(raw)) & changed)
        if not reads:
            continue
        built = {}
        for tag, shared in (("before", old), ("after", new)):
            root = case.work / "shared_proof" / other / tag
            shutil.rmtree(root, ignore_errors=True)
            shutil.copytree(settings.live_path(f"pipelines/{other}"), root / "pipelines" / other,
                            ignore=shutil.ignore_patterns("__pycache__"))
            (root / "contracts").mkdir(parents=True)
            shutil.copy2(c, root / "contracts" / c.name)
            SH.path(root / "contracts").parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(shared, SH.path(root / "contracts"))
            # on the whole data root: the case's slice holds only the incident's period, and a reader
            # breaks on the files from before the change as much as on the new ones
            res = run_pipeline(settings, root, other, case.steps, settings.data_root, case.work, f"shared_{other}_{tag}")
            built[tag] = res
        table, ignore = T.destination(c)
        ok_before = all(v == PASS for k, v in built["before"]["results"].items() if k.startswith("step:"))
        ok_after = all(v == PASS for k, v in built["after"]["results"].items() if k.startswith("step:"))
        if not ok_after and ok_before:
            out[other] = {"ok": False, "sources": reads,
                          "why": "it fails with the proposed declaration: "
                                 + "; ".join(f"{k}: {v}" for k, v in list((built["after"].get("errors") or {}).items())[:2])}
            continue
        cmp_ = T.compare(trial(settings, case.work, f"shared_{other}_before"),
                         trial(settings, case.work, f"shared_{other}_after"), table, ignore)
        out[other] = {"ok": bool(cmp_.get("equal")), "sources": reads, "table": table, **cmp_,
                      "why": "the same table with and without the change" if cmp_.get("equal") else
                             f"its table {table} differs: {cmp_.get('why') or cmp_}"}
    return out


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


def _changed_live(settings: Settings, case: Case, before: dict, began: float) -> tuple:
    """(live files changed by nobody known, this case's own files changed by the system itself) since the
    session began. What an approval or a generated pipeline installed meanwhile is the system's doing, not the
    agent's; a file of another pipeline changed that way does not concern this fix."""
    from .. import installs as INS

    def look():
        changed = [k for k, v in _live_snapshot(settings, case).items() if before.get(k) != v]
        at = {k: str(k if Path(k).is_absolute() else settings.live_path(k)) for k in changed}
        ours = INS.ours(getattr(settings, "workspace_root", None), set(at.values()), began)
        return changed, at, ours
    changed, at, ours = look()
    if changed and any(at[k] not in ours for k in changed):       # an install may be half-way: its record comes last
        time.sleep(2)
        changed, at, ours = look()
    return [k for k in changed if at[k] not in ours], [k for k in changed if at[k] in ours and k in case.live_files]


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


def run_baseline(settings: Settings, case: Case, early=None, ahead: Ahead | None = None) -> dict | None:
    """Step 2: unpatched pipeline on the case data + detection checks, and the control.

    ``early``: asked with the unpatched run's result as soon as that run has ended. When it answers
    True the case ends there without the agent (triage: no change needed), and the control, which
    only a validation reads, is not needed: it is ended if it was started, never started otherwise,
    and None is returned. ``ahead``: the loads started ahead of need for this case (the triage's
    counterfactual): the control then lets them go first."""
    # CONTROL: same scope minus the incident's own files. Whatever fails here is an
    # artifact of the case being a partial slice, not of the incident or the patch.
    control_root = case.work / "control_root"
    shutil.rmtree(control_root, ignore_errors=True)
    shutil.copytree(case.scoped_root, control_root)
    for f in case.affected_files:
        (control_root / f.split("#", 1)[0]).unlink(missing_ok=True)
    # the two loads read different folders and load different scopes: neither needs the other's result
    ahead = ahead or Ahead(settings, run_pipeline)
    control = (settings, case.originals, case.pipeline_id, case.steps, control_root, case.work, "control")
    ahead.start(*control, later=ahead.started("counterfactual"))
    try:
        res = run_pipeline(settings, case.originals, case.pipeline_id, case.steps,
                           case.scoped_root, case.work, "baseline")
        if early is not None and early(res):
            ahead.drop("control")
            return None
        ctl = ahead.run(*control)
    except BaseException:
        ahead.drop("control")
        raise
    det = detection_failures(settings, case.originals / case.contract_rel, case.day)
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
                "detection_failing": sorted(det), "output": output_checks(settings, case, "baseline"),
                "control": ctl["results"], "control_mode": control_mode,
                "scope_artifacts": sorted(k for k, v in ctl["results"].items() if v == FAIL)}
    (case.root / "baseline.json").write_text(json.dumps(baseline, indent=1))
    (case.staging / "case" / "baseline.json").write_text(json.dumps(baseline, indent=1))
    return baseline


def full_load(settings: Settings, case: Case, stop=None):
    """The proposed pipeline loaded from ALL the files into the proposal's ``preview`` scope of the
    test area and compared with the table in live (generation/validate.py). Its report."""
    from ..generation.validate import validate_staged
    stage = case.work / "preview_staging"
    with slot(settings, stop):
        shutil.rmtree(stage, ignore_errors=True)
        try:
            shutil.copytree(case.staging / "pipelines" / case.pipeline_id, stage / "pipelines" / case.pipeline_id,
                            ignore=shutil.ignore_patterns("__pycache__"))
            shutil.copytree(case.staging / "contracts", stage / "contracts")
            contracts = settings.contracts_dir or settings.live_path(case.contract_rel).parent
            return validate_staged(stage, case.pipeline_id, contracts, settings.data_root, settings.restricted_files,
                                   warehouse=settings.warehouse_db, replacing=case.pipeline_id,
                                   python=settings.python, trial=_trial(settings, case.work, "preview"), stop=stop)
        finally:
            shutil.rmtree(stage, ignore_errors=True)


class FullLoadAhead:
    """The load of all files started while the proposal is still being validated. It reads the
    staged files the validation reads and loads its own scope, so it needs nothing the validation
    produces; only whether its result is USED depends on the verdict. A proposal that is not ready
    for approval drops it: the load is ended and its scope is removed with the proposal's others."""

    def __init__(self, settings: Settings, case: Case, later: bool = False):
        import contextlib
        import threading
        self.stop, self.box = threading.Event(), {}

        def go():
            try:
                # ``later``: the validation starts two loads of its own, which take their places first
                with (can_wait() if later else contextlib.nullcontext()):
                    self.box["report"] = full_load(settings, case, self.stop)
            except BaseException as e:                        # noqa: BLE001  (raised where the result is asked)
                self.box["error"] = e
        self.thread = threading.Thread(target=go, name="test-load-all-files", daemon=True)
        self.thread.start()

    def result(self):
        self.thread.join()
        if "error" in self.box:
            raise self.box["error"]
        return self.box["report"]

    def drop(self) -> None:
        self.stop.set()
        self.thread.join()


def test_area_evidence(settings: Settings, case: Case, verdict: str, full: FullLoadAhead | None = None) -> list:
    """What this proposal did in the workspace's test area, in plain sentences: the test loads it
    ran there, and (for a proposal a person can approve) the proposed pipeline loaded from ALL the
    files, compared with the table in live. Nothing here writes to live. [] outside a workspace."""
    if not case.runtime or not getattr(settings, "workspace_root", None):
        return []
    from ..runtime.storage import open_storage
    try:
        table, _ = T.destination(case.originals / case.contract_rel)
    except (OSError, KeyError, TypeError):
        return []
    lines = ["Every test load of this proposal ran in the workspace's test area, each in its own scope; "
             "nothing was written to the live area."]
    said = []
    for tag, what in (("baseline", "the pipeline as it is"), ("patched", "the proposed pipeline")):
        try:
            info = open_storage(_trial(settings, case.work, tag)).info(table)
        except Exception:                                     # noqa: BLE001  (evidence, not a gate)
            info = None
        said.append(f"{what} loaded {info['rows']:,} row(s)" if info else f"{what} loaded no table")
    lines.append(f"On the incident's files (other incidents' files left out): {said[0]}; {said[1]}.")
    if verdict != READY:
        if full is not None:
            full.drop()                   # started beside the validation; nobody can approve this proposal
        return lines
    try:
        rep = full.result() if full is not None else full_load(settings, case)
    except Exception as ex:                                   # noqa: BLE001
        lines.append(f"The proposed pipeline could not be loaded from all the files in the test area "
                     f"({type(ex).__name__}: {str(ex)[:200]}).")
        return lines
    if rep.compare:
        lines.append("The proposed pipeline was then loaded from ALL the files, as live would be loaded after "
                     "approval. " + rep.compare["text"])
        (case.root / "preview_compare.json").write_text(json.dumps(rep.compare, indent=1, default=str))
    if not rep.ok:
        lines.append("That full test load did not pass (" + "; ".join(rep.errors[:3])[:400] + "). Approving runs the "
                     "same load again and refuses the change while it fails.")
    else:
        lines.append("Approving applies the change and loads live through the normal path; live is then compared "
                     "with this test table, and the test area is cleaned. Rejecting cleans the test area and "
                     "leaves live exactly as it is.")
    return lines


def output_checks(settings: Settings, case: Case, tag: str) -> dict:
    """{output:<source>:<check>: pass|fail}: each target finding re-evaluated on the destination
    table of run `tag` (only where its row rule can be evaluated on that table)."""
    if not case.runtime:
        return {}
    try:
        table, _ = T.destination(case.originals / case.contract_rel)
    except (OSError, KeyError, TypeError):
        return {}
    tokens = tuple(settings.detection_config()["nulls"]["null_tokens"])
    out = {}
    for t in case.targets or [case.incident]:
        st = T.output_status(t, _trial(settings, case.work, tag), table, tokens, parent_keys=_parent_keys(settings, case, t))
        if st is not None:
            out[f"output:{t['source_id']}:{t['check_id']}"] = st
    return out


def _parent_keys(settings: Settings, case: Case, incident: dict):
    """The keys of the parent(s) an orphan finding names, read as detection reads them for the
    case's day (None when it is not an orphan finding, or the parents cannot be read reliably)."""
    cid = str(incident.get("check_id") or "")
    if not cid.startswith("referential.orphan:") or "->" not in cid:
        return None
    try:
        from ..detection.checks import referential as R
        from ..detection.checks.context import Context
        from ..detection.manifest import load_manifests, sources_by_id
        cfg = settings.detection_config()
        specs = sources_by_id(load_manifests(settings.contracts_dir or settings.repo_root / "manifests", cfg))
        child = specs[incident["source_id"]]
        ctx = Context(settings.data_root, settings.warehouse_db, cfg)
        keys = set()
        for part in cid.split("->", 1)[1].split("|"):
            sid, col = part.rsplit(".", 1)
            k, ok = R._parent_keys(specs[sid], col, case.day, ctx, ctx.cfg(child)["referential"])
            if not ok:
                return None
            keys |= k
        return keys or None
    except Exception:                                          # noqa: BLE001  (then the strict reading)
        return None


def contract_only(settings: Settings, case: Case) -> bool:
    return all(r == case.contract_rel for r in changed_files(settings, case.root))


def run_validation(settings: Settings, case: Case, baseline: dict, decision: str = "FIX",
                   basis: dict | None = None) -> dict:
    """Step 4: same checks on the staged (patched) copy; decide the verdict.

    The targets are the checks failing at baseline; when nothing was failing, the incident's own
    finding re-evaluated on the destination the PATCHED pipeline builds (output:*). A CONTAIN or
    CONTAIN_PENDING proposal must also prove that exactly the rows the findings select are set
    aside and nothing else changed (contain:* / contain_pending:*), a contract that marks a column
    optional that nothing uses it (optional:*), and a FIX for a finding about cell values that the
    delivery itself states the basis of the change (``basis``, from the agent's decision; fix:*)."""
    ahead = Ahead(settings, run_pipeline)
    contain_plan = None
    if decision in CONTAINS and case.runtime and contract_only(settings, case):
        # what the proof compares the patched table with is fixed by the findings, not by the patched
        # load: the unpatched pipeline without the selected rows. It can load while the patched one does
        contain_plan = T.containment_plan(settings, case)
        if contain_plan["plan"] is not None:
            ahead.start(settings, case.originals, case.pipeline_id, case.steps, case.scoped_root, case.work,
                        "without_rows", rewrite=contain_plan["plan"])
    try:
        return _validation(settings, case, baseline, decision, basis, ahead)
    finally:
        ahead.drop()                     # nothing of this proposal is still loading when its verdict is used


def _validation(settings: Settings, case: Case, baseline: dict, decision: str, basis: dict | None,
                ahead: Ahead) -> dict:
    res = ahead.run(settings, case.staging, case.pipeline_id, case.steps,
                    case.scoped_root, case.work, "patched")
    mrel = case.contract_rel
    after_failing = detection_failures(
        settings, (case.staging if (case.staging / mrel).exists() else case.originals) / mrel,
        case.day)
    db, da = merge_detection(baseline["pipeline"], after_failing, set(baseline["detection_failing"]))
    before, after = {**baseline["pipeline"], **db}, {**res["results"], **da}
    ob = dict(baseline.get("output") or {})
    oa = output_checks(settings, case, "patched") if res["results"].get("step:load") == PASS else {}
    for k, v in ob.items():
        if v == FAIL:
            before[k], after[k] = FAIL, oa.get(k, FAIL)
            if after[k] == PASS and f"detect:{k[len('output:'):]}" in after:
                # the damage is in the source file and no longer in what the pipeline produces
                before.pop(f"detect:{k[len('output:'):]}"), after.pop(f"detect:{k[len('output:'):]}")
    proofs = {}
    if decision in CONTAINS and case.runtime:
        key = CONTAIN_KEY[decision]
        if res["results"].get("step:load") != PASS:
            before[key], after[key] = FAIL, SKIPPED
        elif not contract_only(settings, case):
            before[key], after[key] = FAIL, FAIL
            proofs["containment"] = {"ok": False, "why": f"a {decision} proposal changes the contract only"}
        else:
            proofs["containment"] = T.containment_proof(settings, case, ahead.run)
            before[key], after[key] = FAIL, PASS if proofs["containment"]["ok"] else FAIL
            carry_contained(before, after, f"validate:{Q.BLOCK}:", proofs["containment"]["ok"])
            if proofs["containment"]["ok"]:
                # the contained rows stay in the source file: the finding on the file is expected
                for k in case.detection_keys:
                    before.pop(k, None), after.pop(k, None)
    if decision == FIX and case.runtime:
        proofs["basis"] = T.basis_proof(settings, case, basis)
        if proofs["basis"] is None:
            proofs.pop("basis")
        else:
            before[BASIS_KEY], after[BASIS_KEY] = PASS, PASS if proofs["basis"]["ok"] else FAIL
    if case.runtime and T.added_optional(case) and res["results"].get("step:load") == PASS:
        proofs["optional"] = T.optional_proof(settings, case, ahead.run)
        for name, p in proofs["optional"].items():
            before[f"optional:{name}:unused"], after[f"optional:{name}:unused"] = PASS, PASS if p["ok"] else FAIL
    if decision == FIX and case.runtime and res["results"].get("step:load") == PASS:
        proofs["column"] = T.column_proof(settings, case, ahead.run)
        if not proofs["column"]:
            proofs.pop("column")
        for name, p in (proofs.get("column") or {}).items():
            before[f"{COLUMN_KEY}:{name}"], after[f"{COLUMN_KEY}:{name}"] = FAIL, PASS if p["ok"] else FAIL
    if decision == FIX and case.runtime:
        proofs["identifier"] = T.identifier_proof(settings, case, ahead.run)
        if not proofs["identifier"]:
            proofs.pop("identifier")
        for sid, p in (proofs.get("identifier") or {}).items():
            before[f"{IDENTIFIER_KEY}:{sid}"], after[f"{IDENTIFIER_KEY}:{sid}"] = FAIL, PASS if p["ok"] else FAIL
    from ..contracts import shared as SH
    sh_new, sh_old = SH.path((case.staging / mrel).parent), SH.path((case.originals / mrel).parent)
    if sh_old.is_file() or sh_new.is_file():
        # a shared source is read by other pipelines too: a proposal for one pipeline cannot change it,
        # unless a person asked for the treatment that needs it; then every other pipeline that reads a
        # changed declaration must build the same table with it as without it (proven here, approved once)
        same = sh_old.is_file() and sh_new.is_file() and sh_old.read_bytes() == sh_new.read_bytes()
        allowed = SH.path(Path(mrel).parent).as_posix() in case.live_files
        before[SHARED_KEY], after[SHARED_KEY] = PASS, PASS if same or allowed else FAIL
        if not same and allowed and sh_new.is_file():
            proofs["shared"] = shared_proof(settings, case, sh_old, sh_new, ahead.run)
            for other, p in proofs["shared"].items():
                key = f"shared:{other}:table_unchanged"
                before[key], after[key] = PASS, PASS if p["ok"] else FAIL
    pol = manifest_policy(case.root, case.pipeline_id, mrel)
    pol_status = pol.pop("policy:manifest_versioned")
    before["policy:manifest_versioned"], after["policy:manifest_versioned"] = PASS, pol_status
    clock = own_clock_only(case)
    if clock:
        from ..dbt import ownclock as OC
        before[CLOCK_KEY] = FAIL if OC.in_folder(case.originals / "pipelines" / case.pipeline_id) else PASS
        after[CLOCK_KEY] = FAIL if OC.in_folder(case.staging / "pipelines" / case.pipeline_id) else PASS
    model_rules = dbt_model_rules(case)
    if model_rules is not None:          # what applying refuses is refused here first (brief T2)
        before[MODEL_RULES_KEY], after[MODEL_RULES_KEY] = PASS, FAIL if model_rules else PASS
    # A check the patch itself redefined never counts as evidence that the fix worked.
    red = redefined_by(case)
    non_evidence = R.non_evidence(red, set(before) | set(after))
    targets = select_targets(before, case.detection_keys)
    if decision in CONTAINS and CONTAIN_KEY[decision] in before and CONTAIN_KEY[decision] not in targets:
        targets = sorted(targets + [CONTAIN_KEY[decision]])
    targets = sorted(set(targets) | {k for k in before if k.startswith((IDENTIFIER_KEY, CLOCK_KEY))})
    # a pipeline without the runtime has no load of all the files to prove it on: it keeps the earlier
    # rule (``excuse_targets`` below, when its source had to be emptied for the control)
    excused = excused_targets(targets, after, baseline.get("scope_artifacts", [])) if case.runtime else []
    if excused:
        targets = [k for k in targets if k not in excused]
        if not targets:                    # only the finding itself is left to prove it by
            targets = select_targets({k: v for k, v in before.items() if k not in excused}, case.detection_keys)
    d = decide(before, after, targets, baseline.get("scope_artifacts", []),
               excuse_targets=baseline.get("control_mode") in ("emptied_source", "reduced_source"),
               non_evidence=non_evidence)
    if pol_status != PASS:
        d["verdict"] = FAILED
        d["regressions"] = sorted(d["regressions"] + ["policy:manifest_versioned"])
    if model_rules:
        d["verdict"] = FAILED
        d["regressions"] = sorted(d["regressions"] + [MODEL_RULES_KEY])
        d["model_rules"] = model_rules
    out = {**d, "rows": table_rows(before, after, d["target_keys"], baseline.get("scope_artifacts", []), non_evidence),
           "excused": excused, "needs_whole": bool(excused) or clock or bool(proofs.get("identifier")),
           "before": before, "after": after, "redefined": red, "non_evidence": sorted(non_evidence),
           "proofs": proofs,
           "checks_after": [{k: c.get(k) for k in ("check_id", "check_type", "passed", "rows_checked", "failing_rows",
                                                   "message")} for c in res.get("checks") or []],
           "errors_after": res["errors"], "errors_before": baseline["errors"]}
    (case.root / "validation.json").write_text(json.dumps(out, indent=1))
    return out


def whole_proof(settings: Settings, case: Case, validation: dict, full: "FullLoadAhead | None") -> dict:
    """What the trial slice could not show, on all the files: the proposed pipeline loads them and
    passes every one of its checks. Asked for when the verdict set a check aside because it fails on
    the slice without the fault too, or when the fix changed what identifies a row. The result is
    added to the validation; a failure makes the verdict FAILED."""
    if full is None and getattr(settings, "workspace_root", None):
        full = FullLoadAhead(settings, case)
        validation["_full"] = full
    if full is not None:
        rep = full.result()
        ok, bad = rep.ok, rep.errors[:3]
    else:
        res = run_pipeline(settings, case.staging, case.pipeline_id, case.steps, settings.data_root, case.work, "whole")
        ok = T.all_pass(res["results"])
        bad = [f"{k}: {res['errors'].get(k, v)}" for k, v in res["results"].items() if v != PASS][:3]
    rec = {"ok": ok, "excused": validation.get("excused") or [],
           "why": "loaded from all the files, every check passes" if ok else
                  "loaded from all the files, it does not pass: " + "; ".join(map(str, bad))[:600]}
    validation["proofs"]["whole"] = rec
    validation["before"][WHOLE_KEY], validation["after"][WHOLE_KEY] = FAIL, PASS if ok else FAIL
    validation["rows"].append((WHOLE_KEY, FAIL, PASS if ok else FAIL, "TARGET"))
    validation["target_keys"] = [*validation["target_keys"], WHOLE_KEY]
    if not ok:
        validation["verdict"], validation["target_resolved"] = FAILED, False
        validation["unresolved_targets"] = [*validation["unresolved_targets"], WHOLE_KEY]
    return rec


def own_clock_only(case: Case) -> bool:
    """Is this case the finding that a model reads the warehouse's own clock, and nothing else?"""
    from ..dbt import ownclock as OC
    return case.dbt and all(t["check_id"] == OC.CHECK for t in case.targets or [case.incident])


MODEL_RULES_KEY = "policy:dbt_model_rules"


def dbt_model_rules(case: Case) -> list | None:
    """The rules a dbt pipeline's models and custom checks must follow, on the staged patch: the
    same rules applying a proposal checks (generation/dbt_rules.py), so a proposal that applying
    would refuse never reaches a person as ready. None for a Python pipeline."""
    from ..contracts import kinds as K
    from ..contracts import shared as SH
    from ..generation import dbt_rules as DR
    cpath = (case.staging if (case.staging / case.contract_rel).exists() else case.originals) / case.contract_rel
    try:
        raw = SH.load(cpath)
    except Exception:                                          # noqa: BLE001  (the contract policy says it)
        return None
    if not K.is_dbt(raw):
        return None
    root = case.staging if (case.staging / "pipelines" / case.pipeline_id).exists() else case.originals
    return [str(e) for e in DR.rules(root, case.pipeline_id, raw)]


def redefined_by(case: Case) -> dict:
    """Every check definition the staged patch changed (healing/redefined.py)."""
    return R.redefined(case.originals, case.staging, case.pipeline_id, case.contract_rel,
                       [r for r in case.live_files if r.endswith(".py")])


def triage_dir(settings: Settings):
    """Triage evidence is a record like a proposal's: kept with the tracked proposal records."""
    return (settings.records_dir or settings.proposals_dir) / "_triage"


def record_triage(settings: Settings, case: Case, rec: dict) -> None:
    """The triage evidence, one file per incident (the dashboard shows it on the incident)."""
    import datetime as dt
    d = triage_dir(settings)
    d.mkdir(parents=True, exist_ok=True)
    for t in case.targets or [case.incident]:
        (d / f"{t['incident_id']}.json").write_text(json.dumps(
            {**rec, "incident_id": t["incident_id"], "occurrence": t.get("occurrence"),
             "pipeline_id": case.pipeline_id, "period": t["period"], "day": case.day.isoformat(),
             "at": dt.datetime.now().isoformat(timespec="seconds")}, indent=1, default=str))


def run_heal(settings: Settings, incident_id, agent_fn=None, on_case=None, agent: bool = True,
             policy_quarantine: dict | None = None) -> tuple[Case, str]:
    """Run the whole flow for one incident, or for every incident of one group and pipeline (a list
    of ids: all of them are the heal's targets). `agent_fn(settings, case)` is injectable (tests use
    a fake); `on_case(case)` is called as soon as the proposal folder exists.

    Triage comes first (healing/triage.py): when the unpatched pipeline provably builds the same
    table with and without the deviation, the result is NO_CHANGE_NEEDED and no agent runs and no
    proposal is kept. ``agent=False`` (workspace policy: this check goes to a human) stops after
    triage with ESCALATED_BY_POLICY.

    ``policy_quarantine`` ({incident id: largest share}): the workspace's treatment policy says to
    set the affected rows aside. No agent runs: the rule each finding points at is written into the
    staged contract (healing/policy_rule.py) and validated like any containment; triage is kept as
    evidence and does not end the heal."""
    if policy_quarantine:
        from .policy_rule import stage_rules
        agent, agent_fn = True, (lambda s, c: stage_rules(s, c, policy_quarantine))
    from .. import timeline as TL
    with TL.span("heal: case assembled"):
        case = assemble_case(settings, incident_id)
    incident_id = case.incident["incident_id"]
    if on_case:
        on_case(case)
    print(f"[1/5] case assembled: {case.proposal_id}  ({case.pipeline_id}, "
          f"{', '.join(t['check_id'] for t in case.targets)})")
    can_triage = case.runtime and T.triageable(case.targets or [case.incident])
    if not agent and not can_triage:
        record_triage(settings, case, {"outcome": "not_triaged", "why": "no counterfactual read exists"})
        shutil.rmtree(case.root, ignore_errors=True)
        clean_trials(settings, case.proposal_id)
        print(f"[5/5] verdict: {POLICY} (no triage possible, no agent by policy)")
        return case, POLICY
    reported = any((t.get("check_family") or "") == "person" for t in (case.targets or [case.incident]))
    instructed = bool(policy_quarantine) or any(t.get("instruction") for t in (case.targets or [case.incident]))
    ahead, triaged = Ahead(settings, run_pipeline), {}
    if case.runtime and can_triage and not reported:
        # what the triage compares the unpatched table with is fixed by the findings: the unpatched
        # pipeline's read without the deviation. It can load while the unpatched run does
        ahead.start(settings, case.originals, case.pipeline_id, case.steps, case.scoped_root, case.work,
                    "counterfactual", rewrite=T.plan_file(case))

    def early(res: dict) -> bool:
        """The triage, as soon as the unpatched run has ended: True when the case ends with it."""
        failing = [k for k, v in res["results"].items() if v == FAIL]
        print(f"[2/5] baseline: failing={failing}  errors={res['errors']}")
        if reported or not case.runtime:
            return False
        with TL.span("heal: triage") as note:
            triaged["rec"] = T.triage(settings, case, {"pipeline": res["results"]}, ahead.run,
                                       same_so_far=lambda: ahead.drop("control"))
            note["outcome"] = triaged["rec"]["outcome"]
        ahead.drop("counterfactual")                # not asked for (the unpatched run did not pass): ended
        return (triaged["rec"]["outcome"] == "no_change" and not instructed) or not agent

    try:
        with TL.span("heal: baseline and control"):
            baseline = run_baseline(settings, case, early, ahead)
    finally:
        ahead.drop()
    if baseline is None:
        rec = triaged["rec"]
        record_triage(settings, case, rec)
        print(f"[triage] {rec['outcome']}: {rec['why']}")
        verdict = NO_CHANGE if rec["outcome"] == "no_change" else POLICY
        shutil.rmtree(case.root, ignore_errors=True)        # no agent, no proposal
        clean_trials(settings, case.proposal_id)
        print(f"[5/5] verdict: {verdict}")
        return case, verdict
    if reported:
        # reported by a person: triage does not apply (no check fired, and only a person closes it)
        (case.staging / "case" / "triage.json").write_text(json.dumps(
            {"outcome": "not_triaged", "why": "the incident was reported by a person: triage does not apply"}, indent=1))
        if not agent:
            shutil.rmtree(case.root, ignore_errors=True)
            clean_trials(settings, case.proposal_id)
            print(f"[5/5] verdict: {POLICY} (reported by a person, no agent by policy)")
            return case, POLICY
    elif case.runtime:
        rec = triaged["rec"]
        record_triage(settings, case, rec)
        print(f"[triage] {rec['outcome']}: {rec['why']}")
        (case.staging / "case" / "triage.json").write_text(json.dumps(rec, indent=1, default=str))

    before_snap, began = _live_snapshot(settings, case), time.time()
    agent_fn = agent_fn or (lambda s, c: anyio.run(agent_mod.run_agent, s, c))
    print("[3/5] agent session ...")
    session = None
    if own_clock_only(case):                    # one word for another: no agent is needed for it
        from ..dbt import ownclock as OC
        session = OC.fix(settings, case)
    if session is None:
        with TL.span("heal: agent session"):
            session = agent_fn(settings, case)
    violations, meanwhile = _changed_live(settings, case, before_snap, began)

    decision = agent_mod.read_decision(case)
    diag_path = case.staging / "agent_out" / "diagnosis.md"
    diagnosis = diag_path.read_text() if diag_path.exists() else ""
    diff = unified_diff(settings, case.root)
    notes, validation, full = [], None, None

    if violations:
        verdict = FAILED
        notes.append(f"INTEGRITY VIOLATION: live files changed during the agent session: {violations}")
        (case.root / "validation.json").write_text(json.dumps({"skipped": "live files changed"}))
    elif meanwhile:
        verdict = FAILED
        notes.append("This pipeline itself was changed by an approval while the fix was being worked on, so the fix was made for "
                     f"an earlier version of it: {', '.join(meanwhile)}. Nothing of it is used.")
        (case.root / "validation.json").write_text(json.dumps({"skipped": "changed meanwhile"}))
    elif not session.get("ok") or decision is None:
        verdict = FAILED
        notes.append(f"Agent session produced no decision ({session.get('error') or 'no decision.json'}).")
    elif decision.get("decision") not in DECISIONS:
        verdict = FAILED
        notes.append(f"Unknown decision {decision.get('decision')!r} (one of {', '.join(DECISIONS)}).")
    elif decision["decision"] == "ESCALATE":
        verdict = ESCALATED
        if changed_files(settings, case.root):
            verdict = FAILED
            notes.append("Agent chose ESCALATE but also modified staged files.")
        (case.root / "validation.json").write_text(json.dumps({"skipped": "escalated"}))
        print("[4/5] validation skipped (ESCALATED)")
    elif decision["decision"] == "NO_CHANGE":
        # a valid, recorded outcome, never a staged fix: it needs an unpatched pipeline that passes
        (case.root / "validation.json").write_text(json.dumps({"skipped": "no change proposed"}))
        if changed_files(settings, case.root):
            verdict = FAILED
            notes.append("Agent chose NO_CHANGE but also modified staged files.")
        elif not T.all_pass(baseline["pipeline"]):
            verdict = FAILED
            notes.append("Agent chose NO_CHANGE but the unpatched pipeline does not pass on the incident's data: "
                         + ", ".join(sorted(k for k, v in baseline["pipeline"].items() if v != PASS)[:6]))
        else:
            verdict = NO_CHANGE
            notes.append("The agent found nothing to change: the unpatched pipeline passes every phase and "
                         "check on the incident's data. Its reasoning is the diagnosis below.")
        print(f"[4/5] no change proposed ({verdict})")
    else:
        print("[4/5] validating patched pipeline ...")
        if (at_once(settings) > 1 and case.runtime and getattr(settings, "workspace_root", None)
                and diff.strip()):
            full = FullLoadAhead(settings, case, later=decision["decision"] in CONTAINS)
        try:
            with TL.span("heal: validation", decision=decision["decision"]):
                validation = run_validation(settings, case, baseline, decision["decision"], decision.get("basis"))
            if validation["verdict"] == READY and validation.get("needs_whole"):
                with TL.span("heal: the whole data"):
                    whole_proof(settings, case, validation, full)
                    full = validation.pop("_full", full)
                (case.root / "validation.json").write_text(json.dumps(validation, indent=1))
        except BaseException:
            if full is not None:
                full.drop()
            raise
        verdict = validation["verdict"]
        if not diff.strip():                    # an empty diff is never ready for approval
            verdict = FAILED
            notes.append(f"Agent said {decision['decision']} but staged files are identical to live.")
    red = (validation or {}).get("redefined") or (redefined_by(case) if diff.strip() else {})
    with TL.span("heal: test-area evidence (load of all files, compared with live)"):
        area = test_area_evidence(settings, case, verdict, full)
    if full is not None:
        full.drop()                       # ended, whatever became of it, before the proposal's scopes are judged
    proposal = render_proposal(case, verdict, decision, diagnosis, diff, validation, notes, red, test_area=area)
    (case.root / "proposal.md").write_text(proposal)
    if verdict != READY:                        # nothing here can be approved: its tries are over
        clean_trials(settings, case.proposal_id)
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
