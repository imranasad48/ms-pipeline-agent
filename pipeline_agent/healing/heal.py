"""The full `heal` flow: case -> baseline -> agent -> validation -> proposal."""
from __future__ import annotations

import json
import shutil
import time
from pathlib import Path

import anyio


from . import agent as agent_mod
from .case import adopt_new, content, Case, _OneOf, assemble_case, contract_rel, is_runtime, load_incident, readers, sha256
from .checks import Ahead, at_once, can_wait, clean_trials, detection_failures, run_pipeline, slot, together
from .checks import trial as _trial
from . import redefined as R
from .proposals import (manifest_policy, render_proposal, unified_diff, update_index,
                        changed_files)
from .settings import Settings
from . import claims as CL
from . import owner_says as OW
from . import source_change as SC
from . import asbefore as AB
from . import consequences as CQ
from . import judge as JD
from . import refused as RF
from . import reviewer as RV
from . import tried as TR
from . import triage as T
from ..runtime import quarantine as Q
from .verdict import (BASIS_KEY, BUSINESS_EVENT, CLOCK_KEY, COLUMN_KEY, CONTAIN_KEY, CONTAINS, DECLARED_KEY, FIX, IDENTIFIER_KEY, SHARED_KEY, WHOLE_KEY,
                      carry_contained, DECISIONS, ESCALATED, FAILED, FAIL, NO_CHANGE, PASS, POLICY, READY, SKIPPED, TRIED,
                      decide, excused_targets, merge_detection, select_targets, table_rows)


def for_each(settings: Settings, names, fn) -> dict:
    """{name: fn(name)}, in the order of ``names``. The tables of one source are proven each for itself, so their test
    loads run side by side, as many at a time as the settings allow (checks.slot)."""
    names = list(names)
    return dict(zip(names, together(settings, *[lambda n=n: fn(n) for n in names])))


def shared_proof(settings: Settings, case: Case, old: Path, new: Path, run_pipeline, claims: dict | None = None) -> dict:
    """{pipeline: {"ok", "why", "sources"}} for every OTHER pipeline that reads a shared source whose
    declaration the proposal changed: it is built on the whole data root with the shared file as it
    is and as proposed (in the test area), and its destination table must be the same, but for what the fix
    states it changes there (``claims``, healing/claims.py) or a person asked for.

    When it cannot be built as it is, because it too is stopped by the files the finding is about, there is
    no table to compare on all the files (brief X8, C2). Then the comparison is made on all the OTHER files,
    and with the proposed declaration it must not stop at the reading of the new ones any more. Whether its
    own checks then accept what the new files hold is said, and is that table's own finding."""
    import yaml

    from ..contracts import shared as SH
    from .checks import trial
    a, b = ((yaml.safe_load(p.read_text()) or {}) if p.is_file() else {} for p in (old, new))
    decl = lambda d: {str(s["id"]): s for s in (d.get("sources") or []) if isinstance(s, dict) and s.get("id")}  # noqa: E731
    da, db = decl(a), decl(b)
    changed = {sid for sid in set(da) | set(db) if da.get(sid) != db.get(sid)}
    live_contracts = settings.live_path(case.contract_rel).parent
    claims, wanted = claims or {}, CL.chosen(case)
    todo = {}
    for c in sorted(live_contracts.glob("*.yaml")):
        other = c.stem
        if other == case.pipeline_id:
            continue
        raw = yaml.safe_load(c.read_text()) or {}
        own = [r for r in case.live_files if r == f"contracts/{other}.yaml" or r.startswith(f"pipelines/{other}/")]
        own_changed = [r for r in own if (case.staging / r).read_bytes() != (case.originals / r).read_bytes()]
        reads = sorted(set(SH.references(raw)) & changed) or (
            [str(case.incident["source_id"])] if own_changed else [])
        if reads:
            todo[other] = (c, own_changed, reads)

    def built_with(other: str, tag: str, shared: Path) -> dict:
        c, own_changed, _reads = todo[other]
        root = case.work / "shared_proof" / other / tag
        shutil.rmtree(root, ignore_errors=True)
        shutil.copytree(settings.live_path(f"pipelines/{other}"), root / "pipelines" / other,
                        ignore=shutil.ignore_patterns("__pycache__"))
        (root / "contracts").mkdir(parents=True)
        shutil.copy2(c, root / "contracts" / c.name)
        SH.path(root / "contracts").parent.mkdir(parents=True, exist_ok=True)
        if shared.is_file():
            shutil.copy2(shared, SH.path(root / "contracts"))
        for r in own_changed if tag == "after" else []:               # its own part of the same change
            (root / r).parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(case.staging / r, root / r)
        # on the whole data root: the case's slice holds only the incident's period, and a reader
        # breaks on the files from before the change as much as on the new ones
        return run_pipeline(settings, root, other, case.steps, settings.data_root, case.work, f"shared_{other}_{tag}")

    def one(other: str) -> dict:
        c, own_changed, reads = todo[other]
        tags = (("before", old), ("after", new))
        built = dict(zip(("before", "after"), together(settings, *[lambda t=t, s=s: built_with(other, t, s) for t, s in tags])))
        table, ignore = T.destination(c)
        ok_before = all(v == PASS for k, v in built["before"]["results"].items() if k.startswith("step:"))
        ok_after = all(v == PASS for k, v in built["after"]["results"].items() if k.startswith("step:"))
        if not ok_after and ok_before:
            return {"ok": False, "sources": reads,
                    "why": "it fails with the proposed declaration: "
                           + "; ".join(f"{k}: {v}" for k, v in list((built["after"].get("errors") or {}).items())[:2])}
        if case.affected_files and (not ok_before or own_changed or SC.about(case)):   # files nothing read before make every table another one
            return {"sources": reads, "table": table,
                    **_shared_without(settings, case, other, table, ignore, built["after"], run_pipeline,
                                      claims.get(other), other in wanted)}
        if not ok_before:                                          # no file is what it is about: nothing to leave out
            return {"ok": False, "sources": reads, "why": "it does not load as it is either, so there is nothing to compare it with: "
                    + "; ".join(f"{k}: {v}" for k, v in list((built["before"].get("errors") or {}).items())[:2])}
        dbs = [trial(settings, case.work, f"shared_{other}_{t}") for t in ("before", "after")]
        claim = OW.claim_of(a, *dbs, table, ignore) if OW.claims(a := OW.asked(case)) else claims.get(other)
        return {"sources": reads, "table": table, **CL.against(*dbs, table, ignore, claim, other in wanted)}
    return for_each(settings, todo, one)


def files_without(settings: Settings, dest: Path, leave_out: set) -> Path:
    from ..generation.onemore import files_without as fw
    return fw(settings.data_root, dest, leave_out, settings.restricted_files)


def _shared_without(settings: Settings, case: Case, other: str, table: str, ignore, after: dict, run_pipeline,
                    claim: dict | None = None, chosen: bool = False) -> dict:
    from .checks import trial
    left = {f.split("#", 1)[0] for f in case.affected_files}
    root = files_without(settings, case.work / "shared_proof" / other / "files_before", left)
    res = for_each(settings, ("before", "after"), lambda tag: run_pipeline(
        settings, case.work / "shared_proof" / other / tag, other, case.steps, root, case.work, f"shared_{other}_{tag}_without"))
    shutil.rmtree(root, ignore_errors=True)
    on = f"on all the files but {', '.join(sorted(left)[:3])}, which the change is about"
    for tag, what in (("before", "as it is"), ("after", "with the proposed declaration")):
        bad = [f"{k}: {(res[tag].get('errors') or {}).get(k, v)}" for k, v in res[tag]["results"].items()
               if k.startswith("step:") and v != PASS]
        if bad:
            return {"ok": False, "why": f"{on}, it does not load {what}: " + "; ".join(bad)[:400]}
    cmp_ = CL.against(trial(settings, case.work, f"shared_{other}_before_without"),
                      trial(settings, case.work, f"shared_{other}_after_without"), table, ignore, claim, chosen)
    if not cmp_["ok"]:
        return {**cmp_, "why": f"{on}, {cmp_['why']}"}
    if after["results"].get("step:extract") != PASS:
        return {**cmp_, "ok": False, "why": "with the proposed declaration it still cannot read the new files: "
                                            + str((after.get("errors") or {}).get("step:extract", ""))[:300]}
    stops = {k: v for k, v in (after.get("errors") or {}).items()} if after["results"].get("step:load") != PASS else {}
    return {**cmp_, "ok": True, "loads_new_files": not stops,
            "why": f"{on}: {cmp_['why']}; with the change, "
                   + ("it loads the new files too" if not stops else
                      "it reads the new files but does not accept them yet, for a reason of its own ("
                      + "; ".join(f"{k}: {v}" for k, v in list(stops.items())[:2])[:300] + ")")}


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
    if not isinstance(case, _OneOf):
        (case.root / "baseline.json").write_text(json.dumps(baseline, indent=1))
        (case.staging / "case" / "baseline.json").write_text(json.dumps(baseline, indent=1))
    return baseline


def one_stage(staging: Path, pid: str, dest: Path) -> Path:
    """The staged files of one pipeline alone (a case may hold those of every table that reads the source)."""
    from ..contracts import shared as SH
    shutil.copytree(Path(staging) / "pipelines" / pid, Path(dest) / "pipelines" / pid,
                    ignore=shutil.ignore_patterns("__pycache__"))
    (Path(dest) / "contracts").mkdir(parents=True, exist_ok=True)
    shutil.copy2(Path(staging) / "contracts" / f"{pid}.yaml", Path(dest) / "contracts" / f"{pid}.yaml")
    SH.copy_into(Path(staging) / "contracts", Path(dest) / "contracts")
    return Path(dest)


def changed_shared(case: Case) -> set:
    """The shared sources whose declaration the staged patch changes, where this case may change one. The load
    of all the files then reads the proposed declaration; whether every other reader is proven is the verdict's
    to say, not this load's."""
    from ..contracts import shared as SH
    from .case import may_change_shared
    if not may_change_shared(case.targets or [case.incident]):
        return set()
    try:
        new, old = SH.declarations(case.staging / "contracts"), SH.declarations(case.originals / "contracts")
    except SH.SharedError:
        return set()
    return {sid for sid in new if sid in old and SH.comparable(new[sid]) != SH.comparable(old[sid])}


def full_load(settings: Settings, case: Case, stop=None, other: str | None = None):
    """The proposed pipeline loaded from ALL the files into the proposal's ``preview`` scope of the
    test area and compared with the table in live (generation/validate.py). Its report. ``other``: the same
    for another table that reads the source, in a scope of its own."""
    from ..generation.validate import validate_staged
    tag = f"preview_{other}" if other else "preview"
    case = case.of(other) if other else case
    stage = case.work / f"{tag}_staging"
    with slot(settings, stop):
        shutil.rmtree(stage, ignore_errors=True)
        try:
            one_stage(case.staging, case.pipeline_id, stage)
            contracts = settings.contracts_dir or settings.live_path(case.contract_rel).parent
            return validate_staged(stage, case.pipeline_id, contracts, settings.data_root, settings.restricted_files,
                                   warehouse=settings.warehouse_db, replacing=case.pipeline_id,
                                   python=settings.python, trial=_trial(settings, case.work, tag), stop=stop,
                                   shared_proven=changed_shared(case), one_more=True)
        finally:
            shutil.rmtree(stage, ignore_errors=True)


class FullLoadAhead:
    """The load of all files started while the proposal is still being validated. It reads the
    staged files the validation reads and loads its own scope, so it needs nothing the validation
    produces; only whether its result is USED depends on the verdict. A proposal that is not ready
    for approval drops it: the load is ended and its scope is removed with the proposal's others."""

    def __init__(self, settings: Settings, case: Case, later: bool = False, other: str | None = None):
        import contextlib
        import threading
        self.stop, self.box = threading.Event(), {}

        def go():
            try:
                # ``later``: the validation starts two loads of its own, which take their places first
                with (can_wait() if later else contextlib.nullcontext()):
                    self.box["report"] = full_load(settings, case, self.stop, **({"other": other} if other else {}))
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


def compare_others(settings: Settings, case: Case, ahead: dict | None = None) -> dict:
    """{pipeline: how its table would differ from the one in use} for every OTHER table that reads the source:
    a check says whether a rule holds, not whether the numbers are the ones somebody expects, so a person sees
    the rows and the figures of all of them before they approve (brief X9, A3). ``ahead``: the loads of them that were
    started while the change was still being looked at."""
    def one(other: str) -> dict:
        try:
            rep = ahead[other].result() if other in (ahead or {}) else full_load(settings, case, other=other)
            cmp_ = rep.compare or {"identical": False, "text": "It could not be compared with the table in use."}
            return {**cmp_, "ok": rep.ok, "why": "; ".join(map(str, rep.errors[:2]))[:400], **per_delivery(settings, case, cmp_)}
        except Exception as ex:                               # noqa: BLE001  (said, never left out)
            return {"ok": False, "identical": False, "why": f"{type(ex).__name__}: {str(ex)[:200]}",
                    "text": "It could not be loaded from all the files in the test area."}
    return for_each(settings, case.others, one)


def per_delivery(settings: Settings, case: Case, cmp_: dict) -> dict:
    """How many rows the delivery (or deliveries) this is about would bring, beside what one delivery brought so
    far: a file with another level of detail shows there although every check passes. {} when it cannot be said
    (the source does not come in one file after another, or nothing is added)."""
    from ..detection.manifest import load_manifest
    from ..detection.schedule import listing
    try:
        spec = next(s for s in load_manifest(case.originals / case.contract_rel, settings.detection_config()).sources
                    if s.source_id == case.incident["source_id"])
        if not spec.dated or spec.delivery != "incremental" or not cmp_.get("added") or not cmp_.get("live_rows"):
            return {}
        rels = [r for r, _ in listing(spec, settings.data_root, {})]
        mine = {f.split("#", 1)[0] for f in case.affected_files}
        since = min(mine, default="")
        fresh, old = [r for r in rels if r >= since], [r for r in rels if r < since]
        if not fresh or not old:
            return {}
        return {"per_delivery": {"new": len(fresh), "rows_new": cmp_["added"] / len(fresh), "old": len(old),
                                 "rows_old": cmp_["live_rows"] / len(old)}}
    except Exception:                                          # noqa: BLE001  (evidence, not a gate)
        return {}


def never(validation: dict) -> str:
    """Why no approval can lift what is wrong with this change ("" when a person may take it on themselves): a rule
    applying it would refuse, or an event of the real world that would be set aside."""
    if (validation.get("proofs") or {}).get("contract"):
        return "the changed contract is not a valid one: " + validation["proofs"]["contract"]["why"]
    if validation.get("model_rules"):
        return "it breaks a rule every pipeline follows: " + "; ".join(map(str, validation["model_rules"][:2]))
    a = (validation.get("proofs") or {}).get("added") or {}
    if (validation.get("proofs") or {}).get("placed") and a and not a.get("ok"):
        return f"with the new files added to the table in use it does not load: {a.get('why')}"
    c = (validation.get("proofs") or {}).get("containment") or {}
    return str(c.get("why") or "") if c.get("never") else ""


def every_table(settings: Settings, case: Case, validation: dict, full: "FullLoadAhead | None", ahead: dict | None = None) -> tuple:
    """(does every table the change reaches build, load all the files and pass its checks with it?, why not, the comparison
    of the other tables). It is what an approval does again before it installs, so a change for which it does not hold
    cannot be installed and is never offered. For one it holds for, a person sees the figures of every table and decides
    (brief AC, stage 4; AC2, stage 3)."""
    why = never(validation)
    if why or not case.runtime or not getattr(settings, "workspace_root", None):
        return False, why or "there is no test area to load all the files into", {}
    full = full or FullLoadAhead(settings, case)
    validation["_full"] = full
    try:
        rep = full.result()
    except Exception as ex:                                    # noqa: BLE001
        return False, f"it could not be loaded from all the files ({type(ex).__name__}: {str(ex)[:200]})", {}
    if not rep.ok:
        return False, "loaded from all the files it does not pass: " + "; ".join(map(str, rep.errors[:2]))[:500], {}
    others = compare_others(settings, case, ahead)
    own = {o for o, p in ((validation.get("proofs") or {}).get("tables") or {}).items() if p.get("left")}
    bad = [o for o, c in others.items() if not c.get("ok") and o not in own]
    if bad:
        return False, "; ".join(f"the table of {o}, which reads the same source, does not load with it: {others[o].get('why') or others[o].get('text')}"
                                for o in bad)[:500], others
    return True, "", others


def test_area_evidence(settings: Settings, case: Case, verdict: str, full: FullLoadAhead | None = None, others: dict | None = None) -> list:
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
    if verdict not in (READY, TRIED):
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
        first = {**rep.compare, "ok": rep.ok, **per_delivery(settings, case, rep.compare)}
        others = compare_others(settings, case) if others is None else others
        (case.root / "preview_compare.json").write_text(json.dumps({**first, "others": others}, indent=1, default=str))
        for other, c in others.items():
            lines.append(f"The table of {other}, which reads the same source: {c['text']}"
                         + ("" if c.get("ok") else " Its load of all the files did not pass: " + str(c.get("why") or "")[:300]))
    if not rep.ok:
        lines.append("That full test load did not pass (" + "; ".join(rep.errors[:3])[:400] + "). Approving runs the "
                     "same load again and refuses the change while it fails.")
    elif verdict == TRIED:
        lines.append("There is an objection to this change. It can be approved in the Engineer view only, by typing that it is approved "
                     "all the same; then it is applied and loaded like any other. Rejecting leaves live exactly as it is.")
    else:
        lines.append("Approving applies the change and loads live through the normal path; live is then compared "
                     "with this test table, and the test area is cleaned. Rejecting cleans the test area and "
                     "leaves live exactly as it is.")
    return lines


def consequences(settings: Settings, case: Case, others: dict | None) -> dict:
    """What the change does to the tables, in numbers ({} when it cannot be counted: the page says so)."""
    try:
        first = json.loads((case.root / "preview_compare.json").read_text())
    except (OSError, ValueError):
        first = {}
    try:
        return CQ.work_out(settings, case, first, others or first.get("others") or {})
    except Exception as ex:                                    # noqa: BLE001  (said on the page, not a gate)
        print(f"[consequences] could not be counted: {type(ex).__name__}: {str(ex)[:300]}")
        return {}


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
        st = T.output_status(t, _trial(settings, case.work, tag), table, tokens, parent_keys=_parent_keys(settings, case, t),
                             delivered=T.flagged_values(settings, case, t))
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
    rels = {contract_rel(p, case.runtime) for p in [case.pipeline_id, *case.others]}
    return all(r in rels for r in changed_files(settings, case.root) if r in case.live_files)


def run_validation(settings: Settings, case: Case, baseline: dict, decision: str = "FIX",
                   basis: dict | None = None, claims: dict | None = None, full=None) -> dict:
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
        return _validation(settings, case, baseline, decision, basis, ahead, claims, full)
    finally:
        ahead.drop()                     # nothing of this proposal is still loading when its verdict is used


def _validation(settings: Settings, case: Case, baseline: dict, decision: str, basis: dict | None,
                ahead: Ahead, claims: dict | None, full=None) -> dict:
    said, claims = claims is not None, claims or {}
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
            from . import context as CX
            real = "" if case.left_out else CX.contained_events(settings, case)      # named by a person: their decision
            proofs["containment"] = T.containment_proof(settings, case, ahead.run) if not real else {
                "ok": False, "why": real, "never": True}
            before[key], after[key] = FAIL, PASS if proofs["containment"]["ok"] else FAIL
            carry_contained(before, after, f"validate:{Q.BLOCK}:", proofs["containment"]["ok"])
            if proofs["containment"]["ok"]:
                # the contained rows stay in the source file: the finding on the file is expected
                for k in case.detection_keys:
                    before.pop(k, None), after.pop(k, None)
                if case.left_out:
                    from .leave_out import what_is_left
                    proofs["left_out"] = what_is_left(settings, case)
                    for x in proofs["left_out"]["stays"]:             # said with its count, and it stays a finding
                        k = f"output:{x['source_id']}:{x['check_id']}"
                        before.pop(k, None), after.pop(k, None)
    if decision == FIX and case.runtime:
        proofs["basis"] = T.basis_proof(settings, case, basis)
        if proofs["basis"] is not None and not proofs["basis"]["ok"] and res["results"].get("step:load") == PASS:
            proofs["basis"] = (T.values_left_alone(settings, case, ahead.run)
                               or ((T.values_still_there(settings, case, basis) or T.values_not_touched(case, basis))
                                   if baseline["pipeline"].get("step:load") != PASS else None) or proofs["basis"])
        if proofs["basis"] is None:
            proofs.pop("basis")
        else:
            before[BASIS_KEY], after[BASIS_KEY] = PASS, PASS if proofs["basis"]["ok"] else FAIL
        for (sid, cid), why in T.stays_proof(case, claims).items():      # still there after the change, and meant to be
            still = [k for k in (f"detect:{sid}:{cid}", f"output:{sid}:{cid}") if k in after and after[k] != PASS]
            for k in still:
                before.pop(k, None), after.pop(k)
            if still:
                before[f"{T.ANSWER_KEY}:{sid}:{cid}"], after[f"{T.ANSWER_KEY}:{sid}:{cid}"] = FAIL, PASS
                proofs.setdefault("stays", {})[f"{sid}:{cid}"] = {"ok": True, "why": why}
    if not isinstance(case, _OneOf):
        now = TR.after_state(settings, case, baseline, before, after)
        if now is not None:
            proofs["added"] = {"ok": not now["why"], "why": now["why"], "held": now["held"], "before": baseline["added"]["why"]}
    broken = SC.contract_errors(settings, case) if case.runtime else ""
    if broken:                               # nothing that reads the contract can be asked: that is the answer
        proofs["contract"] = {"ok": False, "why": broken}
        before[SC.CONTRACT], after[SC.CONTRACT] = PASS, FAIL
    if decision == FIX and case.runtime and settings.data_root is not None and not broken:
        if SC.about(case) or OW.asked(case):
            proofs["placed"] = SC.placed_proof(settings, case)
            for sid, p in proofs["placed"].items():
                before[SC.PLACED + sid], after[SC.PLACED + sid] = FAIL, PASS if p["ok"] else FAIL
        if a := OW.asked(case):                  # the owner's word is what makes it right: the contract has to say it, and no file may lose its place
            holds = OW.declaration((case.staging / mrel).parent, a["source"])[1] == OW.changed(OW.declaration((case.originals / mrel).parent, a["source"])[1], a)
            before[OW.KEY + a["source"]], after[OW.KEY + a["source"]] = FAIL, PASS if holds else FAIL
        if not isinstance(case, _OneOf):
            got = SC.mapping_proof(settings, case, SC.reasons(case))
            if got:
                proofs["mapped"] = got
            for name, p in got.items():
                before[SC.MAPPED + name], after[SC.MAPPED + name] = PASS, PASS if p["ok"] else FAIL
            if SC.about(case) and res["results"].get("step:load") == PASS:      # as in use: added to the table that is there
                now = TR.added_load(settings, case, case.staging, "added_after", SC.files_of(case))
                proofs["added"] = {"ok": not now["why"], "why": now["why"], "held": now["held"], "before": "they were read by no table"}
                for k, v in now["results"].items():
                    before[TR.ADDED + k], after[TR.ADDED + k] = PASS, v
    if case.runtime and T.added_optional(case) and res["results"].get("step:load") == PASS:
        proofs["optional"] = T.optional_proof(settings, case, ahead.run, res["results"])
        for name, p in proofs["optional"].items():
            before[f"optional:{name}:unused"], after[f"optional:{name}:unused"] = PASS, PASS if p["ok"] else FAIL
    if decision == FIX and case.runtime:
        proofs["identifier"] = T.identifier_proof(settings, case, ahead.run)
        if not proofs["identifier"]:
            proofs.pop("identifier")
        for sid, p in (proofs.get("identifier") or {}).items():
            before[f"{IDENTIFIER_KEY}:{sid}"], after[f"{IDENTIFIER_KEY}:{sid}"] = FAIL, PASS if p["ok"] else FAIL
    still_repeated = []
    if decision == FIX and case.runtime:
        # where the table itself has one row for the key, the probe above has tried the new one already
        proofs["declared_key"] = {s: p for s, p in T.declared_key_proof(settings, case).items() if s not in (proofs.get("identifier") or {})}
        for sid, p in proofs["declared_key"].items():
            before[f"{DECLARED_KEY}:{sid}"], after[f"{DECLARED_KEY}:{sid}"] = FAIL, PASS if p["ok"] else FAIL
            if p["ok"]:                      # the old key is no question any more, of the file or of the table
                before.pop(f"output:{sid}:{p['old_check']}", None), after.pop(f"output:{sid}:{p['old_check']}", None)
                if p.get("left"):                # repeated before, and still: said with its count, and it stays a finding
                    still_repeated.append(f"detect:{sid}:{p['new_check']}")
        if not proofs["declared_key"]:
            proofs.pop("declared_key")
    from ..contracts import shared as SH
    sh_new, sh_old = SH.path((case.staging / mrel).parent), SH.path((case.originals / mrel).parent)
    if sh_old.is_file() or sh_new.is_file():
        # a shared source is read by other pipelines too: a proposal for one pipeline cannot change it,
        # unless a person asked for the treatment that needs it; then every other pipeline that reads a
        # changed declaration must build the same table with it as without it (proven here, approved once)
        same = sh_old.is_file() and sh_new.is_file() and sh_old.read_bytes() == sh_new.read_bytes()
        allowed = SH.path(Path(mrel).parent).as_posix() in case.live_files
        before[SHARED_KEY], after[SHARED_KEY] = PASS, PASS if same or allowed else FAIL
        others_changed = any(r.split("/")[1].removesuffix(".yaml") in case.others and
                             content(case.staging / r) != content(case.originals / r) for r in case.live_files)
        if ((not same and allowed) or others_changed) and sh_new.is_file() and not isinstance(case, _OneOf):
            proofs["shared"] = shared_proof(settings, case, sh_old, sh_new, ahead.run, claims)
            for other, p in proofs["shared"].items():
                key = f"shared:{other}:table_unchanged"
                before[key], after[key] = PASS, PASS if p["ok"] else FAIL
    surfaced = sorted({*surfaced_findings(before, after), *(k for k in still_repeated if after.get(k) == FAIL)})
    for k in surfaced:                       # it was there before and could not be seen: no regression
        before[k] = FAIL
    if case.others:                          # what the change does for the other tables that read the source
        proofs["tables"] = {}
        delivered = bool((proofs.get("basis") or {}).get("values_unchanged"))
        for other, rec in for_each(settings, case.others, lambda o: other_table(
                settings, case, o, decision, basis, as_delivered=delivered, claims=claims)).items():
            proofs["tables"][other] = {k: rec[k] for k in ("ok", "why", "left", "keys", "newly", "settled") if k in rec}
            before[f"table:{other}"], after[f"table:{other}"] = PASS, PASS if rec["ok"] else FAIL
    if decision == FIX and case.runtime and res["results"].get("step:load") == PASS and not isinstance(case, _OneOf):
        # asked last: it judges the column in every table that gains it, so each must have been built
        got = T.column_proof(settings, case, ahead.run, claims)
        if got:
            proofs["column"] = got
        for name, p in got.items():
            before[f"{COLUMN_KEY}:{name}"], after[f"{COLUMN_KEY}:{name}"] = FAIL, PASS if p["ok"] else FAIL
    if decision == FIX and case.runtime and res["results"].get("step:load") == PASS and not isinstance(case, _OneOf) \
            and (said or CL.chosen(case) or SC.about(case) or OW.asked(case)):
        p = proofs["stated"] = SC.without_them(settings, case, ahead.run) if SC.about(case) and not claims.get(case.pipeline_id) else \
            first_as_stated(settings, case, claims.get(case.pipeline_id), ahead.run, full)
        before[STATED_KEY], after[STATED_KEY] = PASS, PASS if p["ok"] else FAIL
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
    fresh = TR.new_checks(red)
    if fresh and decision == FIX and case.runtime and not isinstance(case, _OneOf) and settings.data_root is not None \
            and res["results"].get("step:load") == PASS and (reported_by_person(case) or not select_targets(before, case.detection_keys)):
        # what nobody's check had seen: the change brings a check for it, which has to fail without the change
        proofs["shown"] = TR.shown_proof(settings, case, fresh, ahead.run)
        for cid, p in proofs["shown"].items():
            if p["before"] == FAIL:
                before[TR.SHOWN + cid], after[TR.SHOWN + cid] = FAIL, PASS if p["ok"] else FAIL
    from ..dbt import unfit as UF
    UF.as_before(before, after, baseline.get("checks") or [], res.get("checks") or [],
                 {t.get("source_id") for t in case.targets or [case.incident] if str(t.get("check_id")).startswith("schema.type_change")})
    from .. import assumed as ASM
    ASM.as_before(before, after, baseline.get("checks") or [], res.get("checks") or [],
                  {str(t.get("check_id")).partition(":")[2] for t in case.targets or [case.incident] if str(t.get("check_id")).startswith(ASM.FINDING)})
    non_evidence = R.non_evidence(red, set(before) | set(after))
    targets = select_targets(before, case.detection_keys)
    if decision in CONTAINS and CONTAIN_KEY[decision] in before and CONTAIN_KEY[decision] not in targets:
        targets = sorted(targets + [CONTAIN_KEY[decision]])
    targets = sorted(set(targets) | {k for k in before if k.startswith((IDENTIFIER_KEY, DECLARED_KEY, CLOCK_KEY, T.ANSWER_KEY + ":"))})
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
    d = JD.settle(d, proofs, res.get("checks") or [], own=non_evidence)
    if broke := ASM.told_keys(res.get("checks")) & non_evidence:    # approving the change confirms the rules it writes: one that its own rows
        d = {**d, "verdict": FAILED, "regressions": sorted({*d["regressions"], *broke})}                       # break would stop the next load
    if pol_status != PASS:
        d["verdict"] = FAILED
        d["regressions"] = sorted(d["regressions"] + ["policy:manifest_versioned"])
    if model_rules:
        d["verdict"] = FAILED
        d["regressions"] = sorted(d["regressions"] + [MODEL_RULES_KEY])
        d["model_rules"] = model_rules
    out = {**d, "rows": table_rows(before, after, d["target_keys"], baseline.get("scope_artifacts", []), non_evidence),
           "excused": excused, "needs_whole": bool(excused) or clock or bool(proofs.get("identifier")) or bool(proofs.get("shared")) or bool(proofs.get("placed")) or bool(OW.asked(case)),
           "before": before, "after": after, "redefined": red, "non_evidence": sorted(non_evidence),
           "proofs": proofs, "surfaced": surfaced,
           "checks_after": [{k: c.get(k) for k in ("check_id", "check_type", "passed", "rows_checked", "failing_rows",
                                                   "message")} for c in res.get("checks") or []],
           "errors_after": res["errors"], "errors_before": baseline["errors"]}
    if not isinstance(case, _OneOf):
        (case.root / "validation.json").write_text(json.dumps(out, indent=1))
    return out


def reported_by_person(case: Case) -> bool:
    return any((t.get("check_family") or "") == "person" for t in (case.targets or [case.incident]))


def other_baseline(settings: Settings, case: Case, other: str) -> dict:
    """The unpatched run of another table that reads the source, on the case's files (kept: it is asked for
    before the agent starts and again by the proof)."""
    kept = case.root / "work" / f"table_{other}" / "baseline.json"
    if kept.exists():
        return json.loads(kept.read_text())
    one = case.of(other)
    one.work.mkdir(parents=True, exist_ok=True)
    base = run_baseline(settings, one)
    kept.write_text(json.dumps(base, indent=1))
    return base


def other_table(settings: Settings, case: Case, other: str, decision: str, basis: dict | None,
                as_delivered: bool = False, claims: dict | None = None) -> dict:
    """The same proof for another table that reads the source. {"ok", "why", "left"}. Not ok: a check that
    passed fails now, or what was found is still in the table the change leaves behind (closing the one finding
    would hide that); a flagged VALUE that the change is proven to leave as delivered (``as_delivered``) is no
    damage in another table that holds it as delivered too. ``left``: what keeps its load from finishing for a reason of its own: it is no secret (the
    load fails, and says so), so it does not refuse the change, and the proposal says it."""
    one = case.of(other)
    base = other_baseline(settings, case, other)
    touched = any(content(case.staging / r) != content(case.originals / r) for r in one.live_files)
    failing = [k for k, v in base["pipeline"].items() if v == FAIL and k not in base["scope_artifacts"]]
    values = {f"output:{t['source_id']}:{t['check_id']}" for t in case.targets or [case.incident]
              if (T.rule_of(t) or {}).get("rule") in T.VALUE_RULES} if as_delivered else set()
    if decision == FIX:                  # the owner said that these stay, and that holds for every table that has them
        values |= {f"output:{sid}:{cid}" for sid, cid in T.stays_proof(case, claims)}
    damaged = [k for k, v in (base.get("output") or {}).items() if v == FAIL and k not in values]
    if not touched:
        if damaged:
            return {"ok": False, "left": [], "why": f"what was found is in the table of {other} too, and nothing of "
                                                    f"the change concerns it ({', '.join(damaged)})"}
        return {"ok": True, "left": failing, "why": "it needs no change: what was found does not reach its table"
                if not failing else "nothing of the change concerns it, and its load does not pass on these files"}
    v = run_validation(settings, one, base, decision, basis, claims)
    answered = {f"output:{sid}:{p['old_check']}" for sid, p in (v["proofs"].get("declared_key") or {}).items() if p["ok"]}
    answered |= {f"output:{x['source_id']}:{x['check_id']}" for x in (v["proofs"].get("left_out") or {}).get("stays") or []}
    damaged = [k for k in damaged if k not in answered]
    still = [k for k in v["unresolved_targets"] if k.startswith(("output:", "contain")) and k not in values]
    left = [k for k in v["unresolved_targets"] if k.startswith(("step:", "validate:"))]
    still += [k for k in damaged if v["after"].get(k) != PASS and k not in still] if not left else []
    bad = v["regressions"] + still + ([] if left else v["unmasked_failures"])
    errs = "; ".join(f"{k}: {e}" for k, e in list((v.get("errors_after") or {}).items())[:2])[:300]
    return {"ok": not bad, "left": left, "keys": bad, "newly": v["unmasked_failures"], "settled": v.get("settled") or {},
            "why": (f"with the change it fails: {', '.join(bad[:5])}" if bad else
                    f"the change is right for it as far as it goes, and its load still stops for a reason of its own ({errs or ', '.join(left[:3])})"
                    if left else "with the change it loads these files and passes every check")}


STATED_KEY = "stated:first_table"


def beside_the_one_in_use(full, table: str, claim: dict | None, any_new: bool = False) -> dict:
    """A table that cannot be built as it is: that is what the change is to end, and no objection to it. The load of
    all the files is held against the table in use instead: every row it has stays as it is, but for what is stated."""
    rep = full.result() if full is not None else None
    cmp_ = (rep.compare or {}) if rep is not None and rep.ok else {}
    if "removed" not in cmp_:
        return {"ok": True, "why": f"the table {table} cannot be built as it is, so there is nothing to hold the change against"}
    claim = {**CL.EMPTY, **(claim or {})}
    low = {str(c).lower() for c in claim["columns_added"]}
    unsaid = [] if any_new else [c for c in cmp_.get("columns_added") or [] if str(c).lower() not in low]
    bad = ([f"it has the column(s) {', '.join(unsaid)}, which the fix did not say it adds"] if unsaid else []) \
        + ([f"it loses the column(s) {', '.join(cmp_['columns_removed'])}"] if cmp_.get("columns_removed") else []) \
        + ([f"{cmp_['removed']} row(s) of it would be gone"] if cmp_["removed"] and not claim.get("rows_gone") else []) \
        + ([f"{cmp_['changed']} row(s) of it would hold other values"]
           if cmp_.get("changed") and not claim["columns_changed"] and not claim.get("rows_gone") else [])
    return {"ok": not bad, "why": f"the table {table} cannot be built as it is. Held against the one in use: "
            + ("; ".join(bad) if bad else f"{cmp_.get('added') or 0} row(s) more, and every row it has stays")}


def first_as_stated(settings: Settings, case: Case, claim: dict | None, run, full=None) -> dict:
    """The table the finding was raised for, against what the fix states of it: it has the columns it is said to
    gain, loses none, and every row it had is still there with the same values, but for the columns said to
    change. Rows more are what a fix may bring, and are shown to the person."""
    table, ignore = T.destination(case.staging / case.contract_rel)
    scope = lambda tag: _trial(settings, case.work, tag)                                    # noqa: E731
    tags = ("baseline", "patched")
    if T.table_rows(scope("baseline"), table, ignore) is None:
        T._before_and_after(settings, case, run, table, ignore)
        tags = ("column_before", "column_after")
    if T.table_rows(scope(tags[0]), table, ignore) is None and T.table_rows(scope(tags[1]), table, ignore) is not None:
        return beside_the_one_in_use(full, table, claim, case.pipeline_id in CL.chosen(case))
    if OW.claims(a := OW.asked(case)):
        claim = OW.claim_of(a, scope(tags[0]), scope(tags[1]), table, ignore)
    got = CL.against(scope(tags[0]), scope(tags[1]), table, ignore, claim, any_new=case.pipeline_id in CL.chosen(case))
    if got["ok"] or "lost" not in got or got["lost"] or got["gone"] or got["missing"] or got["unsaid"]:
        return got
    return {**got, "ok": True, "why": f"its table {table} differs as stated, and {got['new']} row(s) are new"}


UNREADABLE_COLUMNS = ("schema.columns_changed", "schema.renamed", "schema.missing_column")


def surfaced_findings(before: dict, after: dict) -> list:
    """The detection findings that fire only now, on a source whose columns could not be recognised before
    (one was renamed or gone): what is said of its layout and values could only be said once it is read.
    The change did not touch the file, so they are shown and are no regression (brief X8, C2)."""
    hidden = {k.split(":", 2)[1] for k, v in before.items()
              if v == FAIL and k.startswith("detect:") and k.split(":", 2)[2].startswith(UNREADABLE_COLUMNS)}
    return sorted(k for k, v in after.items() if v == FAIL and before.get(k, PASS) == PASS and k.startswith("detect:")
                  and k.split(":", 2)[1] in hidden and not k.split(":", 2)[2].startswith(UNREADABLE_COLUMNS))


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


def passes_on_all_files(settings: Settings, case: Case) -> dict:
    """Does the pipeline as it is load every file and pass every one of its checks? What "nothing needs to
    change" is judged by when a check fails on the files of the one period alone: a period may hold nothing for
    a table, and a table of one period is then empty although nothing is wrong. {"ok", "why", "left"}."""
    if not case.runtime or settings.data_root is None or not Path(settings.data_root).is_dir():
        return {"ok": False, "why": "there are no other files to judge it by", "left": []}
    res = run_pipeline(settings, case.originals, case.pipeline_id, case.steps, settings.data_root, case.work, "as_it_is")
    left = [k for k, v in res["results"].items() if v != PASS]
    return {"ok": T.all_pass(res["results"]), "left": left,
            "why": "; ".join(f"{k}: {res['errors'].get(k, res['results'][k])}" for k in left[:3])[:600]}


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
    return [str(e) for e in DR.rules(root, case.pipeline_id, raw, case.originals / "pipelines" / case.pipeline_id)]


def redefined_by(case: Case) -> dict:
    """Every check definition the staged patch changed (healing/redefined.py), of every table it changes."""
    out = R.redefined(case.originals, case.staging, case.pipeline_id, case.contract_rel,
                      [r for r in case.live_files if r.endswith(".py")])
    for other in case.others:
        more = R.redefined(case.originals, case.staging, other, contract_rel(other, True), [])
        out = R.together(out, more, other)
    return out


PART_EVENTS = "PART_EVENTS"      # between heal_table and run_heal only: some findings are events, go on with the rest


def triage_dir(settings: Settings):
    """Triage evidence is a record like a proposal's: kept with the tracked proposal records."""
    return (settings.records_dir or settings.proposals_dir) / "_triage"


def recorded_events(settings: Settings, incidents: list, since: str) -> set:
    """The ids of those of ``incidents`` that a heal begun at ``since`` recorded as business events."""
    out = set()
    for i in incidents:
        try:
            rec = json.loads((triage_dir(settings) / f"{i['incident_id']}.json").read_text())
        except (OSError, ValueError):
            continue
        if rec.get("outcome") == "business_event" and rec.get("occurrence") == i.get("occurrence") and str(rec.get("at") or "") >= since:
            out.add(i["incident_id"])
    return out


def record_triage(settings: Settings, case: Case, rec: dict, only: list | None = None) -> None:
    """The triage evidence, one file per incident (the dashboard shows it on the incident)."""
    import datetime as dt
    d = triage_dir(settings)
    d.mkdir(parents=True, exist_ok=True)
    for t in case.targets or [case.incident]:
        if only is not None and t["incident_id"] not in only:
            continue
        (d / f"{t['incident_id']}.json").write_text(json.dumps(
            {**rec, "incident_id": t["incident_id"], "occurrence": t.get("occurrence"),
             "pipeline_id": case.pipeline_id, "period": t["period"], "day": case.day.isoformat(),
             "at": dt.datetime.now().isoformat(timespec="seconds")}, indent=1, default=str))


def run_heal(settings: Settings, incident_id, agent_fn=None, on_case=None, agent: bool = True,
             policy_quarantine: dict | None = None, told: dict | None = None, leave_out: dict | None = None,
             look_fn=None) -> tuple[Case, str]:
    """One heal for one finding, whatever number of tables read its source (brief X8, D3). "Nothing needs to
    change" is said only when the triage shows it for every one of them; the first table it cannot be shown for
    is the one the agent starts from, and the others are part of the same case.
    A finding of which every row is an event a business rule reports is closed as that, by itself, and the heal
    begins again with the findings that are left (``told``: the events, so that none is set aside after all)."""
    ids = [incident_id] if isinstance(incident_id, str) else list(incident_id)
    first = load_incident(settings, ids[0])
    pids = readers(settings, first) if is_runtime(settings, first["pipeline_id"]) else [first["pipeline_id"]]
    for n, pid in enumerate(pids):
        case, verdict = heal_table(settings, incident_id, agent_fn, on_case, agent, policy_quarantine, pid, told, leave_out, look_fn)
        if verdict == PART_EVENTS:
            left = [i for i in ids if i not in case.told["findings"]]
            print(f"[triage] {len(ids) - len(left)} finding(s) recorded as business events; going on with the other {len(left)}")
            return run_heal(settings, left, agent_fn, on_case, agent, policy_quarantine, case.told, leave_out, look_fn)
        if verdict != NO_CHANGE or case.root.exists() or n + 1 == len(pids):
            break                                              # an agent's answer is kept: it is the answer for all
        print(f"[triage] nothing needs to change for {pid}; next, the table {pids[n + 1]} that reads the same source")
    if verdict == NO_CHANGE and n:                             # what was shown for each table, not only for the last
        for f in (triage_dir(settings) / f"{t['incident_id']}.json" for t in case.targets or [case.incident]):
            if f.is_file():
                f.write_text(json.dumps({**json.loads(f.read_text()), "same_for": pids[:n + 1]}, indent=1, default=str))
    return case, verdict


def heal_table(settings: Settings, incident_id, agent_fn=None, on_case=None, agent: bool = True,
               policy_quarantine: dict | None = None, pipeline_id: str | None = None,
               told: dict | None = None, leave_out: dict | None = None, look_fn=None) -> tuple[Case, str]:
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
    evidence and does not end the heal.

    ``leave_out`` ({"file", "rows", "note", "by"}): a person named rows of one file to leave out. No agent runs
    either: exactly those rows are written into the staged contract(s) (healing/leave_out.py) and tried.

    ``look_fn(folder)``: the second look at a change (healing/reviewer.py); with a made-up ``agent_fn`` there is none
    unless one is given too."""
    second = look_fn is not None or agent_fn is None
    if leave_out:
        from .leave_out import stage_named
        agent, agent_fn = True, (lambda s, c: stage_named(s, c, leave_out))
    if policy_quarantine and not leave_out:
        from .policy_rule import stage_rules
        agent, agent_fn = True, (lambda s, c: stage_rules(s, c, policy_quarantine))
    from .. import timeline as TL
    with TL.span("heal: case assembled"):
        case = assemble_case(settings, incident_id, pipeline_id=pipeline_id)
        case.told = told or {}
    incident_id = case.incident["incident_id"]
    if OW.asked(case):                          # the owner says how a source is delivered: no agent is needed to write it
        agent, agent_fn = True, (lambda s, c: OW.stage(s, c, OW.asked(c)))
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
    reported = reported_by_person(case)
    instructed = bool(policy_quarantine or leave_out) or any(t.get("instruction") for t in (case.targets or [case.incident]))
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

    from . import context as CX
    with TL.span("heal: business events and earlier rows"):
        told = CX.business_events(settings, case)
        CX.write_context(settings, case, told)
    if told["findings"] and not told["all"] and not reported and not instructed and \
            len(told["findings"]) < len(case.targets):
        why = told["why"]
        record_triage(settings, case, {"outcome": "business_event", "why": why, "events": told["events"]}, only=told["findings"])
        case.told = told
        shutil.rmtree(case.root, ignore_errors=True)
        clean_trials(settings, case.proposal_id)
        return case, PART_EVENTS
    if told["all"] and not reported and not instructed:
        rec = {**triaged.get("rec", {}), "outcome": "business_event", "why": told["why"], "events": told["events"]}
        record_triage(settings, case, rec)
        print(f"[triage] business event: {told['why']}")
        shutil.rmtree(case.root, ignore_errors=True)        # no agent, no proposal
        clean_trials(settings, case.proposal_id)
        print(f"[5/5] verdict: {BUSINESS_EVENT}")
        return case, BUSINESS_EVENT
    with TL.span("heal: the table as it is, with the new files added"):
        TR.before_state(settings, case, baseline)
    if case.others:
        with TL.span("heal: the other tables of the source, as they are"):
            (case.staging / "case" / "other_tables.json").write_text(json.dumps(
                for_each(settings, case.others, lambda o: other_baseline(settings, case, o)), indent=1))
    refused = [] if leave_out or policy_quarantine or OW.asked(case) else RF.tell(settings, case)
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
    if case.runtime and not violations and not meanwhile:
        adopt_new(case)
        TR.raise_versions(case)
    diag_path = case.staging / "agent_out" / "diagnosis.md"
    diagnosis = diag_path.read_text() if diag_path.exists() else ""
    diff = unified_diff(settings, case.root)
    notes, validation, full, others, rest, was = [], None, None, None, {}, {}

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
        said = agent_mod.last_words(session)
        if said:
            notes.append("The last thing it said: " + said)
        (case.root / "validation.json").write_text(json.dumps(
            {"skipped": "no decision", "said": said, "error": str(session.get("error") or "")}))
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
        elif not T.all_pass(baseline["pipeline"]) and not (as_it_is := passes_on_all_files(settings, case))["ok"]:
            verdict = FAILED
            (case.root / "validation.json").write_text(json.dumps(
                {"skipped": "no change proposed", "no_change": {"ok": False, **as_it_is}}, indent=1))
            notes.append("Agent chose NO_CHANGE but the unpatched pipeline does not pass on the incident's data: "
                         + ", ".join(sorted(k for k, v in baseline["pipeline"].items() if v != PASS)[:6]))
        else:
            verdict = NO_CHANGE
            notes.append("The agent found nothing to change: the unpatched pipeline passes every phase and check "
                         + ("on the incident's data." if T.all_pass(baseline["pipeline"]) else
                            "on all the files (on this period's files alone "
                            + ", ".join(sorted(k for k, v in baseline["pipeline"].items() if v != PASS)[:6])
                            + " fails, because one period is not the whole table).")
                         + " Its reasoning is the diagnosis below.")
        print(f"[4/5] no change proposed ({verdict})")
    else:
        print("[4/5] validating patched pipeline ...")
        if case.runtime and getattr(settings, "workspace_root", None) and diff.strip():
            was = AB.began(settings, case)
        if (at_once(settings) > 1 and case.runtime and getattr(settings, "workspace_root", None)
                and diff.strip()):
            full = FullLoadAhead(settings, case, later=decision["decision"] in CONTAINS)
            rest = {o: FullLoadAhead(settings, case, later=True, other=o) for o in case.others}
        try:
            with TL.span("heal: validation", decision=decision["decision"]):
                validation = run_validation(settings, case, baseline, decision["decision"], decision.get("basis"),
                                            CL.stated(decision, rows=reported_by_person(case)), full)
            if validation["verdict"] == READY and validation.get("needs_whole"):
                with TL.span("heal: the whole data"):
                    whole_proof(settings, case, validation, full)
                    full = validation.pop("_full", full)
                (case.root / "validation.json").write_text(json.dumps(validation, indent=1))
        except BaseException:
            for x in [full, *rest.values()]:
                if x is not None:
                    x.drop()
            raise
        verdict = validation["verdict"]
        if diff.strip() and (verdict == FAILED or case.runtime and getattr(settings, "workspace_root", None)):
            with TL.span("heal: does every table load all the files with it?"):
                could, why, others = every_table(settings, case, validation, full, rest)
                full = validation.pop("_full", full)
            if could:
                validation = JD.on_all_files(validation, others)
            verdict = FAILED if not could else READY if validation["verdict"] == READY else TRIED
            validation.update(outcome=verdict, stopped=why)
            (case.root / "validation.json").write_text(json.dumps(validation, indent=1))
            if verdict == TRIED:
                notes.append("Tried: with this change all the files load and every check of the tables passes, but there is an "
                             "objection to it (see Validation).")
        if x := RF.as_before(case, refused):        # the file is another one since, so it may be right now: offered, and said
            validation["refused_before"] = {k: x[k] for k in ("period", "by", "why")}
            (case.root / "validation.json").write_text(json.dumps(validation, indent=1))
            notes.append(RF.words(validation["refused_before"]))
        if verdict in (READY, TRIED) and (x := RF.again(settings, case, refused)):
            verdict = FAILED
            validation.update(outcome=FAILED, stopped=f"it is the same change that could not be installed before: “{x['why']}”. Nothing it depends on has "
                              "changed since, so it is not offered again as it was")
            (case.root / "validation.json").write_text(json.dumps(validation, indent=1))
            notes.append("The same change could not be installed before, so it is not offered again.")
        if not diff.strip():                    # an empty diff is never ready for approval
            verdict = FAILED
            notes.append(f"Agent said {decision['decision']} but staged files are identical to live.")
    red = (validation or {}).get("redefined") or (redefined_by(case) if diff.strip() else {})
    with TL.span("heal: test-area evidence (load of all files, compared with live)"):
        area = test_area_evidence(settings, case, verdict, full, others)
    costs, look = {}, {}
    if verdict in (READY, TRIED) and case.runtime and getattr(settings, "workspace_root", None):
        with TL.span("heal: what the change does to the tables"):
            costs = consequences(settings, case, others)
            AB.keep(settings, case, was)
        if second:
            print("[second look] another run reads the change, its test and what it does to the tables ...")
            with TL.span("heal: second look"):
                look = RV.look(settings, case, validation or {}, costs, others, look_fn)
    for x in [full, *rest.values()]:
        if x is not None:
            x.drop()                      # ended, whatever became of it, before the proposal's scopes are judged
    proposal = render_proposal(case, verdict, decision, diagnosis, diff, validation, notes, red, test_area=area, costs=costs, look=look)
    (case.root / "proposal.md").write_text(proposal)
    if verdict not in (READY, TRIED):           # nothing here can be approved: its tries are over
        clean_trials(settings, case.proposal_id)
    (case.root / "redefined.json").write_text(json.dumps(red, indent=1))
    update_index(settings, case.proposal_id, incident_id=incident_id,
                 incident_ids=[t["incident_id"] for t in case.targets],
                 group_id=case.incident.get("group_id"), occurrence=case.incident.get("group_occurrence"),
                 period=case.incident["period"], source_id=case.incident["source_id"],
                 pipeline_id=case.pipeline_id, check_id=case.incident["check_id"],
                 check_ids=[t["check_id"] for t in case.targets],
                 redefined_checks=R.names(red),
                 status=verdict, decision=(decision or {}).get("decision"), change_mark=RF.of(case) if diff.strip() else "",
                 change_kind=RF.of(case, loose=True) if diff.strip() else "",
                 created_at=json.loads((case.root / "case.json").read_text())["created_at"])
    print(f"[5/5] verdict: {verdict}  -> {case.root / 'proposal.md'}")
    return case, verdict
