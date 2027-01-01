"""Proposal index, diffs, proposal.md, and apply / reject mechanics."""
from __future__ import annotations

import datetime as dt
import contextlib
import difflib
import fcntl
import getpass
import json
import os
import shutil
import threading
from pathlib import Path

import yaml

from .case import content, fingerprint
from .settings import Settings
from . import asbefore as AB
from .tried import TYPED
from .verdict import FAILED, READY, TRIED, table_rows

APPLIED, REJECTED, SUPERSEDED = "APPLIED", "REJECTED", "SUPERSEDED"
_APPROVED = threading.Lock()                 # the tables of one change are looked at side by side
# what a person is told of the outcome of a trial (the codes stay in the records, so those of older workspaces can be read)
SAID = {READY: "TESTED, and it waits for your approval", TRIED: "TRIED, with an objection", FAILED: "FAILED: it cannot be approved"}


# ------------------------------------------------------------------ index
def _read_index(settings: Settings) -> dict:
    p = settings.index_path
    return json.loads(p.read_text()) if p.exists() else {}


@contextlib.contextmanager
def _index_lock(settings: Settings):
    """Lock around index.json: the service's worker, its request handlers and host commands write it."""
    settings.proposals_dir.mkdir(parents=True, exist_ok=True)
    with open(settings.proposals_dir / ".index.lock", "w") as fh:
        fcntl.flock(fh, fcntl.LOCK_EX)
        yield


def update_index(settings: Settings, proposal_id: str, **fields) -> None:
    with _index_lock(settings):
        idx = _read_index(settings)
        idx.setdefault(proposal_id, {}).update(fields)
        idx[proposal_id]["updated_at"] = dt.datetime.now().isoformat(timespec="seconds")
        tmp = settings.index_path.with_suffix(".tmp")
        tmp.write_text(json.dumps(idx, indent=1, sort_keys=True))
        os.replace(tmp, settings.index_path)      # readers never see a half-written file
    publish_record(settings, proposal_id)


# ------------------------------------------------------- tracked records
RECORD_FILES = ("proposal.md", "case.json", "baseline.json", "validation.json", "diff.patch", "consequences.json", "second_look.json",
                "rejection.json", "agent_transcript.txt", "decision.json", "redefined.json")
RECORD_CASE_FILES = ("staging/agent_out/diagnosis.md", "staging/agent_out/decision.json")


def publish_record(settings: Settings, proposal_id: str) -> Path | None:
    """Copy the small, reviewable part of a proposal (no data, no staging tree) to the tracked
    records folder. No-op when records and working folders are the same (toy repos)."""
    if not settings.records_dir or settings.records_dir == settings.proposals_dir:
        return None
    try:
        root = proposal_dir(settings, proposal_id)
    except SystemExit:
        return None
    if not (root / "diff.patch").exists() and (root / "case.json").exists():
        try:
            (root / "diff.patch").write_text(unified_diff(settings, root))
        except (OSError, KeyError, ValueError):
            pass
    archived = root.parent.name == "_archive"
    dest = settings.records_dir / ("_archive" if archived else "") / proposal_id
    other = settings.records_dir / ("" if archived else "_archive") / proposal_id
    if other.is_dir():
        shutil.rmtree(other)          # moved between active and _archive: keep one record
    dest.mkdir(parents=True, exist_ok=True)
    for rel in RECORD_FILES + RECORD_CASE_FILES:
        src = root / rel
        if src.is_file():
            shutil.copy2(src, dest / Path(rel).name)
    return dest


def list_proposals(settings: Settings) -> list:
    return [{"proposal_id": k, **v} for k, v in sorted(_read_index(settings).items())]


def proposal_dir(settings: Settings, proposal_id: str) -> Path:
    for base in (settings.proposals_dir, settings.proposals_dir / "_archive"):
        if (base / proposal_id).is_dir():
            return base / proposal_id
    raise SystemExit(f"unknown proposal {proposal_id}")


# ------------------------------------------------------------------- diff
def changed_files(settings: Settings, root: Path) -> list:
    """Staged files whose content differs from the live repo file."""
    meta = json.loads((root / "case.json").read_text())
    return [r for r in meta["live_files"] if content(root / "staging" / r) != content(settings.live_path(r))]


def unified_diff(settings: Settings, root: Path) -> str:
    out = []
    for r in changed_files(settings, root):
        a, b = (((content(p) or b"").decode(errors="replace")).splitlines(keepends=True) for p in (settings.live_path(r), root / "staging" / r))
        out += difflib.unified_diff(a, b, f"live/{r}", f"staged/{r}")
    return "".join(out)


def manifest_policy(root: Path, pipeline_id: str, rel: str | None = None) -> dict:
    """If the staged contract changed: version must increase and change_log must grow."""
    rel = rel or f"manifests/{pipeline_id}.yaml"
    old = yaml.safe_load((root / "originals" / rel).read_text())
    staged = root / "staging" / rel
    new = yaml.safe_load((staged if staged.exists() else root / "originals" / rel).read_text())
    if old == new:
        return {"policy:manifest_versioned": "pass", "note": "manifest unchanged"}
    ok = (new.get("version", 0) > old.get("version", 0)
          and len(new.get("change_log") or []) > len(old.get("change_log") or []))
    return {"policy:manifest_versioned": "pass" if ok else "fail",
            "note": f"version {old.get('version')} -> {new.get('version')}"}


# ------------------------------------------------------------ proposal.md
def render_proposal(case, verdict: str, decision: dict | None, diagnosis: str,
                    diff: str, validation: dict | None, notes: list, redefined: dict | None = None,
                    test_area: list | None = None, costs: dict | None = None, look: dict | None = None) -> str:
    from . import redefined as R
    inc = case.incident
    targets = case.targets or [inc]
    L = [f"# Proposal {case.proposal_id}", "",
         f"**Verdict: {SAID.get(verdict, verdict)}**", ""]
    L += [f"- Incident: `{t['incident_id']}`  ({t['severity']})  `{t['check_id']}`" for t in targets]
    L += [f"- Pipeline: `{case.pipeline_id}`   Source: `{inc['source_id']}`   "
         f"Period: {inc['period']}" + (f"   (occurrence {inc['occurrence']})" if inc.get("occurrence", 1) > 1 else ""),
         f"- Affected files: {', '.join(case.affected_files)}",
         f"- Agent decision: {decision['decision'] if decision else 'none'}"
         + (f"  (attempts: {decision.get('attempts')})" if decision else ""), ""]
    for n in notes:
        L.append(f"> {n}")
    L.append("")
    L += R.markdown(redefined or {})          # first: a reader must see it before anything else
    L += ["## Diagnosis", "", diagnosis.strip() or "_no diagnosis written_", ""]
    if verdict not in ("ESCALATED", "NO_CHANGE_NEEDED"):
        L += ["## Proposed change", "", "```diff", diff.rstrip() or "(no changes)", "```", ""]
    if validation and "rows" in validation:
        v = validation
        L += ["## Validation (deterministic, same case data, before vs after)", "",
              "| check | before | after | note |", "|---|---|---|---|"]
        shown = [r for r in v["rows"] if r[3] or r[2] != "pass"]
        L += [f"| {k} | {b} | {a} | {n} |" for k, b, a, n in shown]
        hidden = len(v["rows"]) - len(shown)
        if hidden:
            L.append(f"| _{hidden} other checks_ | | pass | _unchanged or newly passing; full list in validation.json_ |")
        L += ["", f"Targets: {', '.join(v['target_keys']) or 'none'}  |  "
              f"regressions: {', '.join(v['regressions']) or 'none'}  |  "
              f"unmasked failures: {', '.join(v['unmasked_failures']) or 'none'}", ""]
        if v.get("redefined_targets"):
            L += ["**Not counted as evidence** (this proposal redefined them): "
                  + ", ".join(v["redefined_targets"]), ""]
        for name, p in ((v.get("proofs") or {}).get("optional") or {}).items():
            L += [f"**Optional column `{name}`**: {p['why']}.", ""]
        for sid, p in ((v.get("proofs") or {}).get("placed") or {}).items():
            L += [f"**The files of `{sid}`**: {p['why']}.", ""]
        for name, p in ((v.get("proofs") or {}).get("mapped") or {}).items():
            L += [f"**Is `{p['name']}` the column `{name}`?** {'Yes' if p['ok'] else 'Not shown'}: {p['why']}.", ""]
        tables = (v.get("proofs") or {}).get("tables") or {}
        shared = (v.get("proofs") or {}).get("shared") or {}
        if tables or shared:
            L += ["### The other tables that read this source", ""]
            for t in sorted(set(tables) | set(shared)):
                L += [f"- `{t}`: " + "; ".join(x["why"] for x in (tables.get(t), shared.get(t)) if x) + "."]
            L += [""]
        for sid, p in ((v.get("proofs") or {}).get("declared_key") or {}).items():
            L += [f"**What identifies a row of `{sid}`**: {p['why']}.", ""]
        if v.get("surfaced"):
            L += ["Seen with the change, and nothing it caused: " + ", ".join(v["surfaced"]), ""]
        for k, p in ((v.get("proofs") or {}).get("stays") or {}).items():
            L += [f"**`{k}` is still found after the change, and is meant to be**: {p['why']}.", ""]
        bp = (v.get("proofs") or {}).get("basis")
        if bp and bp.get("values_unchanged"):
            L += [f"**No flagged value is changed**: {bp['why']}.", ""]
        elif bp and bp.get("by_owner"):
            L += [f"**What becomes of the flagged values is the owner's word**: {bp['why']}.", ""]
        elif bp:
            L += ["### Does the delivery state the basis of the changed values?", "",
                  f"- The findings flag **{bp['flagged_rows']}** row(s) by value ({', '.join(bp['flagged_columns'])}); "
                  "this FIX loads them with other values, or not at all.",
                  f"- {'Yes' if bp['ok'] else '**No**'}: {bp['why']}.", ""]
        cp = (v.get("proofs") or {}).get("containment")
        if cp:
            n = sum(len(x) for d in (cp.get("expected") or {}).values() for x in d.values())
            L += ["### Containment proof", "",
                  f"- Rows the findings select in the incident's files: **{n}**",
                  f"- Rows the patched run set aside: **{sum(len(x) for d in (cp.get('quarantined') or {}).values() for x in d.values())}**"
                  f" ({'exactly those rows' if cp.get('exact') else 'NOT the same rows'})",
                  f"- Rest of the table: {cp['why']}", ""]
        L += ["_Scope note: the case runs on one source period's files with other incidents' "
              "files removed. Checks that also fail on a control run without this incident's "
              "files are marked 'scope artifact' and do not block approval._", ""]
    if costs:
        from .consequences import words as said
        w = said(costs)
        L += ["## What it does to the tables", ""] + ([f"**{w['first']}**", ""] if w["first"] else []) + [f"- {x}" for x in w["lines"]] + [""]
    if look:
        from .reviewer import words as note
        L += ["## A second look at the change", ""] + [f"- {x}" for x in note(look)] + [""]
    if test_area:
        L += ["## In the test area", ""] + [f"- {ln}" for ln in test_area] + [""]
    L += ["## Decision", ""]
    if verdict == READY and (decision or {}).get("decision") == "CONTAIN_PENDING":
        L += ["**Contain pending confirmation.** Approving sets the rows aside. The incident then stays open "
              "until a person either confirms the rows are bad or releases them into the table "
              "(`pa heal confirm <incident>` / `pa heal release <incident> --note \"...\"`).", ""]
    if verdict in (READY, TRIED):
        need = R.names(redefined or {})
        L.append(f"Approve:  `pa heal apply {case.proposal_id}`"
                 + (f" `--confirm-redefined {','.join(need)}`" if need else "")
                 + (f" `--tried \"{TYPED}\"`: there is an objection to it, and that you approved it all the same is recorded" if verdict == TRIED else ""))
        L.append(f"Decline:  `pa heal reject {case.proposal_id} --reason \"...\"`")
    elif verdict == "NO_CHANGE_NEEDED":
        L.append("No change proposed and none needed: the incident is closed as \"no change needed\". "
                 "Nothing to approve.")
    elif verdict == "ESCALATED":
        L.append("No patch proposed. Needs a human decision (see diagnosis). "
                 f"Close with: `pa heal reject {case.proposal_id} --reason \"...\"`")
    else:
        L.append("Do NOT apply. Validation failed; see table. "
                 f"Archive with: `pa heal reject {case.proposal_id} --reason \"...\"`")
    return "\n".join(L) + "\n"


# ---------------------------------------------------------- apply / reject
def decision_record(channel: str, actor: str | None = None) -> dict:
    """Who decided, through which channel, when. Actor = $PIPELINE_AGENT_USER, else the
    workspace user, else the OS user."""
    try:
        actor = os.environ.get("PIPELINE_AGENT_USER") or actor or getpass.getuser()
    except Exception:
        actor = "unknown"
    return {"decided_by": actor, "decided_via": channel,
            "decided_at": dt.datetime.now().isoformat(timespec="seconds")}


def apply_proposal(settings: Settings, proposal_id: str, force_drift: bool = False,
                   channel: str = "cli", confirm_redefined=None, lifecycle=None, decided: dict | None = None,
                   unproven: str = "") -> list:
    """Copy changed staged files over the live ones (human-run). A proposal that redefines checks
    is applied only with ``confirm_redefined`` naming exactly those checks (the second confirmation).
    With ``lifecycle``, the proposal's incidents become `applied` and a verify job is queued. ``unproven``: what the
    person typed to approve a change there is an objection to (tried.py TYPED); it is recorded as such."""
    from .tried import typed
    root = proposal_dir(settings, proposal_id)
    entry = _read_index(settings).get(proposal_id, {})
    status = entry.get("status")
    if status not in (READY, TRIED):
        raise SystemExit(f"{proposal_id} is {status}; only {READY} proposals can be applied")
    if status == TRIED and not typed(unproven):
        raise SystemExit(f"{proposal_id} was tried, and there is an objection to it. Approving it all the same needs the words “{TYPED}”, typed "
                         f"on its review page in the Engineer view (or --tried \"{TYPED}\"). Nothing was applied.")
    need = redefined_names(settings, proposal_id)
    if need and set(confirm_redefined or []) != set(need):
        raise SystemExit(f"{proposal_id} changes the definition of: {', '.join(need)}. Approving it needs the "
                         "second confirmation naming exactly these (dashboard: tick each one; CLI: "
                         f"--confirm-redefined {','.join(need)}). Nothing was applied.")
    meta = json.loads((root / "case.json").read_text())
    moved = []
    if meta.get("runtime") and not force_drift:         # another change was approved since: this one goes on top of it
        from . import forward as FW
        try:
            moved = FW.bring(settings, root)
        except FW.Clash as ex:
            raise _again(settings, proposal_id, f"both change {ex}", lifecycle, channel, decided) from None
        meta = json.loads((root / "case.json").read_text())
    changed = changed_files(settings, root)
    if not changed and not moved:
        raise SystemExit("nothing to apply: staged files equal live files")
    for r in changed:   # refuse if live moved on since the case was assembled
        if fingerprint(settings.live_path(r)) != meta["original_sha256"][r] and not force_drift:
            raise SystemExit(f"live {r} changed since this proposal was made; re-run heal "
                             "(or --force-drift)")
    if meta.get("runtime"):
        pids = changed_pipelines(meta["pipeline_id"], changed)
        # all are tried, side by side, before the first is installed: one approval, all or nothing
        from .checks import slot
        from .heal import for_each

        def tried(pid):
            if not moved and (scope := AB.still(settings, root, pid)):        # the test that was shown is this very load
                _tested_in(root, pid, scope)
                return
            with slot(settings):
                validate_runtime_proposal(settings, root, pid)
        try:
            for_each(settings, pids if changed else [], tried)
        except SystemExit as ex:
            why = " ".join(str(ex).split())[:600]
            if not moved:                     # it was tested, and the files that came since are in the way: never offered as it is again
                update_index(settings, proposal_id, refused_at_install=why, refused_with=AB.refused_with(settings))
                raise _again(settings, proposal_id, why, lifecycle, channel, decided, said=(
                    "Since this change was tested something came that it does not fit, so it was not installed. Nothing was applied. "
                    f"What was in the way: {why}. ")) from None
            raise _again(settings, proposal_id, "together they do not pass the checks: " + why, lifecycle, channel, decided) from None
        for pid in pids if changed else []:
            install_runtime_proposal(settings, root, pid, checked=True)
        install_shared(settings, root, changed)
        _rules_and_notes(settings, root, pids if changed else [], need, decided or decision_record(channel, settings.actor))
    else:
        for r in changed:
            shutil.copy2(root / "staging" / r, settings.live_path(r))
    update_index(settings, proposal_id, status=APPLIED, applied_files=changed,
                 confirmed_redefined=sorted(need), **({"approved_without_proof": True} if status == TRIED else {}), **(decided or decision_record(channel, settings.actor)))
    if lifecycle is not None:        # incidents -> applied; the verify job runs the pipeline and re-evaluates
        lifecycle.applied(proposal_id, meta["pipeline_id"], installed=True, pending=entry.get("decision") == "CONTAIN_PENDING",
                          fixed=str(entry.get("decision") or "FIX") == "FIX",
                          also=affected_pipelines(settings, meta, changed))
    return changed


def _rules_and_notes(settings: Settings, root: Path, pids: list, need: list, decided: dict) -> None:
    """An approved change is the owner's word on the rules it writes (each was shown and ticked), and the notes of the
    table are from now on those the change handed in (brief AC2, stage 4). Nothing here can undo an approval."""
    from .. import assumed as ASM, installs as INS
    from ..generation import notes as NT
    for pid in pids:
        live = settings.live_path(f"contracts/{pid}.yaml")
        try:
            if live.is_file() and ASM.confirm_in(live, need, f"{decided.get('decided_by', 'unknown')}, {dt.date.today()}, with {root.name}") and settings.workspace_root:
                INS.note(settings.workspace_root, [live])
            if settings.workspace_root:
                own = root / "staging" / "agent_out" / NT.FILE
                said = json.loads((root / "staging" / "agent_out" / "decision.json").read_text()) if (root / "staging" / "agent_out" / "decision.json").is_file() else {}
                NT.approved(Path(settings.workspace_root) / "state" / "jobs", settings.workspace_root, pid,
                            own if pid == pids[0] and own.is_file() else None, str(said.get("root_cause") or ""))
        except (OSError, ValueError) as ex:
            print(f"{root.name}: the notes of {pid} could not be brought up to date: {ex}")


def _again(settings: Settings, proposal_id: str, why: str, lifecycle, channel: str, decided: dict | None, said: str = "") -> SystemExit:
    """An approved change that cannot be put on top of the one approved before it, or that does not fit what came since it
    was tested (``said``): it is worked out again by itself."""
    said = said or ("The table was changed after this change was worked out: another change was approved in between, and the two do not fit "
            f"together as they are ({why}). Nothing was applied. ")
    if lifecycle is not None and lifecycle.worked_out_again(proposal_id, why, decided or decision_record(channel, settings.actor)):
        return SystemExit(said + "It is being worked out again now, on the table as it is; you will be shown the new one.")
    return SystemExit(said + "Send the finding back, and it is worked out on the table as it is now.")


def changed_pipelines(pid: str, changed: list) -> list:
    """The pipelines whose own files a proposal changes, the one it was made for first (always)."""
    more = {r.split("/")[1].removesuffix(".yaml") for r in changed
            if r.startswith("pipelines/") or (r.startswith("contracts/") and r.count("/") == 1)}
    return [pid, *sorted(more - {pid})]


def affected_pipelines(settings: Settings, meta: dict, changed: list) -> list:
    """The other pipelines an approved change is for: their own files changed, or the shared declaration of a
    source they read did. They load again too (brief X8, C2)."""
    from ..contracts import shared as SH
    out = set(changed_pipelines(meta["pipeline_id"], changed))
    if SH.path(Path("contracts")).as_posix() in changed:
        out |= {r.split("/")[1].removesuffix(".yaml") for r in meta["live_files"]
                if r.startswith("contracts/") and r.count("/") == 1}
    return sorted(out - {meta["pipeline_id"]})


def proven_shared(settings: Settings, root: Path) -> tuple:
    """The shared sources this (ready, so validated) proposal changes, when its case was allowed to
    change the shared declaration (a person asked for the treatment): their proof is in validation."""
    from ..contracts import shared as SH
    meta = json.loads((root / "case.json").read_text())
    rel = SH.path(Path("contracts")).as_posix()
    if rel not in meta.get("live_files", []):
        return ()
    try:
        old, new = SH.declarations(settings.live_path(rel).parent.parent), SH.declarations(root / "staging" / "contracts")
    except (SH.SharedError, OSError):
        return ()
    return tuple(sorted(sid for sid in set(old) | set(new) if old.get(sid) != new.get(sid)))


def install_shared(settings: Settings, root: Path, changed: list) -> list:
    """A proposal a person asked for may change a shared source declaration (proven for every
    pipeline that reads it, healing/heal.py `shared_proof`): approved once, it is installed here,
    the previous file kept in the proposal's backup/."""
    from ..contracts import shared as SH
    rel = SH.path(Path("contracts")).as_posix()
    if rel not in changed:
        return []
    live = settings.live_path(rel)
    if live.exists():
        dst = root / "backup" / rel
        dst.parent.mkdir(parents=True, exist_ok=True)
        dst.write_bytes(live.read_bytes())
    live.parent.mkdir(parents=True, exist_ok=True)
    tmp = live.with_suffix(".yaml.installing")
    tmp.write_bytes((root / "staging" / rel).read_bytes())
    tmp.replace(live)
    if settings.workspace_root:
        from .. import installs as INS
        INS.note(settings.workspace_root, [live])
    from ..generation.job import sync_dbt
    sync_dbt(live.parent.parent)
    return [rel]


def redefined_names(settings: Settings, proposal_id: str) -> list:
    """The checks whose definition this proposal changes (what an approver must name)."""
    from . import redefined as R
    try:
        root = proposal_dir(settings, proposal_id)
        return R.names(json.loads((root / "redefined.json").read_text()))
    except (SystemExit, OSError, ValueError):
        return list(_read_index(settings).get(proposal_id, {}).get("redefined_checks") or [])


def install_runtime_proposal(settings: Settings, root: Path, pid: str, checked: bool = False) -> list:
    """The generation job's path: validate the staged pipeline (``validate_runtime_proposal``, unless it was
    just done), then install exactly its files (the previous ones are kept in the proposal's backup/)."""
    from ..generation import job as G
    contracts = settings.contracts_dir or settings.live_path(f"contracts/{pid}.yaml").parent
    if not checked:
        validate_runtime_proposal(settings, root, pid)
    return G.install(root, contracts.parent, pid)


def _tested_in(root: Path, pid: str, scope: str) -> None:
    """The approval stands on the test that was shown: where its table is, for the look at live after the load."""
    f = root / "approved_on.json"
    with _APPROVED:
        got = json.loads(f.read_text()) if f.is_file() else {}
        f.write_text(json.dumps({**got, pid: scope}, indent=1))
    with open(root / "apply_validation.txt", "a") as fh:
        fh.write(f"{pid}: nothing has changed since the change was tested with all the files; that test stands\n")


def _tested_scope(settings: Settings, root: Path, pid: str):
    """The address of the table the approval stands on: the test that was shown, or the approval's own load."""
    from .checks import trial
    try:
        return json.loads((root / "approved_on.json").read_text())[pid]
    except (OSError, ValueError, KeyError):
        return trial(settings, root / "work", _apply_tag(root, pid))


def _apply_tag(root: Path, pid: str) -> str:
    """The test load of an approval, one per table it is for: each keeps its own until live was held beside it."""
    try:
        first = json.loads((root / "case.json").read_text())["pipeline_id"]
    except (OSError, ValueError, KeyError):
        first = pid
    return "apply" if pid == first else f"apply_{pid}"


def validate_runtime_proposal(settings: Settings, root: Path, pid: str) -> None:
    """One staged pipeline of a proposal against the live workspace and the full data root (contract set,
    data, code rules, a runtime run with every check). SystemExit with the reasons when it does not pass."""
    from ..generation.validate import validate_staged
    from .heal import one_stage
    contracts = settings.contracts_dir or settings.live_path(f"contracts/{pid}.yaml").parent
    from .checks import trial
    alone = root / "work" / f"apply_{pid}"
    shutil.rmtree(alone, ignore_errors=True)
    rep = validate_staged(one_stage(root / "staging", pid, alone), pid, contracts, settings.data_root, settings.restricted_files,
                          warehouse=settings.warehouse_db, replacing=pid, python=settings.python,
                          trial=trial(settings, root / "work", _apply_tag(root, pid)) if settings.workspace_root else None,
                          shared_proven=proven_shared(settings, root))
    shutil.rmtree(alone, ignore_errors=True)
    with open(root / "apply_validation.txt", "a") as fh:
        fh.write(rep.text() + "\n")
    if rep.compare:
        (root / ("apply_compare.json" if _apply_tag(root, pid) == "apply" else f"apply_compare_{pid}.json")).write_text(json.dumps(rep.compare, indent=1, default=str))
    if not rep.ok:
        raise SystemExit("the staged pipeline does not pass validation on the live data; nothing was "
                         "applied:\n  " + "\n  ".join(rep.errors[:10]))


def reject_proposal(settings: Settings, proposal_id: str, reason: str, channel: str = "cli",
                    lifecycle=None, status: str = REJECTED) -> Path:
    """Archive the proposal under proposals/_archive/ with the reason. With ``lifecycle``, its
    incidents stay open, marked as needing a human."""
    root = proposal_dir(settings, proposal_id)
    if root.parent.name == "_archive":
        raise SystemExit(f"{proposal_id} is already archived")
    was = _read_index(settings).get(proposal_id, {}).get("status")
    if was == APPLIED:
        raise SystemExit(f"{proposal_id} was already applied")
    rec = decision_record(channel, settings.actor)
    (root / "rejection.json").write_text(json.dumps(
        {"reason": reason, "rejected_at": rec["decided_at"], **rec}))
    dest = settings.proposals_dir / "_archive" / proposal_id
    dest.parent.mkdir(parents=True, exist_ok=True)
    shutil.move(str(root), str(dest))
    update_index(settings, proposal_id, status=status, reject_reason=reason, **rec)
    from .checks import clean_trials
    clean_trials(settings, proposal_id)               # live was never touched; the test area is cleaned
    if lifecycle is not None and status == REJECTED:
        lifecycle.rejected(proposal_id, reason, **({"tried": True} if was == TRIED else {}))
    return dest


def same_input(trial_db, live_db, pipeline_id: str) -> bool | None:
    """Did the approval's test load and the live load after it read exactly the same files, on the same day?
    None: not known. Then a difference between their tables has no innocent explanation."""
    from ..runtime import metadata as M
    try:
        a, b = M.latest_run(trial_db, pipeline_id), M.latest_done(live_db, pipeline_id)
        files = [{(f["source_id"], f["file"], f["bytes"], f["rows"]) for f in (r or {}).get("files") or []} for r in (a, b)]
    except Exception:                                    # noqa: BLE001  (no record to read)
        return None
    if not all(files):
        return None
    return files[0] == files[1] and str(a.get("started_at"))[:10] == str(b.get("started_at"))[:10]


SINCE = "holds another change too that was approved after this one, and is held beside the test of that one"


class NotAsProven(Exception):
    """The live table is not the one that was tested, although both were loaded from the same files."""


def approved_since(settings: Settings, proposal_id: str, pipeline_id: str) -> str:
    """Another approved change to the same table that was installed after this one ("" when there is none). Live then has
    both, and the test of this one knew nothing of the other: a difference is no sign that this one did not work."""
    try:
        index = _read_index(settings)
    except (AttributeError, OSError, ValueError):                 # no record of it: then the difference has no other explanation
        return ""
    mine = str(index.get(proposal_id, {}).get("decided_at") or "")
    touches = lambda f: f in (f"contracts/{pipeline_id}.yaml", "contracts/shared/sources.yaml") or f.startswith(f"pipelines/{pipeline_id}/")      # noqa: E731
    return next((k for k, v in index.items() if k != proposal_id and mine and v.get("status") == APPLIED and str(v.get("decided_at") or "") >= mine
                 and any(touches(str(f)) for f in v.get("applied_files") or [])), "")


def proven_beside_live(settings: Settings, proposal_id: str, pipeline_id: str, also=()) -> str:
    """After an approved change was loaded into live: is live now the table the approval's test
    load built? One plain sentence; then the proposal's scopes of the test area are removed. Raises
    NotAsProven when it is not and new files cannot be the reason. ``also``: the other tables the change is for,
    each held beside its own test load; one that could not be compared is said."""
    from ..generation.validate import beside_live
    from ..contracts import shared as SH
    from .checks import clean_trials
    text, more = "", []
    try:
        root = proposal_dir(settings, proposal_id)
        for other in also:
            raw = SH.load(settings.live_path(f"contracts/{other}.yaml"))
            tested = _tested_scope(settings, root, other)
            same = same_input(tested, settings.warehouse_db, other)      # asked first: a load may end in between
            cmp_ = beside_live(tested, settings.warehouse_db, raw)
            if not cmp_ or cmp_.get("test_rows") is None:
                more.append(f"{other} could not be held beside a table of the approval's test load")
                continue
            if not cmp_.get("identical") and same and approved_since(settings, proposal_id, other):
                more.append(f"{other} {SINCE}")
                continue
            if not cmp_.get("identical") and same:
                raise NotAsProven(f"the live table of {other} is not the one that was tested, although both were "
                                  "loaded from the same files: " + cmp_["text"])
            more.append(f"{other} holds exactly the table that was tested" if cmp_.get("identical") else
                        f"{other} differs from the table that was tested (files may have arrived since)")
        raw = SH.load(settings.live_path(f"contracts/{pipeline_id}.yaml"))
        tested = _tested_scope(settings, root, pipeline_id)
        same = same_input(tested, settings.warehouse_db, pipeline_id)
        cmp_ = beside_live(tested, settings.warehouse_db, raw)
        if not cmp_ or cmp_.get("test_rows") is None:
            text = "live could not be held beside the table of the approval's test load"
        else:
            text = ("live now holds exactly the table that was tested" if cmp_.get("identical")
                    else "live differs from the table that was tested (files may have arrived since): "
                         + cmp_["text"])
            (root / "live_after_apply.json").write_text(json.dumps(cmp_, indent=1, default=str))
            if not cmp_.get("identical") and same and approved_since(settings, proposal_id, pipeline_id):
                text = f"live {SINCE}"
            elif not cmp_.get("identical") and same:
                raise NotAsProven("the live table is not the one that was tested, although both were loaded "
                                  "from the same files: " + cmp_["text"])
    except (SystemExit, OSError, ValueError, KeyError) as ex:
        text = f"live could not be compared with the table that was tested ({type(ex).__name__})"
    finally:
        clean_trials(settings, proposal_id)
    return "; ".join([x for x in [text, *more] if x])


def supersede_proposal(settings: Settings, proposal_id: str, reason: str) -> Path | None:
    """The system archives a proposal that no longer applies (its evidence changed, or the problem
    went away by itself). Not a human decision: recorded as SUPERSEDED, decided via `system`."""
    entry = _read_index(settings).get(proposal_id, {})
    if entry.get("status") in (APPLIED, REJECTED, SUPERSEDED) or not entry:
        return None
    return reject_proposal(settings, proposal_id, reason, channel="system", status=SUPERSEDED)
