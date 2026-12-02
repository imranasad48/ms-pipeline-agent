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
from pathlib import Path

import yaml

from pipeline_agent.detection.incidents import mark_resolved_pending_verification

from .case import sha256
from .settings import Settings
from .verdict import READY, table_rows

APPLIED, REJECTED = "APPLIED", "REJECTED"


# ------------------------------------------------------------------ index
def _read_index(settings: Settings) -> dict:
    p = settings.index_path
    return json.loads(p.read_text()) if p.exists() else {}


@contextlib.contextmanager
def _index_lock(settings: Settings):
    """Cross-process lock: the orchestrator and the dashboard both write index.json."""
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
RECORD_FILES = ("proposal.md", "case.json", "baseline.json", "validation.json", "diff.patch",
                "rejection.json", "agent_transcript.txt", "decision.json")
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
    return [r for r in meta["live_files"]
            if (root / "staging" / r).read_bytes() != (settings.live_path(r)).read_bytes()]


def unified_diff(settings: Settings, root: Path) -> str:
    out = []
    for r in changed_files(settings, root):
        a = (settings.live_path(r)).read_text().splitlines(keepends=True)
        b = (root / "staging" / r).read_text().splitlines(keepends=True)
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
                    diff: str, validation: dict | None, notes: list) -> str:
    inc = case.incident
    L = [f"# Proposal {case.proposal_id}", "",
         f"**Verdict: {verdict}**", "",
         f"- Incident: `{inc['incident_id']}`  ({inc['severity']})  `{inc['check_id']}`",
         f"- Pipeline: `{case.pipeline_id}`   Source: `{inc['source_id']}`   "
         f"Business date: {inc['business_date']}",
         f"- Affected files: {', '.join(json.loads(inc['affected_files_json']))}",
         f"- Agent decision: {decision['decision'] if decision else 'none'}"
         + (f"  (attempts: {decision.get('attempts')})" if decision else ""), ""]
    for n in notes:
        L.append(f"> {n}")
    L += ["", "## Diagnosis", "", diagnosis.strip() or "_no diagnosis written_", ""]
    if verdict != "ESCALATED":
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
              f"unmasked failures: {', '.join(v['unmasked_failures']) or 'none'}", "",
              "_Scope note: the case runs on one business date's files with other incidents' "
              "files removed. Checks that also fail on a control run without this incident's "
              "files are marked 'scope artifact' and do not block approval._", ""]
    L += ["## Decision", ""]
    if verdict == READY:
        L.append(f"Approve:  `pa heal apply {case.proposal_id}`")
        L.append(f"Decline:  `pa heal reject {case.proposal_id} --reason \"...\"`")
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
                   channel: str = "cli") -> list:
    """Copy changed staged files over the live ones (human-run)."""
    root = proposal_dir(settings, proposal_id)
    status = _read_index(settings).get(proposal_id, {}).get("status")
    if status != READY:
        raise SystemExit(f"{proposal_id} is {status}; only {READY} proposals can be applied")
    meta = json.loads((root / "case.json").read_text())
    changed = changed_files(settings, root)
    if not changed:
        raise SystemExit("nothing to apply: staged files equal live files")
    for r in changed:   # refuse if live moved on since the case was assembled
        if sha256(settings.live_path(r)) != meta["original_sha256"][r] and not force_drift:
            raise SystemExit(f"live {r} changed since this proposal was made; re-run heal "
                             "(or --force-drift)")
    if meta.get("runtime"):
        install_runtime_proposal(settings, root, meta["pipeline_id"])
    else:
        for r in changed:
            shutil.copy2(root / "staging" / r, settings.live_path(r))
    update_index(settings, proposal_id, status=APPLIED, applied_files=changed,
                 **decision_record(channel, settings.actor))
    incident_id = _read_index(settings).get(proposal_id, {}).get("incident_id")
    if incident_id:      # the one sanctioned healing -> detection write (see its docstring)
        mark_resolved_pending_verification(settings.incidents_db, incident_id)
    return changed


def install_runtime_proposal(settings: Settings, root: Path, pid: str) -> list:
    """The generation job's path: validate the staged pipeline against the live workspace and the
    full data root (contract set, data, code rules, a runtime run with every check), then install
    exactly its files (the previous ones are kept in the proposal's backup/)."""
    from ..generation import job as G
    from ..generation.validate import validate_staged
    contracts = settings.contracts_dir or settings.live_path(f"contracts/{pid}.yaml").parent
    rep = validate_staged(root / "staging", pid, contracts, settings.data_root, settings.restricted_files,
                          warehouse=settings.warehouse_db, replacing=pid, python=settings.python)
    (root / "apply_validation.txt").write_text(rep.text())
    if not rep.ok:
        raise SystemExit("the staged pipeline does not pass validation on the live data; nothing was "
                         "applied:\n  " + "\n  ".join(rep.errors[:10]))
    return G.install(root, contracts.parent, pid)


def reject_proposal(settings: Settings, proposal_id: str, reason: str, channel: str = "cli") -> Path:
    """Archive the proposal under proposals/_archive/ with the reason."""
    root = proposal_dir(settings, proposal_id)
    if root.parent.name == "_archive":
        raise SystemExit(f"{proposal_id} is already archived")
    if _read_index(settings).get(proposal_id, {}).get("status") == APPLIED:
        raise SystemExit(f"{proposal_id} was already applied")
    rec = decision_record(channel, settings.actor)
    (root / "rejection.json").write_text(json.dumps(
        {"reason": reason, "rejected_at": rec["decided_at"], **rec}))
    dest = settings.proposals_dir / "_archive" / proposal_id
    dest.parent.mkdir(parents=True, exist_ok=True)
    shutil.move(str(root), str(dest))
    update_index(settings, proposal_id, status=REJECTED, reject_reason=reason, **rec)
    return dest
