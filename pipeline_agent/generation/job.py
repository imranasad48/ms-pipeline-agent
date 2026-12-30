"""The generation job's file side: staging, validation, install and uninstall (shared by
`pa pipelines generate/replace`, the dashboard and healing's apply).

    <job>/request.json        what was asked (kind, id, sources, prompt, actor, channel)
    <job>/staging/            the agent's working directory, and the only place it may write
        contracts/<id>.yaml           written by the agent
        pipelines/<id>/pipeline.py    written by the agent
        context/                      read-only for the agent: job.json (for the self-test),
                                      profile.md/json, contracts/ (the workspace's other contracts)
        scratch/                      the self-test's scratch warehouse
    <job>/backup/             the live files a replace overwrote (restored if the job fails)
    <job>/installed.json      exactly what install wrote into the workspace

Nothing in the workspace changes before the staged files have passed `validate.validate_staged`.
Install writes only the pipeline's own three files; uninstall removes exactly those and restores the
backup. The workspace is never snapshotted or restored as a whole.
"""
from __future__ import annotations

import json
import os
import shutil
import sys
from pathlib import Path

import yaml

from .. import installs as INS
from ..contracts import shared as SH

from ..runtime.dag import dag_file_text
from . import told as TOLD

REPO = Path(__file__).resolve().parents[2]


def staging_dir(job_dir: Path) -> Path:
    return Path(job_dir) / "staging"


def own_files(pid: str) -> list:
    """The workspace files that make up a runtime pipeline (relative to the workspace)."""
    return [f"contracts/{pid}.yaml", f"pipelines/{pid}", f"pipelines/{pid}_dag.py"]


def selftest_command(python: str | None = None) -> str:
    return f"PYTHONPATH={REPO} {python or sys.executable} -m pipeline_agent.generation selftest"


def _contract(path: Path) -> dict | None:
    try:
        raw = SH.load(path)
    except (OSError, yaml.YAMLError):
        return None
    return raw if isinstance(raw, dict) else None


def previous(contracts: Path, pid: str) -> dict:
    """What a replace keeps from the pipeline it replaces: its source ids and table."""
    raw = _contract(Path(contracts) / f"{pid}.yaml") or {}
    return {"source_ids": [s.get("id") for s in raw.get("sources") or [] if isinstance(s, dict) and s.get("id")],
            "table": (raw.get("destination") or {}).get("table") if isinstance(raw.get("destination"), dict) else None,
            "brief": raw.get("brief")}


def prepare(job_dir: Path, req: dict, workspace_root: Path, data_root: Path, restricted=(),
            python: str | None = None) -> Path:
    """Create the staging folder: empty contracts/ and pipelines/, and the read-only context."""
    from ..profiling.profile import profile_sources, render_markdown
    pid = req["pipeline_id"]
    st = staging_dir(job_dir)
    if st.exists():
        shutil.rmtree(st)
    for d in ("contracts", f"pipelines/{pid}", "context/contracts"):
        (st / d).mkdir(parents=True, exist_ok=True)
    live = Path(workspace_root) / "contracts"
    dbt = req.get("pipeline_kind") == "dbt"
    if dbt:                                               # the one fixed file of a dbt pipeline is the platform's
        from ..dbt import project as P
        for d in ("models", "tests"):
            (st / "pipelines" / pid / d).mkdir(exist_ok=True)
        (st / "pipelines" / pid / "pipeline.py").write_text(P.pipeline_file_text(pid))
    if req.get("convert"):                                # the pipeline it replaces, to read
        from ..dbt import convert as DC
        prev = st / "context" / "previous"
        prev.mkdir(parents=True)
        shutil.copy2(Path(workspace_root) / "pipelines" / pid / "pipeline.py", prev / "pipeline.py")
        shutil.copy2(live / f"{pid}.yaml", prev / "contract.yaml")
        if not req.get("back"):                           # its contract, as dbt (the way back brings its own)
            (st / "contracts" / f"{pid}.yaml").write_text(DC.contract_text((live / f"{pid}.yaml").read_text()))
    for p in sorted(live.glob("*.yaml")) if live.is_dir() else []:
        if p.stem != pid:
            shutil.copy2(p, st / "context" / "contracts" / p.name)
    SH.copy_into(live, st / "context" / "contracts")           # the shared declarations: to reference, not to copy
    SH.copy_into(live, st / "contracts")
    doc = profile_sources(req["sources"], data_root, live, restricted,
                          exclude_pipeline=pid if req.get("kind") == "replace" else None)
    from ..setup.survey import said_of
    told = said_of(workspace_root)
    for s in doc["sources"]:
        if told.get(s["key"]):
            s["the_owner_says"] = told[s["key"]]
    (st / "context" / "profile.json").write_text(json.dumps(doc, indent=1, sort_keys=True, default=str))
    (st / "context" / "profile.md").write_text(render_markdown(doc))
    (st / "context" / "job.json").write_text(json.dumps({
        "pipeline_id": pid, "data_root": str(Path(data_root).resolve()), "restricted": list(restricted),
        "kind": req.get("kind", "generate"), "python": python or sys.executable,
        "pipeline_kind": "dbt" if dbt else "python", "convert": bool(req.get("convert")),
        "back": bool(req.get("back")),
        "previous_table": req.get("previous_table")}, indent=1))
    (Path(job_dir) / "request.json").write_text(json.dumps(req, indent=1, sort_keys=True, default=str))
    return st


def test_scope(workspace_root: Path, job_dir: Path, what: str):
    """The address of this job's scope of the workspace's test area for one test load (None when
    the folder is not a workspace: the load then goes to a file in the job's own scratch folder)."""
    from .. import workspace as W
    from ..runtime.storage import workspace as SW
    try:
        ws = W.load(workspace_root)
    except W.WorkspaceError:
        return None
    return SW.test(ws, f"job_{Path(job_dir).name}__{what}").address


def clean_test_scopes(workspace_root: Path, job_dir: Path) -> list:
    """Remove what a job left in the test area (when it ends, however it ends)."""
    from .. import workspace as W
    from ..runtime.storage import workspace as SW
    try:
        ws = W.load(workspace_root)
    except W.WorkspaceError:
        return []
    mine = [s for s in SW.scopes(ws) if s.startswith(SW.scope_name(f"job_{Path(job_dir).name}") + "__")]
    for s in mine:
        SW.clean(ws, s)
    return mine


def validate(job_dir: Path, workspace_root: Path, data_root: Path, restricted=(), warehouse: Path | None = None,
             run: bool = True, python: str | None = None):
    """validate.validate_staged against the live workspace, plus the replace rule (same table)."""
    from .validate import validate_staged
    req = json.loads((Path(job_dir) / "request.json").read_text())
    pid = req["pipeline_id"]
    replacing = pid if req.get("kind") == "replace" else None
    # a source that is declared already is referenced, never declared again (contracts/shared.py)
    reused = SH.reuse(staging_dir(job_dir) / "contracts" / f"{pid}.yaml", Path(workspace_root) / "contracts", replacing)
    prev_dir = staging_dir(job_dir) / "context" / "previous" if req.get("convert") else None
    told = TOLD.write(staging_dir(job_dir), pid) if prev_dir is None else []
    rep = validate_staged(staging_dir(job_dir), pid, Path(workspace_root) / "contracts", data_root, restricted,
                          warehouse=warehouse, replacing=replacing, run=run, python=python, source_names=True,
                          trial=test_scope(workspace_root, job_dir, "validate"),
                          kind=req.get("pipeline_kind") or "python", previous=prev_dir,
                          back=bool(req.get("back")),
                          messy_trial=test_scope(workspace_root, job_dir, "messy") if prev_dir is not None else None,
                          one_more=prev_dir is None)
    rep.lines[:0] = [f"shared sources: {ln}" for ln in reused] + told
    prev = req.get("previous_table")
    if replacing and prev and rep.table and rep.table != prev:
        rep.errors.append(f"a replacement keeps the destination table {prev!r} (the contract names {rep.table!r})")
    return rep


WORDS = "names.json"                       # what the agent calls the table, its columns and its new sources


def save_words(job_dir: Path, workspace_root: Path, table: str, decided: dict) -> str:
    """The plain names and meanings the generation wrote with the pipeline (names.py), saved for what
    has none yet: a name a person confirmed is never replaced. Words only: a file that is missing or
    not usable changes nothing. Returns one plain line for the log ("" when there was nothing)."""
    from .. import names as N
    from ..setup.agent import check_names
    f = staging_dir(job_dir) / WORDS
    if not f.is_file():
        return ""
    contracts = Path(workspace_root) / "contracts"
    try:
        said = json.loads(f.read_text())
        kept, dropped = check_names({"tables": {table: said.get("table")}, "sources": said.get("sources")}, contracts)
        old = N.load(contracts).doc()
        taken = {(k, str(x.get("name") or "").lower()): i for k in ("sources", "tables") for i, x in (old.get(k) or {}).items()}
        for section in ("sources", "tables"):
            for ident, entry in (kept.get(section) or {}).items():
                if taken.get((section, str(entry.get("name") or "").lower()), ident) != ident:      # another one's name
                    entry["name"] = f"{entry['name']} ({ident})"[:N.NAME_MAX]
        N.save(contracts, N.merged(kept, old), decided, f"names and meanings of the new table {table}")
    except (OSError, ValueError, AttributeError, N.NamesError) as ex:
        return f"names: not saved ({type(ex).__name__}: {ex})"
    n = N.counts(kept)
    return f"names: {n['tables']} table and {n['columns']} column(s) described" + (
        "; left out: " + ", ".join(dropped[:8]) if dropped else "")


def install(job_dir: Path, workspace_root: Path, pid: str) -> list:
    """Copy the staged pipeline into the workspace (backing up what it replaces). Returns the
    workspace-relative paths written."""
    root, st, backup = Path(workspace_root), staging_dir(job_dir), Path(job_dir) / "backup"
    written = []
    for rel in own_files(pid):
        live = root / rel
        if live.exists():
            dst = backup / rel
            dst.parent.mkdir(parents=True, exist_ok=True)
            if live.is_dir():
                shutil.copytree(live, dst, ignore=shutil.ignore_patterns("__pycache__"), dirs_exist_ok=True)
            else:
                shutil.copy2(live, dst)
    (Path(job_dir) / "installed.json").write_text(json.dumps({"pid": pid, "files": own_files(pid),
                                                              "backup": backup.exists()}, indent=1))
    (root / "contracts").mkdir(parents=True, exist_ok=True)
    (root / "pipelines").mkdir(parents=True, exist_ok=True)
    # pipeline package: built next to the live one, then swapped in
    new = root / "pipelines" / f".{pid}.installing"
    shutil.rmtree(new, ignore_errors=True)
    shutil.copytree(st / "pipelines" / pid, new, ignore=shutil.ignore_patterns("__pycache__"))
    old = root / "pipelines" / pid
    if old.exists():
        shutil.rmtree(old)
    os.replace(new, old)
    written.append(f"pipelines/{pid}")
    _atomic_copy(st / "contracts" / f"{pid}.yaml", root / "contracts" / f"{pid}.yaml")
    written.append(f"contracts/{pid}.yaml")
    _atomic_write(root / "pipelines" / f"{pid}_dag.py", dag_file_text(pid))
    written.append(f"pipelines/{pid}_dag.py")
    # a source another contract declared becomes a shared one: declared once, referenced by both
    moved = [f"contracts/{r}" for r in SH.promote(st / "contracts", root / "contracts", backup)]
    if moved:
        info = json.loads((Path(job_dir) / "installed.json").read_text())
        info.update(files=info["files"] + moved, backup=True, shared=moved)
        (Path(job_dir) / "installed.json").write_text(json.dumps(info, indent=1))
    INS.note(root, written + moved)
    sync_dbt(root)
    return written + moved


def sync_dbt(workspace_root: Path) -> None:
    """The workspace's dbt project follows its dbt pipelines (dbt/workspace.py); nothing where the
    folder is not a workspace or has no dbt pipeline and never had one."""
    from .. import workspace as W
    from ..dbt import workspace as DW
    try:
        ws = W.load(workspace_root)
    except W.WorkspaceError:
        return
    if DW.pipelines(ws) or DW.folder(ws).exists():
        DW.sync(ws, log=lambda t: None)


def uninstall(job_dir: Path, workspace_root: Path) -> list:
    """Undo install: remove exactly what it wrote, put the backup back. Returns what was restored."""
    f = Path(job_dir) / "installed.json"
    if not f.exists():
        return []
    info = json.loads(f.read_text())
    root, backup = Path(workspace_root), Path(job_dir) / "backup"
    restored = []
    for rel in info["files"]:
        live = root / rel
        if live.is_dir():
            shutil.rmtree(live)
        elif live.exists():
            live.unlink()
        if (backup / rel).exists():
            if (backup / rel).is_dir():
                shutil.copytree(backup / rel, live)
            else:
                live.parent.mkdir(parents=True, exist_ok=True)
                shutil.copy2(backup / rel, live)
            restored.append(rel)
    f.rename(f.with_suffix(".undone.json"))
    INS.note(root, restored)
    sync_dbt(root)
    return restored


def _atomic_copy(src: Path, dst: Path) -> None:
    tmp = dst.with_name(f".{dst.name}.tmp")
    shutil.copy2(src, tmp)
    os.replace(tmp, dst)


def _atomic_write(dst: Path, text: str) -> None:
    tmp = dst.with_name(f".{dst.name}.tmp")
    tmp.write_text(text)
    os.replace(tmp, dst)


def remove_files(workspace_root: Path, pid: str, keep_in: Path) -> list:
    """Move a pipeline's files out of the workspace into keep_in (a removal record). Returns them."""
    root, moved = Path(workspace_root), []
    for rel in own_files(pid):
        live = root / rel
        if live.exists():
            dst = Path(keep_in) / rel
            dst.parent.mkdir(parents=True, exist_ok=True)
            shutil.move(str(live), dst)
            moved.append(rel)
    gone = SH.drop_unread(root / "contracts", keep_in)
    if gone:                                    # the source has no table left: its description goes with the last one
        moved.append(f"{SH.DIR}/{SH.FILE}: the description of {', '.join(gone)}, which no table reads any more")
    sync_dbt(root)
    return moved
