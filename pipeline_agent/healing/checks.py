"""Steps 2 & 4 -- run a pipeline package + detection and return flat check results."""
from __future__ import annotations

import json
import os
import subprocess
from pathlib import Path

from pipeline_agent.detection.checks.context import Context
from pipeline_agent.detection.engine import run_date
from pipeline_agent.detection.manifest import ContractError, load_manifest

from .settings import RUNNER, Settings
from .verdict import FAIL, PASS


REPO = Path(__file__).resolve().parents[2]


def is_runtime_root(pipeline_root: Path, pid: str) -> bool:
    """A runtime pipeline staged with the real folder names (contracts/<pid>.yaml with orchestration)."""
    import yaml

    from ..contracts import shared as SH
    p = Path(pipeline_root) / "contracts" / f"{pid}.yaml"
    try:
        raw = SH.load(p)
    except (OSError, yaml.YAMLError):
        return False
    return isinstance(raw, dict) and "orchestration" in raw


def scope_of(work: Path, tag: str) -> str:
    """The test-area scope of the test load ``tag`` of the proposal working in ``work``."""
    return f"{Path(work).parent.name}__{tag}"


def trial(settings: Settings, work: Path, tag: str, own_files: bool = False):
    """The ADDRESS of the storage the test load ``tag`` writes: its own scope of the workspace's
    test area. Never live. Without a workspace (a bare repository), and for the agent's own
    self-test inside its sandbox (``own_files``: it holds no key and may write nowhere else), a
    file in the work folder."""
    root = getattr(settings, "workspace_root", None)
    if root is None or own_files:
        return Path(work) / f"{tag}_warehouse.db"
    from .. import workspace as W
    from ..runtime.storage import workspace as SW
    return SW.test(W.load(root), scope_of(work, tag)).address


def clean_trials(settings: Settings, proposal_id: str) -> list:
    """Remove every test-area scope a proposal used (it was rejected, replaced, or applied and verified)."""
    root = getattr(settings, "workspace_root", None)
    if root is None:
        return []
    from .. import workspace as W
    from ..runtime.storage import workspace as SW
    ws = W.load(root)
    mine = [s for s in SW.scopes(ws) if s.startswith(f"{SW.scope_name(proposal_id)}__")]
    for s in mine:
        try:
            SW.clean(ws, s)
        except Exception as ex:                               # noqa: BLE001  (cleaning never fails a decision)
            print(f"[test area] could not remove {s}: {type(ex).__name__}: {ex}")
    return mine


def runner_argv(settings: Settings, pipeline_root: Path, pid: str, steps: list,
                data_root: Path, work: Path, tag: str, out: Path, rewrite: Path | None = None,
                own_files: bool = False) -> list:
    """The exact command used by baseline, validation AND the agent's self-test. A runtime
    pipeline runs through the runtime's runner (every declared check reported on its own)."""
    from ..runtime.storage import address_text
    if is_runtime_root(pipeline_root, pid):
        argv = [settings.python, "-m", "pipeline_agent.runtime", "run",
                "--pipelines", str(Path(pipeline_root) / "pipelines"), "--pid", pid,
                "--contracts", str(Path(pipeline_root) / "contracts"), "--data-root", str(data_root),
                "--warehouse", (str(work / f"{tag}_warehouse.db") if own_files else
                                address_text(trial(settings, work, tag))),
                "--scratch", str(work / f"{tag}_stage"), "--out", str(out)]
        if rewrite:                                 # a counterfactual read (runtime/rewrite.py)
            argv += ["--rewrite", str(rewrite)]
        if getattr(settings, "parse_cache", None):  # unchanged files are not parsed again by every test run
            argv += ["--cache", str(settings.parse_cache)]
        for r in settings.restricted_files:
            argv += ["--restricted", r]
        return argv
    return [settings.python, str(RUNNER), "--pipeline-root", str(pipeline_root), "--pid", pid,
            "--steps", ",".join(steps), "--data-root", str(data_root),
            "--warehouse", str(work / f"{tag}_warehouse.db"),
            "--staging-dir", str(work / f"{tag}_stage"), "--out", str(out)]


def run_pipeline(settings: Settings, pipeline_root: Path, pid: str, steps: list,
                 data_root: Path, work: Path, tag: str, rewrite: Path | None = None) -> dict:
    """Run the pipeline in a subprocess into its own scope of the test area (emptied first)."""
    from ..runtime.storage import open_storage
    work.mkdir(parents=True, exist_ok=True)
    out = work / f"{tag}_result.json"
    out.unlink(missing_ok=True)
    if is_runtime_root(pipeline_root, pid):
        open_storage(trial(settings, work, tag)).destroy()
    else:
        (work / f"{tag}_warehouse.db").unlink(missing_ok=True)
    env = {**os.environ, "PYTHONDONTWRITEBYTECODE": "1",
           "PYTHONPATH": str(REPO) + (os.pathsep + os.environ["PYTHONPATH"] if os.environ.get("PYTHONPATH") else "")}
    proc = subprocess.run(runner_argv(settings, pipeline_root, pid, steps, data_root, work, tag, out, rewrite),
                          capture_output=True, text=True, env=env, timeout=900)
    if not out.exists():
        return {"results": {f"step:{s}": FAIL for s in steps},
                "errors": {"runner": (proc.stderr or proc.stdout)[-800:]}}
    res = json.loads(out.read_text())
    res.setdefault("checks", [])            # runtime: each check's rows, failing rows, sample, message
    return res


def detection_failures(settings: Settings, manifest_path: Path, day) -> set:
    """Detection check ids ('<source>:<check>') firing for the case's day, source-level only."""
    cfg = settings.detection_config()
    ctx = Context(settings.data_root, settings.warehouse_db, cfg)
    try:
        m = load_manifest(manifest_path, cfg)
    except ContractError as e:          # a patched contract that is not valid v2 is a failure
        print(f"[detection] {e}")
        return {"contract:invalid"}
    return {f"{i.source_id}:{i.check_id}" for i in run_date([m], day, ctx)
            if i.check_family != "run_health"}
