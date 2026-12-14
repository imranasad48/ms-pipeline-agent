"""Paths and knobs for one healing session (injectable so tests can use a toy repo).

Live pipeline files are addressed by relative paths. A runtime pipeline (contract with
``orchestration``) is staged under the workspace's real folder names, ``pipelines/<pid>/pipeline.py``
and ``contracts/<pid>.yaml``; a legacy one keeps the repo-era ``dags/`` + ``manifests/`` names its
contract's steps use. ``live_path`` maps either onto the workspace.

Proposals: the full working folder (originals, staging, work, transcripts) lives in
``proposals_dir`` (the workspace's state/proposals, git-ignored); the small decision record
(proposal.md, case/validation/baseline json, diff.patch, transcript, rejection) and index.json are
published to ``records_dir`` (the workspace's tracked proposals/). Without a records_dir both are
the same folder (toy repos in tests).
"""
from __future__ import annotations

import sys
from dataclasses import dataclass
from pathlib import Path

PACKAGE_DIR = Path(__file__).resolve().parent
RUNNER = PACKAGE_DIR / "_runner.py"
DETECTION_DEFAULTS = PACKAGE_DIR.parent / "detection" / "config.yaml"


@dataclass
class Settings:
    repo_root: Path                       # root of dags/ + manifests/ (toy repos), or the workspace
    data_root: Path
    incidents_db: Path
    proposals_dir: Path
    warehouse_db: Path                    # live; read-only here
    python: str = sys.executable
    max_attempts: int = 4
    include_manifest: bool = True         # False: ablation -- agent gets no manifest in its case file
    pipelines_dir: Path | None = None     # where dags/... lives (default repo_root/dags)
    contracts_dir: Path | None = None     # where manifests/... lives (default repo_root/manifests)
    records_dir: Path | None = None       # tracked proposal records + index (default proposals_dir)
    thresholds: Path | None = None        # workspace threshold overrides
    learned: Path | None = None           # learned values folder
    airflow_snapshot: Path | None = None
    restricted_files: tuple = ()          # glob patterns no component may read (workspace.yaml)
    # parsed source files kept between healing's test runs (runtime/cache.py). Its own folder: test
    # runs execute proposed code, so nothing they write is ever read by a real pipeline run
    parse_cache: Path | None = None
    actor: str | None = None
    # the workspace whose TEST AREA every test load of a proposal goes to (runtime/storage/workspace.py).
    # None (a bare repository, a unit test): test loads go to files in the proposal's own work folder
    workspace_root: Path | None = None
    # how many of a proposal's test loads may run at the same moment (healing/checks.py `together`);
    # 1: one after another, and nothing is started before it is known to be needed
    loads_at_once: int = 1

    @classmethod
    def from_workspace(cls, ws, **over) -> "Settings":
        kw = dict(repo_root=ws.root, data_root=ws.data_root, incidents_db=ws.incidents_db,
                  proposals_dir=ws.proposals_work, warehouse_db=ws.warehouse,
                  pipelines_dir=ws.pipelines, contracts_dir=ws.contracts, records_dir=ws.proposals,
                  thresholds=ws.thresholds, learned=ws.learned,
                  airflow_snapshot=ws.airflow_snapshot,
                  restricted_files=ws.restricted_files, actor=ws.user,
                  parse_cache=ws.state / "test_run_cache", workspace_root=ws.root,
                  loads_at_once=max(1, int(ws.limits.get("test_loads_at_once") or 1)))
        kw.update(over)
        return cls(**kw)

    @classmethod
    def active(cls, workspace=None, **over) -> "Settings":
        from .. import workspace as W
        ws = W.resolve(workspace)
        ws.apply_timezone()
        return cls.from_workspace(ws, **over)

    @property
    def index_path(self) -> Path:
        return (self.records_dir or self.proposals_dir) / "index.json"

    def live_path(self, rel) -> Path:
        """Live file for a repo-style relative path (dags/..., manifests/...)."""
        rel = str(rel)
        head, _, tail = rel.partition("/")
        if head in ("dags", "pipelines"):
            return (self.pipelines_dir or self.repo_root / "dags") / tail
        if head in ("manifests", "contracts"):
            return (self.contracts_dir or self.repo_root / "manifests") / tail
        return self.repo_root / rel

    def live_dirs(self) -> list:
        return [self.pipelines_dir or self.repo_root / "dags",
                self.contracts_dir or self.repo_root / "manifests"]

    def lifecycle(self):
        """The incident life cycle over this session's store (host commands: heal, apply, reject)."""
        from ..lifecycle import Lifecycle, Policy
        from ..state import Store
        return Lifecycle(Store(self.incidents_db), self.contracts_dir or self.repo_root / "manifests",
                         Policy(), healing_settings=self)

    def detection_config(self) -> dict:
        """Detection settings for this session: package defaults + workspace thresholds + learned values."""
        from pipeline_agent.detection import config as dcfg
        cfg = dcfg.load_config(thresholds=self.thresholds, learned=self.learned, workspace=False)
        if self.airflow_snapshot:
            cfg["run_health"]["airflow_snapshot"] = str(self.airflow_snapshot)
        return cfg
