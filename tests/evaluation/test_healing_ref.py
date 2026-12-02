"""The healing arm's "pipeline before any heal" comes from the WORKSPACE's git history."""
from __future__ import annotations

import json
import os
import subprocess
from pathlib import Path

from pipeline_agent.evaluation.healing_arm import build_eval_repo, workspace_reference


def _git(root: Path, *args, date: str | None = None) -> str:
    env = {**os.environ, "GIT_AUTHOR_NAME": "t", "GIT_AUTHOR_EMAIL": "t@example.invalid",
           "GIT_COMMITTER_NAME": "t", "GIT_COMMITTER_EMAIL": "t@example.invalid"}
    if date:
        env.update(GIT_AUTHOR_DATE=date, GIT_COMMITTER_DATE=date)
    return subprocess.run(["git", *args], cwd=root, env=env, capture_output=True, text=True, check=True).stdout.strip()


def test_reference_is_the_commit_before_the_first_applied_heal(tmp_path):
    ws = tmp_path / "ws"
    (ws / "pipelines" / "p").mkdir(parents=True)
    (ws / "contracts").mkdir()
    (ws / "proposals").mkdir()
    _git(ws, "init", "-q")
    (ws / "pipelines" / "p" / "pipeline.py").write_text("v = 1\n")
    (ws / "contracts" / "p.yaml").write_text("version: 1\n")
    _git(ws, "add", "-A")
    _git(ws, "commit", "-qm", "generated", date="2026-11-01T10:00:00")
    before = _git(ws, "rev-parse", "HEAD")
    assert workspace_reference(ws) == "HEAD"                           # nothing applied yet
    (ws / "pipelines" / "p" / "pipeline.py").write_text("v = 2  # healed\n")
    _git(ws, "commit", "-qam", "heal applied", date="2026-11-05T10:00:00")
    (ws / "proposals" / "index.json").write_text(json.dumps({
        "p-1": {"status": "APPLIED", "decided_at": "2026-11-05T09:59:00"},
        "p-2": {"status": "REJECTED", "decided_at": "2026-11-02T09:00:00"}}))
    ref = workspace_reference(ws)
    assert ref == before
    (ws / "pipelines" / "q").mkdir()
    (ws / "pipelines" / "q" / "pipeline.py").write_text("untracked = True\n")   # not committed yet
    snap = build_eval_repo(ref, ws, dest=tmp_path / "snap")
    assert (snap / "pipelines" / "p" / "pipeline.py").read_text() == "v = 1\n"
    assert (snap / "contracts" / "p.yaml").exists() and (snap / "pipelines" / "q" / "pipeline.py").exists()
