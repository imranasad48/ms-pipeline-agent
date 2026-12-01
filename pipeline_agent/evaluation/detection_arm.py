"""Detection arm: replay the watcher over a scenario's full date range (deterministic, 1 run)."""
from __future__ import annotations

import datetime as dt
import json
import os
import subprocess
from pathlib import Path

from . import settings as S
from .builder import scenario_dir


def date_range_of(sdir: Path) -> tuple[str, str]:
    """The scenario's business-date window, as built: `history_days` days ending on `end_date`
    (meta.json). Nothing is inferred from file names."""
    meta = json.loads((Path(sdir) / "meta.json").read_text())
    end = dt.date.fromisoformat(str(meta["end_date"]))
    return str(end - dt.timedelta(days=int(meta["history_days"]) - 1)), str(end)


def run_detection(failure_type: str, seed: int, root: Path | None = None,
                  learned: Path | None = None) -> Path:
    """``learned``: a learned/ folder to use instead of the workspace's (experiments)."""
    sdir = scenario_dir(failure_type, seed, root)
    if not (sdir / "data").is_dir():
        raise SystemExit(f"scenario {failure_type}/{seed} not built; run `build` first")
    db = sdir / "incidents.db"
    db.unlink(missing_ok=True)                      # fresh store -> reruns identical
    lo, hi = date_range_of(sdir)
    ws = S.require("WORKSPACE")         # contracts, thresholds, learned values, warehouse, timezone
    env = {**os.environ, "PYTHONPATH": os.pathsep.join(filter(None, [str(S.PACKAGE_DIR.parent.parent),
                                                                        os.environ.get("PYTHONPATH")]))}
    proc = subprocess.run(
        [S.PYTHON, "-m", "pipeline_agent.detection", "replay", "--from", lo, "--to", hi,
         "--workspace", str(ws), "--data-root", str(sdir / "data"), "--incidents-db", str(db)]
        + (["--learned", str(learned)] if learned else []),
        cwd=str(sdir), env=env, capture_output=True, text=True)
    if proc.returncode != 0:
        raise RuntimeError(f"detection replay failed for {failure_type}:\n{proc.stderr[-1500:]}")
    print(f"[detect] {failure_type}/{seed}: {lo}..{hi} -> {db}")
    return db
