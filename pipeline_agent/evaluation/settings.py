"""Evaluation paths and constants.

Everything the evaluation reads or writes lives in an evaluation home folder outside the repo:

    <home>/evaluation.yaml   generator_dir (READ-ONLY: only ever copied), workspace (whose contracts,
                             thresholds and learned values detection uses), seed, end_date
    <home>/mapping.yaml      the scorer's statement of what "caught" means
    <home>/scenarios/        built scenarios (data + ground truth, read only by the scorer)
    <home>/results/          detection/, healing/, healing_runs/, eval_repo/, results.csv, summary.md

Home: `configure(path)` (pa evaluation --home), else $PA_EVALUATION_DIR, else the active workspace's
`evaluation_dir` (workspace.yaml). Unconfigured, the path constants are None.
"""
from __future__ import annotations

import os
import sys
from pathlib import Path

import yaml

PACKAGE_DIR = Path(__file__).resolve().parent
REPO_ROOT = PACKAGE_DIR.parent.parent        # system repo: only its git history is read (healing_arm)
PYTHON = sys.executable

# The generator's base config says `end_date: today`, which makes output depend on the
# day it is run. Scenarios pin the window to the one the contracts/baselines were built on.
DEFAULT_END_DATE = "2026-11-11"
DEFAULT_SEED = 20260904        # the generator config's base seed



def generator_source(generator_dir: Path) -> list:
    """What building a scenario copies from the generator: its top-level Python files, config.yaml
    and its Python packages (folders with __init__.py). Data, review packs and archives are skipped."""
    d = Path(generator_dir)
    return sorted(p.name for p in d.iterdir()
                  if (p.is_file() and (p.suffix == ".py" or p.name == "config.yaml"))
                  or (p.is_dir() and (p / "__init__.py").exists()))

HOME: Path | None = None
GENERATOR_DIR: Path | None = None
SCENARIOS_DIR: Path | None = None
RESULTS_DIR: Path | None = None
MAPPING_PATH: Path | None = None
WORKSPACE: Path | None = None


def configure(home=None) -> Path | None:
    """Point every path constant at an evaluation home; returns it (None if none is found)."""
    global HOME, GENERATOR_DIR, SCENARIOS_DIR, RESULTS_DIR, MAPPING_PATH, WORKSPACE, DEFAULT_SEED, DEFAULT_END_DATE
    if home is None and os.environ.get("PA_EVALUATION_DIR"):
        home = os.environ["PA_EVALUATION_DIR"]
    from .. import workspace as W
    here = W.resolve_or_none()               # the workspace this command runs in (--workspace, $PA_WORKSPACE, cwd)
    if home is None:
        home = here.evaluation_dir if here is not None else None
    if home is None:
        return None
    HOME = Path(home).expanduser().resolve()
    cfg_path = HOME / "evaluation.yaml"
    cfg = (yaml.safe_load(cfg_path.read_text()) or {}) if cfg_path.exists() else {}

    def p(key, default):
        v = cfg.get(key)
        v = Path(os.path.expanduser(str(v))) if v else default
        return v if v is None or v.is_absolute() else HOME / v
    GENERATOR_DIR = p("generator_dir", None)
    # The workspace evaluated is the one the command runs in; evaluation.yaml's is the default only
    # when the command runs outside any workspace (brief T2: a run from a copy of a workspace used to
    # evaluate the workspace named in evaluation.yaml instead, and said nothing).
    WORKSPACE = Path(here.root) if here is not None else p("workspace", None)
    SCENARIOS_DIR = p("scenarios_dir", HOME / "scenarios")
    RESULTS_DIR = p("results_dir", HOME / "results")
    MAPPING_PATH = p("mapping", HOME / "mapping.yaml")
    DEFAULT_SEED = int(cfg.get("seed", DEFAULT_SEED))
    DEFAULT_END_DATE = str(cfg.get("end_date", DEFAULT_END_DATE))
    return HOME


def require(name: str) -> Path:
    v = globals()[name]
    if v is None:
        raise SystemExit(f"evaluation: {name} is not configured (pass --home, set $PA_EVALUATION_DIR, "
                         "or set evaluation_dir in workspace.yaml; see pipeline_agent/evaluation/settings.py)")
    return v


configure()
