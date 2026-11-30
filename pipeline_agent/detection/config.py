"""Detection settings = package defaults (config.yaml, generic thresholds) deep-merged with the
workspace overlay (<ws>/detection.yaml, dataset-specific) plus learned baselines
(<ws>/learned/baselines.yaml, under ``cfg['baselines']``).

Paths for data, contracts, warehouse and incidents come from the workspace (see
pipeline_agent/workspace.py); nothing here defaults to a repository- or testbed-relative path.
"""
from __future__ import annotations

import copy
from pathlib import Path

import yaml

from .. import workspace as W

PACKAGE_DIR = Path(__file__).resolve().parent
DEFAULTS_FILE = PACKAGE_DIR / "config.yaml"


def merge(base: dict, over: dict) -> dict:
    """Deep merge: dicts merge key by key, anything else in ``over`` replaces."""
    out = copy.deepcopy(base)
    for k, v in (over or {}).items():
        out[k] = merge(out[k], v) if isinstance(v, dict) and isinstance(out.get(k), dict) else copy.deepcopy(v)
    return out


def _yaml(path) -> dict:
    p = Path(path)
    return (yaml.safe_load(p.read_text()) or {}) if p.exists() else {}


def load_config(path: Path | None = None, baselines: Path | None = None,
                overlay: Path | None = None, workspace: "W.Workspace | None" = None) -> dict:
    """Merged detection config.

    path       full base config (default: the package defaults)
    overlay    dataset-specific settings merged on top (default: the workspace's detection.yaml)
    baselines  learned values (default: the workspace's learned/baselines.yaml; none without one)
    workspace  explicit workspace; None: the active one ($PA_WORKSPACE / cwd), if any; False: none
    """
    ws = W.resolve_or_none() if workspace is None else (workspace or None)   # False: no workspace
    cfg = _yaml(path or DEFAULTS_FILE)
    if overlay is None and ws is not None:
        overlay = ws.detection_config
    if overlay is not None:
        cfg = merge(cfg, _yaml(overlay))
    if ws is not None and not cfg.get("run_health", {}).get("airflow_snapshot"):
        cfg.setdefault("run_health", {})["airflow_snapshot"] = str(ws.airflow_snapshot)
    bpath = baselines or (ws.baselines if ws is not None else None)
    cfg["baselines"] = _yaml(bpath) if bpath else {}
    return cfg


def resolve_severity(cfg: dict, check_id: str, is_key: bool = False) -> str:
    """Look up severity for a check id (the part before ':' selects the rule)."""
    rule = cfg["severity"].get(check_id.split(":", 1)[0], "warn")
    if isinstance(rule, dict):
        return rule["key" if is_key else "other"]
    return rule
