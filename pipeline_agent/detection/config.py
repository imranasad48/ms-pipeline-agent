"""Detection settings: package defaults (config.yaml, generic thresholds only), deep-merged with the
workspace's threshold overrides (<ws>/thresholds.yaml), plus the learned values (<ws>/learned/,
one file per source, under ``cfg['learned']``).

thresholds.yaml:

    defaults:                 # overrides of config.yaml for every source
      nulls: {abs_delta: 0.08}
    sources:                  # overrides for one source (keys as in config.yaml)
      some_source_id:
        volume: {row_count_margin: 0.5}

Any key that config.yaml does not have is an error (so a typo never silently does nothing), and
dataset-specific settings are not thresholds: they belong in the contracts.

Paths for data, contracts, warehouse and incidents come from the workspace (see
pipeline_agent/workspace.py); nothing here defaults to a repository-relative path.
"""
from __future__ import annotations

import copy
from pathlib import Path

import yaml

from .. import workspace as W

PACKAGE_DIR = Path(__file__).resolve().parent
DEFAULTS_FILE = PACKAGE_DIR / "config.yaml"
NOT_PER_SOURCE = ("loading", "running", "learning", "severity", "run_health", "referential", "alert_rules")


class ThresholdsError(ValueError):
    pass


# Numbers earlier versions had and no check reads any more, with what is done instead. A workspace carries its own copy
# of every number (``starter``), so one that is gone from the package is still written there: it has no effect, that is
# said when the workspace starts, and it is no error. A name nobody ever had stays one.
AGENT_PAIRS = "which column became which is found out by the agent and checked against the values, not guessed from the names"
RETIRED = {("schema", "rename_min_name_similarity"): AGENT_PAIRS, ("schema", "rename_min_shared"): AGENT_PAIRS,
           ("schema", "rename_clear_by"): AGENT_PAIRS}


def retired(doc: dict) -> dict:
    """{"section.name": what is done instead} of the numbers a workspace still names and nothing reads any more."""
    parts = [(doc or {}).get("defaults") or {}, *((doc or {}).get("sources") or {}).values()]
    return {f"{a}.{b}": why for (a, b), why in RETIRED.items()
            if any(isinstance(p, dict) and isinstance(p.get(a), dict) and b in p[a] for p in parts)}


# The sections whose fixed numbers a new workspace carries in its own thresholds.yaml, each with its reason
STARTER = ("schema", "volume", "nulls", "value_range", "hygiene", "steps", "mix", "results", "alert_rules", "learning", "limits", "loading",
           "running")


def starter() -> str:
    """The thresholds.yaml of a new workspace: every fixed number of the checks and the loads, with its reason from
    the package's settings, under ``defaults:``. Any of them can be changed there, and most of them for one source
    under ``sources: {<id>: ...}``, without a change of the code."""
    text, doc = DEFAULTS_FILE.read_text().splitlines(), _yaml(DEFAULTS_FILE)
    lines, section = [], None
    for ln in text:
        if ln and not ln[0].isspace() and not ln.startswith("#"):
            section = ln.split(":", 1)[0]
        if section in STARTER and ln.strip() and not ln.startswith("#"):
            lines.append("# " + ln)
    return ("# The fixed numbers of this workspace's checks and loads. Change a value under `defaults:` for every source,\n"
            "# or give one source its own under `sources: {<id>: {<section>: {<name>: value}}}` (not for: "
            + ", ".join(k for k in STARTER if k in NOT_PER_SOURCE) + ").\n"
            "# What each number is and why it is so:\n#\n" + "\n".join(lines) + "\n#\n"
            + yaml.safe_dump({"defaults": {k: doc[k] for k in STARTER}}, sort_keys=False, allow_unicode=True))


def merge(base: dict, over: dict) -> dict:
    """Deep merge: dicts merge key by key, anything else in ``over`` replaces."""
    out = copy.deepcopy(base)
    for k, v in (over or {}).items():
        out[k] = merge(out[k], v) if isinstance(v, dict) and isinstance(out.get(k), dict) else copy.deepcopy(v)
    return out


def _yaml(path) -> dict:
    p = Path(path)
    return (yaml.safe_load(p.read_text()) or {}) if p.exists() else {}


def _check_keys(base, over, where: str, errors: list, path: tuple = ()) -> None:
    if not isinstance(over, dict):
        errors.append(f"{where}: must be a mapping")
        return
    for k, v in over.items():
        w = f"{where}.{k}" if where else str(k)
        if (*path, k) in RETIRED:
            continue
        if not isinstance(base, dict) or k not in base:
            if where.split(".")[-1] == "severity":
                continue                    # severity rules may name any check kind
            errors.append(f"{w}: unknown threshold (see pipeline_agent/detection/config.yaml)")
        elif isinstance(base[k], dict):
            _check_keys(base[k], v, w, errors, (*path, k))


def validate_thresholds(doc: dict, defaults: dict) -> list:
    errors: list = []
    if not isinstance(doc, dict):
        return ["thresholds: must be a mapping with `defaults` and/or `sources`"]
    for k in doc:
        if k not in ("defaults", "sources"):
            errors.append(f"{k}: unknown section (allowed: defaults, sources)")
    _check_keys(defaults, doc.get("defaults") or {}, "defaults", errors)
    srcs = doc.get("sources") or {}
    if not isinstance(srcs, dict):
        errors.append("sources: must be a mapping source_id -> overrides")
    else:
        for sid, over in srcs.items():
            for k in (over or {}):
                if k in NOT_PER_SOURCE:
                    errors.append(f"sources.{sid}.{k}: not a per-source setting")
            _check_keys(defaults, over or {}, f"sources.{sid}", errors)
    return errors


def load_learned(path) -> dict:
    """source_id -> learned document, from a learned/ folder (one <source_id>.yaml per source)."""
    p = Path(path) if path else None
    if p is None or not p.exists():
        return {}
    files = [p] if p.is_file() else sorted(p.glob("*.yaml"))
    out = {}
    for f in files:
        doc = _yaml(f)
        if isinstance(doc, dict) and doc.get("source_id"):
            out[doc["source_id"]] = doc
    return out


def load_config(path: Path | None = None, learned: Path | None = None,
                thresholds: Path | None = None, workspace: "W.Workspace | None" = None) -> dict:
    """Merged detection config.

    path        full base config (default: the package defaults)
    thresholds  the workspace's overrides file (default: <ws>/thresholds.yaml)
    learned     learned values: a learned/ folder or one file (default: <ws>/learned)
    workspace   explicit workspace; None: the active one ($PA_WORKSPACE / cwd), if any; False: none
    """
    ws = W.resolve_or_none() if workspace is None else (workspace or None)   # False: no workspace
    cfg = _yaml(path or DEFAULTS_FILE)
    if thresholds is None and ws is not None:
        thresholds = ws.thresholds
    doc = _yaml(thresholds) if thresholds is not None else {}
    errors = validate_thresholds(doc, cfg)
    if errors:
        raise ThresholdsError(f"{thresholds}:\n  " + "\n  ".join(errors))
    cfg = merge(cfg, doc.get("defaults") or {})
    cfg["per_source"] = copy.deepcopy(doc.get("sources") or {})
    if ws is not None and not cfg.get("run_health", {}).get("airflow_snapshot"):
        cfg.setdefault("run_health", {})["airflow_snapshot"] = str(ws.airflow_snapshot)
    lpath = learned or (ws.learned if ws is not None else None)
    cfg["learned"] = load_learned(lpath)
    if ws is not None:
        from .. import normal
        cfg["accepted"] = normal.by_source(ws.root)      # what somebody said is normal (brief X8, D2)
        cfg["fine"] = normal.fine(ws.root)               # and what each answer covers (kinds.py)
    return cfg


def source_config(cfg: dict, source_id: str) -> dict:
    """The config with this source's overrides applied (cached on the config dict)."""
    cache = cfg.setdefault("_per_source_cache", {})
    if source_id not in cache:
        over = (cfg.get("per_source") or {}).get(source_id)
        if over:
            shared = ("_per_source_cache", "learned", "per_source", "accepted", "fine")
            merged = merge({k: v for k, v in cfg.items() if k not in shared}, over)
            merged.update({k: cfg[k] for k in ("learned", "per_source", "accepted", "fine") if k in cfg})
            cache[source_id] = merged
        else:
            cache[source_id] = cfg
    return cache[source_id]


def resolve_severity(cfg: dict, check_id: str, is_key: bool = False) -> str:
    """Look up severity for a check id (the part before ':' selects the rule)."""
    rule = cfg["severity"].get(check_id.split(":", 1)[0], "warn")
    if isinstance(rule, dict):
        return rule["key" if is_key else "other"]
    return rule
