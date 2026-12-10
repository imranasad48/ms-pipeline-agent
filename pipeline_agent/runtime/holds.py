"""Held loads: the runtime's side of the circuit breaker.

The incident life cycle (pipeline_agent/lifecycle.py) decides which pipelines are held and writes
them to ``<workspace>/state/internal/holds.json`` (the folder Airflow is given read-only); the runtime
only reads that file. A pipeline is held while
an incident that is still open says a period of one of its sources is missing, incomplete or stale:
loading then would replace a good table with one built from a hole. A held run reads nothing and
writes nothing: it is recorded in ``_pa_runs`` with status ``held`` and the reason, and the
destination keeps its last good state. The hold ends when the incident resolves or a person chooses
"load anyway" (recorded as a decision); the next run loads.

    {"updated_at": "...", "pipelines": {"<pipeline id>": [
        {"incident_id": ..., "source_id": ..., "period": ..., "check_id": ..., "since": ...}]}}
"""
from __future__ import annotations

import json
import os
import tempfile
from pathlib import Path


def path(state_dir) -> Path:
    """Where the held loads of a workspace are published: in the state folder the Airflow
    containers mount read-only, so a run inside Airflow sees the same holds as the service."""
    return Path(state_dir) / "internal" / "holds.json"


class Held(RuntimeError):
    """The pipeline's load is held; nothing was read or written."""


def read(path) -> dict:
    if not path:
        return {}
    try:
        doc = json.loads(Path(path).read_text())
    except (OSError, ValueError):
        return {}
    return doc.get("pipelines") or {}


def of(path, pipeline_id: str) -> list:
    return list(read(path).get(pipeline_id) or [])


def reason(holds: list) -> str:
    return "held: " + "; ".join(f"{h.get('source_id')} {h.get('period')} {h.get('check_id')} "
                                f"(incident {h.get('incident_id')})" for h in holds[:5]) + (
        f" and {len(holds) - 5} more" if len(holds) > 5 else "")


# ------------------------------------------------------------------ a pipeline on trial
# A new or replaced pipeline's first run goes into the test area. Airflow has to be told to run
# the DAG for that, and from that moment it also runs it on its schedule. Until the first run has
# succeeded, any other run of the pipeline is held: live is loaded only by a pipeline that was
# proven. The job that proves it publishes the trial beside the holds, with the time after which
# it no longer counts (a job that died cannot hold a pipeline for ever).
def trials_path(holds_path) -> Path:
    return Path(holds_path).with_name("trials.json")


def _trials(holds_path) -> dict:
    try:
        doc = json.loads(trials_path(holds_path).read_text())
    except (OSError, ValueError):
        return {}
    return doc if isinstance(doc, dict) else {}


def on_trial(holds_path, pipeline_id: str, now: float | None = None) -> dict | None:
    """The trial this pipeline is on, if it is and the trial has not run out."""
    import time
    if not holds_path:
        return None
    t = _trials(holds_path).get(pipeline_id)
    if not isinstance(t, dict) or float(t.get("until") or 0) <= (time.time() if now is None else now):
        return None
    return t


def _write_trials(holds_path, doc: dict) -> None:
    p = trials_path(holds_path)
    p.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp = tempfile.mkstemp(dir=p.parent, prefix=".trials_")
    with os.fdopen(fd, "w") as fh:
        json.dump(doc, fh, indent=1, sort_keys=True)
    os.chmod(tmp, 0o644)
    os.replace(tmp, p)


def set_trial(holds_path, pipeline_id: str, job: str, seconds: float) -> None:
    import time
    doc = _trials(holds_path)
    doc[pipeline_id] = {"job": job, "since": time.time(), "until": time.time() + max(float(seconds), 1.0)}
    _write_trials(holds_path, doc)


def clear_trial(holds_path, pipeline_id: str) -> None:
    doc = _trials(holds_path)
    if doc.pop(pipeline_id, None) is not None:
        _write_trials(holds_path, doc)


def trial_reason(trial: dict) -> str:
    return (f"held: this pipeline's first run is being proven in the test area (job {trial.get('job')}); "
            "live is loaded when that run has succeeded")


def write(path, pipelines: dict, updated_at: str) -> None:
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp = tempfile.mkstemp(dir=path.parent, prefix=".holds_")
    with os.fdopen(fd, "w") as fh:
        json.dump({"updated_at": updated_at, "pipelines": pipelines}, fh, indent=1, sort_keys=True)
    os.chmod(tmp, 0o644)
    os.replace(tmp, path)
