"""What the agent that wrote a table wants its owner to know: the choices only the owner can make, and the warnings
(brief AC, stage 4). Written by the agent into its job (``staging/notes.json``), shown on the page of the build and
on the table's page; no part of the pipeline, and nothing is decided by it."""
from __future__ import annotations

import json
from pathlib import Path

FILE = "notes.json"


def _lines(v) -> list:
    return [" ".join(str(x).split()) for x in ([v] if isinstance(v, str) else v if isinstance(v, list) else []) if str(x).strip()]


def read(job_dir) -> dict:
    """{"decisions": [...], "warnings": [...]} of one build ({} when it left none)."""
    try:
        doc = json.loads((Path(job_dir) / "staging" / FILE).read_text())
    except (OSError, ValueError):
        return {}
    out = {k: _lines(doc.get(k)) for k in ("decisions", "warnings")} if isinstance(doc, dict) else {}
    return out if any(out.values()) else {}


def of_table(jobs_dir, pid: str) -> dict:
    """The notes of the build the table in use comes from: the newest that was installed."""
    for f in sorted(Path(jobs_dir).glob("g-*/job.json"), reverse=True):
        try:
            job = json.loads(f.read_text())
        except (OSError, ValueError):
            continue
        if job.get("pipeline_id") == pid and job.get("status") == "succeeded" and (f.parent / "staging").is_dir():
            return read(f.parent)
    return {}
