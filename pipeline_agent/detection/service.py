"""One call that runs detection for one day and stores the incidents in the offline replay store.

An offline tool (the running system evaluates by detection pass: detection/watch.py). Every path defaults to the active workspace
(pipeline_agent/workspace.py), so host and container run the same code; inside the container the
workspace's data root and warehouse are remapped by PA_DATA_ROOT / PA_WAREHOUSE.
"""
from __future__ import annotations

import datetime as dt
from pathlib import Path

from .. import workspace as W
from . import config as C
from .checks.context import Context
from .engine import run_date
from .incidents import IncidentStore
from .manifest import load_manifests


def run_and_store(business_date: dt.date | str, data_root: Path | str | None = None,
                  manifests_dir: Path | None = None, db: Path | None = None,
                  warehouse: Path | None = None, store: bool = True,
                  workspace: "W.Workspace | None" = None) -> list:
    """Run every check for ``business_date``; upsert incidents into the incident DB."""
    if isinstance(business_date, str):
        business_date = dt.date.fromisoformat(business_date)
    ws = workspace or W.resolve_or_none()
    if ws is None and None in (data_root, manifests_dir, warehouse) or ws is None and store and db is None:
        ws = W.resolve()        # raises a clear "no workspace" error
    root = Path(data_root or ws.data_root)
    manifests_dir = Path(manifests_dir or ws.contracts)
    cfg = C.load_config(workspace=ws)
    manifests = load_manifests(manifests_dir, cfg)
    if not manifests:
        raise ValueError(f"no manifests in {manifests_dir}")
    ctx = Context(root.resolve(), Path(warehouse or ws.warehouse), cfg)
    incidents = run_date(manifests, business_date, ctx)
    if store:
        st = IncidentStore(db or ws.replay_db)
        try:
            st.save(incidents)
        finally:
            st.close()
    return incidents
