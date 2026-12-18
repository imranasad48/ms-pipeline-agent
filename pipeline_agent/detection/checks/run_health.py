"""Run-health family: the warehouse table exists, has rows, and was loaded recently; and the
pipeline's latest Airflow run did not fail.

Airflow state comes from the run-state snapshot file (detection/airflow_state.py), never from
docker or Airflow. The DAG of a pipeline is the DAG whose dag_id is the manifest's pipeline_id
(dags/<pipeline_id>_dag.py). Per pipeline found in a fresh snapshot:
  run_health.airflow_run_failed  latest run's state is failed            -> critical
  run_health.dag_paused          DAG is paused                           -> info
  run_health.dag_never_run       DAG is active but has no run yet        -> info
A pipeline missing from the snapshot, a running/queued/successful latest run, or a missing or
stale snapshot give nothing (absence of evidence is not a failure).
"""
from __future__ import annotations

import datetime as dt
import sys

from ...runtime import storage as ST
from ..airflow_state import airflow_dags
from ..config import resolve_severity
from ..incidents import Finding
from ..manifest import Manifest
from .context import Context


def _parse_ts(text) -> dt.datetime | None:
    try:
        t = dt.datetime.fromisoformat(str(text).replace("Z", "+00:00"))
    except ValueError:
        return None
    return t if t.tzinfo else t.replace(tzinfo=dt.timezone.utc)


def check_run_health(manifest: Manifest, business_date: dt.date, ctx: Context) -> list[Finding]:
    """Warehouse checks (below) plus the Airflow run-state checks."""
    return check_warehouse(manifest, business_date, ctx) + check_airflow(manifest, ctx)


def check_airflow(manifest: Manifest, ctx: Context) -> list[Finding]:
    dags = airflow_dags(ctx)
    if dags is None:
        return []
    dag = dags.get(manifest.pipeline_id)
    if not isinstance(dag, dict):
        return []
    sid = f"airflow.{manifest.pipeline_id}"
    run = dag.get("latest_run") or None
    ctx.stats.evaluate("run_health.airflow")

    def finding(kind, expected, observed):
        ctx.stats.fire(kind)
        return [Finding(sid, kind, "run_health", resolve_severity(ctx.config, kind),
                        expected, observed, [f"dag:{manifest.pipeline_id}"])]

    if run and run.get("state") == "failed":
        return finding("run_health.airflow_run_failed", {"latest_run_state": "success"},
                       {"dag_id": manifest.pipeline_id, "run_id": run.get("run_id"),
                        "logical_date": run.get("logical_date"), "state": "failed",
                        "failed_tasks": list(run.get("failed_tasks") or []),
                        "start": run.get("start"), "end": run.get("end")})
    if dag.get("paused"):
        return finding("run_health.dag_paused", {"dag_paused": False},
                       {"dag_id": manifest.pipeline_id, "paused": True,
                        "latest_run_id": (run or {}).get("run_id")})
    if run is None:
        return finding("run_health.dag_never_run", {"dag_runs": ">= 1"},
                       {"dag_id": manifest.pipeline_id, "dag_runs": 0})
    return []


def check_warehouse(manifest: Manifest, business_date: dt.date, ctx: Context, due=None) -> list[Finding]:
    """Table present, non-empty, and MAX(<destination.load_time_column>) not too far before the
    day's end. Without a declared load-time column (or a table lacking it) only the existence and
    non-empty checks run.

    ``due``: the running service's judgment of when a refresh was really due (refresh_due.py: a
    callable giving {"due_at", "deadline", "why", ...} or None). Given, the table is stale only when
    it was not refreshed since that moment; the replayed evaluation (engine.py) leaves it out and
    keeps the day's-end rule, as its load times are the replayed days'."""
    cfg, table = ctx.config, manifest.dest_table
    sid = f"warehouse.{table}"
    ctx.stats.evaluate("run_health.table")

    def finding(kind, expected, observed):
        ctx.stats.fire(kind)
        return [Finding(sid, kind, "run_health", resolve_severity(cfg, kind),
                        expected, observed, [store.name])]

    store = ST.open_storage(ctx.warehouse_db)
    if not store.exists():
        return finding("run_health.table_missing", {"table": table},
                       {"reason": "warehouse db not found"})

    def state(con):
        cols = [r[1] for r in con.execute(f'PRAGMA table_info("{table}")')]
        if not cols:
            return cols, None, None, None
        n = con.execute(f'SELECT COUNT(*) FROM "{table}"').fetchone()[0]
        latest = (con.execute(f'SELECT MAX("{load_col}") FROM "{table}"').fetchone()[0]
                  if n and load_col in cols else None)
        # A run that succeeded brought the table up to date with its sources, also when it found
        # nothing new to load: an incremental load then writes no row, and the newest row's load
        # time stays where it was.
        ran = None
        if con.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='_pa_runs'").fetchone():
            ran = con.execute("SELECT MAX(finished_at) FROM _pa_runs WHERE pipeline_id=? AND destination_table=? "
                              "AND status='succeeded'", (manifest.pipeline_id, table)).fetchone()[0]
        return cols, n, latest, ran

    load_col = manifest.load_time_column
    try:
        # A pipeline may be loading the warehouse right now: read the last committed state
        # through the storage layer instead of failing on its journal or lock.
        cols, n, latest_raw, ran_raw = store.read(state, tables=[table])
    except ST.StorageUnavailable as e:
        ctx.stats.evaluate("run_health.warehouse_unavailable")
        print(f"[detection] run_health skipped for {table}: {e}", file=sys.stderr)
        return []
    if not cols:
        if store.awaiting_first_load(table):
            # the workspace was moved to another project and this table was not loaded into it
            # yet: the pages say "not loaded yet"; nothing went missing
            ctx.stats.evaluate("run_health.table_awaiting_first_load")
            return []
        if store.being_restored(table):
            # the storage removed it (an expiry) and its pipeline is loading it again: that is said
            # on the Storage page; a person is told here only if the reload does not happen
            ctx.stats.evaluate("run_health.table_being_restored")
            return []
        from ...runtime.storage import watch as W
        if table in W.expectations(store):
            # a table its loads recorded: the warehouse checks say whether it expired (the storage
            # loads it again) or was removed from outside, with the evidence
            ctx.stats.evaluate("run_health.table_watched")
            return []
        return finding("run_health.table_missing", {"table": table},
                       {"reason": "table not found"})
    if n == 0:
        return finding("run_health.table_empty", {"min_rows": 1}, {"rows": 0})
    if not load_col or load_col not in cols:
        return []
    newest_row = _parse_ts(latest_raw)
    ran = _parse_ts(ran_raw)
    latest = max((t for t in (newest_row, ran) if t), default=None)
    ctx.stats.evaluate("run_health.load_stale")
    if due is not None:
        max_lag = cfg["run_health"]["max_load_lag_hours"]
        d = due(max_lag)
        if d is None or (latest is not None and latest >= d["due_at"]):
            return []
        now = d.get("wall_now") or dt.datetime.now(dt.timezone.utc)
        return finding("run_health.load_stale", {"max_lag_hours": max_lag, "refresh_due_at": d["due_at"].isoformat(),
                                                 "why_due": d["why"]},
                       {"latest_loaded_at": latest.isoformat() if latest else None,
                        "newest_row_loaded_at": newest_row.isoformat() if newest_row else None,
                        "last_successful_run": ran.isoformat() if ran else None,
                        "clock": d["clock"], "workspace_now": d["workspace_now"],
                        "lag_hours": round((now - d["due_at"]).total_seconds() / 3600, 1)})
    day_end = dt.datetime.combine(business_date + dt.timedelta(days=1), dt.time.min,
                                  tzinfo=dt.timezone.utc)
    max_lag = cfg["run_health"]["max_load_lag_hours"]
    lag_h = (day_end - latest).total_seconds() / 3600 if latest else float("inf")
    ctx.stats.utilisation("run_health.load_stale", max(lag_h, 0.0), max_lag)
    if lag_h > max_lag:
        return finding("run_health.load_stale", {"max_lag_hours": max_lag},
                       {"latest_loaded_at": latest.isoformat() if latest else None,
                        "newest_row_loaded_at": newest_row.isoformat() if newest_row else None,
                        "last_successful_run": ran.isoformat() if ran else None,
                        "lag_hours": round(lag_h, 1)})
    return []


# ------------------------------------------------------------------ the runtime's view
def runtime_findings(manifest: Manifest, dag: dict | None, ctx: Context, today: dt.date, due=None) -> list:
    """Run-health findings of one pipeline for the running service (pipeline_agent/service.py: the
    Airflow poller), as plain dicts with the evidence fingerprint each was raised on.

    ``dag``: the pipeline's entry of the poller's fresh Airflow status (paused, last_run_id,
    last_run_state, last_run_failed_tasks, ...), or None when Airflow does not know the DAG: then
    nothing is reported (absence of evidence is not a failure).

    The DAG's state and its latest run are reported independently: a paused DAG whose last run
    failed is both `dag_paused` (info) and `airflow_run_failed` (critical), never one hiding the
    other. A paused or never-run DAG is not also reported as a stale load: it is stale by design.

    ``due``: when a refresh was really due (check_warehouse); the service always gives it.
    """
    if not isinstance(dag, dict):
        return []
    pid = manifest.pipeline_id
    out = []

    def add(source_id, kind, expected, observed, files, fingerprint):
        out.append({"source_id": source_id, "check_id": kind, "family": "run_health",
                    "severity": resolve_severity(ctx.config, kind), "expected": expected, "observed": observed,
                    "files": files, "fingerprint": str(fingerprint)})

    sid = f"airflow.{pid}"
    paused, run_id, state = bool(dag.get("paused")), dag.get("last_run_id"), dag.get("last_run_state")
    if state == "failed":
        add(sid, "run_health.airflow_run_failed", {"latest_run_state": "success"},
            {"dag_id": pid, "run_id": run_id, "logical_date": dag.get("last_run_logical_date"), "state": "failed",
             "failed_tasks": list(dag.get("last_run_failed_tasks") or []), "start": dag.get("last_run_start"),
             "end": dag.get("last_run_end"), "dag_paused": paused}, [f"dag:{pid}"], f"run:{run_id}")
    if paused:
        add(sid, "run_health.dag_paused", {"dag_paused": False},
            {"dag_id": pid, "paused": True, "latest_run_id": run_id}, [f"dag:{pid}"], "paused")
    elif not run_id:
        add(sid, "run_health.dag_never_run", {"dag_runs": ">= 1"}, {"dag_id": pid, "dag_runs": 0},
            [f"dag:{pid}"], "never_run")
    for f in check_warehouse(manifest, today - dt.timedelta(days=1), ctx, due=due):
        if f.check_id == "run_health.load_stale" and (paused or not run_id):
            continue
        add(f.source_id, f.check_id, f.expected, f.observed, list(f.files),
            f"{f.check_id}:{f.observed.get('latest_loaded_at', '')}")
    return out
