"""System DAG: run the deterministic detection engine daily against the workspace's data root.

Ships with the package (mounted read-only next to the workspace pipelines). Everything comes from
the workspace mounted in the container: PA_WORKSPACE (contracts, thresholds.yaml, learned values,
timezone, state/), PA_DATA_ROOT (the one data root, read-only) and PA_WAREHOUSE. Incidents go to
<workspace>/state/incidents.db, where the dashboard and `pa heal` read them. No LLM involved.

Runs for the logical date ({{ ds }}); trigger with conf {"business_date": "YYYY-MM-DD"} to check
another day. Days outside the data's date range (from the contracts' file patterns: the earliest to
the latest due date of any dated source) are skipped (a finite dataset would otherwise look
like an outage; R3 replaces this with a data watermark).
"""
from collections import Counter
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator


def run_detection(ds: str, dag_run=None, **_) -> dict:
    import datetime as dt

    from pipeline_agent import workspace as W
    from pipeline_agent.detection.manifest import load_manifests
    from pipeline_agent.detection.schedule import history_window
    from pipeline_agent.detection.service import run_and_store

    ws = W.resolve()                     # $PA_WORKSPACE, set by the generated compose file
    ws.apply_timezone()                  # file mtimes are naive local times of the workspace's zone
    conf = (dag_run.conf if dag_run else None) or {}
    day = conf.get("business_date") or ds
    root = ws.data_root
    print(f"detection {day}: workspace={ws.root} data_root={root} warehouse={ws.warehouse} "
          f"(exists={ws.warehouse.exists()}) contracts={ws.contracts} incidents_db={ws.incidents_db} tz={ws.timezone}")
    lo, hi = history_window(load_manifests(ws.contracts), root, mode="any")
    if not lo <= dt.date.fromisoformat(day) <= hi:
        print(f"detection {day}: outside the data range {lo}..{hi}; skipped")
        return {"business_date": day, "incidents": None, "skipped": True}
    incidents = run_and_store(day, workspace=ws)
    by_sev = Counter(i.severity for i in incidents)
    print(f"detection {day}: {len(incidents)} incident(s) {dict(by_sev)}")
    for i in incidents:
        print(f"  [{i.severity}] {i.pipeline_id}/{i.source_id} {i.check_id}")
    return {"business_date": day, "incidents": len(incidents), "by_severity": dict(by_sev),
            "data_root": str(root), "warehouse": str(ws.warehouse)}


with DAG(
    dag_id="detection_watch",
    description="System: deterministic data-quality watcher over the workspace data root (writes state/incidents.db)",
    schedule="@daily",
    start_date=datetime(2026, 11, 1),
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 1, "retry_delay": timedelta(minutes=2)},
    tags=["system", "detection", "monitoring"],
) as dag:
    PythonOperator(task_id="detect", python_callable=run_detection)
