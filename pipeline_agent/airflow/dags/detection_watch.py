"""System DAG: one deterministic detection pass on a short interval. Detection follows the data.

Ships with the package (mounted read-only next to the workspace pipelines). No date is passed in:
each pass asks the service for the clock and the ledger of file hashes, evaluates the source periods
whose files arrived or changed (and the ones the clock made due), and reports the result to the
service's internal API. The service on the host owns the incidents; this task writes no state. If
the service is down the task fails and Airflow retries it; nothing is lost, because the ledger only
moves when a report has been applied. No LLM involved.

Interval: workspace.yaml `detection: {interval_minutes: N}` (default 15). The timed pass is for what
only the clock can tell (a file that is missing, late or incomplete past its tolerance, a silent
source) and a safety net: when a file becomes ready the service triggers a run of this DAG at once.
"""
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator


def _interval_minutes() -> float:
    try:
        from pipeline_agent import workspace as W
        return max(0.25, float(W.resolve().detection.get("interval_minutes", 15)))
    except BaseException:                 # noqa: BLE001  (no workspace at parse time: the default)
        return 15.0


def run_detection(**context) -> dict:
    from pipeline_agent import workspace as W
    from pipeline_agent.detection.watch import run_and_report

    ws = W.resolve()                     # $PA_WORKSPACE, set by the generated compose file
    ws.apply_timezone()                  # file mtimes are naive local times of the workspace's zone
    run = context.get("dag_run")
    return run_and_report(ws, log=print, run_id=getattr(run, "run_id", None))


with DAG(
    dag_id="detection_watch",
    description="System: deterministic detection pass over the workspace data (reports to the service)",
    schedule=timedelta(minutes=_interval_minutes()),
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=False,
    default_args={"retries": 3, "retry_delay": timedelta(seconds=30)},
    tags=["system", "detection", "monitoring"],
) as dag:
    PythonOperator(task_id="detect", python_callable=run_detection)
