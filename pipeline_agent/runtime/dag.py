"""The Airflow DAG of a runtime pipeline: one factory call, settings from the contract.

A pipeline's DAG file is always exactly ``dag_file_text(<id>)``:

    from pipeline_agent.runtime.dag import make_dag

    dag = make_dag("<id>")

``make_dag`` reads ``orchestration`` from the pipeline's contract (schedule, start_date, retries,
retry_delay_minutes) and builds four tasks, extract >> transform >> validate >> load, each calling
``run_task``. Catch-up is always off and one run is active at a time. The pipeline module is
imported inside the task, so parsing the DAG file never imports pandas or the pipeline code.
"""
from __future__ import annotations

import datetime as dt
import importlib

from .context import PHASES


def dag_file_text(pipeline_id: str) -> str:
    return (f'"""Airflow DAG of pipeline {pipeline_id}: built by the runtime from contracts/{pipeline_id}.yaml '
            f'(docs/runtime.md)."""\n'
            "from pipeline_agent.runtime.dag import make_dag\n\n"
            f'dag = make_dag("{pipeline_id}")\n')


def pipeline_object(pipeline_id: str):
    """The Pipeline instance defined by the module ``<pipeline_id>.pipeline``."""
    from .pipeline import Pipeline
    mod = importlib.import_module(f"{pipeline_id}.pipeline")
    found = [v for v in vars(mod).values() if isinstance(v, Pipeline) and v.id == pipeline_id]
    if len(found) != 1:
        raise RuntimeError(f"{pipeline_id}/pipeline.py must define exactly one Pipeline({pipeline_id!r}); "
                           f"found {len(found)}")
    return found[0]


def run_task(pipeline_id: str, phase: str, **context):
    """Airflow task callable: one phase of one run (the Airflow run id names the run)."""
    run_id = context.get("run_id") or (context.get("dag_run").run_id if context.get("dag_run") else None)
    if not run_id:
        raise RuntimeError("no Airflow run id in the task context")
    from .holds import Held
    try:
        pipeline_object(pipeline_id).run_phase(phase, run_id, origin="airflow")
    except Held as held:                       # a held load is not a failed run: the tasks are skipped
        from airflow.exceptions import AirflowSkipException
        raise AirflowSkipException(str(held)) from None


def orchestration(pipeline_id: str, contracts=None) -> dict:
    from pathlib import Path

    from ..detection.manifest import read_contract
    from .context import resolve
    folder = Path(contracts) if contracts else resolve().contracts
    raw = read_contract(folder / f"{pipeline_id}.yaml")
    orch = raw.get("orchestration")
    if not orch:
        raise ValueError(f"contracts/{pipeline_id}.yaml has no orchestration")
    return {**orch, "_description": str(raw.get("brief") or "")[:200]}


def make_dag(pipeline_id: str, contracts=None):
    from airflow import DAG
    from airflow.operators.python import PythonOperator

    orch = orchestration(pipeline_id, contracts)
    with DAG(
        dag_id=pipeline_id,
        description=orch["_description"] or f"runtime pipeline {pipeline_id}",
        schedule=orch["schedule"],
        start_date=dt.datetime.fromisoformat(str(orch["start_date"])),
        catchup=False,
        max_active_runs=1,
        default_args={"retries": int(orch.get("retries", 1)),
                      "retry_delay": dt.timedelta(minutes=float(orch.get("retry_delay_minutes", 2)))},
        tags=["generated", "runtime"],
    ) as dag:
        tasks = [PythonOperator(task_id=ph, python_callable=run_task,
                                op_kwargs={"pipeline_id": pipeline_id, "phase": ph}) for ph in PHASES]
        for a, b in zip(tasks, tasks[1:]):
            a >> b
    return dag
