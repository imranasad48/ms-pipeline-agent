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
import importlib.util

from .context import PHASES


def dag_file_text(pipeline_id: str) -> str:
    return (f'"""Airflow DAG of pipeline {pipeline_id}: built by the runtime from contracts/{pipeline_id}.yaml '
            f'(docs/runtime.md)."""\n'
            "from pipeline_agent.runtime.dag import make_dag\n\n"
            f'dag = make_dag("{pipeline_id}")\n')


def pipeline_object(pipeline_id: str):
    """The Pipeline instance defined by the module ``<pipeline_id>.pipeline``."""
    from .pipeline import Pipeline
    # a task runs in a process forked from a long-lived one, which remembers what each folder held
    # when it last looked: a pipeline installed (or installed again) since then would not be found
    importlib.invalidate_caches()
    mod = _module(pipeline_id)
    found = [v for v in vars(mod).values() if isinstance(v, Pipeline) and v.id == pipeline_id]
    if len(found) != 1:
        raise RuntimeError(f"{pipeline_id}/pipeline.py must define exactly one Pipeline({pipeline_id!r}); "
                           f"found {len(found)}")
    return found[0]


def _module(pipeline_id: str):
    """``<pipeline_id>/pipeline.py`` of the pipelines folder. An installed library of the same name is found first by
    Python (the scheduler puts its folder last): then the file itself is loaded, whatever the name means elsewhere."""
    import sys
    from pathlib import Path
    file = next((f for p in sys.path if (f := Path(p or ".") / pipeline_id / "pipeline.py").is_file()
                 and "site-packages" not in f.parts), None)
    if file is not None:
        try:
            spec = importlib.util.find_spec(pipeline_id)
            mine = spec is not None and any(Path(x).resolve() == file.parent.resolve() for x in spec.submodule_search_locations or ())
        except (ImportError, ValueError, AttributeError):
            mine = False
        if not mine:
            spec = importlib.util.spec_from_file_location(f"pa_pipeline_{pipeline_id}", file)
            mod = importlib.util.module_from_spec(spec)
            spec.loader.exec_module(mod)
            return mod
    return importlib.import_module(f"{pipeline_id}.pipeline")


def run_task(pipeline_id: str, phase: str, **context):
    """Airflow task callable: one phase of one run (the Airflow run id names the run)."""
    run_id = context.get("run_id") or (context.get("dag_run").run_id if context.get("dag_run") else None)
    if not run_id:
        raise RuntimeError("no Airflow run id in the task context")
    from . import child
    from .holds import Held
    try:
        child.run_phase(pipeline_object(pipeline_id), phase, run_id)
    except Held as held:                       # a held load is not a failed run: the tasks are skipped
        from airflow.exceptions import AirflowSkipException
        raise AirflowSkipException(str(held)) from None


def contracts_folder():
    """The contracts folder, found without opening the workspace's storage. Every task process
    parses its DAG file first, under Airflow's import timeout (30 s); opening a BigQuery storage
    loads its client and pandas, which several tasks starting together on a busy machine did not
    finish in time (seen in brief T2: ten loads of one workspace failed so, at midnight)."""
    import os
    from pathlib import Path

    from .context import ENV
    if os.environ.get(ENV["contracts"]):
        return Path(os.environ[ENV["contracts"]])
    from .. import workspace as W
    return W.resolve().contracts


def orchestration(pipeline_id: str, contracts=None) -> dict:
    from pathlib import Path

    from ..detection.manifest import read_contract
    folder = Path(contracts) if contracts else contracts_folder()
    raw = read_contract(folder / f"{pipeline_id}.yaml")
    orch = raw.get("orchestration")
    if not orch:
        raise ValueError(f"contracts/{pipeline_id}.yaml has no orchestration")
    return {**orch, "_description": str(raw.get("brief") or "")[:200]}


def real_now() -> dt.datetime:
    """The real clock: the one Airflow dates its runs by (never the workspace's clock)."""
    return dt.datetime.now(dt.timezone.utc)


def airflow_start(start_date, now: dt.datetime | None = None) -> dt.datetime:
    """The start date Airflow is given: the contract's, unless that is still ahead of the real
    clock. Airflow creates no task for a run before its DAG's start date and calls such a run
    successful, so a contract whose dates live in the data's time (a replayed dataset, a pipeline
    made before its first day) would load nothing, silently, on every arrival. Then: yesterday."""
    start = dt.datetime.fromisoformat(str(start_date))
    now = now or real_now()
    aware = start if start.tzinfo else start.replace(tzinfo=dt.timezone.utc)
    if aware <= now - dt.timedelta(days=1):
        return start
    y = now - dt.timedelta(days=1)
    return dt.datetime(y.year, y.month, y.day)


def make_dag(pipeline_id: str, contracts=None):
    from airflow import DAG
    from airflow.operators.python import PythonOperator

    orch = orchestration(pipeline_id, contracts)
    with DAG(
        dag_id=pipeline_id,
        description=orch["_description"] or f"runtime pipeline {pipeline_id}",
        schedule=orch["schedule"],
        start_date=airflow_start(orch["start_date"]),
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
