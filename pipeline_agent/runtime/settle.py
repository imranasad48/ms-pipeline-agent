"""What Airflow knows about a run that the run record does not (the service's Airflow poller).

Two things a person would otherwise never be told:

  a run left "running"   a task that is killed (out of memory, a container stopped, a timeout)
                         never writes the end of its run. The record would say "running" forever.
                         When Airflow says the run ended, the record is closed with Airflow's
                         answer: failed, in the phase it had reached, and why.
  a failed load          the run-health check looks at the latest Airflow run of a DAG. A load
                         that failed and was followed at once by another run (a new delivery)
                         was never the latest when the poller looked. The latest FINISHED load of
                         the run record is asked about as well: when it failed, and Airflow says
                         that run failed, it is a failed load, raised beside any data incident.

Nothing is guessed: a run Airflow does not know, or does not call finished, is left alone.
"""
from __future__ import annotations

import datetime as dt
import sqlite3

from . import metadata as M

GRACE_S = 120.0                      # a run younger than this is not asked about
FINISHED = ("success", "failed")


def _q(db, sql: str, params=()) -> list:
    st = M.storage(db)
    if not st.exists():
        return []

    def q(con):
        con.row_factory = sqlite3.Row
        if not con.execute("SELECT 1 FROM sqlite_master WHERE name='_pa_runs'").fetchone():
            return []
        return [dict(r) for r in con.execute(sql, params)]
    try:
        return st.read(q, timeout_s=30)
    except FileNotFoundError:
        return []


def unfinished(db, now: dt.datetime | None = None) -> list:
    """Airflow runs the record still calls running, older than GRACE_S."""
    now = now or dt.datetime.now(dt.timezone.utc)
    out = []
    for r in _q(db, "SELECT pipeline_id, run_id, phase, started_at FROM _pa_runs WHERE status='running' "
                    "AND origin='airflow'"):
        try:
            age = (now - dt.datetime.fromisoformat(r["started_at"])).total_seconds()
        except (TypeError, ValueError):
            continue
        if age >= GRACE_S and "~" not in str(r["run_id"]):
            out.append(r)
    return out


def close_unfinished(db, af, log=print, now=None) -> list:
    """Close every run the record calls running that Airflow says has ended. Returns what was closed."""
    closed = []
    for r in unfinished(db, now):
        try:
            info = af.run(r["pipeline_id"], r["run_id"]) or {}
        except Exception as ex:                                   # noqa: BLE001  (asked again at the next poll)
            log(f"airflow-poller: could not ask Airflow about {r['pipeline_id']} {r['run_id']}: {ex}")
            continue
        state = info.get("state")
        if state not in FINISHED:
            continue
        tasks = {t.get("task_id"): t.get("state") for t in info.get("tasks") or []}
        task = str(r.get("phase") or "")
        how = tasks.get(task) or state
        why = (f"Airflow reports this run {state}, but the {task or 'running'} step never finished its record: "
               f"the task ended as '{how}' without saying why (it was stopped, killed or ran out of memory)")
        M.update_run(db, r["pipeline_id"], r["run_id"], status="failed", finished_at=M.utc_now(), error=why)
        _release_claims(db, r["run_id"])
        log(f"airflow-poller: {r['pipeline_id']} {r['run_id']}: {why}")
        closed.append({**r, "airflow_state": state, "error": why})
    return closed


def _release_claims(db, run_id: str) -> None:
    try:
        from ..dbt import cleaned as CL
        CL.release(M.storage(db).sibling("cleaned"), run_id)
    except Exception:                                             # noqa: BLE001  (no cleaned layer: nothing claimed)
        pass


def last_finished(db, pid: str) -> dict | None:
    rows = _q(db, "SELECT run_id, status, phase, error, started_at, finished_at FROM _pa_runs WHERE pipeline_id=? "
                  "AND origin='airflow' AND status IN ('succeeded','failed') ORDER BY started_at DESC, rowid DESC "
                  "LIMIT 1", (pid,))
    return rows[0] if rows else None


def failed_load(db, pid: str, af, latest_airflow_run: str | None) -> dict | None:
    """The observed evidence of a failed load the latest-run check did not see, or None."""
    run = last_finished(db, pid)
    if not run or run["status"] != "failed" or run["run_id"] == latest_airflow_run:
        return None
    try:
        info = af.run(pid, run["run_id"]) or {}
    except Exception:                                             # noqa: BLE001  (asked again at the next poll)
        return None
    if info.get("state") != "failed":
        return None
    failed = sorted(t["task_id"] for t in info.get("tasks") or [] if t.get("state") == "failed")
    return {"dag_id": pid, "run_id": run["run_id"], "logical_date": None, "state": "failed",
            "failed_tasks": failed, "start": run.get("started_at"), "end": run.get("finished_at"),
            "dag_paused": False, "not_the_latest_run": True}
