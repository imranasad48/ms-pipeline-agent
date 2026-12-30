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
        # read the record again now that Airflow has answered: a busy Airflow answers seconds late, and a
        # run that finished its record meanwhile is not stopped (found in X4 bringing supply_chain back,
        # where a finished record was closed as stopped and its load started again)
        now_rec = _q(db, "SELECT status, phase FROM _pa_runs WHERE pipeline_id=? AND run_id=?",
                     (r["pipeline_id"], r["run_id"]))
        if not now_rec or now_rec[0]["status"] != "running":
            continue
        r = {**r, "phase": now_rec[0]["phase"]}
        tasks = {t.get("task_id"): t.get("state") for t in info.get("tasks") or []}
        task = str(r.get("phase") or "")
        how = tasks.get(task) or state
        from .pipeline import PHASES
        later = PHASES[PHASES.index(task) + 1] if task in PHASES[:-1] else ""
        if how == "success" and later:
            # the step on record finished; the run was stopped before the next one began (the record moves
            # to a step when it starts): found in X4, 7d, where this said the finished step "never finished"
            why = (f"Airflow reports this run {state}, but it never finished its record: the {task} step finished, "
                   f"and the {later} step ended as '{tasks.get(later) or 'not run'}' before it began (it was "
                   "stopped, killed or ran out of memory)")
        else:
            why = (f"Airflow reports this run {state}, but the {task or 'running'} step never finished its record: "
                   f"the task ended as '{how}' without saying why (it was stopped, killed or ran out of memory)")
        M._exec(db, [["UPDATE _pa_runs SET status='failed', finished_at=?, error=? WHERE pipeline_id=? "
                      "AND run_id=? AND status='running'", [M.utc_now(), why, r["pipeline_id"], r["run_id"]]]])
        if ((M.run_of(db, r["pipeline_id"], r["run_id"]) or {}).get("error") or "") != why:
            continue                                              # it finished its record in between
        _release_claims(db, r["pipeline_id"], r["run_id"])
        log(f"airflow-poller: {r['pipeline_id']} {r['run_id']}: {why}")
        closed.append({**r, "airflow_state": state, "error": why})
    return closed


STOPPED_WORDS = "never finished its record"          # in the error of a run closed by close_unfinished
NO_RECORD_WORDS = "this system holds no record of it"


def unrecorded(db, pid: str, dag: dict, now: dt.datetime | None = None) -> dict | None:
    """The latest Airflow run of ``pid`` when Airflow calls it finished and the run record holds no
    row for it at all (the task was stopped before it could write its first line), older than
    GRACE_S; else None. A test run ("~" in its id) is never asked about."""
    run = (dag or {}).get("latest_run") or {}
    rid = str(run.get("run_id") or "")
    if not rid or "~" in rid or run.get("state") not in FINISHED:
        return None
    end = run.get("end") or run.get("start")
    try:
        t = dt.datetime.fromisoformat(str(end).replace("Z", "+00:00"))
        t = t if t.tzinfo else t.replace(tzinfo=dt.timezone.utc)
        if ((now or dt.datetime.now(dt.timezone.utc)) - t).total_seconds() < GRACE_S:
            return None
    except (TypeError, ValueError):
        return None
    if _q(db, "SELECT 1 FROM _pa_runs WHERE pipeline_id=? AND run_id=?", (pid, rid)):
        return None
    if not M.storage(db).exists():
        return None
    return {"pipeline_id": pid, "run_id": rid, "airflow_state": run.get("state"), "phase": "",
            "error": f"Airflow reports run {rid} {run.get('state')}, but {NO_RECORD_WORDS}: the load was stopped "
                     "before it wrote its first line"}


def record_unrecorded(db, r: dict, table: str) -> None:
    """Write the run Airflow ran and the record lacks, closed as failed with why (so it is on record)."""
    M.start_run(db, r["pipeline_id"], r["run_id"], contract_version=None, origin="airflow", table=table)
    M.update_run(db, r["pipeline_id"], r["run_id"], status="failed", finished_at=M.utc_now(), error=r["error"])


AGAIN_WORDS = "The system started the load again through Airflow as run"


def still_to_start_again(db) -> list:
    """The pipelines whose latest run was stopped part-way (or left no record) and has not been started
    again: it could not be at the time (its loads were held, another run was in the way)."""
    rows = _q(db, "SELECT pipeline_id, run_id, status, error, phase, started_at, finished_at FROM _pa_runs WHERE origin='airflow' "
                  "AND run_id NOT LIKE '%~%' ORDER BY started_at DESC, rowid DESC")
    out, seen = [], set()
    for r in rows:
        if r["pipeline_id"] in seen:
            continue
        seen.add(r["pipeline_id"])
        text = str(r["error"] or "")
        if r["status"] == "failed" and (STOPPED_WORDS in text or NO_RECORD_WORDS in text) and AGAIN_WORDS not in text:
            out.append(r)
    return out


# A load that failed for good (Airflow's own tries are used up) is tried again after these waits, one after
# the other: its table must not stay behind until the next file arrives, which may be a week away (brief X8)
AGAIN_AFTER_MIN = (5, 15, 60, 360, 720)
STOPPED_AT_ONCE = 3                  # a load that was stopped part-way is started again at once this often first
# what a load would answer again on the same files: trying it again changes nothing. It runs again when a file, a
# rule or the pipeline changes
SAME_ANSWER = ("ValidationFailed", "SourceError", "ContractError", "BuildFailed", "SharedError")


def same_answer(error: str) -> bool:
    """Would this load fail the same way on the same files (a check, a missing column, a model that does
    not build)? Not when what it says is the warehouse's or the network's doing."""
    from .storage.bigquery import warehouse_fault
    text = str(error or "")
    return text.split(":", 1)[0].strip() in SAME_ANSWER and not warehouse_fault(text)


PASSING = ("WarehouseUnavailable", "StorageUnavailable", "ServiceUnreachable", "ConnectionError", "TimeoutError")


def passing(error: str) -> bool:
    """Is what stopped this load the storage or the way to it, and so no word on what was to be loaded? A first load
    that ends like this is tried once more as it is: nobody has to write the pipeline again for it."""
    from .storage.bigquery import warehouse_fault
    text = str(error or "")
    return text.split(":", 1)[0].strip().rsplit(".", 1)[-1] in PASSING or warehouse_fault(text)


OWN = ("OSError", "FileNotFoundError", "PermissionError", "IsADirectoryError", "NotADirectoryError", "KeyError", "IndexError",
       "TypeError", "AttributeError", "NameError", "UnboundLocalError", "RecursionError", "MemoryError", "UnicodeDecodeError")


def own_fault(error: str) -> bool:
    """Did a program of the system itself break? Only for a pipeline that holds no program of its own (dbt: a contract
    and queries): what it wrote wrong is said by dbt or by the reader of contracts, never by one of these."""
    return str(error or "").split(":", 1)[0].strip().rsplit(".", 1)[-1] in OWN


def times_again(db, run_id: str, limit: int = 20) -> int:
    """How many starts-again in a row led to this run, from the record."""
    n = 0
    while n < limit and (before := came_from(db, run_id)):
        n, run_id = n + 1, before
    return n


def again_at(run: dict, n: int) -> dt.datetime | None:
    """When a load that failed for good is tried again (``n``: how many times it was already); None when it
    is not: the same files would fail the same way, or every wait is used up."""
    text = str(run.get("error") or "")
    stopped = STOPPED_WORDS in text or NO_RECORD_WORDS in text
    if not stopped and same_answer(text):
        return None
    try:
        end = dt.datetime.fromisoformat(str(run.get("finished_at") or run.get("started_at")))
    except ValueError:                               # it left no record: when it ended is not known, only that it did
        end = dt.datetime.now(dt.timezone.utc)
    end = end if end.tzinfo else end.replace(tzinfo=dt.timezone.utc)
    if stopped and n < STOPPED_AT_ONCE:
        return end
    waits = AGAIN_AFTER_MIN[2:] if stopped else AGAIN_AFTER_MIN
    i = n - STOPPED_AT_ONCE if stopped else n
    return end + dt.timedelta(minutes=waits[i]) if i < len(waits) else None


def run_of(db, pid: str, run_id) -> dict | None:
    rows = _q(db, "SELECT pipeline_id, run_id, status, error, phase, started_at, finished_at FROM _pa_runs WHERE "
                  "pipeline_id=? AND run_id=?", (pid, str(run_id or "")))
    return rows[0] if rows else None


def within(run: dict, again: str | None, minutes: float) -> bool:
    """Is a failed load tried again at most this many minutes after it ended? Then nobody is needed for it. Not when
    that time went by and nothing has started: then waiting is no answer."""
    if not again:
        return False
    try:
        end = dt.datetime.fromisoformat(str(run.get("finished_at") or run.get("started_at")))
    except ValueError:
        return True                                  # it left no record at all: it is started again at once
    end = end if end.tzinfo else end.replace(tzinfo=dt.timezone.utc)
    at, wait = dt.datetime.fromisoformat(again), dt.timedelta(minutes=minutes)
    return at - end <= wait and dt.datetime.now(dt.timezone.utc) <= at + wait


def next_try(db, run: dict) -> dict:
    """What comes after a failed load, for every page and mail alike: {"again": time | None, "same": would the same
    files fail the same way}."""
    if not run or run.get("status") != "failed":
        return {"again": None, "same": False}
    stopped = any(x in str(run.get("error") or "") for x in (STOPPED_WORDS, NO_RECORD_WORDS))
    at = again_at(run, times_again(db, run["run_id"]))
    return {"again": at.isoformat(timespec="seconds") if at else None, "same": not stopped and same_answer(run.get("error"))}


def failed_for_good(db) -> list:
    """The pipelines whose latest run failed (not: was stopped part-way, ``still_to_start_again``) and has not
    been started again."""
    rows = _q(db, "SELECT pipeline_id, run_id, status, error, phase, started_at, finished_at FROM _pa_runs WHERE "
                  "origin='airflow' AND run_id NOT LIKE '%~%' ORDER BY started_at DESC, rowid DESC")
    out, seen = [], set()
    for r in rows:
        if r["pipeline_id"] in seen:
            continue
        seen.add(r["pipeline_id"])
        text = str(r["error"] or "")
        if r["status"] == "failed" and AGAIN_WORDS not in text and STOPPED_WORDS not in text and NO_RECORD_WORDS not in text:
            out.append(r)
    return out


def came_from(db, run_id: str) -> str | None:
    """The stopped run that ``run_id`` was started again for, from the record; None when it was not."""
    rows = _q(db, "SELECT run_id FROM _pa_runs WHERE error LIKE ? LIMIT 1", (f"%{AGAIN_WORDS} {run_id}.%",))
    return rows[0]["run_id"] if rows else None


def started_again(db, r: dict, new_run: str) -> None:
    """Say in the closed run's record that the load was started again through Airflow, and as which run."""
    rows = _q(db, "SELECT error FROM _pa_runs WHERE pipeline_id=? AND run_id=?", (r["pipeline_id"], r["run_id"]))
    was = str((rows[0] if rows else {}).get("error") or r.get("error") or "")
    M.update_run(db, r["pipeline_id"], r["run_id"],
                 error=(was + f" {AGAIN_WORDS} {new_run}.")[:2000])


def newer_run(db, pid: str, run_id: str) -> bool:
    """Has a run of ``pid`` started after ``run_id`` (it reads what that one would have)?"""
    rows = _q(db, "SELECT run_id FROM _pa_runs WHERE pipeline_id=? AND origin='airflow' AND run_id NOT LIKE '%~%' "
                  "ORDER BY started_at DESC, rowid DESC LIMIT 1", (pid,))
    return bool(rows) and rows[0]["run_id"] != run_id


def loaded_since(db, pid: str, run_id: str, since: str = "") -> dict | None:
    """The first load of ``pid`` that started after ``run_id`` and succeeded: the only evidence that a failed load
    is over (brief AC, stage 1). None when there is none on record. ``since``: after this moment instead, for a run
    that left no record."""
    began = (run_of(db, pid, run_id) or {}).get("started_at") or since
    if not began:
        return None
    rows = _q(db, "SELECT run_id, started_at, finished_at FROM _pa_runs WHERE pipeline_id=? AND origin='airflow' AND "
                  "status='succeeded' AND run_id NOT LIKE '%~%' AND run_id<>? AND started_at>=? ORDER BY started_at, rowid LIMIT 1",
              (pid, str(run_id), began))
    return rows[0] if rows else None


def _release_claims(db, pid: str, run_id: str) -> None:
    try:
        from ..dbt import cleaned as CL
        CL.release(M.storage(db).sibling("cleaned"), CL.owner(pid, run_id))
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
