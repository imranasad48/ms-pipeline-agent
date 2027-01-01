"""The run record: what every run read, built, checked and wrote.

It is reached only through the storage layer (pipeline_agent/runtime/storage): every function here
takes the ADDRESS of a storage (``db``: a local warehouse file, or the address of a storage that
lives elsewhere) and reads or writes that storage's run record.

Seven tables, created on first use, written by the runtime only (pipelines never touch them):

  _pa_runs            one row per (pipeline_id, run_id)
      pipeline_id, run_id        the pipeline and the run (Airflow run id, or the runner's)
      contract_version           `version` of the contract the run used
      origin                     airflow | runner (a test run by a generation job or healing)
      status                     running | succeeded | failed | held (the load was held before
                                 anything was read, runtime/holds.py; `error` says why)
      phase                      the phase running now, or the one that failed (extract,
                                 transform, validate, load); 'done' after a successful load
      started_at, finished_at    UTC ISO 8601 (finished_at null while running)
      destination_table          the table the run builds
      load_mode                  full_refresh (the only mode so far)
      load_time                  the value written into the load-time column (UTC ISO 8601)
      rows_read                  sum over every file of every source
      rows_built                 rows the transform produced
      rows_written               rows in the table after the swap (null until loaded)
      checks_total, checks_failed
      error                      the failure, shortened (null on success)

  _pa_run_sources     one row per (pipeline_id, run_id, source_id): files, rows, bad_files
  _pa_run_files       one row per file read: source_id, file (data-root relative, '#table' for
                      sqlite), period (from the file name, null if undated), status (ok, empty,
                      truncated, unreadable; arriving or incomplete: not ready, left out), rows, bytes
  _pa_check_results   one row per validation check: check_id, check_type, passed (0/1),
                      rows_checked, failing_rows, sample_json (up to 5 offending rows), message,
                      description

  _pa_run_quarantine  one row per (pipeline_id, run_id, quarantine rule): rule, source_id, rows set
                      aside, files touched, worst_fraction (largest share of one file), max_fraction
                      (the rule's bound; null for unparseable lines no rule contains), within_bound
  _pa_quarantine      the rows currently set aside for each pipeline (replaced by every load):
                      run_id, rule_id, rule, reason, source_id, source_file, period, row (record
                      index in the file as read; the line number for an unparseable line), original
                      (the record as JSON, or the raw line), quarantined_at

  _pa_table_states    one row per successful load: table_name, recorded_at, contract_version,
                      columns_json ([[column, declared type], ...] of the table as loaded),
                      schema_hash (of columns_json), warehouse_bytes (size of the warehouse file
                      after the load). The history of a table's schema and of the warehouse's
                      size starts with the first load after this table existed.

  _pa_run_tries       a try of a run that failed and was followed by another try of the SAME run
                      (Airflow tries a failed task again under the same run id): try (1, 2, ...),
                      status (always failed), phase, started_at, finished_at, checks and error, as
                      they stood when the next try began. The run's own row says how it stands now.

Dashboards read "the latest run of a pipeline" as the _pa_runs row with the greatest started_at
for that pipeline_id, and join the other three tables on (pipeline_id, run_id). Every write is a
short transaction of statements, applied by the one process that writes the record file
(runtime/storage/owner.py): a pipeline task in the Airflow containers sends its statements there.
"""
from __future__ import annotations

import datetime as dt
import json
import sqlite3
from pathlib import Path

TABLES = ("_pa_runs", "_pa_run_sources", "_pa_run_files", "_pa_check_results", "_pa_run_quarantine")
QUARANTINE = "_pa_quarantine"
DDL = """
CREATE TABLE IF NOT EXISTS _pa_runs (
  pipeline_id TEXT NOT NULL, run_id TEXT NOT NULL, contract_version INTEGER, origin TEXT,
  status TEXT NOT NULL, phase TEXT, started_at TEXT NOT NULL, finished_at TEXT,
  destination_table TEXT, load_mode TEXT, load_time TEXT, rows_read INTEGER, rows_built INTEGER,
  rows_written INTEGER, checks_total INTEGER, checks_failed INTEGER, error TEXT,
  PRIMARY KEY (pipeline_id, run_id));
CREATE TABLE IF NOT EXISTS _pa_run_tries (
  pipeline_id TEXT NOT NULL, run_id TEXT NOT NULL, try INTEGER NOT NULL, status TEXT, phase TEXT,
  started_at TEXT, finished_at TEXT, checks_total INTEGER, checks_failed INTEGER, error TEXT,
  PRIMARY KEY (pipeline_id, run_id, try));
CREATE TABLE IF NOT EXISTS _pa_load_jobs (
  pipeline_id TEXT NOT NULL, run_id TEXT NOT NULL, phase TEXT NOT NULL, queries INTEGER NOT NULL, uploads INTEGER NOT NULL,
  bytes_billed INTEGER NOT NULL, recorded_at TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS _pa_phase_use (
  pipeline_id TEXT NOT NULL, run_id TEXT NOT NULL, phase TEXT NOT NULL, started_at TEXT NOT NULL, seconds REAL,
  peak_mb REAL, ended TEXT);
CREATE TABLE IF NOT EXISTS _pa_run_sources (
  pipeline_id TEXT NOT NULL, run_id TEXT NOT NULL, source_id TEXT NOT NULL, files INTEGER,
  rows INTEGER, bad_files INTEGER, PRIMARY KEY (pipeline_id, run_id, source_id));
CREATE TABLE IF NOT EXISTS _pa_run_files (
  pipeline_id TEXT NOT NULL, run_id TEXT NOT NULL, source_id TEXT NOT NULL, file TEXT NOT NULL,
  period TEXT, status TEXT, rows INTEGER, bytes INTEGER,
  PRIMARY KEY (pipeline_id, run_id, source_id, file));
CREATE TABLE IF NOT EXISTS _pa_check_results (
  pipeline_id TEXT NOT NULL, run_id TEXT NOT NULL, check_id TEXT NOT NULL, check_type TEXT,
  passed INTEGER, rows_checked INTEGER, failing_rows INTEGER, sample_json TEXT, message TEXT,
  description TEXT, PRIMARY KEY (pipeline_id, run_id, check_id));
CREATE TABLE IF NOT EXISTS _pa_run_quarantine (
  pipeline_id TEXT NOT NULL, run_id TEXT NOT NULL, rule_id TEXT NOT NULL, rule TEXT, source_id TEXT,
  rows INTEGER, files INTEGER, worst_fraction REAL, max_fraction REAL, within_bound INTEGER,
  PRIMARY KEY (pipeline_id, run_id, rule_id));
CREATE TABLE IF NOT EXISTS _pa_quarantine (
  pipeline_id TEXT NOT NULL, run_id TEXT NOT NULL, rule_id TEXT NOT NULL, rule TEXT, reason TEXT,
  source_id TEXT, source_file TEXT, period TEXT, row INTEGER, original TEXT, quarantined_at TEXT);
CREATE TABLE IF NOT EXISTS _pa_table_states (
  pipeline_id TEXT NOT NULL, run_id TEXT NOT NULL, table_name TEXT NOT NULL, recorded_at TEXT NOT NULL,
  contract_version INTEGER, columns_json TEXT NOT NULL, schema_hash TEXT NOT NULL, warehouse_bytes INTEGER,
  PRIMARY KEY (pipeline_id, run_id));
CREATE INDEX IF NOT EXISTS _pa_quarantine_pipeline ON _pa_quarantine (pipeline_id);
CREATE INDEX IF NOT EXISTS _pa_runs_latest ON _pa_runs (pipeline_id, started_at);
"""
BUSY_MS = 60_000


def utc_now() -> str:
    return dt.datetime.now(dt.timezone.utc).replace(microsecond=0).isoformat()


def storage(db):
    """The storage an address names (the one way this module reaches a warehouse)."""
    from .storage import open_storage
    return open_storage(db)


def connect(db) -> sqlite3.Connection:
    """A read-write connection to the run record of the storage at ``db`` (its writer only:
    storage/owner.py)."""
    return storage(db).connect()


def ensure(con: sqlite3.Connection) -> None:
    con.executescript(DDL)


def _exec(db, statements: list) -> None:
    """Statements on the run record, in one transaction, by the process that writes it."""
    storage(db).execute(statements, ddl=DDL)


STOPPED_TRY = ("the program that ran the try was stopped with it, so nothing was left to record how it ended (the system's "
               "own programs were stopped, or the computer was)")


def _keep_try(pid: str, run_id: str, statuses: tuple) -> list:
    """The statement that puts the run's row, as it stands, among its earlier tries, if it failed (or, with
    "running", was stopped without a word): nothing a later try does can overwrite that."""
    marks = ",".join("?" * len(statuses))
    return ["INSERT INTO _pa_run_tries SELECT pipeline_id, run_id, (SELECT COUNT(*) + 1 FROM _pa_run_tries t WHERE "
            "t.pipeline_id=r.pipeline_id AND t.run_id=r.run_id), 'failed', phase, started_at, COALESCE(finished_at, ?), "
            "checks_total, checks_failed, COALESCE(error, ?) FROM _pa_runs r WHERE pipeline_id=? AND run_id=? "
            f"AND status IN ({marks})", [utc_now(), STOPPED_TRY, pid, run_id, *statuses]]


def next_try(db, pid: str, run_id: str, phase: str) -> None:
    """A step of a run begins. When the run's record says it failed, this is another try of it: the failure
    is kept as an earlier try, and the run is under way again until this one ends."""
    _exec(db, [_keep_try(pid, run_id, ("failed",)),
               ["UPDATE _pa_runs SET phase=?, finished_at=CASE status WHEN 'failed' THEN NULL ELSE finished_at END, "
                "error=CASE status WHEN 'failed' THEN NULL ELSE error END, "
                "status=CASE status WHEN 'failed' THEN 'running' ELSE status END WHERE pipeline_id=? AND run_id=?",
                [phase, pid, run_id]]])


def record_phase(db, pid: str, run_id: str, phase: str, at: str, seconds: float, peak_mb: float, ended: str) -> None:
    """What one try of a step took, and how it ended ("" = well): kept for every try."""
    _exec(db, [["INSERT INTO _pa_phase_use VALUES (?,?,?,?,?,?,?)", [pid, run_id, phase, at, seconds, peak_mb, ended[:2000]]]])


def record_jobs(db, pid: str, run_id: str, phase: str, doc: dict) -> None:
    """What one try of a step asked of a warehouse (runtime/storage/jobs.py); nothing where it asked nothing."""
    if doc["queries"] or doc["uploads"]:
        _exec(db, [["INSERT INTO _pa_load_jobs VALUES (?,?,?,?,?,?,?)",
                    [pid, run_id, phase, doc["queries"], doc["uploads"], doc["bytes_billed"], utc_now()]]])


def jobs_of(db, pid: str | None = None) -> dict:
    """{(pipeline, run): {"queries", "uploads", "bytes_billed", "steps": {step: the same}}}: every try of every step counts."""
    st = storage(db)
    if not st.exists():
        return {}

    def q(con):
        if not con.execute("SELECT 1 FROM sqlite_master WHERE name='_pa_load_jobs'").fetchone():
            return []
        return con.execute("SELECT pipeline_id, run_id, phase, SUM(queries), SUM(uploads), SUM(bytes_billed) FROM _pa_load_jobs"
                           + (" WHERE pipeline_id=?" if pid else "") + " GROUP BY 1, 2, 3 ORDER BY MIN(rowid)", (pid,) if pid else ()).fetchall()
    out: dict = {}
    for p, run, phase, *n in st.read(q, timeout_s=10):
        one = out.setdefault((p, run), {"queries": 0, "uploads": 0, "bytes_billed": 0, "steps": {}})
        one["steps"][phase] = dict(zip(("queries", "uploads", "bytes_billed"), n))
        for k, v in one["steps"][phase].items():
            one[k] += v
    return out


def phases_of(db, pid: str, run_id: str) -> list:
    """Every try of every step of one run, in order: [{"phase", "started_at", "seconds", "peak_mb", "ended"}]."""
    st = storage(db)
    if not st.exists():
        return []

    def q(con):
        if not con.execute("SELECT 1 FROM sqlite_master WHERE name='_pa_phase_use'").fetchone():
            return []
        return [dict(zip(("phase", "started_at", "seconds", "peak_mb", "ended"), r)) for r in con.execute(
            "SELECT phase, started_at, seconds, peak_mb, ended FROM _pa_phase_use WHERE pipeline_id=? AND run_id=? "
            "ORDER BY rowid", (pid, run_id))]
    return st.read(q, timeout_s=10)


# in the error of a run that ended badly after its table was written: the table holds its rows
WRITTEN = "The table had been written before that: it holds this load."


def holds_load(db, pid: str, run_id: str) -> bool:
    """Does the live table hold what this run loaded (whatever became of the run after that)?"""
    st = storage(db)
    if not st.exists():
        return False

    def q(con):
        if not con.execute("SELECT 1 FROM sqlite_master WHERE name='_pa_load_state'").fetchone():
            return None
        return con.execute("SELECT last_run_id, table_name, table_check FROM _pa_load_state WHERE pipeline_id=?", (pid,)).fetchone()
    r = st.read(q, timeout_s=10)
    return bool(r and r[0] == run_id and st.identity(r[1]) == r[2])


def tries(db, pid: str | None = None) -> list:
    """Every failed try that another try of the same run followed, newest first."""
    st = storage(db)
    if not st.exists():
        return []

    def q(con):
        con.row_factory = sqlite3.Row
        if not con.execute("SELECT 1 FROM sqlite_master WHERE name='_pa_run_tries'").fetchone():
            return []
        return [dict(r) for r in con.execute(
            "SELECT * FROM _pa_run_tries" + (" WHERE pipeline_id=?" if pid else "") + " ORDER BY finished_at DESC, try DESC",
            (pid,) if pid else ())]
    return st.read(q, timeout_s=10)


def start_run(db: Path, pid: str, run_id: str, *, contract_version, origin: str, table: str,
              load_mode: str = "full_refresh") -> None:
    st = [_keep_try(pid, run_id, ("failed", "running")),
          ["DELETE FROM _pa_runs WHERE pipeline_id=? AND run_id=?", [pid, run_id]],
          ["INSERT INTO _pa_runs (pipeline_id, run_id, contract_version, origin, status, phase, "
           "started_at, destination_table, load_mode) VALUES (?,?,?,?,?,?,?,?,?)",
           [pid, run_id, contract_version, origin, "running", "extract", utc_now(), table, load_mode]]]
    st += [[f"DELETE FROM {t} WHERE pipeline_id=? AND run_id=?", [pid, run_id]] for t in TABLES[1:]]
    _exec(db, st)


def update_run(db: Path, pid: str, run_id: str, **fields) -> None:
    if not fields:
        return
    cols = ", ".join(f"{k}=?" for k in fields)
    _exec(db, [[f"UPDATE _pa_runs SET {cols} WHERE pipeline_id=? AND run_id=?", [*fields.values(), pid, run_id]]])


def record_reads(db: Path, pid: str, run_id: str, files: dict) -> int:
    """files: source_id -> [FileRead]. Returns total rows read."""
    total = sum(f.rows for fl in files.values() for f in fl)
    st = [["DELETE FROM _pa_run_sources WHERE pipeline_id=? AND run_id=?", [pid, run_id]],
          ["DELETE FROM _pa_run_files WHERE pipeline_id=? AND run_id=?", [pid, run_id]]]
    for sid, fl in files.items():
        st.append(["INSERT INTO _pa_run_sources VALUES (?,?,?,?,?,?)",
                   [pid, run_id, sid, len(fl), sum(f.rows for f in fl), sum(f.status not in ("ok", "empty") for f in fl)]])
        st.append(["INSERT OR REPLACE INTO _pa_run_files VALUES (?,?,?,?,?,?,?,?)",
                   [[pid, run_id, sid, f.rel, f.period, f.status, f.rows, f.size] for f in fl], "many"])
    st.append(["UPDATE _pa_runs SET rows_read=? WHERE pipeline_id=? AND run_id=?", [total, pid, run_id]])
    _exec(db, st)
    return total


def record_checks(db: Path, pid: str, run_id: str, results: list) -> None:
    _exec(db, [
        ["DELETE FROM _pa_check_results WHERE pipeline_id=? AND run_id=?", [pid, run_id]],
        ["INSERT INTO _pa_check_results VALUES (?,?,?,?,?,?,?,?,?,?)",
         [[pid, run_id, r.id, r.type, int(r.passed), r.rows_checked, r.failing_rows,
           json.dumps(r.sample, default=str), r.message, r.description] for r in results], "many"],
        ["UPDATE _pa_runs SET checks_total=?, checks_failed=? WHERE pipeline_id=? AND run_id=?",
         [len(results), sum(not r.passed for r in results), pid, run_id]]])


def carried_checks(db, pid: str) -> tuple:
    """(run id, [CheckResult]) of the load that built the table a pipeline serves now: what a run that
    had nothing new to build reports, marked as carried from that run (brief T2). (None, []) when no
    load is recorded."""
    from .checks import CheckResult
    st = storage(db)
    if not st.exists():
        return None, []

    def q(con):
        have = {r[0] for r in con.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        if not {"_pa_table_states", "_pa_check_results"} <= have:
            return None, []
        row = con.execute("SELECT run_id FROM _pa_table_states WHERE pipeline_id=? ORDER BY recorded_at DESC, "
                          "rowid DESC LIMIT 1", (pid,)).fetchone()
        if row is None:
            return None, []
        rows = con.execute("SELECT check_id, check_type, passed, rows_checked, failing_rows, sample_json, message, "
                           "description FROM _pa_check_results WHERE pipeline_id=? AND run_id=?",
                           (pid, row[0])).fetchall()
        return row[0], rows
    rid, rows = st.read(q)
    out = []
    for cid, typ, ok, n, bad, sample, msg, desc in rows:
        try:
            sample = json.loads(sample or "[]")
        except ValueError:
            sample = []
        out.append(CheckResult(id=cid, type=typ, passed=bool(ok), rows_checked=int(n or 0), failing_rows=int(bad or 0),
                               sample=sample, message=(f"{msg} " if msg else "") + f"(carried: nothing new since run {rid}, "
                               "which validated this table)", description=desc or ""))
    return rid, out


def record_quarantine(db: Path, pid: str, run_id: str, outcomes: list) -> None:
    """Rows set aside per rule in this run (runtime/quarantine.py `outcomes`)."""
    _exec(db, [
        ["DELETE FROM _pa_run_quarantine WHERE pipeline_id=? AND run_id=?", [pid, run_id]],
        ["INSERT INTO _pa_run_quarantine VALUES (?,?,?,?,?,?,?,?,?,?)",
         [[pid, run_id, o["rule_id"], o["rule"], o["source_id"], o["rows"], o["files"],
           o["worst_fraction"], o["max_fraction"], int(o["within_bound"])] for o in outcomes], "many"]])


def replace_quarantine(db: Path, pid: str, run_id: str, entries: list) -> None:
    """The pipeline's quarantine rows become those of the run that just loaded (full refresh)."""
    at = utc_now()
    _exec(db, [
        ["DELETE FROM _pa_quarantine WHERE pipeline_id=?", [pid]],
        ["INSERT INTO _pa_quarantine VALUES (?,?,?,?,?,?,?,?,?,?,?)",
         [[pid, run_id, q["rule_id"], q["rule"], q["reason"], q["source_id"], q["source_file"],
           q["period"], q["row"], q["original"], at] for q in entries], "many"]])


def record_table_state(db: Path, pid: str, run_id: str, table: str, contract_version=None) -> None:
    """The loaded table's columns and the warehouse's size, once per successful load."""
    import hashlib
    st = storage(db)
    info = st.info(table) or {}
    cols = json.dumps(info.get("columns") or [])
    size = st.size_bytes()
    _exec(db, [["INSERT OR REPLACE INTO _pa_table_states VALUES (?,?,?,?,?,?,?,?)",
                [pid, run_id, table, utc_now(), contract_version, cols, hashlib.sha1(cols.encode()).hexdigest()[:16],
                 size]]])


def run_status(db: Path, pid: str, run_id: str) -> str | None:
    st = storage(db)
    if not st.exists():
        return None

    def q(con):
        if not con.execute("SELECT 1 FROM sqlite_master WHERE name='_pa_runs'").fetchone():
            return None
        r = con.execute("SELECT status FROM _pa_runs WHERE pipeline_id=? AND run_id=?", (pid, run_id)).fetchone()
        return r[0] if r else None
    return st.read(q, timeout_s=30)


def quarantine_rows(db: Path, pid: str, limit: int | None = None) -> list:
    """The rows currently set aside for a pipeline (what the dashboard shows)."""
    st = storage(db)
    if not st.exists():
        return []

    def q(con):
        con.row_factory = sqlite3.Row
        if not con.execute("SELECT 1 FROM sqlite_master WHERE name='_pa_quarantine'").fetchone():
            return []
        sql = ("SELECT run_id, rule_id, rule, reason, source_id, source_file, period, row, original, "
               "quarantined_at FROM _pa_quarantine WHERE pipeline_id=? ORDER BY source_file, row")
        return [dict(r) for r in con.execute(sql + (f" LIMIT {int(limit)}" if limit else ""), (pid,))]
    return st.read(q, timeout_s=10)


def failure_words(db, pid: str, run_id: str | None, log=None) -> str:
    """Why a run failed, for a person: where it stopped and which checks failed, from the run
    record ('' when the record has no failed run of that id, or cannot be read now: ``log`` is
    then told why, brief X4, 4.2; the caller keeps what it recorded before)."""
    try:
        run = latest_run(db, pid)
        if run and run_id and run.get("run_id") != run_id:
            run = run_of(db, pid, run_id)                 # a failed run another run has followed already
    except Exception as ex:                               # noqa: BLE001  (the record cannot be read now)
        if log:
            log(f"run record of {pid} could not be read for run {run_id}: {type(ex).__name__}: {str(ex)[:200]}")
        return ""
    if not run or run.get("status") != "failed" or (run_id and run.get("run_id") != run_id):
        return ""
    table = run.get("destination_table") or pid
    from ..assumed import told
    every = [c for c in run.get("checks") or [] if not c.get("passed") and not told(c)]
    broken = [c for c in every if str(c.get("message") or "").startswith("could not run")]
    bad = [c for c in every if c not in broken]               # a check that could not run found nothing in the data
    more = (f" {len(broken)} more of its checks could not run." if len(broken) != 1 else
            " One more of its checks could not run.") if broken else ""
    if broken and not bad:
        return (f"The load of {table} failed while checking the table: {len(broken)} of its {len(run['checks'])} checks "
                f"could not run ({str(broken[0]['message'])[len('could not run: '):][:300]}) Nothing was loaded: the "
                "table is as its last good load left it.")
    if bad:
        shown = "; ".join(f"{c['check_id']}" + (f" ({c['failing_rows']:,} offending row(s))" if c.get("failing_rows") else
                                                (f" ({str(c['message'])[:120]})" if c.get("message") else ""))
                          for c in bad[:6])
        return (f"The load of {table} stopped at its checks: {len(bad)} of {len(run['checks'])} failed ({shown}"
                + (" ..." if len(bad) > 6 else "") + "). Nothing was loaded: the table is as its last good load left it."
                + more)
    step = {"extract": "reading the sources", "transform": "building the table", "validate": "checking the table",
            "load": "loading the table"}.get(str(run.get("phase")), "running")
    try:
        there = holds_load(db, pid, str(run.get("run_id")))
    except Exception:                                     # noqa: BLE001  (the record of the run says what it knew)
        there = False
    said = str(run.get("error") or "no reason was recorded")
    if there or WRITTEN in said:
        return f"The load of {table} failed while {step}: {said.replace(WRITTEN, '').strip()[:600]} {WRITTEN}"
    return (f"The load of {table} failed while {step}: {said[:600]} "
            "Nothing was loaded: the table is as its last good load left it.")


# ------------------------------------------------------------------ reading (dashboards, jobs)
def latest_done(db: Path, pid: str) -> dict | None:
    """The run the table stands on: the latest that succeeded. One that is still loading has written its list of
    files already and its rows not yet, so nothing may be concluded from it about the table."""
    st = storage(db)
    if not st.exists():
        return None

    def q(con):
        if not con.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='_pa_runs'").fetchone():
            return None
        return con.execute("SELECT run_id FROM _pa_runs WHERE pipeline_id=? AND status IN ('succeeded','success') "
                           "ORDER BY finished_at DESC, rowid DESC LIMIT 1", (pid,)).fetchone()
    row = st.read(q, timeout_s=10)
    return run_of(db, pid, row[0]) if row else None


def latest_run(db: Path, pid: str) -> dict | None:
    """The latest run of a pipeline with its sources, files and checks (None if never run)."""
    return run_of(db, pid, None)


def run_times(db: Path, pid: str, limit: int = 10) -> list:
    """How long the last loads of a pipeline that succeeded took, in seconds, newest first."""
    st = storage(db)
    if not st.exists():
        return []

    def q(con):
        if not con.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='_pa_runs'").fetchone():
            return []
        return con.execute("SELECT started_at, finished_at FROM _pa_runs WHERE pipeline_id=? AND status IN ('succeeded','success') AND finished_at IS NOT NULL "
                           "ORDER BY started_at DESC, rowid DESC LIMIT ?", (pid, int(limit))).fetchall()
    t = dt.datetime.fromisoformat
    return [(t(b) - t(a)).total_seconds() for a, b in st.read(q, timeout_s=10)]


def run_of(db: Path, pid: str, run_id: str | None) -> dict | None:
    """One run of a pipeline (the latest when ``run_id`` is None) with its sources, files and checks."""
    st = storage(db)
    if not st.exists():
        return None

    def q(con):
        con.row_factory = sqlite3.Row
        have = {r[0] for r in con.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        if "_pa_runs" not in have:
            return None
        row = (con.execute("SELECT * FROM _pa_runs WHERE pipeline_id=? ORDER BY started_at DESC, "
                           "rowid DESC LIMIT 1", (pid,)).fetchone() if run_id is None else
               con.execute("SELECT * FROM _pa_runs WHERE pipeline_id=? AND run_id=?", (pid, run_id)).fetchone())
        if row is None:
            return None
        run = dict(row)
        key = (pid, run["run_id"])
        run["sources"] = [dict(r) for r in con.execute(
            "SELECT source_id, files, rows, bad_files FROM _pa_run_sources WHERE pipeline_id=? AND "
            "run_id=? ORDER BY source_id", key)]
        run["files"] = [dict(r) for r in con.execute(
            "SELECT source_id, file, period, status, rows, bytes FROM _pa_run_files WHERE pipeline_id=? "
            "AND run_id=? ORDER BY source_id, file", key)]
        run["checks"] = [dict(r) for r in con.execute(
            "SELECT check_id, check_type, passed, rows_checked, failing_rows, sample_json, message, "
            "description FROM _pa_check_results WHERE pipeline_id=? AND run_id=? ORDER BY rowid", key)]
        run["quarantine"] = [dict(r) for r in con.execute(
            "SELECT rule_id, rule, source_id, rows, files, worst_fraction, max_fraction, within_bound FROM "
            "_pa_run_quarantine WHERE pipeline_id=? AND run_id=? ORDER BY rule_id", key)] if (
                "_pa_run_quarantine" in have) else []
        run["tries"] = [dict(r) for r in con.execute(
            "SELECT try, status, phase, started_at, finished_at, checks_total, checks_failed, error FROM _pa_run_tries "
            "WHERE pipeline_id=? AND run_id=? ORDER BY try", key)] if "_pa_run_tries" in have else []
        plan = con.execute("SELECT kind FROM _pa_run_plans WHERE pipeline_id=? AND run_id=?",
                           key).fetchone() if "_pa_run_plans" in have else None
        run["plan_kind"] = plan[0] if plan else None
        return run
    return st.read(q, timeout_s=10)
