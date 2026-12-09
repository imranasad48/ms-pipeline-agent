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

Dashboards read "the latest run of a pipeline" as the _pa_runs row with the greatest started_at
for that pipeline_id, and join the other three tables on (pipeline_id, run_id). Every write is a
short transaction with a busy timeout, so concurrent pipelines can record at the same time.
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
    """A read-write connection to the run record of the storage at ``db``."""
    return storage(db).connect()


def ensure(con: sqlite3.Connection) -> None:
    con.executescript(DDL)


def _write(db, fn) -> None:
    storage(db).write(fn, ddl=DDL)


def start_run(db: Path, pid: str, run_id: str, *, contract_version, origin: str, table: str,
              load_mode: str = "full_refresh") -> None:
    def w(con):
        con.execute("DELETE FROM _pa_runs WHERE pipeline_id=? AND run_id=?", (pid, run_id))
        con.execute("INSERT INTO _pa_runs (pipeline_id, run_id, contract_version, origin, status, phase, "
                    "started_at, destination_table, load_mode) VALUES (?,?,?,?,?,?,?,?,?)",
                    (pid, run_id, contract_version, origin, "running", "extract", utc_now(), table,
                     load_mode))
        for t in TABLES[1:]:
            con.execute(f"DELETE FROM {t} WHERE pipeline_id=? AND run_id=?", (pid, run_id))
    _write(db, w)


def update_run(db: Path, pid: str, run_id: str, **fields) -> None:
    if not fields:
        return
    cols = ", ".join(f"{k}=?" for k in fields)

    def w(con):
        con.execute(f"UPDATE _pa_runs SET {cols} WHERE pipeline_id=? AND run_id=?",
                    (*fields.values(), pid, run_id))
    _write(db, w)


def record_reads(db: Path, pid: str, run_id: str, files: dict) -> int:
    """files: source_id -> [FileRead]. Returns total rows read."""
    total = sum(f.rows for fl in files.values() for f in fl)

    def w(con):
        con.execute("DELETE FROM _pa_run_sources WHERE pipeline_id=? AND run_id=?", (pid, run_id))
        con.execute("DELETE FROM _pa_run_files WHERE pipeline_id=? AND run_id=?", (pid, run_id))
        for sid, fl in files.items():
            con.execute("INSERT INTO _pa_run_sources VALUES (?,?,?,?,?,?)",
                        (pid, run_id, sid, len(fl), sum(f.rows for f in fl),
                         sum(f.status not in ("ok", "empty") for f in fl)))
            con.executemany("INSERT OR REPLACE INTO _pa_run_files VALUES (?,?,?,?,?,?,?,?)",
                            [(pid, run_id, sid, f.rel, f.period, f.status, f.rows, f.size) for f in fl])
        con.execute("UPDATE _pa_runs SET rows_read=? WHERE pipeline_id=? AND run_id=?", (total, pid, run_id))
    _write(db, w)
    return total


def record_checks(db: Path, pid: str, run_id: str, results: list) -> None:
    def w(con):
        con.execute("DELETE FROM _pa_check_results WHERE pipeline_id=? AND run_id=?", (pid, run_id))
        con.executemany("INSERT INTO _pa_check_results VALUES (?,?,?,?,?,?,?,?,?,?)",
                        [(pid, run_id, r.id, r.type, int(r.passed), r.rows_checked, r.failing_rows,
                          json.dumps(r.sample, default=str), r.message, r.description) for r in results])
        con.execute("UPDATE _pa_runs SET checks_total=?, checks_failed=? WHERE pipeline_id=? AND run_id=?",
                    (len(results), sum(not r.passed for r in results), pid, run_id))
    _write(db, w)


def record_quarantine(db: Path, pid: str, run_id: str, outcomes: list) -> None:
    """Rows set aside per rule in this run (runtime/quarantine.py `outcomes`)."""
    def w(con):
        con.execute("DELETE FROM _pa_run_quarantine WHERE pipeline_id=? AND run_id=?", (pid, run_id))
        con.executemany("INSERT INTO _pa_run_quarantine VALUES (?,?,?,?,?,?,?,?,?,?)",
                        [(pid, run_id, o["rule_id"], o["rule"], o["source_id"], o["rows"], o["files"],
                          o["worst_fraction"], o["max_fraction"], int(o["within_bound"])) for o in outcomes])
    _write(db, w)


def replace_quarantine(db: Path, pid: str, run_id: str, entries: list) -> None:
    """The pipeline's quarantine rows become those of the run that just loaded (full refresh)."""
    at = utc_now()

    def w(con):
        con.execute("DELETE FROM _pa_quarantine WHERE pipeline_id=?", (pid,))
        con.executemany("INSERT INTO _pa_quarantine VALUES (?,?,?,?,?,?,?,?,?,?,?)",
                        [(pid, run_id, q["rule_id"], q["rule"], q["reason"], q["source_id"], q["source_file"],
                          q["period"], q["row"], q["original"], at) for q in entries])
    _write(db, w)


def record_table_state(db: Path, pid: str, run_id: str, table: str, contract_version=None) -> None:
    """The loaded table's columns and the warehouse's size, once per successful load."""
    import hashlib
    st = storage(db)
    info = st.info(table) or {}
    cols = json.dumps(info.get("columns") or [])
    size = st.size_bytes()

    def w(con):
        con.execute("INSERT OR REPLACE INTO _pa_table_states VALUES (?,?,?,?,?,?,?,?)",
                    (pid, run_id, table, utc_now(), contract_version, cols,
                     hashlib.sha1(cols.encode()).hexdigest()[:16], size))
    _write(db, w)


def run_status(db: Path, pid: str, run_id: str) -> str | None:
    con = connect(db)
    try:
        ensure(con)
        r = con.execute("SELECT status FROM _pa_runs WHERE pipeline_id=? AND run_id=?", (pid, run_id)).fetchone()
        return r[0] if r else None
    finally:
        con.close()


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


# ------------------------------------------------------------------ reading (dashboards, jobs)
def latest_run(db: Path, pid: str) -> dict | None:
    """The latest run of a pipeline with its sources, files and checks (None if never run)."""
    st = storage(db)
    if not st.exists():
        return None

    def q(con):
        con.row_factory = sqlite3.Row
        have = {r[0] for r in con.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        if "_pa_runs" not in have:
            return None
        row = con.execute("SELECT * FROM _pa_runs WHERE pipeline_id=? ORDER BY started_at DESC, "
                          "rowid DESC LIMIT 1", (pid,)).fetchone()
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
        return run
    return st.read(q, timeout_s=10)
