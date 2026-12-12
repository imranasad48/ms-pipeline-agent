"""Warehouse reads while a pipeline is loading it (pipeline_agent/sqlite_read.py).

The writers here are real separate processes. Two situations:
  * a load interrupted mid-transaction leaves a hot rollback journal -- what the host sees while a
    containerised pipeline loads, since SQLite locks do not cross the Docker bind mount. A plain
    read-only connection then fails with "attempt to write a readonly database" (the reported
    crash); the safe reader must return the last committed state and leave the files untouched;
  * a writer that keeps reloading the table while detection reads it.
"""
import datetime as dt
import sqlite3
import subprocess
import sys
import textwrap
import time

import pytest

from pipeline_agent import sqlite_read
from pipeline_agent.detection.checks.context import Context
from pipeline_agent.detection.checks.run_health import check_warehouse
from pipeline_agent.detection.manifest import Manifest

WRITER = textwrap.dedent("""
    import os, sqlite3, sys, time
    db, mode, seconds = sys.argv[1], sys.argv[2], float(sys.argv[3])
    con = sqlite3.connect(db, isolation_level=None, timeout=30)
    def reload(n):
        con.execute("BEGIN IMMEDIATE")
        con.execute("DROP TABLE IF EXISTS orders")
        con.execute("CREATE TABLE orders (id INTEGER, payload TEXT, loaded_at TEXT)")
        con.executemany("INSERT INTO orders VALUES (?, ?, ?)",
                        [(i, "x" * 300, "2026-08-15T01:00:00+00:00") for i in range(n)])
    if mode == "interrupted":
        reload(30000)          # > page cache: pages spill into the db file, the journal is hot
        os._exit(0)              # dies mid-load: the -journal stays behind, hot
    end = time.monotonic() + seconds
    print("started", flush=True)
    while time.monotonic() < end:
        reload(4000)
        time.sleep(0.01)
        con.execute("COMMIT")
""")

DAY = dt.date(2026, 8, 14)


def _committed(db, rows=3):
    con = sqlite3.connect(db)
    con.execute("CREATE TABLE orders (id INTEGER, payload TEXT, loaded_at TEXT)")
    con.executemany("INSERT INTO orders VALUES (?, 'p', '2026-08-15T01:00:00+00:00')",
                    [(i,) for i in range(rows)])
    con.commit()
    con.close()


def _writer(tmp_path, db, mode, seconds=0.0):
    script = tmp_path / "writer.py"
    script.write_text(WRITER)
    return subprocess.Popen([sys.executable, str(script), str(db), mode, str(seconds)],
                            stdout=subprocess.PIPE, text=True)


def _count(con):
    return con.execute("SELECT COUNT(*) FROM orders").fetchone()[0]


def _ctx(tmp_path, db):
    from tests.helpers import det_config
    return Context(tmp_path, db, det_config(), now=dt.datetime(2026, 8, 15, tzinfo=dt.timezone.utc))


def test_interrupted_load_breaks_a_plain_read_only_reader_but_not_the_safe_one(tmp_path):
    db = tmp_path / "warehouse.db"
    _committed(db)
    assert _writer(tmp_path, db, "interrupted").wait(timeout=60) == 0
    journal = tmp_path / "warehouse.db-journal"
    assert journal.exists() and journal.stat().st_size > 0
    with pytest.raises(sqlite3.OperationalError, match="readonly"):     # the reported crash
        con = sqlite3.connect(f"file:{db}?mode=ro", uri=True)
        _count(con)
    before = (db.read_bytes(), journal.read_bytes())
    assert sqlite_read.read(db, _count, timeout_s=5) == 3              # last committed state
    assert (db.read_bytes(), journal.read_bytes()) == before            # nothing written


def test_run_health_reads_the_committed_table_during_an_interrupted_load(tmp_path):
    db = tmp_path / "warehouse.db"
    _committed(db)
    _writer(tmp_path, db, "interrupted").wait(timeout=60)
    m = Manifest("p", (), "orders", "", load_time_column="loaded_at")
    assert check_warehouse(m, DAY, _ctx(tmp_path, db)) == []           # present, non-empty, fresh


def test_detection_reads_while_a_real_writer_keeps_reloading(tmp_path):
    db = tmp_path / "warehouse.db"
    _committed(db, rows=4000)
    proc = _writer(tmp_path, db, "reload", seconds=4.0)
    assert proc.stdout.readline().strip() == "started"
    m = Manifest("p", (), "orders", "", load_time_column="loaded_at")
    ctx = _ctx(tmp_path, db)
    reads, counts = 0, set()
    try:
        while proc.poll() is None:
            assert check_warehouse(m, DAY, ctx) == []      # never missing/empty/crashed mid-load
            counts.add(sqlite_read.read(db, _count, timeout_s=10))
            reads += 1
    finally:
        proc.wait(timeout=60)
    assert proc.returncode == 0 and reads >= 5
    assert counts == {4000}                              # only ever a whole committed load


def test_a_query_error_is_an_answer_not_contention(tmp_path):
    db = tmp_path / "warehouse.db"
    _committed(db)
    with pytest.raises(sqlite3.OperationalError, match="no such table"):
        sqlite_read.read(db, lambda con: con.execute("SELECT * FROM nope").fetchall(), timeout_s=1)


def test_unavailable_after_the_time_limit(tmp_path, monkeypatch):
    db = tmp_path / "warehouse.db"
    _committed(db)
    monkeypatch.setattr(sqlite_read, "_direct", lambda *a: (_ for _ in ()).throw(
        sqlite3.OperationalError("database is locked")))
    monkeypatch.setattr(sqlite_read, "_snapshot", lambda *a: (False, None))
    t0 = time.monotonic()
    with pytest.raises(sqlite_read.WarehouseUnavailable):
        sqlite_read.read(db, _count, timeout_s=0.5, poll_s=0.1)
    assert time.monotonic() - t0 < 5


def test_a_journal_that_goes_away_during_the_copy_is_contention_not_an_error(tmp_path, monkeypatch):
    """The writer finished between "the journal is there" and "copy it": the reader looks again."""
    db = tmp_path / "warehouse.db"
    _committed(db)
    assert _writer(tmp_path, db, "interrupted").wait(timeout=60) == 0
    real, calls = sqlite_read.shutil.copyfile, []

    def copyfile(src, dst):
        calls.append(str(src))
        if str(src).endswith("-journal") and calls.count(str(src)) == 1:
            raise FileNotFoundError(src)
        return real(src, dst)
    monkeypatch.setattr(sqlite_read.shutil, "copyfile", copyfile)
    assert sqlite_read.read(db, _count, timeout_s=5) == 3
    assert sum(c.endswith("-journal") for c in calls) == 2            # looked again, then read
