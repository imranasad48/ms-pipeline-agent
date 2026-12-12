"""Safe reads of a SQLite database that another process may be writing (the warehouse while a
pipeline loads it).

Why plain ``mode=ro`` is not enough: in rollback-journal mode a load writes ``<db>-journal`` while
it holds a lock. A reader that cannot see that lock -- the pipeline runs in a container and
SQLite's locks do not cross the Docker bind mount, or the writer died mid-load -- takes the journal
for a "hot" one that must be rolled back first, which a read-only connection may not do:
``attempt to write a readonly database``. A visible writer can also make a reader wait or fail with
``database is locked`` while it commits.

``read(db, fn)`` returns ``fn(connection)`` evaluated on the last committed state:

1. a read-only connection with a busy timeout, all reads in one transaction;
2. on a contention error (read-only rollback, locked/busy, a page caught mid-write), a private
   snapshot: the database and its journal/WAL are copied into a temporary folder -- only when
   their size and mtime are the same before and after the copy -- and the copy is opened
   read-write, so SQLite rolls the copied journal back (or replays the copied WAL) there. The real
   files are never written;
3. both repeated with a short back-off until ``timeout_s``; then ``WarehouseUnavailable``.

``fn`` must only read. Errors that are answers rather than contention (no such table, a bad query)
propagate unchanged.
"""
from __future__ import annotations

import shutil
import sqlite3
import tempfile
import time
from pathlib import Path

CONTENTION = ("readonly", "read-only", "locked", "busy", "malformed", "disk i/o error",
              "schema has changed", "not a database", "unable to open")


from .runtime.storage import StorageUnavailable  # noqa: E402


class WarehouseUnavailable(StorageUnavailable):
    """The database could not be read consistently within the time limit."""


def _contention(err: Exception) -> bool:
    msg = str(err).lower()
    return any(t in msg for t in CONTENTION)


def _sidecars(db: Path) -> list:
    return [Path(f"{db}{s}") for s in ("-journal", "-wal")]


def _state(paths) -> tuple:
    out = []
    for p in paths:
        try:
            st = p.stat()
            out.append((str(p), st.st_size, st.st_mtime_ns))
        except FileNotFoundError:
            out.append((str(p), None, None))
    return tuple(out)


def _direct(db: Path, fn, busy_s: float):
    con = sqlite3.connect(f"file:{db}?mode=ro", uri=True, timeout=busy_s, isolation_level=None)
    try:
        con.execute("BEGIN")             # one read transaction: every query sees the same commit
        try:
            return fn(con)
        finally:
            con.execute("COMMIT")
    finally:
        con.close()


def _snapshot(db: Path, fn):
    """fn on a private copy of db + journal/WAL; None-tuple if the files moved during the copy."""
    paths = [db] + _sidecars(db)
    before = _state(paths)
    with tempfile.TemporaryDirectory(prefix="wh_snapshot_") as tmp:
        copy = Path(tmp) / db.name
        for p in paths:
            if p.exists():
                try:
                    shutil.copyfile(p, Path(tmp) / p.name)
                except FileNotFoundError:            # the writer finished and removed its journal meanwhile
                    return False, None
        if _state(paths) != before:
            return False, None
        con = sqlite3.connect(copy, timeout=1.0)     # read-write on the copy: hot journal rolls back
        try:
            return True, fn(con)
        finally:
            con.close()


def read(db, fn, timeout_s: float = 30.0, poll_s: float = 0.25, busy_s: float = 2.0):
    """``fn(con)`` on a consistent read of ``db`` (see module doc). FileNotFoundError if absent."""
    db = Path(db)
    if not db.exists():
        raise FileNotFoundError(db)
    deadline = time.monotonic() + timeout_s
    last: Exception | None = None
    while True:
        try:
            return _direct(db, fn, busy_s)
        except sqlite3.DatabaseError as e:
            if not _contention(e):
                raise
            last = e
        try:
            ok, value = _snapshot(db, fn)
            if ok:
                return value
        except sqlite3.DatabaseError as e:
            if not _contention(e):
                raise
            last = e
        if time.monotonic() >= deadline:
            raise WarehouseUnavailable(f"{db}: no consistent read within {timeout_s:.0f}s ({last})")
        time.sleep(poll_s)
