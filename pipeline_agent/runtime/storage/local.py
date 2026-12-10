"""The local backend: one SQLite file holds the destination tables and the run record.

A full load builds the new table aside (``<table>__pa_build``) and swaps it in with one IMMEDIATE
transaction, in which the caller's load state is written too: a reader sees the old table or the
new one, never half of either, and a failed run never replaces good data. An incremental load
deletes and inserts the processed periods' rows in one such transaction. Each period's rows occupy
one range of rowids, which is how a period is found again.

Reads go through pipeline_agent/sqlite_read.py: the last committed state, even while a pipeline in
a container is writing the file.
"""
from __future__ import annotations

import json
import os
import re
import sqlite3
from pathlib import Path

from . import Capabilities, Changed, Storage
from . import types as T

TABLE_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
BUILD_SUFFIX = "__pa_build"
BUSY_MS = 60_000
INTERNAL = ("_pa_", "sqlite_")


def check_names(table: str, cols: list) -> None:
    if not TABLE_RE.match(table or ""):
        raise ValueError(f"not a valid table name: {table!r}")
    bad = [c for c in cols if not TABLE_RE.match(c)]
    if bad:
        raise ValueError(f"column names must be identifiers (letters, digits, _): {bad}")
    if len(set(c.lower() for c in cols)) != len(cols):
        raise ValueError(f"duplicate column names (SQLite ignores case): {cols}")


def table_check(con, table: str) -> str:
    """A cheap identity of a table as a load left it: rows and their rowids."""
    if not con.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name=?", (table,)).fetchone():
        return "absent"
    n, lo, hi, tot = con.execute(f'SELECT COUNT(*), MIN(rowid), MAX(rowid), SUM(rowid) FROM "{table}"').fetchone()
    return json.dumps([n, lo, hi, tot])


def insert(con, table: str, cols: list, frame, first: int) -> tuple:
    """Insert the frame's rows at rowids first.. ; returns (lo, hi) or (None, None) when empty."""
    rows = [(first + i, *(T.cell(v) for v in rec)) for i, rec in enumerate(frame.itertuples(index=False, name=None))]
    if not rows:
        return None, None
    names = ", ".join(f'"{c}"' for c in cols)
    con.executemany(f'INSERT INTO "{table}" (rowid, {names}) VALUES ({",".join("?" * (len(cols) + 1))})', rows)
    return first, first + len(rows) - 1


def build_and_swap(con, table: str, defs: str, cols: list, frame, parts, after, shared: bool = False) -> None:
    """The full load on an open connection: build aside, then swap in one IMMEDIATE transaction in
    which ``after(con, ranges)`` runs.

    ``shared``: other processes may build the same table in this file at the same moment (a read
    copy that every reader brings up to date). The build then happens INSIDE the swap's
    transaction, so two builders take turns and neither ever swaps in, or drops, the other's
    half-built table."""
    build = table + BUILD_SUFFIX
    ranges = {}

    def fill():
        con.execute(f'DROP TABLE IF EXISTS "{build}"')
        con.execute(f'CREATE TABLE "{build}" ({defs})')
        if parts is None:
            insert(con, build, cols, frame, 1)
        else:
            nxt = 1
            for p in sorted(parts):
                lo, hi = insert(con, build, cols, parts[p], nxt)
                ranges[p] = (lo, hi, len(parts[p]))
                nxt += len(parts[p])
    if not shared:
        with con:
            fill()
    con.isolation_level = None
    con.execute("BEGIN IMMEDIATE")
    try:
        if shared:
            fill()
        con.execute(f'DROP TABLE IF EXISTS "{table}"')
        con.execute(f'ALTER TABLE "{build}" RENAME TO "{table}"')
        after(con, ranges)
        con.execute("COMMIT")
    except Exception:
        con.execute("ROLLBACK")
        raise


def swap_periods(con, table: str, parts: dict, old: dict, verify, after) -> None:
    """The incremental load on an open connection, in one IMMEDIATE transaction: ``verify(con)``
    first, then each period's old rows out and its new rows in, then ``after(con, ranges)``."""
    con.isolation_level = None
    con.execute("BEGIN IMMEDIATE")
    try:
        verify(con)
        cols = [r[1] for r in con.execute(f'PRAGMA table_info("{table}")')]
        ranges = {}
        for p in sorted(parts):
            if [str(c) for c in parts[p].columns] != cols:
                raise Changed(f"period {p} has other columns than {table}")
            was = old.get(p)
            if was and was[0] is not None:
                con.execute(f'DELETE FROM "{table}" WHERE rowid BETWEEN ? AND ?', tuple(was[:2]))
            nxt = (con.execute(f'SELECT MAX(rowid) FROM "{table}"').fetchone()[0] or 0) + 1
            lo, hi = insert(con, table, cols, parts[p], nxt)
            ranges[p] = (lo, hi, len(parts[p]))
        after(con, ranges)
        con.execute("COMMIT")
    except Exception:
        con.execute("ROLLBACK")
        raise


class LocalStorage(Storage):
    label = "local file"
    capabilities = Capabilities(row_level=True, atomic_run_record=True, reads_in_place=True, tables_expire=False)
    mapping = T.LOCAL

    def __init__(self, path):
        self.path = Path(path)

    def __repr__(self):
        return f"LocalStorage({str(self.path)!r})"

    @property
    def address(self):
        return self.path

    def exists(self) -> bool:
        return self.path.exists()

    @property
    def name(self) -> str:
        return self.path.name

    # ---------------------------------------------------------------- the run record
    def connect(self) -> sqlite3.Connection:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        con = sqlite3.connect(self.path, timeout=BUSY_MS / 1000)
        con.execute(f"PRAGMA busy_timeout={BUSY_MS}")
        return con

    def read(self, fn, tables=(), timeout_s: float = 30.0):
        from ... import sqlite_read
        return sqlite_read.read(self.path, fn, timeout_s=timeout_s)

    # ---------------------------------------------------------------- destination tables
    def _ro(self, fn, default=None):
        if not self.path.exists():
            return default
        return self.read(fn, timeout_s=10)

    def tables(self) -> list:
        return self._ro(lambda con: sorted(
            r[0] for r in con.execute("SELECT name FROM sqlite_master WHERE type='table'")
            if not r[0].startswith(INTERNAL) and not r[0].endswith(BUILD_SUFFIX)), [])

    def info(self, table: str) -> dict | None:
        def q(con):
            cols = [[r[1], r[2] or ""] for r in con.execute(f'PRAGMA table_info("{table}")')]
            if not cols:
                return None
            return {"columns": cols, "rows": int(con.execute(f'SELECT COUNT(*) FROM "{table}"').fetchone()[0]),
                    "bytes": None, "modified": None, "expires": None}
        return self._ro(q)

    def identity(self, table: str) -> str:
        if not self.path.exists():
            return "absent"
        con = self.connect()
        try:
            return table_check(con, table)
        finally:
            con.close()

    def replace_table(self, table, frame, record=None, parts=None, load_time_column=None) -> int:
        cols = [str(c) for c in frame.columns]
        check_names(table, cols)
        defs = ", ".join(f'"{c}" {t}' for c, t in self.column_types(frame, load_time_column))
        con = self.connect()
        try:
            build_and_swap(con, table, defs, cols, frame, parts,
                           lambda c, ranges: record(c, ranges, table_check(c, table)) if record else None)
            return int(con.execute(f'SELECT COUNT(*) FROM "{table}"').fetchone()[0])
        finally:
            con.close()

    def replace_periods(self, table, parts, old, expect, record=None, load_time_column=None) -> int:
        def verify(con):
            if table_check(con, table) != expect:
                raise Changed(f"{table} changed while the run was building; nothing was loaded (the next run "
                              "rebuilds it)")
        con = self.connect()
        try:
            swap_periods(con, table, parts, old, verify,
                         lambda c, ranges: record(c, ranges, table_check(c, table)) if record else None)
            return int(con.execute(f'SELECT COUNT(*) FROM "{table}"').fetchone()[0])
        finally:
            con.close()

    def period_rows(self, table, lo, hi):
        import pandas as pd
        con = self.connect()
        try:
            return pd.read_sql_query(f'SELECT * FROM "{table}" WHERE rowid BETWEEN ? AND ?', con, params=(lo, hi))
        finally:
            con.close()

    def fetch(self, table):
        def q(con):
            cols = [r[1] for r in con.execute(f'PRAGMA table_info("{table}")')]
            if not cols:
                return None
            return cols, con.execute(f'SELECT * FROM "{table}"').fetchall()
        return self._ro(q)

    def drop_table(self, table) -> None:
        if not self.path.exists() or not TABLE_RE.match(table or ""):
            return
        con = self.connect()
        try:
            with con:
                con.execute(f'DROP TABLE IF EXISTS "{table}"')
                con.execute(f'DROP TABLE IF EXISTS "{table}{BUILD_SUFFIX}"')
        finally:
            con.close()

    def discard_build(self, table) -> None:
        if not self.path.exists() or not TABLE_RE.match(table or ""):
            return
        con = self.connect()
        try:
            with con:
                con.execute(f'DROP TABLE IF EXISTS "{table}{BUILD_SUFFIX}"')
        finally:
            con.close()

    def size_bytes(self):
        total, seen = 0, False
        for p in (str(self.path), f"{self.path}-wal", f"{self.path}-journal"):
            try:
                total += os.path.getsize(p)
                seen = True
            except OSError:
                pass
        return total if seen else None

    def change_key(self) -> tuple:
        out = []
        for p in (str(self.path), f"{self.path}-wal"):
            try:
                st = os.stat(p)
                out.append((p, st.st_mtime_ns, st.st_size))
            except OSError:
                out.append((p, None, None))
        return tuple(out)

    def clone_to(self, other) -> bool:
        import shutil
        if type(other) is not type(self) or not self.path.exists():      # one file copied to another
            return False
        other.destroy()
        other.path.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(self.path, other.path)
        return True

    def destroy(self) -> None:
        for p in (self.path, Path(f"{self.path}-wal"), Path(f"{self.path}-journal")):
            p.unlink(missing_ok=True)

    def facts(self) -> dict:
        return {"kind": "local", "label": self.label, "where": str(self.path), "exists": self.exists(),
                "bytes": self.size_bytes(), "capabilities": self.capabilities.plain(), "limits": [],
                "run_record": "in the same file as the tables"}
