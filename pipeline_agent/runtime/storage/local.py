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

from . import Capabilities, Changed, Storage, steps
from . import types as T
from . import watch as W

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


PERIOD_DDL = """
CREATE TABLE IF NOT EXISTS _pa_period_rows (
  table_name TEXT NOT NULL, period TEXT NOT NULL, rows INTEGER NOT NULL, fingerprint TEXT NOT NULL, keys BLOB,
  PRIMARY KEY (table_name, period));
"""


def insert_rows(con, table: str, cols: list, rows: list) -> None:
    """Insert canonical rows (lists of values in ``cols`` order)."""
    if not rows:
        return
    names = ", ".join(f'"{c}"' for c in cols)
    con.executemany(f'INSERT INTO "{table}" ({names}) VALUES ({",".join("?" * len(cols))})', rows)


def record_periods(con, table: str, parts: list, types: list, replace_all: bool) -> dict:
    """Which rows each period holds, by content: {period: {"rows", "fingerprint"}}. Inside the
    load's transaction (``PERIOD_DDL`` is made before it)."""
    from . import rowkeys as RK
    if replace_all:
        con.execute("DELETE FROM _pa_period_rows WHERE table_name=?", (table,))
    out = {}
    for p, rows in parts:
        keys = RK.keys_of(rows, types)
        fp = RK.fingerprint(keys)
        con.execute("INSERT OR REPLACE INTO _pa_period_rows VALUES (?,?,?,?,?)", (table, p, len(keys), fp, RK.pack(keys)))
        out[p] = {"rows": len(keys), "fingerprint": fp}
    return out


def by_period(con, table: str, cols) -> None:
    from .changes import by_period as made
    made(con, table, cols)


def build_and_swap(con, table: str, defs: str, cols: list, frame, parts, after, shared: bool = False) -> None:
    """The full load on an open connection: build aside, then swap in one IMMEDIATE transaction in
    which ``after(con, ranges)`` runs. ``frame`` (or ``parts``: {period: frame}) holds the rows;
    ``rows_of`` canonical lists may be given instead as ``frame=None, parts=[[period, rows]]``.

    ``shared``: other connections may build the same table in this file at the same moment (two
    threads of the writer bring one copy up to date). The build then happens INSIDE the swap's
    transaction, so two builders take turns and neither ever swaps in, or drops, the other's
    half-built table."""
    build = table + BUILD_SUFFIX
    if parts is None and frame is not None:
        chunks = [[None, [[T.cell(v) for v in rec] for rec in frame.itertuples(index=False, name=None)]]]
    elif isinstance(parts, dict):
        chunks = [[p, [[T.cell(v) for v in rec] for rec in parts[p].itertuples(index=False, name=None)]]
                  for p in sorted(parts)]
    else:
        chunks = parts or []

    def fill():
        con.execute(f'DROP TABLE IF EXISTS "{build}"')
        con.execute(f'CREATE TABLE "{build}" ({defs})')
        for _, rows in chunks:
            insert_rows(con, build, cols, rows)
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
        by_period(con, table, cols)
        after(con, {})
        con.execute("COMMIT")
    except Exception:
        con.execute("ROLLBACK")
        raise


def take_periods(con, table: str, periods: list, types: list) -> int:
    """Delete the rows these periods hold, found by their content; ``Changed`` (and nothing
    deleted) when the table does not hold them all. Returns the rows deleted."""
    from . import rowkeys as RK
    old = {r[0]: RK.unpack(r[1]) for r in con.execute(
        f"SELECT period, keys FROM _pa_period_rows WHERE table_name=? AND period IN ({','.join('?' * len(periods))})",
        (table, *periods))} if periods else {}
    if not any(old.values()):
        return 0
    have = RK.index(con.execute(f'SELECT rowid, * FROM "{table}"'), types)
    gone = []
    for p in sorted(old):
        try:
            gone.extend(RK.take(have, old[p]))
        except KeyError as e:
            raise Changed(f"{table} does not hold the {e.args[0]} row(s) period {p} was loaded with (it is not as "
                          "the last load left it); nothing was loaded and the next run rebuilds it") from None
    con.executemany(f'DELETE FROM "{table}" WHERE rowid=?', [(r,) for r in gone])
    return len(gone)


def swap_periods(con, table: str, parts: list, verify, after) -> dict:
    """The incremental load on an open connection, in one IMMEDIATE transaction: ``verify(con)``
    first, then each period's old rows out (by content) and its new rows in, then
    ``after(con, periods)``."""
    con.isolation_level = None
    con.execute("BEGIN IMMEDIATE")
    try:
        verify(con)
        info = list(con.execute(f'PRAGMA table_info("{table}")'))
        cols, types = [r[1] for r in info], [r[2] or "" for r in info]
        take_periods(con, table, [p for p, _ in parts], types)
        for p, rows in parts:
            if rows and len(rows[0]) != len(cols):
                raise Changed(f"period {p} has other columns than {table}")
            insert_rows(con, table, cols, rows)
        by_period(con, table, cols)
        periods = record_periods(con, table, parts, types, replace_all=False)
        after(con, periods)
        con.execute("COMMIT")
        return periods
    except Exception:
        con.execute("ROLLBACK")
        raise


def rows_of_period(con, table: str, period: str):
    """(columns, rows) a period holds now, found by content; None when they are not all there."""
    from . import rowkeys as RK
    if not con.execute("SELECT 1 FROM sqlite_master WHERE name='_pa_period_rows'").fetchone():
        return None
    r = con.execute("SELECT keys FROM _pa_period_rows WHERE table_name=? AND period=?", (table, period)).fetchone()
    info = list(con.execute(f'PRAGMA table_info("{table}")'))
    if r is None or not info:
        return None
    cols, types = [x[1] for x in info], [x[2] or "" for x in info]
    rows = {x[0]: x[1:] for x in con.execute(f'SELECT rowid, * FROM "{table}"')}
    have = RK.index(((k, *v) for k, v in rows.items()), types)
    try:
        want = RK.take(have, RK.unpack(r[0]))
    except KeyError:
        return None
    return cols, [rows[k] for k in sorted(want)]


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

    def sibling(self, layer: str) -> "LocalStorage":
        from . import layer_file
        return LocalStorage(layer_file(self.path, layer))

    # ---------------------------------------------------------------- the run record
    def connect(self) -> sqlite3.Connection:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        con = sqlite3.connect(self.path, timeout=BUSY_MS / 1000)
        con.execute(f"PRAGMA busy_timeout={BUSY_MS}")
        return con

    def read(self, fn, tables=(), timeout_s: float = 30.0):
        from ... import sqlite_read
        return sqlite_read.read(self.path, fn, timeout_s=timeout_s)

    # ---------------------------------------------------------------- charts (brief X3)
    def chart_engine(self):
        from .charts import Engine
        return Engine("sqlite")

    def select(self, sql, params, tables, *, row_limit=1000, time_limit_s=30.0, max_bytes=None, label="dashboards"):
        """The file opened read-only (mode=ro, query_only); an authorizer that allows reading
        ``tables`` and nothing else; one statement; rows up to ``row_limit``; a time limit."""
        import time as _t

        from .charts import pa_day, pa_median
        if not self.path.exists():
            raise FileNotFoundError("no table has been loaded yet")
        allowed = set(tables)
        denied = []

        def auth(action, a1, a2, _db, _trigger):
            if action == sqlite3.SQLITE_READ:
                if a1 in allowed:
                    return sqlite3.SQLITE_OK
                denied.append(str(a1))
                return sqlite3.SQLITE_DENY
            if action in (sqlite3.SQLITE_SELECT, sqlite3.SQLITE_FUNCTION):
                return sqlite3.SQLITE_OK if str(a2 or "").lower() not in ("load_extension", "readfile", "writefile") \
                    else sqlite3.SQLITE_DENY
            denied.append(f"action {action}")
            return sqlite3.SQLITE_DENY
        con = sqlite3.connect(f"file:{self.path}?mode=ro", uri=True, timeout=10)
        try:
            con.execute("PRAGMA query_only=ON")
            con.create_function("pa_day", 2, pa_day, deterministic=True)
            con.create_aggregate("pa_median", 1, pa_median)
            con.set_authorizer(auth)
            deadline = _t.monotonic() + time_limit_s
            con.set_progress_handler(lambda: 1 if _t.monotonic() > deadline else 0, 10000)
            try:
                cur = con.execute(sql, dict(params))
            except sqlite3.DatabaseError as ex:
                if denied:
                    raise PermissionError(f"the statement reads what a chart may not: {', '.join(sorted(set(denied)))}") from None
                raise
            cols = [d[0] for d in cur.description or []]
            rows = cur.fetchmany(row_limit + 1)
        finally:
            con.close()
        return {"columns": cols, "rows": [list(r) for r in rows[:row_limit]], "bytes_processed": None,
                "bytes_billed": None, "cut_off": len(rows) > row_limit}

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
        return self.read(lambda con: table_check(con, table), timeout_s=30)

    @property
    def record_file(self) -> Path:
        return self.path

    def writers(self, own: str = "") -> dict:
        import pwd
        import grp
        import stat
        try:
            st = self.path.stat()
        except OSError:
            return {"known": False, "who": [], "note": f"{self.path} is not there yet"}
        who = [f"anyone who works as the user {pwd.getpwuid(st.st_uid).pw_name} on this machine (as this system "
               "does), and its administrators"]
        if st.st_mode & stat.S_IWGRP:
            who.append(f"every member of the group {grp.getgrgid(st.st_gid).gr_name}")
        if st.st_mode & stat.S_IWOTH:
            who.append("every user of this machine")
        return {"known": True, "who": who,
                "note": "It is a file: any program run by those users can change it. Nothing prevents them: the "
                        "warehouse checks find what they change."}

    def _kinds_of(self, table, parts) -> list:
        info = self.info(table)
        if info is None:
            raise Changed(f"{table} is not there; nothing was loaded (the next run rebuilds it)")
        names = [c for c, _ in info["columns"]]
        for p, fr in parts.items():
            if [str(c) for c in fr.columns] != names:
                raise Changed(f"period {p} has other columns than {table}")
        kind = {"TEXT": "string", "INTEGER": "int64", "REAL": "float64"}
        return [(c, kind.get((t or "").upper(), "string")) for c, t in info["columns"]]

    def land(self, doc, record_fn=None) -> int:
        from . import run_statements
        table = doc["table"]
        con = self.connect()
        try:
            if doc["op"] == "drop":
                with con:
                    con.execute(f'DROP TABLE IF EXISTS "{table}"')
                    con.execute(f'DROP TABLE IF EXISTS "{table}{BUILD_SUFFIX}"')
                    for t in ("_pa_period_rows", "_pa_table_expect", "_pa_deliveries"):
                        if con.execute("SELECT 1 FROM sqlite_master WHERE name=?", (t,)).fetchone():
                            con.execute(f"DELETE FROM {t} WHERE table_name=?", (table,))
                return 0
            from . import changes as CH
            con.executescript(PERIOD_DDL + W.EXPECT_DDL + CH.DELIVERIES_DDL)
            cols = [c for c, _ in doc["columns"]]
            types = [T.LOCAL[k] for _, k in doc["columns"]]

            def after(c, periods):
                check = table_check(c, table)
                W.record_expect(c, table, [[n, t] for n, t in zip(cols, types)], check)
                run_statements(c, doc.get("record") or [], check)
                if record_fn:
                    record_fn(c, periods, check)
            if doc["op"] in ("rows", "deliveries"):
                with CH.aside(con, doc, str(self.path.resolve())) as made:
                    con.isolation_level = None
                    con.execute("BEGIN IMMEDIATE")
                    try:
                        if doc["expect"] is not None and table_check(con, table) != doc["expect"]:
                            raise Changed(f"{table} changed while the run was building; nothing was loaded (the next "
                                          "run rebuilds it)")
                        (CH.apply if doc["op"] == "rows" else CH.apply_deliveries)(con, doc, made)
                        after(con, {})
                        con.execute("COMMIT")
                    except Exception:
                        con.execute("ROLLBACK")
                        raise
            elif doc["op"] == "table":
                check_names(table, cols)
                defs = ", ".join(f'"{c}" {t}' for c, t in zip(cols, types))

                def swapped(c, _r):
                    after(c, record_periods(c, table, doc["parts"], types, replace_all=True))
                build_and_swap(con, table, defs, cols, None, doc["parts"], swapped, shared=True)
            else:
                def verify(c):
                    if table_check(c, table) != doc["expect"]:
                        raise Changed(f"{table} changed while the run was building; nothing was loaded (the next "
                                      "run rebuilds it)")
                swap_periods(con, table, doc["parts"], verify, after)
            return int(con.execute(f'SELECT COUNT(*) FROM "{table}"').fetchone()[0])
        finally:
            con.close()

    def period_rows(self, table, period):
        import pandas as pd
        got = self._ro(lambda con: rows_of_period(con, table, period))
        if got is None:
            return None
        return pd.DataFrame(got[1], columns=got[0])

    def spread(self, table, n: int = 20):
        if not TABLE_RE.match(table or ""):
            return None

        def q(con):
            cols = [r[1] for r in con.execute(f'PRAGMA table_info("{table}")')]
            if not cols:
                return None
            total = con.execute(f'SELECT COUNT(*) FROM "{table}"').fetchone()[0]
            return cols, [r for at in steps(total, n) for r in con.execute(f'SELECT * FROM "{table}" LIMIT 1 OFFSET {at}').fetchall()]
        try:
            return self._ro(q)
        except FileNotFoundError:
            return None

    def head(self, table, n: int = 20):
        if not TABLE_RE.match(table or ""):
            return None
        def q(con):
            cols = [r[1] for r in con.execute(f'PRAGMA table_info("{table}")')]
            if not cols:
                return None
            return cols, con.execute(f'SELECT * FROM "{table}" LIMIT ?', (int(n),)).fetchall()
        try:
            return self._ro(q)
        except FileNotFoundError:
            return None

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
        self._land_or_send({"op": "drop", "table": table}, None)

    def discard_build(self, table) -> None:
        # a build happens inside the swap's transaction: only a file from before that holds one
        if not self.path.exists() or not TABLE_RE.match(table or "") or not self.writes_here():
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
