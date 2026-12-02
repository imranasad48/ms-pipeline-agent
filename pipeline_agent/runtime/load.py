"""Atomic full-refresh load: build the new table aside, swap it in with one transaction.

1. the new table is written to ``<table>__pa_build`` (dropped first if a previous run left it) and
   committed; readers still see the old ``<table>``;
2. one IMMEDIATE transaction drops ``<table>`` and renames the build table to ``<table>``. Until
   that commits a reader sees the old table, afterwards the new one: never a half-loaded table, and
   a failed run never replaces good data.

Column types follow the frame: integers -> INTEGER, floats -> REAL, booleans -> INTEGER (0/1),
everything else -> TEXT (dates and datetimes are ISO text).
"""
from __future__ import annotations

import math
import re
from pathlib import Path

import pandas as pd

from .metadata import connect

TABLE_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
BUILD_SUFFIX = "__pa_build"


def sql_type(dtype) -> str:
    if pd.api.types.is_bool_dtype(dtype):
        return "INTEGER"
    if pd.api.types.is_integer_dtype(dtype):
        return "INTEGER"
    if pd.api.types.is_float_dtype(dtype):
        return "REAL"
    return "TEXT"


def _cell(v):
    if v is None:
        return None
    try:
        if pd.isna(v):
            return None
    except (TypeError, ValueError):
        pass
    if hasattr(v, "item"):                    # numpy scalar
        v = v.item()
    if isinstance(v, bool):
        return int(v)
    if isinstance(v, float) and not math.isfinite(v):
        return None
    if isinstance(v, (int, float, str)):
        return v
    return str(v)


def replace_table(db: Path, table: str, frame: pd.DataFrame) -> int:
    """Swap ``frame`` in as ``table``; returns the row count now in the table."""
    if not TABLE_RE.match(table or ""):
        raise ValueError(f"not a valid table name: {table!r}")
    cols = [str(c) for c in frame.columns]
    bad = [c for c in cols if not TABLE_RE.match(c)]
    if bad:
        raise ValueError(f"column names must be identifiers (letters, digits, _): {bad}")
    if len(set(c.lower() for c in cols)) != len(cols):
        raise ValueError(f"duplicate column names (SQLite ignores case): {cols}")
    build = table + BUILD_SUFFIX
    defs = ", ".join(f'"{c}" {sql_type(frame[c].dtype)}' for c in cols)
    rows = [tuple(_cell(v) for v in rec) for rec in frame.itertuples(index=False, name=None)]
    con = connect(db)
    try:
        with con:
            con.execute(f'DROP TABLE IF EXISTS "{build}"')
            con.execute(f'CREATE TABLE "{build}" ({defs})')
            con.executemany(f'INSERT INTO "{build}" VALUES ({",".join("?" * len(cols))})', rows)
        con.isolation_level = None
        con.execute("BEGIN IMMEDIATE")
        try:
            con.execute(f'DROP TABLE IF EXISTS "{table}"')
            con.execute(f'ALTER TABLE "{build}" RENAME TO "{table}"')
            con.execute("COMMIT")
        except Exception:
            con.execute("ROLLBACK")
            raise
        return int(con.execute(f'SELECT COUNT(*) FROM "{table}"').fetchone()[0])
    finally:
        con.close()


def drop_build_table(db: Path, table: str) -> None:
    """Remove a build table a failed load left behind (the live table is untouched)."""
    if not Path(db).exists() or not TABLE_RE.match(table or ""):
        return
    con = connect(db)
    try:
        with con:
            con.execute(f'DROP TABLE IF EXISTS "{table}{BUILD_SUFFIX}"')
    finally:
        con.close()
