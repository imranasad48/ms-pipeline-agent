"""The full-refresh load, as the storage layer does it (pipeline_agent/runtime/storage).

``replace_table`` swaps a built table in as a whole: a reader sees the old table until the new one
is complete, and a failed load never replaces good data. How that is done is the backend's
business (storage/local.py builds aside and renames in one transaction; storage/bigquery.py runs
one load job that replaces the table). Column types follow the frame under the one type mapping
(storage/types.py).
"""
from __future__ import annotations

from .storage import open_storage
from .storage import types as _T
from .storage.local import BUILD_SUFFIX, TABLE_RE  # noqa: F401  (names other modules import from here)

_cell = _T.cell


def sql_type(dtype) -> str:
    """The local storage's type for a frame column of this dtype."""
    import pandas as pd
    return _T.LOCAL[_T.kind_of(pd.Series([], dtype=dtype))]


def replace_table(db, table: str, frame, load_time_column: str | None = None) -> int:
    """Swap ``frame`` in as ``table`` in the storage at ``db``; returns the row count now in the table."""
    return open_storage(db).replace_table(table, frame, load_time_column=load_time_column)


def drop_build_table(db, table: str) -> None:
    """Remove what a failed load left behind (the live table is untouched)."""
    open_storage(db).discard_build(table)
