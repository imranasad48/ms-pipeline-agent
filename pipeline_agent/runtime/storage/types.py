"""The one mapping of column types: contract type -> the type each storage keeps.

A contract names six types (docs/contract.md): string, int64, float64, bool, date, datetime. A
destination column takes its type from the table the transform returns (``kind_of``); the
load-time column the runtime adds is a seventh, ``timestamp`` (an instant in UTC).

    contract type   local file   BigQuery    the value as every reader sees it
    string          TEXT         STRING      the text
    int64           INTEGER      INT64       the integer
    float64         REAL         FLOAT64     the number (not-a-number and infinities are empty)
    bool            INTEGER      BOOL        0 or 1
    date            TEXT         DATE        2026-08-14
    datetime        TEXT         DATETIME    2026-08-14 09:30:00  (fractions of a second kept)
    timestamp       TEXT         TIMESTAMP   2026-08-14T09:30:00+00:00

"The value as every reader sees it" is the canonical value: what the local file stores, and what a
value read back from any other storage is turned into (``from_warehouse``). Two storages hold the
same table when their canonical values are the same, whatever their own types are called.

A text column that happens to hold dates stays text everywhere: nothing declares a destination
column a date, and a type guessed from the values would change the day one value is odd.
"""
from __future__ import annotations

import datetime as dt
import math

import pandas as pd

KINDS = ("string", "int64", "float64", "bool", "date", "datetime", "timestamp")
LOCAL = {"string": "TEXT", "int64": "INTEGER", "float64": "REAL", "bool": "INTEGER", "date": "TEXT",
         "datetime": "TEXT", "timestamp": "TEXT"}
BIGQUERY = {"string": "STRING", "int64": "INT64", "float64": "FLOAT64", "bool": "BOOL", "date": "DATE",
            "datetime": "DATETIME", "timestamp": "TIMESTAMP"}
MAPPINGS = {"local": LOCAL, "bigquery": BIGQUERY}
# names the BigQuery API still answers with for the same types
BIGQUERY_ALIASES = {"INTEGER": "INT64", "FLOAT": "FLOAT64", "BOOLEAN": "BOOL"}
KIND_OF_BIGQUERY = {v: k for k, v in BIGQUERY.items()}


def cell(v):
    """The canonical value of one cell of a frame (what the local file stores)."""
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
    if isinstance(v, float) and v == 0:
        return 0.0                            # never minus zero: every storage then keeps the same value
    if isinstance(v, (int, float, str)):
        return v
    return str(v)


def _timestamp_text(v) -> bool:
    """Is this text an instant with an offset that reads back exactly as written?"""
    if not isinstance(v, str):
        return False
    try:
        t = dt.datetime.fromisoformat(v)
    except ValueError:
        return False
    return t.tzinfo is not None and t.utcoffset() == dt.timedelta(0) and t.isoformat() == v


def kind_of(series: pd.Series, load_time: bool = False) -> str:
    """The contract type of one column of a built table."""
    d = series.dtype
    if pd.api.types.is_bool_dtype(d):
        return "bool"
    if pd.api.types.is_integer_dtype(d):
        return "int64"
    if pd.api.types.is_float_dtype(d):
        return "float64"
    if pd.api.types.is_datetime64_any_dtype(d):
        return "datetime" if getattr(d, "tz", None) is None else "string"
    if load_time:
        vals = [v for v in series.unique() if v is not None and not (isinstance(v, float) and math.isnan(v))]
        return "timestamp" if all(_timestamp_text(v) for v in vals) else "string"
    if d == object and len(series):
        vals = series.dropna()
        if len(vals) and all(isinstance(v, dt.date) and not isinstance(v, dt.datetime) for v in vals):
            return "date"
    return "string"


def kinds(frame: pd.DataFrame, load_time_column: str | None = None) -> list:
    """[(column, contract type)] of a built table."""
    return [(str(c), kind_of(frame[c], str(c) == load_time_column)) for c in frame.columns]


def to_bigquery(value, kind: str):
    """A canonical value as the BigQuery load file states it."""
    if value is None:
        return None
    if kind == "bool":
        return bool(value)
    return value


def from_warehouse(value, kind: str):
    """A value read back from a warehouse API, as its canonical value."""
    if value is None:
        return None
    if kind == "bool":
        return int(bool(value))
    if kind == "int64":
        return int(value)
    if kind == "float64":
        value = float(value)
        return value if math.isfinite(value) else None
    if kind == "date":
        return value.isoformat() if hasattr(value, "isoformat") else str(value)
    if kind == "datetime":
        return str(pd.Timestamp(value)) if not isinstance(value, str) else str(pd.Timestamp(value))
    if kind == "timestamp":
        if isinstance(value, str):
            value = dt.datetime.fromisoformat(value)
        if value.tzinfo is None:
            value = value.replace(tzinfo=dt.timezone.utc)
        return value.astimezone(dt.timezone.utc).isoformat()
    return value if isinstance(value, str) else str(value)
