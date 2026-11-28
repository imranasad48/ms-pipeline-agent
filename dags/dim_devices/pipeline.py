"""IoT devices.json -> warehouse table `dim_devices` (full reload).

One row per device (device_id). The file is a snapshot: an envelope
(gateway, generated_at) with a `devices` array. Every device field is kept;
any nested objects are flattened into `parent_child` columns
(pd.json_normalize). Adds `loaded_at` (UTC ISO 8601 with +00:00 offset).
Stdlib + pandas only; steps hand data over via pickle files in STAGING_DIR.
"""
import json
import os
import re
import sqlite3
from datetime import datetime, timezone

import pandas as pd

PIPELINE_ID = "dim_devices"
TABLE = "dim_devices"
SOURCE_PATH = "iot/devices.json"
RECORDS_KEY = "devices"
KEY = "device_id"

# logical types of the (flattened) source fields, in order
SCHEMA = {
    "device_id": "string",
    "device_type": "string",
    "location_type": "string",
    "location_id": "string",
    "warehouse_id": "string",
    "model": "string",
    "firmware": "string",
    "install_date": "date",
    "calibration_due": "date",
    "reporting_interval_minutes": "int64",
}
SQL_TYPES = {"string": "TEXT", "int64": "INTEGER", "float64": "REAL",
             "bool": "INTEGER", "date": "TEXT", "datetime": "TEXT"}
REQUIRED = ["device_id", "device_type", "location_type", "location_id", "loaded_at"]
ACCEPTED = {
    "device_type": {"vehicle_logger", "zone_logger"},
    "location_type": {"vehicle", "warehouse_zone"},
}
DATE_COLS = ["install_date", "calibration_due"]
NULL_TOKENS = {"", "null", "none", "nan", "n/a", "na"}


def data_root() -> str:
    return os.environ.get("DATA_ROOT", "/opt/testbed/data_clean")


def warehouse_db() -> str:
    return os.environ.get("WAREHOUSE_DB", "/opt/warehouse/warehouse.db")


def _stage(name: str) -> str:
    d = os.environ.get("STAGING_DIR", os.path.join("/tmp", PIPELINE_ID))
    os.makedirs(d, exist_ok=True)
    return os.path.join(d, name)


def _null_mask(s: pd.Series) -> pd.Series:
    return s.isna() | s.astype(str).str.strip().str.lower().isin(NULL_TOKENS)


def _read_records() -> list:
    path = os.path.join(data_root(), SOURCE_PATH)
    with open(path, encoding="utf-8") as f:
        doc = json.load(f)
    records = doc.get(RECORDS_KEY) if isinstance(doc, dict) else doc
    if not isinstance(records, list) or not records:
        raise ValueError(f"{path}: no '{RECORDS_KEY}' records found")
    return records


def extract() -> int:
    """Read devices.json and flatten the devices array (nested -> parent_child)."""
    df = pd.json_normalize(_read_records(), sep="_")
    df.to_pickle(_stage("extract.pkl"))
    print(f"extracted {len(df)} devices, columns={list(df.columns)}")
    return len(df)


def _cast(df: pd.DataFrame) -> pd.DataFrame:
    missing = [c for c in SCHEMA if c not in df.columns]
    if missing:
        raise ValueError(f"source missing expected columns: {missing}")
    extra = [c for c in df.columns if c not in SCHEMA]  # keep new fields as text
    out = pd.DataFrame(index=df.index)
    for col in list(SCHEMA) + extra:
        t = SCHEMA.get(col, "string")
        s = df[col].mask(_null_mask(df[col]))
        if t == "string":
            out[col] = s.map(lambda v: v if v is None or isinstance(v, str)
                             else json.dumps(v) if isinstance(v, (list, dict))
                             else None if pd.isna(v) else str(v)
                             ).astype("string").str.strip()
        elif t in ("int64", "bool"):
            num = pd.to_numeric(s)
            if (num.dropna() % 1 != 0).any():
                raise ValueError(f"{col}: non-integer values")
            out[col] = num.astype("Int64")
        elif t == "float64":
            out[col] = pd.to_numeric(s).astype("float64")
        elif t == "date":
            d = pd.to_datetime(s, format="%Y-%m-%d")
            out[col] = d.dt.strftime("%Y-%m-%d").astype("string")
        else:
            out[col] = pd.to_datetime(s, utc=True).map(
                lambda v: None if pd.isna(v) else v.isoformat()).astype("string")
    return out


def transform() -> int:
    df = pd.read_pickle(_stage("extract.pkl"))
    df = _cast(df)
    df = df[df[KEY].notna()]
    dups = df[KEY].duplicated(keep=False)
    if dups.any():
        raise ValueError(f"duplicate {KEY}: {sorted(df.loc[dups, KEY].unique())}")
    df = df.sort_values(KEY).reset_index(drop=True)
    df.to_pickle(_stage("transform.pkl"))
    print(f"transformed {len(df)} rows")
    return len(df)


def _py(v):
    if v is None or pd.isna(v):
        return None
    if hasattr(v, "item"):  # numpy scalar -> python
        return v.item()
    return v


def load() -> int:
    df = pd.read_pickle(_stage("transform.pkl"))
    loaded_at = datetime.now(timezone.utc).replace(microsecond=0).isoformat()
    df["loaded_at"] = loaded_at
    cols = list(df.columns)
    col_defs = []
    for c in cols:
        sql_t = SQL_TYPES.get(SCHEMA.get(c, "string"), "TEXT")
        pk = " PRIMARY KEY" if c == KEY else ""
        nn = " NOT NULL" if c in REQUIRED else ""
        col_defs.append(f'"{c}" {sql_t}{pk}{nn}')
    rows = [tuple(_py(v) for v in r) for r in df.astype(object).itertuples(index=False, name=None)]
    db = warehouse_db()
    os.makedirs(os.path.dirname(os.path.abspath(db)), exist_ok=True)
    con = sqlite3.connect(db)
    try:
        with con:
            con.execute(f'DROP TABLE IF EXISTS "{TABLE}"')
            con.execute(f'CREATE TABLE "{TABLE}" ({", ".join(col_defs)})')
            quoted = ", ".join(f'"{c}"' for c in cols)
            ph = ", ".join("?" * len(cols))
            con.executemany(f'INSERT INTO "{TABLE}" ({quoted}) VALUES ({ph})', rows)
    finally:
        con.close()
    print(f"loaded {len(rows)} rows into {TABLE} at {loaded_at}")
    return len(rows)


def validate() -> dict:
    """Run the manifest validation_checks against the warehouse; raise on failure."""
    src_ids = {r.get(KEY) for r in _read_records()
               if r.get(KEY) is not None and str(r.get(KEY)).strip().lower() not in NULL_TOKENS}
    con = sqlite3.connect(warehouse_db())
    try:
        df = pd.read_sql_query(f'SELECT * FROM "{TABLE}"', con)
        types = {r[1]: r[2] for r in con.execute(f'PRAGMA table_info("{TABLE}")')}
    finally:
        con.close()
    failures = []
    if len(df) == 0 or len(df) != len(src_ids):
        failures.append(f"row_count {len(df)} != source distinct {KEY} {len(src_ids)}")
    if df[KEY].duplicated().any():
        failures.append(f"{KEY} not unique")
    missing = [c for c in list(SCHEMA) + ["loaded_at"] if c not in df.columns]
    if missing:
        failures.append(f"missing columns {missing}")
    if types.get("reporting_interval_minutes") != "INTEGER":
        failures.append("reporting_interval_minutes not INTEGER")
    for c in REQUIRED:
        if c in df.columns and _null_mask(df[c]).any():
            failures.append(f"nulls in {c}")
    for c, vals in ACCEPTED.items():
        if c in df.columns and not df[c].dropna().isin(vals).all():
            failures.append(f"{c} has unexpected values {sorted(set(df[c].dropna()) - vals)}")
    if "reporting_interval_minutes" in df.columns and \
            not (df["reporting_interval_minutes"].dropna() > 0).all():
        failures.append("reporting_interval_minutes <= 0")
    for c in DATE_COLS:
        if c in df.columns:
            d = df[c].dropna()
            if pd.to_datetime(d, format="%Y-%m-%d", errors="coerce").isna().any():
                failures.append(f"{c} not ISO dates")
    la = df["loaded_at"].dropna().unique() if "loaded_at" in df.columns else []
    pat = re.compile(r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(\.\d+)?\+00:00$")
    if len(la) != 1 or not pat.match(str(la[0])):
        failures.append(f"loaded_at invalid: {list(la)[:3]}")
    if failures:
        raise AssertionError("; ".join(failures))
    result = {"rows": len(df), "checks": "all passed"}
    print(result)
    return result


def run_all() -> dict:
    extract(); transform(); load()
    return validate()


if __name__ == "__main__":
    run_all()
