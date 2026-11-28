"""3PL fleet.json -> warehouse table `dim_fleet` (full reload).

One row per vehicle (vehicle_id). The file is a snapshot: an envelope
(provider, api_version, generated_at) with a `vehicles` array. Every vehicle
field is kept; any nested objects are flattened into `parent_child` columns
(pd.json_normalize). Adds `loaded_at` (UTC ISO 8601 with offset).
Stdlib + pandas only; steps hand data over via pickle files in STAGING_DIR.
"""
import json
import os
import re
import sqlite3
from datetime import datetime, timezone

import pandas as pd

PIPELINE_ID = "dim_fleet"
TABLE = "dim_fleet"
SOURCE_PATH = "3pl/fleet.json"
RECORDS_KEY = "vehicles"
KEY = "vehicle_id"

# logical types of the (flattened) source fields, in order
SCHEMA = {
    "vehicle_id": "string",
    "registration_no": "string",
    "vehicle_type": "string",
    "is_reefer": "int64",
    "capacity_kg": "int64",
    "depot_warehouse_id": "string",
    "carrier": "string",
    "gps_enabled": "int64",
    "last_service_date": "date",
}
SQL_TYPES = {"string": "TEXT", "int64": "INTEGER", "float64": "REAL",
             "bool": "INTEGER", "date": "TEXT", "datetime": "TEXT"}
REQUIRED = ["vehicle_id", "registration_no", "loaded_at"]
FLAGS = ["is_reefer", "gps_enabled"]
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


def extract() -> int:
    """Read fleet.json and flatten the vehicles array (nested -> parent_child)."""
    path = os.path.join(data_root(), SOURCE_PATH)
    with open(path, encoding="utf-8") as f:
        doc = json.load(f)
    records = doc[RECORDS_KEY] if isinstance(doc, dict) else doc
    if not isinstance(records, list) or not records:
        raise ValueError(f"{path}: no '{RECORDS_KEY}' records found")
    df = pd.json_normalize(records, sep="_")
    df.to_pickle(_stage("extract.pkl"))
    print(f"extracted {len(df)} vehicles, columns={list(df.columns)}")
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
            out[col] = s.map(lambda v: v if v is None or isinstance(v, str) or pd.isna(v)
                             else json.dumps(v) if isinstance(v, (list, dict)) else str(v)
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
    rows = [tuple(None if pd.isna(v) else (int(v) if isinstance(v, (int,)) or
                  type(v).__name__.startswith("int") else v) for v in r)
            for r in df.itertuples(index=False, name=None)]
    db = warehouse_db()
    os.makedirs(os.path.dirname(os.path.abspath(db)), exist_ok=True)
    con = sqlite3.connect(db)
    try:
        with con:
            con.execute(f'DROP TABLE IF EXISTS "{TABLE}"')
            con.execute(f'CREATE TABLE "{TABLE}" ({", ".join(col_defs)})')
            ph = ", ".join("?" * len(cols))
            con.executemany(
                f'INSERT INTO "{TABLE}" ({", ".join(chr(34)+c+chr(34) for c in cols)}) VALUES ({ph})',
                rows)
    finally:
        con.close()
    print(f"loaded {len(rows)} rows into {TABLE} at {loaded_at}")
    return len(rows)


def validate() -> dict:
    """Run the manifest validation_checks against the warehouse; raise on failure."""
    with open(os.path.join(data_root(), SOURCE_PATH), encoding="utf-8") as f:
        doc = json.load(f)
    records = doc[RECORDS_KEY] if isinstance(doc, dict) else doc
    src_ids = {r.get(KEY) for r in records if r.get(KEY) not in (None, "")}
    con = sqlite3.connect(warehouse_db())
    try:
        df = pd.read_sql_query(f'SELECT * FROM "{TABLE}"', con)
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
    for c in REQUIRED:
        if c in df.columns and _null_mask(df[c]).any():
            failures.append(f"nulls in {c}")
    for c in FLAGS:
        if c in df.columns and not df[c].dropna().isin([0, 1]).all():
            failures.append(f"{c} not in (0,1)")
    if "capacity_kg" in df.columns and not (df["capacity_kg"].dropna() > 0).all():
        failures.append("capacity_kg <= 0")
    if "last_service_date" in df.columns:
        d = df["last_service_date"].dropna()
        if pd.to_datetime(d, format="%Y-%m-%d", errors="coerce").isna().any():
            failures.append("last_service_date not ISO dates")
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
