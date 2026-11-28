"""ERP suppliers -> warehouse table `dim_suppliers` (full reload).

One row per supplier (supplier_id), all 12 ERP supplier columns kept with
typed values, plus `loaded_at` (UTC ISO 8601 timestamp with offset) recording
when the load ran. Pure functions, stdlib + pandas only. Steps hand data over
via pickle files in STAGING_DIR.
"""
import os
import sqlite3
from datetime import datetime, timezone

import pandas as pd

PIPELINE_ID = "dim_suppliers"
TABLE = "dim_suppliers"
ERP_PATH = "erp/erp.db"
SOURCE_TABLE = "suppliers"
KEY = "supplier_id"

SCHEMA = {
    "supplier_id": "string", "supplier_name": "string", "country": "string",
    "city": "string", "contact_person": "string", "contact_email": "string",
    "contact_phone": "string", "gln": "string", "lead_time_days": "int64",
    "quality_rating": "float64", "gdp_certified": "int64", "is_active": "int64",
}
DEST_COLUMNS = list(SCHEMA) + ["loaded_at"]
SQL_TYPES = {"string": "TEXT", "int64": "INTEGER", "float64": "REAL"}
REQUIRED = ["supplier_id", "supplier_name", "loaded_at"]
FLAGS = ["gdp_certified", "is_active"]


def data_root() -> str:
    return os.environ.get("DATA_ROOT", "/opt/testbed/data_clean")


def warehouse_db() -> str:
    return os.environ.get("WAREHOUSE_DB", "/opt/warehouse/warehouse.db")


def _source_conn() -> sqlite3.Connection:
    path = os.path.join(data_root(), ERP_PATH)
    return sqlite3.connect(f"file:{path}?mode=ro", uri=True)


def _stage(name: str) -> str:
    d = os.environ.get("STAGING_DIR", os.path.join("/tmp", PIPELINE_ID))
    os.makedirs(d, exist_ok=True)
    return os.path.join(d, name)


def extract() -> dict:
    con = _source_conn()
    try:
        df = pd.read_sql_query(f'SELECT * FROM "{SOURCE_TABLE}"', con)
    finally:
        con.close()
    missing = set(SCHEMA) - set(df.columns)
    if missing:
        raise ValueError(f"ERP suppliers missing columns: {sorted(missing)}")
    df.to_pickle(_stage("raw.pkl"))
    return {"rows": len(df)}


def transform() -> dict:
    df = pd.read_pickle(_stage("raw.pkl"))[list(SCHEMA)].copy()
    for col, t in SCHEMA.items():
        if t == "string":
            s = df[col].astype("string").str.strip()
            df[col] = s.mask(s == "")
        elif t == "int64":
            df[col] = pd.to_numeric(df[col]).astype("Int64")
        else:
            df[col] = pd.to_numeric(df[col]).astype("float64")
    df = df[df[KEY].notna()]
    df = df.drop_duplicates(subset=[KEY], keep="last").sort_values(KEY).reset_index(drop=True)
    df.to_pickle(_stage("clean.pkl"))
    return {"rows": len(df)}


def load() -> dict:
    df = pd.read_pickle(_stage("clean.pkl"))
    loaded_at = datetime.now(timezone.utc).replace(microsecond=0).isoformat()
    df["loaded_at"] = loaded_at
    db = warehouse_db()
    os.makedirs(os.path.dirname(os.path.abspath(db)), exist_ok=True)
    col_defs = [f'"{c}" {SQL_TYPES[t]}' + (" PRIMARY KEY" if c == KEY else "")
                for c, t in SCHEMA.items()]
    col_defs.append('"loaded_at" TEXT NOT NULL')
    con = sqlite3.connect(db)
    try:
        with con:
            con.execute(f'DROP TABLE IF EXISTS "{TABLE}"')
            con.execute(f'CREATE TABLE "{TABLE}" ({", ".join(col_defs)})')
            rows = df[DEST_COLUMNS].astype(object).where(df[DEST_COLUMNS].notna(), None).values.tolist()
            con.executemany(
                f'INSERT INTO "{TABLE}" VALUES ({",".join("?" * len(DEST_COLUMNS))})', rows)
    finally:
        con.close()
    return {"rows": len(df), "loaded_at": loaded_at}


def validate() -> dict:
    src = _source_conn()
    con = sqlite3.connect(warehouse_db())
    errors = []
    try:
        src_n = src.execute(
            f'SELECT COUNT(DISTINCT {KEY}) FROM "{SOURCE_TABLE}" WHERE {KEY} IS NOT NULL').fetchone()[0]
        n = con.execute(f'SELECT COUNT(*) FROM "{TABLE}"').fetchone()[0]
        if n == 0 or n != src_n:
            errors.append(f"row count {n} != distinct source {KEY} {src_n}")
        if con.execute(f'SELECT COUNT(DISTINCT {KEY}) FROM "{TABLE}"').fetchone()[0] != n:
            errors.append(f"{KEY} not unique")
        have = [r[1] for r in con.execute(f'PRAGMA table_info("{TABLE}")')]
        if have != DEST_COLUMNS:
            errors.append(f"columns mismatch: {have}")
        for c in REQUIRED:
            k = con.execute(f'SELECT COUNT(*) FROM "{TABLE}" WHERE "{c}" IS NULL OR "{c}" = \'\'').fetchone()[0]
            if k:
                errors.append(f"{k} NULLs in {c}")
        for c in FLAGS:
            bad = con.execute(
                f'SELECT COUNT(*) FROM "{TABLE}" WHERE "{c}" IS NOT NULL AND "{c}" NOT IN (0,1)').fetchone()[0]
            if bad:
                errors.append(f"{bad} rows with {c} not in (0,1)")
        stamps = [r[0] for r in con.execute(f'SELECT DISTINCT loaded_at FROM "{TABLE}"')]
        if len(stamps) != 1:
            errors.append(f"expected one loaded_at value per load, got {len(stamps)}")
        for s in stamps:
            try:
                ts = datetime.fromisoformat(s)
                if ts.utcoffset() is None or ts.utcoffset().total_seconds() != 0:
                    errors.append(f"loaded_at not UTC with offset: {s}")
            except (TypeError, ValueError):
                errors.append(f"loaded_at not ISO 8601: {s}")
    finally:
        src.close()
        con.close()
    if errors:
        raise AssertionError("; ".join(errors))
    return {"rows": n, "loaded_at": stamps[0] if stamps else None}


def run_all() -> dict:
    extract(); transform(); load()
    return validate()
