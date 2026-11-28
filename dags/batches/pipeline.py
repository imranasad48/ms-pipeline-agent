"""ERP batches -> warehouse table `batches` (full reload).

One row per batch (batch_no). All 14 ERP batch columns are kept; mfg_date,
expiry_date and received_date are parsed as dates (stored as ISO YYYY-MM-DD,
SQLite DATE affinity). Expired batches are loaded unchanged - they are real
inventory information. A `loaded_at` column holds the UTC load timestamp
(ISO 8601 with +00:00 offset). Pure functions, stdlib + pandas only; steps
hand data over via pickle files in STAGING_DIR.
"""
import os
import re
import sqlite3
from datetime import datetime, timezone

import pandas as pd

PIPELINE_ID = "batches"
TABLE = "batches"
ERP_PATH = "erp/erp.db"
SOURCE_TABLE = "batches"
KEY = "batch_no"

SCHEMA = {
    "batch_no": "string", "product_id": "string", "supplier_id": "string",
    "po_id": "string", "mfg_date": "date", "expiry_date": "date",
    "qty_produced": "int64", "qty_received": "int64", "qty_on_hand": "int64",
    "uom": "string", "qc_status": "string", "received_date": "date",
    "country_of_origin": "string", "is_expired_in_stock": "int64",
}
SQL_TYPES = {"string": "TEXT", "int64": "INTEGER", "float64": "REAL", "date": "DATE"}
REQUIRED = ["batch_no", "product_id", "supplier_id", "mfg_date", "expiry_date",
            "qty_produced", "qty_received", "qty_on_hand", "uom", "qc_status",
            "received_date", "is_expired_in_stock"]
DATE_COLS = [c for c, t in SCHEMA.items() if t == "date"]
QTY_COLS = ["qty_produced", "qty_received", "qty_on_hand"]
OUT_COLS = list(SCHEMA) + ["loaded_at"]
LOADED_AT_RE = re.compile(r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(\.\d+)?\+00:00$")


def data_root() -> str:
    return os.environ.get("DATA_ROOT", "/opt/testbed/data_clean")


def warehouse_db() -> str:
    return os.environ.get("WAREHOUSE_DB", "/opt/warehouse/warehouse.db")


def _stage(name: str) -> str:
    d = os.environ.get("STAGING_DIR", os.path.join("/tmp", PIPELINE_ID))
    os.makedirs(d, exist_ok=True)
    return os.path.join(d, name)


def _source_con() -> sqlite3.Connection:
    path = os.path.join(data_root(), ERP_PATH)
    return sqlite3.connect(f"file:{path}?mode=ro", uri=True)


def extract() -> dict:
    con = _source_con()
    try:
        df = pd.read_sql_query(f'SELECT * FROM "{SOURCE_TABLE}"', con)
    finally:
        con.close()
    missing = set(SCHEMA) - set(df.columns)
    if missing:
        raise ValueError(f"ERP batches missing columns: {sorted(missing)}")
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
        elif t == "date":
            parsed = pd.to_datetime(df[col].astype("string").str.strip(),
                                    format="%Y-%m-%d", errors="coerce")
            df[col] = parsed.dt.strftime("%Y-%m-%d").astype("string")
    # Only exact duplicate deliveries are collapsed; expired batches are kept as-is.
    df = df.drop_duplicates().sort_values(KEY, kind="stable").reset_index(drop=True)
    df["loaded_at"] = datetime.now(timezone.utc).replace(microsecond=0).isoformat()
    df.to_pickle(_stage("clean.pkl"))
    return {"rows": len(df)}


def load() -> dict:
    df = pd.read_pickle(_stage("clean.pkl"))[OUT_COLS]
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
            rows = df.astype(object).where(df.notna(), None).values.tolist()
            con.executemany(
                f'INSERT INTO "{TABLE}" VALUES ({",".join("?" * len(OUT_COLS))})', rows)
    finally:
        con.close()
    return {"rows": len(df)}


def validate() -> dict:
    src = _source_con()
    con = sqlite3.connect(warehouse_db())
    errors = []
    q = lambda c, sql: c.execute(sql).fetchone()[0]
    try:
        src_n = q(src, f'SELECT COUNT(DISTINCT {KEY}) FROM "{SOURCE_TABLE}"')
        n = q(con, f'SELECT COUNT(*) FROM "{TABLE}"')
        if n == 0 or n != src_n:
            errors.append(f"row count {n} != distinct source {KEY} {src_n}")
        if q(con, f'SELECT COUNT(DISTINCT {KEY}) FROM "{TABLE}"') != n:
            errors.append(f"{KEY} not unique")
        have = [r[1] for r in con.execute(f'PRAGMA table_info("{TABLE}")')]
        if have != OUT_COLS:
            errors.append(f"columns mismatch: {have}")
        for c in REQUIRED + ["loaded_at"]:
            k = q(con, f'SELECT COUNT(*) FROM "{TABLE}" WHERE "{c}" IS NULL')
            if k:
                errors.append(f"{k} NULLs in {c}")
        for c in DATE_COLS:
            bad = q(con, f'SELECT COUNT(*) FROM "{TABLE}" WHERE "{c}" IS NOT NULL '
                         f'AND (date("{c}") IS NULL OR date("{c}") != "{c}")')
            if bad:
                errors.append(f"{bad} invalid ISO dates in {c}")
        # Expired batches must be loaded unchanged.
        today = datetime.now(timezone.utc).date().isoformat()
        s_exp = q(src, f'SELECT COUNT(*) FROM "{SOURCE_TABLE}" WHERE expiry_date < \'{today}\'')
        d_exp = q(con, f'SELECT COUNT(*) FROM "{TABLE}" WHERE expiry_date < \'{today}\'')
        if s_exp != d_exp:
            errors.append(f"expired batches {d_exp} != source {s_exp}")
        for c in QTY_COLS:
            s_sum = q(src, f'SELECT SUM("{c}") FROM "{SOURCE_TABLE}"')
            d_sum = q(con, f'SELECT SUM("{c}") FROM "{TABLE}"')
            if s_sum != d_sum:
                errors.append(f"SUM({c}) {d_sum} != source {s_sum}")
        stamps = [r[0] for r in con.execute(f'SELECT DISTINCT loaded_at FROM "{TABLE}"')]
        if len(stamps) != 1 or not LOADED_AT_RE.match(str(stamps[0])):
            errors.append(f"loaded_at not a single UTC ISO-8601 timestamp: {stamps[:3]}")
    finally:
        src.close()
        con.close()
    if errors:
        raise AssertionError("; ".join(errors))
    return {"rows": n, "expired_batches": d_exp, "loaded_at": stamps[0]}


def run_all() -> dict:
    extract(); transform(); load()
    return validate()
