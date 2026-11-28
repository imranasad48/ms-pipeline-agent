"""ERP warehouse_zones + warehouses -> warehouse table `dim_warehouse_zones` (full reload).

One row per zone (zone_id). All 8 zone columns plus the warehouse-level columns
(name, city, address, cold-zone flag, capacity, manager, gln, is_active) carried
onto each zone. The warehouse `capacity_pallets` is renamed
`warehouse_capacity_pallets` so it does not clash with the zone capacity.
Every zone must match exactly one warehouse; otherwise the run fails.
Adds `loaded_at` (UTC ISO 8601 with offset). Stdlib + pandas only; steps hand
data over via pickle files in STAGING_DIR.
"""
import os
import sqlite3
from datetime import datetime, timezone

import pandas as pd

PIPELINE_ID = "dim_warehouses"
TABLE = "dim_warehouse_zones"
ERP_PATH = "erp/erp.db"
ZONES_TABLE = "warehouse_zones"
WH_TABLE = "warehouses"
KEY = "zone_id"
JOIN_KEY = "warehouse_id"

ZONE_SCHEMA = {
    "zone_id": "string", "warehouse_id": "string", "zone_name": "string",
    "zone_type": "string", "target_temp_min_c": "float64",
    "target_temp_max_c": "float64", "capacity_pallets": "int64",
    "is_gdp_mapped": "int64",
}
WH_SCHEMA = {
    "warehouse_id": "string", "warehouse_name": "string", "city": "string",
    "address": "string", "has_cold_zone": "int64", "capacity_pallets": "int64",
    "manager": "string", "gln": "string", "is_active": "int64",
}
WH_RENAME = {"capacity_pallets": "warehouse_capacity_pallets"}

# destination schema (column -> logical type), in order
SCHEMA = dict(ZONE_SCHEMA)
for _c, _t in WH_SCHEMA.items():
    if _c != JOIN_KEY:
        SCHEMA[WH_RENAME.get(_c, _c)] = _t
DEST_COLUMNS = list(SCHEMA) + ["loaded_at"]
SQL_TYPES = {"string": "TEXT", "int64": "INTEGER", "float64": "REAL"}
REQUIRED = ["zone_id", "warehouse_id", "zone_name", "warehouse_name", "loaded_at"]
FLAGS = ["is_gdp_mapped", "has_cold_zone", "is_active"]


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


def _cast(df: pd.DataFrame, schema: dict) -> pd.DataFrame:
    df = df[list(schema)].copy()
    for col, t in schema.items():
        if t == "string":
            s = df[col].astype("string").str.strip()
            df[col] = s.mask(s == "")
        elif t == "int64":
            df[col] = pd.to_numeric(df[col]).astype("Int64")
        else:
            df[col] = pd.to_numeric(df[col]).astype("float64")
    return df


def extract() -> dict:
    con = _source_conn()
    try:
        zones = pd.read_sql_query(f'SELECT * FROM "{ZONES_TABLE}"', con)
        whs = pd.read_sql_query(f'SELECT * FROM "{WH_TABLE}"', con)
    finally:
        con.close()
    for name, df, schema in ((ZONES_TABLE, zones, ZONE_SCHEMA), (WH_TABLE, whs, WH_SCHEMA)):
        missing = set(schema) - set(df.columns)
        if missing:
            raise ValueError(f"ERP {name} missing columns: {sorted(missing)}")
    zones.to_pickle(_stage("raw_zones.pkl"))
    whs.to_pickle(_stage("raw_warehouses.pkl"))
    return {"zones": len(zones), "warehouses": len(whs)}


def transform() -> dict:
    zones = _cast(pd.read_pickle(_stage("raw_zones.pkl")), ZONE_SCHEMA)
    whs = _cast(pd.read_pickle(_stage("raw_warehouses.pkl")), WH_SCHEMA)
    zones = zones[zones[KEY].notna()]
    zones = zones.drop_duplicates(subset=[KEY], keep="last")
    whs = whs[whs[JOIN_KEY].notna()].rename(columns=WH_RENAME)

    dup = whs[whs[JOIN_KEY].duplicated(keep=False)][JOIN_KEY].unique().tolist()
    if dup:
        raise ValueError(f"warehouse_id not unique in ERP warehouses: {sorted(dup)}")
    orphans = sorted(set(zones[JOIN_KEY].dropna()) - set(whs[JOIN_KEY]))
    null_fk = int(zones[JOIN_KEY].isna().sum())
    if orphans or null_fk:
        raise ValueError(f"zones without a matching warehouse: orphans={orphans}, null warehouse_id={null_fk}")

    df = zones.merge(whs, on=JOIN_KEY, how="left", validate="many_to_one")
    df = df[list(SCHEMA)].sort_values(KEY).reset_index(drop=True)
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
            out = df[DEST_COLUMNS].astype(object)
            rows = out.where(df[DEST_COLUMNS].notna(), None).values.tolist()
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
            f'SELECT COUNT(DISTINCT {KEY}) FROM "{ZONES_TABLE}" WHERE {KEY} IS NOT NULL').fetchone()[0]
        wh_n, wh_d = src.execute(
            f'SELECT COUNT(*), COUNT(DISTINCT {JOIN_KEY}) FROM "{WH_TABLE}" WHERE {JOIN_KEY} IS NOT NULL').fetchone()
        if wh_n != wh_d:
            errors.append(f"source warehouses.{JOIN_KEY} not unique ({wh_n} rows, {wh_d} distinct)")
        orphans = src.execute(
            f'SELECT COUNT(*) FROM "{ZONES_TABLE}" z LEFT JOIN "{WH_TABLE}" w '
            f'ON z.{JOIN_KEY} = w.{JOIN_KEY} WHERE w.{JOIN_KEY} IS NULL').fetchone()[0]
        if orphans:
            errors.append(f"{orphans} source zones without a matching warehouse")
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
        bad = con.execute(
            f'SELECT COUNT(*) FROM "{TABLE}" WHERE target_temp_min_c > target_temp_max_c').fetchone()[0]
        if bad:
            errors.append(f"{bad} rows with target_temp_min_c > target_temp_max_c")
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
