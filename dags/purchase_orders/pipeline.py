"""ERP purchase orders + lines -> warehouse table `purchase_order_lines` (full reload).

One row per purchase order line (po_line_id). All 9 line columns are kept,
followed by the order-level columns of the parent purchase order (supplier,
warehouse, dates, status, ...). The order-level `currency` is renamed
`po_currency` because the line table also has `currency`. Every line must
match exactly one purchase order; otherwise the run fails. `loaded_at` holds
the UTC load timestamp (ISO 8601 with offset). Pure functions, stdlib +
pandas only. Steps hand data over via pickle files in STAGING_DIR.
"""
import os
import sqlite3
from datetime import date, datetime, timezone

import pandas as pd

PIPELINE_ID = "purchase_orders"
TABLE = "purchase_order_lines"
ERP_PATH = "erp/erp.db"
LINES_TABLE = "purchase_order_lines"
ORDERS_TABLE = "purchase_orders"
KEY = "po_line_id"
JOIN_KEY = "po_id"

LINE_SCHEMA = {
    "po_line_id": "string", "po_id": "string", "line_no": "int64",
    "product_id": "string", "ordered_qty": "int64", "received_qty": "int64",
    "unit_cost": "float64", "currency": "string", "line_status": "string",
}
ORDER_SCHEMA = {
    "po_id": "string", "supplier_id": "string", "warehouse_id": "string",
    "order_date": "date", "expected_date": "date", "status": "string",
    "total_value": "float64", "currency": "string", "buyer": "string",
    "incoterm": "string", "created_at": "datetime",
}
ORDER_RENAMES = {"currency": "po_currency"}
ORDER_FIELDS = [ORDER_RENAMES.get(c, c) for c in ORDER_SCHEMA if c != JOIN_KEY]

# destination column -> logical type
DEST_SCHEMA = dict(LINE_SCHEMA)
DEST_SCHEMA.update({ORDER_RENAMES.get(c, c): t for c, t in ORDER_SCHEMA.items() if c != JOIN_KEY})
DEST_COLUMNS = list(DEST_SCHEMA) + ["loaded_at"]
SQL_TYPES = {"string": "TEXT", "int64": "INTEGER", "float64": "REAL",
             "date": "TEXT", "datetime": "TEXT"}
REQUIRED = ["po_line_id", "po_id", "line_no", "product_id",
            "supplier_id", "order_date", "status", "loaded_at"]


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


def _read(con, table, schema):
    df = pd.read_sql_query(f'SELECT * FROM "{table}"', con)
    missing = set(schema) - set(df.columns)
    if missing:
        raise ValueError(f"ERP {table} missing columns: {sorted(missing)}")
    return df


def extract() -> dict:
    con = _source_conn()
    try:
        lines = _read(con, LINES_TABLE, LINE_SCHEMA)
        orders = _read(con, ORDERS_TABLE, ORDER_SCHEMA)
    finally:
        con.close()
    lines.to_pickle(_stage("raw_lines.pkl"))
    orders.to_pickle(_stage("raw_orders.pkl"))
    return {"lines": len(lines), "orders": len(orders)}


def _type(df: pd.DataFrame, schema: dict) -> pd.DataFrame:
    df = df[list(schema)].copy()
    for col, t in schema.items():
        if t in ("string", "date", "datetime"):
            s = df[col].astype("string").str.strip()
            s = s.mask(s == "")
            if t == "date":
                parsed = pd.to_datetime(s, format="%Y-%m-%d", errors="coerce")
                bad = s.notna() & parsed.isna()
                if bad.any():
                    raise ValueError(f"{col}: {int(bad.sum())} unparseable dates, e.g. {s[bad].iloc[0]!r}")
                s = parsed.dt.strftime("%Y-%m-%d").astype("string")
            elif t == "datetime":
                parsed = pd.to_datetime(s, format="ISO8601", errors="coerce")
                bad = s.notna() & parsed.isna()
                if bad.any():
                    raise ValueError(f"{col}: {int(bad.sum())} unparseable datetimes, e.g. {s[bad].iloc[0]!r}")
                s = parsed.dt.strftime("%Y-%m-%dT%H:%M:%S").astype("string")
            df[col] = s
        elif t == "int64":
            df[col] = pd.to_numeric(df[col]).astype("Int64")
        else:
            df[col] = pd.to_numeric(df[col]).astype("float64")
    return df


def transform() -> dict:
    lines = _type(pd.read_pickle(_stage("raw_lines.pkl")), LINE_SCHEMA)
    orders = _type(pd.read_pickle(_stage("raw_orders.pkl")), ORDER_SCHEMA)
    lines = lines[lines[KEY].notna()].drop_duplicates()
    orders = orders[orders[JOIN_KEY].notna()].drop_duplicates()

    dup_lines = lines[KEY].duplicated(keep=False)
    if dup_lines.any():
        raise ValueError(f"{int(dup_lines.sum())} lines with conflicting duplicate {KEY}")
    dup_orders = orders[JOIN_KEY].duplicated(keep=False)
    if dup_orders.any():
        raise ValueError(f"{orders.loc[dup_orders, JOIN_KEY].nunique()} purchase orders with "
                         f"conflicting duplicate {JOIN_KEY}: lines cannot match exactly one order")

    orders = orders.rename(columns=ORDER_RENAMES)
    merged = lines.merge(orders, on=JOIN_KEY, how="left", validate="many_to_one", indicator=True)
    orphans = merged["_merge"] != "both"
    if orphans.any():
        raise ValueError(f"{int(orphans.sum())} lines have no matching purchase order, "
                         f"e.g. {merged.loc[orphans, KEY].iloc[0]!r}")
    merged = merged.drop(columns="_merge")[list(DEST_SCHEMA)]
    merged = merged.sort_values([JOIN_KEY, "line_no", KEY]).reset_index(drop=True)
    merged.to_pickle(_stage("clean.pkl"))
    return {"rows": len(merged)}


def load() -> dict:
    df = pd.read_pickle(_stage("clean.pkl"))
    loaded_at = datetime.now(timezone.utc).replace(microsecond=0).isoformat()
    df["loaded_at"] = loaded_at
    db = warehouse_db()
    os.makedirs(os.path.dirname(os.path.abspath(db)), exist_ok=True)
    col_defs = [f'"{c}" {SQL_TYPES[t]}' + (" PRIMARY KEY" if c == KEY else "")
                for c, t in DEST_SCHEMA.items()]
    col_defs.append('"loaded_at" TEXT NOT NULL')
    con = sqlite3.connect(db)
    try:
        with con:
            con.execute(f'DROP TABLE IF EXISTS "{TABLE}"')
            con.execute(f'CREATE TABLE "{TABLE}" ({", ".join(col_defs)})')
            out = df[DEST_COLUMNS].astype(object).where(df[DEST_COLUMNS].notna(), None)
            con.executemany(
                f'INSERT INTO "{TABLE}" VALUES ({",".join("?" * len(DEST_COLUMNS))})',
                out.values.tolist())
    finally:
        con.close()
    return {"rows": len(df), "loaded_at": loaded_at}


def validate() -> dict:
    src = _source_conn()
    con = sqlite3.connect(warehouse_db())
    errors = []
    try:
        src_n = src.execute(
            f'SELECT COUNT(DISTINCT {KEY}) FROM "{LINES_TABLE}" WHERE {KEY} IS NOT NULL').fetchone()[0]
        n = con.execute(f'SELECT COUNT(*) FROM "{TABLE}"').fetchone()[0]
        if n == 0 or n != src_n:
            errors.append(f"row count {n} != distinct source {KEY} {src_n}")
        if con.execute(f'SELECT COUNT(DISTINCT {KEY}) FROM "{TABLE}"').fetchone()[0] != n:
            errors.append(f"{KEY} not unique")
        if con.execute(f'SELECT COUNT(*) FROM (SELECT DISTINCT po_id, line_no FROM "{TABLE}")').fetchone()[0] != n:
            errors.append("(po_id, line_no) not unique")
        have = [r[1] for r in con.execute(f'PRAGMA table_info("{TABLE}")')]
        if have != DEST_COLUMNS:
            errors.append(f"columns mismatch: {have}")
        for c in REQUIRED + ORDER_FIELDS:
            k = con.execute(f'SELECT COUNT(*) FROM "{TABLE}" WHERE "{c}" IS NULL OR "{c}" = \'\'').fetchone()[0]
            if k:
                errors.append(f"{k} NULLs in {c}")

        # every line matches exactly one source purchase order, with matching order fields
        orders = pd.read_sql_query(f'SELECT * FROM "{ORDERS_TABLE}"', src)
        per_po = orders.groupby(JOIN_KEY).size()
        out = pd.read_sql_query(f'SELECT * FROM "{TABLE}"', con)
        matches = out[JOIN_KEY].map(per_po).fillna(0)
        if (matches != 1).any():
            errors.append(f"{int((matches != 1).sum())} lines do not match exactly one purchase order")
        else:
            ref = _type(orders, ORDER_SCHEMA).rename(columns=ORDER_RENAMES).set_index(JOIN_KEY)
            got = out.set_index(JOIN_KEY)[ORDER_FIELDS]
            exp = ref.loc[got.index, ORDER_FIELDS]
            for c in ORDER_FIELDS:
                g, e = got[c].astype(object).values, exp[c].astype(object).values
                diff = sum(1 for a, b in zip(g, e) if not (a == b or (pd.isna(a) and pd.isna(b))))
                if diff:
                    errors.append(f"{diff} lines with {c} differing from parent purchase order")

        for c in ("order_date", "expected_date"):
            for (v,) in con.execute(f'SELECT DISTINCT "{c}" FROM "{TABLE}" WHERE "{c}" IS NOT NULL'):
                try:
                    date.fromisoformat(v)
                except (TypeError, ValueError):
                    errors.append(f"{c} not ISO date: {v!r}")
                    break
        for (v,) in con.execute(f'SELECT DISTINCT created_at FROM "{TABLE}" WHERE created_at IS NOT NULL'):
            try:
                datetime.fromisoformat(v)
            except (TypeError, ValueError):
                errors.append(f"created_at not ISO datetime: {v!r}")
                break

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
