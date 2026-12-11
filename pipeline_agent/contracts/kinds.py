"""The two kinds of pipeline a contract can describe, and the tables each keeps.

    python   (no ``kind``) one Python program reads the sources and builds one table, kept in the
             ready layer (docs/runtime.md).
    dbt      (``kind: dbt``) Python lands each source as delivered in the raw layer; dbt models build
             one cleaned table per source and the pipeline's ready tables (docs/dbt.md).

Pure functions of a contract as written (shared sources resolved); nothing here reads a storage.
"""
from __future__ import annotations

PYTHON, DBT = "python", "dbt"
KINDS = (PYTHON, DBT)
RAW, CLEANED, READY = "raw", "cleaned", "ready"


def kind_of(raw: dict) -> str:
    return DBT if str((raw or {}).get("kind") or PYTHON) == DBT else PYTHON


def is_dbt(raw: dict) -> bool:
    return kind_of(raw) == DBT


def source_ids(raw: dict) -> list:
    return [str(s["id"]) for s in (raw or {}).get("sources") or [] if isinstance(s, dict) and s.get("id")]


def tables(raw: dict) -> dict:
    """{"raw": [...], "cleaned": [...], "ready": [...]}: the tables this pipeline keeps, by layer.
    A Python pipeline keeps its destination table in ready and nothing else."""
    dest = (raw or {}).get("destination")
    table = str(dest["table"]) if isinstance(dest, dict) and dest.get("table") else None
    if not is_dbt(raw):
        return {RAW: [], CLEANED: [], READY: [table] if table else []}
    ids = source_ids(raw)
    models = raw.get("models") if isinstance(raw.get("models"), dict) else {}
    ready = [str(m) for m in models.get(READY) or ([table] if table else [])]
    if table and table not in ready:
        ready.append(table)
    return {RAW: ids, CLEANED: [str(m) for m in models.get(CLEANED) or ids], READY: ready}
