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


def optional_columns(raw: dict, key: str = "optional_columns") -> dict:
    """{source id: [column, ...]} a file of the source may lack (``key="ignored_columns"``: columns
    the pipeline does not load): what the contract lists at its top level, and what a source's own
    declaration lists (a shared declaration says it once for every pipeline that reads the source)."""
    out = {str(k): list(v or []) for k, v in (raw.get(key) or {}).items()} if isinstance(raw.get(key), dict) else {}
    if key == "optional_columns":
        for s in raw.get("sources") or []:
            if isinstance(s, dict) and s.get("id") and isinstance(s.get(key), list):
                have = out.setdefault(str(s["id"]), [])
                have += [c for c in s[key] if c not in have]
    return out


def one_row_per_record(source: dict | None, columns) -> bool:
    """Does a table with one row per distinct ``columns`` of this source claim one row per delivered
    RECORD of it? Yes when the columns are an identifier the source declares and the source brings
    new records (a ``snapshot`` source delivers the same record again in another state, and a table
    of its latest state is what a snapshot is for). Then two delivered rows that share the
    identifier and differ in any column are two records, and a table that keeps one of them has
    lost the other (brief X6, fault 1)."""
    if not isinstance(source, dict) or str(source.get("delivery") or "incremental") == "snapshot":
        return False
    return any(isinstance(k, list) and set(map(str, k)) == set(map(str, columns)) for k in source.get("unique") or [])


def is_landing(raw: dict) -> bool:
    """Does this contract only land and watch sources (setup/landing.py)? The one table it keeps is a
    list of files read, not a ready-to-use table."""
    return isinstance(raw, dict) and raw.get("landing") is True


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
