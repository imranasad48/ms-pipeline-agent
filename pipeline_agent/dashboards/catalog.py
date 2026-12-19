"""What a dashboard chart may read (brief X3, stage 2): the LIVE READY tables of the workspace, each
column with what it can be used for, the friendly names the pages use, and the links between tables
that the data map draws (a table's reference checks).

A column's kind:
  number   a whole or decimal number (sum, average, minimum, maximum; a numeric filter)
  time     a date or a time: the warehouse's own type, or a column the contract checks is a date or
           a date-time (a local file keeps those as text), or text whose values all read as one
  text     anything else (a category, a count of distinct values)

``build(w, live)`` -> {"tables": {table: {"name", "rows", "brief", "columns": {column: {"name", "kind",
"type"}}}}, "links": [{"from", "column", "to", "to_column", "why"}]}.
"""
from __future__ import annotations

import re
import threading

NUMBER_TYPES = ("int64", "float64", "integer", "int", "real", "float", "numeric", "bignumeric", "double", "decimal")
TIME_TYPES = ("date", "datetime", "timestamp", "time")
ISO = re.compile(r"^\d{4}-\d{2}-\d{2}([T ]\d{2}:\d{2}(:\d{2}(\.\d+)?)?(Z|[+-]\d{2}:?\d{2})?)?$")
SYSTEM_COLUMNS = ("loaded_at", "_pa_period", "_pa_loaded_at")


def kind_of(type_name: str, declared_time: bool, samples) -> tuple:
    """(kind, type) of a column: its storage type first, then what its contract says, then its values."""
    t = str(type_name or "").lower()
    if t in TIME_TYPES:
        return "time", t
    if t in NUMBER_TYPES or t.startswith(("int", "float", "numeric", "decimal")):
        return "number", t
    if declared_time:
        return "time", "text"
    vals = [str(v) for v in samples if v not in (None, "")]
    if vals and all(ISO.match(v) for v in vals):
        return "time", "text"
    return "text", t or "text"


def _declared_times(contract: dict) -> set:
    """The columns a contract's checks say are a date or a date-time (``format`` checks)."""
    out = set()
    for c in (contract or {}).get("checks") or []:
        if isinstance(c, dict) and c.get("type") == "format":
            p = c.get("params") or {}
            if str(p.get("kind") or "") in ("date", "datetime", "timestamp") and p.get("column"):
                out.add(str(p["column"]))
    return out


_KEPT: dict = {}
_LOCK = threading.Lock()


def for_world(w, live_of) -> tuple:
    """(live storage, catalog) for the pages' World ``w``, worked out once per state of the records it
    was gathered from: when they change (a load, a build) the catalog is worked out again. On
    BigQuery a catalog takes a call per table; the ask page and the reporting endpoint share it."""
    # a World is gathered again as the clock moves on too: what it was gathered from (the times of
    # its files) is what says the records changed
    key = (str(getattr(w, "root", "")), getattr(w, "_inputs", None) or id(w))
    with _LOCK:
        if _KEPT.get("key") != key:
            live = live_of()
            _KEPT.update(key=key, live=live, catalog=build(w, live))
        return _KEPT["live"], _KEPT["catalog"]


def build(w, live) -> dict:
    """The catalog from the pages' World (names, row counts, contracts, the map's links) and the live
    ready storage (each table's columns and types, a few values)."""
    from ..dashboard.ui import relmap as RM
    tables = {}
    for t in w.tables:
        tid = t["table"]
        try:
            info = live.info(tid) or {}
        except Exception:                                            # noqa: BLE001
            info = {}
        cols = info.get("columns") or []
        if not cols:
            continue
        samples = {}
        if any(str(ty).upper() == "TEXT" or str(ty).lower() == "string" for _, ty in cols):
            try:
                head = live.head(tid, 20)                            # the read copy (no warehouse query)
            except Exception:                                        # noqa: BLE001
                head = None
            if head:
                hc, hr = head[0], head[1]
                for i, c in enumerate(hc):
                    samples[c] = [r[i] for r in hr]
        times = _declared_times(w.contracts.get(t["pipeline_id"]) or {})
        out = {}
        for c, ty in cols:
            if c in SYSTEM_COLUMNS:
                continue
            k, typ = kind_of(live.kind_of_type(ty) if hasattr(live, "kind_of_type") else ty, c in times, samples.get(c) or [])
            out[c] = {"name": w.column_name("table", tid, c), "kind": k, "type": typ}
        tables[tid] = {"name": t["name"], "rows": info.get("rows") if info.get("rows") is not None else t.get("rows"),
                       "brief": t.get("brief") or "", "columns": out}
    links = []
    for x in RM.links(w)["points"]:
        a, b = x["from"]["table"], x["to"]["table"]
        if a in tables and b in tables and x.get("col") in tables[a]["columns"] and x.get("tocol") in tables[b]["columns"]:
            links.append({"from": a, "column": x["col"], "to": b, "to_column": x["tocol"], "why": x.get("why") or ""})
    return {"tables": tables, "links": links}
