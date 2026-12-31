"""What a dashboard chart may read (brief X3, stage 2): the LIVE READY tables of the workspace, each
column with what it can be used for, the friendly names the pages use, and the links between tables
that the data map draws (a table's reference checks).

A column's kind:
  number   a whole or decimal number (sum, average, minimum, maximum; a numeric filter)
  time     a date or a time: the warehouse's own type, or a column the contract checks is a date or
           a date-time (a local file keeps those as text), or text whose values all read as one
  text     anything else (a category, a count of distinct values)

``build(w, live)`` -> {"tables": {table: {"name", "rows", "brief", "columns": {column: {"name", "kind",
"type", "made", "of", "within"}}}}, "links": [{"from", "column", "to", "to_column", "why"}]}.
"""
from __future__ import annotations

import datetime as dt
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


def day_over(w) -> bool:
    """Is the workspace's day as good as over (a replay's clock stands at 23:59)? A day that is not over
    can still bring data (dashboards/periods.py)."""
    now = getattr(w, "clock_now", None) or dt.datetime.now()
    return (now.hour, now.minute) >= (23, 55)


_KEPT: dict = {}
_LOCK = threading.Lock()


def day_of(w) -> str:
    """The workspace's day: what "today" in a chart stands for when it is read."""
    return (getattr(w, "clock_now", None) or dt.datetime.now()).date().isoformat()


def for_world(w, live_of) -> tuple:
    """(live storage, catalog) for the pages' World ``w``, worked out once per state of the tables:
    their columns change only when a table is built or loaded again, or its contract changes. The
    ask page and the reporting endpoint share it. On BigQuery it takes calls per table."""
    key = (str(getattr(w, "root", "")), day_of(w), day_over(w),
           tuple((t["table"], str(t.get("loaded_at") or ""), str(t.get("version") or ""), t.get("rows"))
                 for t in w.tables),
           tuple(sorted((pid, str((c or {}).get("version") or "")) for pid, c in (w.contracts or {}).items())))
    with _LOCK:
        if _KEPT.get("key") != key:
            live = live_of()
            _KEPT.update(key=key, live=live, catalog=build(w, live))
        return _KEPT["live"], _KEPT["catalog"]


def _limits(w) -> dict:
    """The fixed numbers of the checks of a chart (thresholds.yaml, ``running``)."""
    from ..detection import config as DC
    ws = getattr(w, "ws", None)
    return dict(DC.load_config(workspace=ws if ws is not None else False).get("running") or {})


def _made(w, pid: str, columns: dict, keys: list) -> None:
    """What kind of figure each column is (dbt/figures.py, kept with the last load), and what a number names a row
    together with (again.py). Nothing for a table no dbt query builds: then nothing is said about it."""
    from ..dbt import derived as DV
    from . import again as AG
    try:
        made = (DV.of(w.paths.warehouse, pid) or {}).get("made") or {}
        model = w.ing.get("model")
        specs, refs = dict(getattr(model, "specs", None) or {}), [r for m in getattr(model, "manifests", None) or [] for r in m.references]
    except Exception:                                                # noqa: BLE001  (no record yet: not judged)
        return
    for c, d in made.items():
        if c in columns:
            columns[c].update(made=d["how"], **({"of": d["of"]} if d.get("of") else {}))
    same = {tuple(x) for r in refs for x in (r.child, *r.parents)}
    for c, parts in AG.parts_of(keys, columns, specs, same).items():
        columns[c]["within"] = parts


def build(w, live) -> dict:
    """The catalog from the pages' World (names, row counts, contracts, the map's links) and the live
    ready storage (each table's columns and types, a few values)."""
    from ..dashboard.ui import relmap as RM
    from concurrent.futures import ThreadPoolExecutor

    def facts(tid):
        """(info, head) of one table; each a call to the storage (BigQuery: free metadata calls)."""
        try:
            info = live.info(tid) or {}
        except Exception:                                            # noqa: BLE001
            info = {}
        head = None
        if any(str(ty).upper() == "TEXT" or str(ty).lower() == "string" for _, ty in info.get("columns") or []):
            try:
                head = live.head(tid, 20)                            # the read copy (no warehouse query)
            except Exception:                                        # noqa: BLE001
                head = None
        return info, head

    ids = [t["table"] for t in w.tables]
    with ThreadPoolExecutor(max_workers=min(8, max(1, len(ids)))) as pool:   # one call at a time took 30 s
        got = dict(zip(ids, pool.map(facts, ids)))
    tables = {}
    for t in w.tables:
        tid = t["table"]
        info, head = got[tid]
        cols = info.get("columns") or []
        if not cols:
            continue
        samples = {}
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
        keys = [list(map(str, (c.get("params") or {}).get("columns") or [])) for c in (w.contracts.get(t["pipeline_id"]) or {}).get("checks") or []
                if isinstance(c, dict) and c.get("type") == "unique"]
        _made(w, t["pipeline_id"], out, [k for k in keys if k])
        tables[tid] = {"keys": [k for k in keys if k], "name": t["name"], "rows": info.get("rows") if info.get("rows") is not None else t.get("rows"),
                       "brief": t.get("brief") or "", "columns": out}
    links = []
    for x in RM.links(w)["points"]:
        a, b = x["from"]["table"], x["to"]["table"]
        if a in tables and b in tables and x.get("col") in tables[a]["columns"] and x.get("tocol") in tables[b]["columns"]:
            links.append({"from": a, "column": x["col"], "to": b, "to_column": x["tocol"], "why": x.get("why") or ""})
    return {"tables": tables, "links": links, "limits": _limits(w), "today": day_of(w), "today_over": day_over(w),
            "timezone": str(getattr(getattr(w, "ws", None), "timezone", "") or "UTC")}
