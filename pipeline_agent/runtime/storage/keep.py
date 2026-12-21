"""Living within a storage's limits: a table that expired or went missing is said plainly and
loaded again from the sources, through the normal path.

Some storages remove a table after a time (their capability ``tables_expire``: a BigQuery project
without billing keeps a table 60 days from its last load). ``tick`` is run by the service every few
minutes for such a storage. It asks, without running a query, whether each pipeline's destination
table is still there and when it expires, and keeps what it found in
<workspace>/state/storage_keep.json for the Storage page. For a table that a pipeline had loaded and
that is no longer there it starts that pipeline's own Airflow run (the same run a schedule or an
arrival starts: the pipeline sees its table is not as the last load left it and loads everything
from the sources). The request and the return of the table are written to the storage log.
"""
from __future__ import annotations

from ...dashboard.ui.words import count as _count

import datetime as dt
import json
import time
from pathlib import Path

DAY_MS = 86_400_000
RETRY_SECONDS = 1800            # a rebuild asked for and not finished is asked for again after this long
SOON_DAYS = 7                   # "expires soon" on the Storage page


def state_file(ws) -> Path:
    return ws.state / "storage_keep.json"


def read(ws) -> dict:
    try:
        return json.loads(state_file(ws).read_text())
    except (OSError, ValueError):
        return {}


def destinations(contracts_dir) -> dict:
    """{destination table: pipeline id} from the contracts as written."""
    import yaml

    from ...contracts import shared as SH
    out = {}
    for p in sorted(Path(contracts_dir).glob("*.yaml")):
        try:
            raw = SH.load(p) or {}
        except (OSError, yaml.YAMLError, SH.SharedError):
            continue
        table = (raw.get("destination") or {}).get("table")
        if table and "orchestration" in raw:
            out[str(table)] = str(raw.get("pipeline_id") or p.stem)
    return out


def _iso(t: float) -> str:
    return dt.datetime.fromtimestamp(t).isoformat(timespec="seconds")


def tick(ws, airflow=None, log=None, held=None, now: float | None = None) -> dict | None:
    """One look at the workspace's live tables. None when its storage keeps tables (nothing to do)."""
    from .. import incremental as INC
    from . import watch as W
    if not ws.storage.capabilities.tables_expire:
        return None
    log = log or (lambda *_: None)
    now = time.time() if now is None else now
    targets = W.watched(ws)                                   # every layer's tables, each with its storage
    by_store: dict = {}
    for name, real, pid, st in targets:
        by_store.setdefault(id(st), (st, []))[1].append((name, real))
    seen, expects = {}, {}
    for st, names in by_store.values():
        if len(names) and not st.exists() and st is not ws.storage:
            continue                                          # a layer nothing was loaded into yet
        got = st.presence(sorted(r for _, r in names))        # {table: {"present", "rows", "expires_ms"}}
        exp = W.expectations(st)
        for name, real in names:
            seen[name], expects[name] = got.get(real), exp.get(real)
    now_ms = ws.storage.now_ms()
    old = read(ws).get("missing") or {}
    missing, tables = {}, {}
    for table, real, pid, store in targets:
        if table not in seen:
            continue
        s = seen.get(table) or {"present": False}
        if s["present"]:
            left = (s["expires_ms"] - now_ms) / DAY_MS if s.get("expires_ms") else None
            tables[table] = {"pipeline_id": pid, "rows": s.get("rows"), "days_left": left}
            if table in old:
                was = old[table]
                store.note(table, "rebuilt", f"the table is back with {_count(s.get('rows') or 0, 'row')}, loaded again from "
                           f"the sources by pipeline {pid}" + (f" (run {was['run_id']})" if was.get("run_id") else ""))
                log(f"storage: {table} is back ({s.get('rows')} rows)")
            continue
        exp = expects.get(table)
        if exp is None and INC.loaded_digests(ws.warehouse, pid) is None and table not in old:
            continue                                          # never loaded: nothing is missing
        if exp is not None and table not in old and not (exp.get("expires_ms") and now_ms >= int(exp["expires_ms"])
                                                         - W.EXPIRY_MARGIN_MS):
            continue                                          # removed before its expiry: the warehouse checks tell a person
        rec = dict(old.get(table) or {"pipeline_id": pid, "since": _iso(now), "run_id": None, "requested_at": None,
                                      "waiting": None})
        if rec["requested_at"] is None or now - rec["requested_at"] > RETRY_SECONDS:
            why = _start(ws, airflow, pid, held or {}, rec, now)
            rec["waiting"] = why
            if why is None:
                store.note(table, "rebuild requested", f"the table has expired or was removed; pipeline {pid} was "
                           f"started to load it again from the sources (run {rec['run_id']})")
                log(f"storage: {table} is gone; run {rec['run_id']} of {pid} requested to load it again")
            elif why != (old.get(table) or {}).get("waiting"):
                store.note(table, "rebuild waiting", f"the table has expired or was removed; pipeline {pid} could not "
                           f"be started yet: {why}")
                log(f"storage: {table} is gone; {pid} not started ({why})")
        missing[table] = rec
    doc = {"checked_at": _iso(now), "tables": tables, "missing": missing}
    try:
        tmp = state_file(ws).with_suffix(".tmp")
        tmp.write_text(json.dumps(doc, indent=1))
        tmp.replace(state_file(ws))
    except OSError:
        pass
    return doc


def _start(ws, airflow, pid: str, held: dict, rec: dict, now: float) -> str | None:
    """Start the pipeline's run; None when it was started, else why not (plain words)."""
    if airflow is None:
        return "Airflow is not available to the service"
    try:
        if not airflow.manageable(pid):
            return "Airflow does not know this pipeline"
        if held.get(pid):
            return "its load is held by an open incident"
        info = (getattr(airflow, "quick_info", None) or airflow.dag_info)(pid)
        if not info or info.get("paused"):
            return "the pipeline is not enabled in Airflow"
        if getattr(airflow, "active_runs", lambda _p: [])(pid):
            return None if rec.get("run_id") else "a run of the pipeline is already under way and will load it"
        stamp = dt.datetime.fromtimestamp(now).strftime("%Y%m%dT%H%M%S")
        rec["run_id"], rec["requested_at"] = f"rebuild__{stamp}", now
        airflow.trigger(pid, rec["run_id"])
        return None
    except Exception as ex:                                   # noqa: BLE001  (the next look tries again)
        return f"Airflow did not accept the run ({type(ex).__name__}: {str(ex)[:160]})"
