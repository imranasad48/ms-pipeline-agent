"""Connecting a workspace to its storage, and checking that the storage does what the system needs.

``check(ws, backend)`` is `pa storage test`: it tries, for real and in the test area only, each
thing a load depends on, and says in plain words what it found: the key works, the two datasets
exist or could be created, a table can be loaded, replaced, appended to and removed, and which
limits the project has (no billing: tables expire, row-level statements are refused). What it
learns about the limits is written to workspace.yaml so every later load plans with it. The result
is kept in <workspace>/state/storage_test.json for the Storage card.

``describe(ws)`` is `pa storage show` and the Storage card: the same facts, read without touching
the network (what the last check and the last loads recorded).
"""
from __future__ import annotations

import datetime as dt
import json
import time

from . import workspace as SW
from . import StorageUnavailable

PROBE_SCOPE = "pa_storage_test"
DAY_MS = 86_400_000


def result_file(ws):
    return ws.state / "storage_test.json"


def _probe_frames():
    import pandas as pd
    stamp = dt.datetime.now(dt.timezone.utc).replace(microsecond=0).isoformat()

    def frame(ids):
        return pd.DataFrame({"id": [f"row {i}" for i in ids], "qty": pd.Series(list(ids), dtype="int64"),
                             "price": [i + 0.25 for i in ids], "ok": [i % 2 == 0 for i in ids],
                             "seen_at": pd.to_datetime([f"2026-01-0{1 + i % 9} 10:00:00" for i in ids]),
                             "loaded_at": [stamp] * len(ids)})
    return frame, stamp


def _probe_loads(store, say) -> bool:
    """Load, replace, append and remove one small table in the probe scope; True when all held."""
    from . import types as T
    frame, _ = _probe_frames()

    def stored():
        got = store.fetch("probe")
        return sorted(got[1], key=repr) if got else None

    def want(*frames):
        return sorted((tuple(T.cell(v) for v in rec) for f in frames for rec in f.itertuples(index=False, name=None)),
                      key=repr)
    state = {}

    def record(con, ranges, check):
        state["ranges"] = {**state.get("ranges", {}), **ranges}
        state["check"] = check
    ok = True
    try:
        a = frame(range(3))
        store.replace_table("probe", a, record, {"p1": a}, "loaded_at")
        good = stored() == want(a)
        say(good, "A table can be loaded: 3 rows went in and the same 3 rows came back, value for value."
            if good else "A table was loaded but did not read back as it was written.")
        ok &= good
        b = frame(range(10, 14))
        store.replace_periods("probe", {"p2": b}, state["ranges"], state["check"], record, "loaded_at")
        good = stored() == want(a, b)
        say(good, "New rows can be added to a table without touching the rows already there."
            if good else "Adding rows to a table did not leave the expected rows.")
        ok &= good
        c = frame(range(20, 22))
        store.replace_periods("probe", {"p1": c}, state["ranges"], state["check"], record, "loaded_at")
        good = stored() == want(b, c)
        say(good, "Part of a table can be replaced and the rest stays as it was"
            + ("." if store.capabilities.row_level else " (done here by replacing the whole table in one step).")
            if good else "Replacing part of a table did not leave the expected rows.")
        ok &= good
        d = frame(range(30, 35))
        store.replace_table("probe", d, load_time_column="loaded_at")
        good = stored() == want(d)
        say(good, "A table can be replaced as a whole in one step." if good else
            "Replacing a table as a whole did not leave the expected rows.")
        ok &= good
    except Exception as e:                                    # noqa: BLE001  (the check reports, it does not crash)
        say(False, f"Loading a table failed: {_plain(e)}")
        ok = False
    finally:
        try:
            store.destroy()
        except Exception:                                     # noqa: BLE001
            pass
    return ok


def _plain(e: Exception) -> str:
    from .bigquery import plain_error
    return plain_error(e) if not isinstance(e, StorageUnavailable) else str(e)


def check(ws, backend: str | None = None, log=None) -> dict:
    """Run the checks for the workspace's storage (or for ``backend`` before switching to it).
    {"ok", "backend", "at", "lines": [{"ok", "text"}], "limits": [..], "expiry_days"}"""
    cfg = SW.config(ws)
    backend = backend or cfg["backend"]
    lines, limits = [], []

    def say(ok, text):
        lines.append({"ok": bool(ok), "text": text})
        if log:
            log(("ok   " if ok else "FAIL ") + text)
    ok, expiry_days = True, None
    if backend == "bigquery":
        ok, expiry_days = _check_bigquery(ws, cfg["bigquery"], say, limits)
    else:
        store = SW.storage(ws, SW.TEST, PROBE_SCOPE, "local")
        say(True, f"The tables are kept in a file on this machine: {ws.local_warehouse}.")
        ok = _probe_loads(store, say)
    doc = {"ok": bool(ok), "backend": backend, "at": dt.datetime.now().isoformat(timespec="seconds"),
           "lines": lines, "limits": limits, "expiry_days": expiry_days}
    try:
        result_file(ws).parent.mkdir(parents=True, exist_ok=True)
        result_file(ws).write_text(json.dumps(doc, indent=1))
    except OSError:
        pass
    return doc


def _check_bigquery(ws, bq: dict, say, limits: list) -> tuple:
    from . import credentials as CR
    from .bigquery import BigQueryStorage, api_for
    project = bq.get("project")
    if not project:
        say(False, "No BigQuery project is recorded: run `pa storage connect bigquery --project <id> --location <loc>`.")
        return False, None
    who = CR.key_summary(project)
    if who is None:
        say(False, f"There is no key for project {project} in the Keychain: {CR.HOW_TO_STORE}.")
        return False, None
    expiry_days = None
    try:
        days = []
        for area, ds in ((SW.LIVE, bq["live_dataset"]), (SW.TEST, bq["test_dataset"])):
            api = api_for(project, ds, bq.get("location"))
            d = api.dataset()
            made = d is None
            if made:
                d = api.create_dataset(f"pipeline-agent: the {area} area of workspace {ws.name}")
            if area == SW.LIVE:
                say(True, f"The key works: BigQuery accepted it for {who['client_email']} in project {project}.")
            keep = (f"tables in it expire {d['default_expiration_ms'] / DAY_MS:g} days after they are made"
                    if d.get("default_expiration_ms") else "tables in it are kept until replaced")
            say(True, f"The {area} dataset {ds} {'was created' if made else 'exists'} in {d['location']}; {keep}.")
            if bq.get("location") and str(d["location"]).upper() != str(bq["location"]).upper():
                say(False, f"The {area} dataset is in {d['location']}, not in {bq['location']} as recorded.")
                return False, None
            days.append(d["default_expiration_ms"] / DAY_MS if d.get("default_expiration_ms") else None)
        expiry_days = min((x for x in days if x), default=None)
    except Exception as e:                                    # noqa: BLE001
        say(False, f"BigQuery could not be reached with the stored key: {_plain(e)}.")
        return False, None
    store = BigQueryStorage(project, bq["test_dataset"], ws.warehouse_dir / SW.TEST / f"{PROBE_SCOPE}.bq.db",
                            bq.get("location"), f"{PROBE_SCOPE}__", expiry_days)
    ok = True
    try:                                                      # the limits, found by asking
        import pandas as pd
        store.replace_table("limits", pd.DataFrame({"n": pd.Series([1], dtype="int64")}))
        allowed, why = store.api.row_level_allowed(store._name("limits"))
        if not allowed:
            limits.append("Row-level statements (INSERT, UPDATE, DELETE, MERGE) and streaming are unavailable: "
                          f"{why}. The system does not need them: it loads with batch jobs and replaces whole tables.")
        if expiry_days:
            info = store.api.get_table(store._name("limits"))
            longer = True
            try:
                store.api.set_expiry(store._name("limits"), store.api.now_ms() + int((expiry_days + 30) * DAY_MS))
            except Exception:                                 # noqa: BLE001  (the refusal is the answer)
                longer = False
            try:
                store.api.set_expiry(store._name("limits"), store.api.now_ms() + int((expiry_days * 86400 - 600) * 1000))
                renew = True
            except Exception:                                 # noqa: BLE001
                renew = False
            left = (info["expires_ms"] - store.api.now_ms()) / DAY_MS if info and info.get("expires_ms") else None
            limits.append(
                f"Tables expire: a new table is removed after {expiry_days:g} days"
                + (f" (a table made just now has {left:.0f} days)" if left else "")
                + ("; a longer life is refused" if not longer else "; a longer life can be set")
                + ("; each load moves a table's expiry out to the full period again"
                   if renew else "; the expiry cannot be moved, so a table lasts that long from when it was first made")
                + ". A table that has gone is rebuilt from the sources by its pipeline's next run.")
        if not limits:
            limits.append("No limit found: this project keeps tables and accepts row-level statements "
                          "(the system still loads only with batch jobs and whole-table replacement).")
        else:
            limits.insert(0, "This project has no billing." if not allowed else "This project sets an expiry on tables.")
        limits.append("Queries are free up to 1 TiB of data read a month and storage up to 10 GiB; the system's own "
                      "loads and reads use load jobs and the row-listing API, which are not counted as queries.")
        for text in limits:
            say(True, text)
    except Exception as e:                                    # noqa: BLE001
        say(False, f"The project's limits could not be found out: {_plain(e)}")
        ok = False
    ok = _probe_loads(store, say) and ok
    if ok:
        SW.save(ws, bigquery={"expiry_days": expiry_days})
    return ok, expiry_days


def last_check(ws) -> dict | None:
    try:
        return json.loads(result_file(ws).read_text())
    except (OSError, ValueError):
        return None


def describe(ws) -> dict:
    """What a person is shown about the workspace's storage, without using the network."""
    cfg = SW.config(ws)
    bq = cfg["bigquery"]
    try:
        live = SW.live(ws)
        facts = live.facts()
    except ValueError as e:
        live, facts = None, {"kind": cfg["backend"], "label": cfg["backend"], "where": "not connected", "exists": False,
                             "capabilities": [], "limits": [str(e)], "bytes": None}
    if cfg["backend"] == "bigquery":
        areas = {"live": f"dataset {bq.get('project')}.{bq['live_dataset']}",
                 "test": f"dataset {bq.get('project')}.{bq['test_dataset']} (a try's tables are named <scope>__<table>)"}
    else:
        areas = {"live": str(ws.local_warehouse), "test": str(ws.warehouse_dir / SW.TEST) + "/<scope>.db"}
    key = None
    if bq.get("project"):
        from . import credentials as CR
        who = CR.key_summary(bq["project"])
        key = (f"in the macOS Keychain, for {who['client_email']}" if who else
               "none in the Keychain on this machine")
    tables = []
    if live is not None and hasattr(live, "table_states") and live.exists():
        now = time.time() * 1000
        for t in live.table_states():
            left = (t["expires_ms"] - now) / DAY_MS if t.get("expires_ms") else None
            tables.append({**t, "days_left": left})
    last = last_check(ws)
    return {"backend": cfg["backend"], "facts": facts, "areas": areas, "key": key, "tables": tables,
            "bigquery": {k: bq.get(k) for k in ("project", "location", "live_dataset", "test_dataset", "expiry_days")},
            "connected": bool(bq.get("project")), "test_scopes": SW.scopes(ws),
            "last_check": last if last and last.get("backend") == cfg["backend"] else None,
            "log": live.log(20) if live is not None and hasattr(live, "log") and live.exists() else []}


def text(doc: dict) -> list:
    """``describe`` as plain lines (the CLI; the dashboard card shows the same)."""
    f = doc["facts"]
    out = [f"Storage in use: {f['label']} ({f['where']})",
           f"  live area   {doc['areas']['live']}",
           f"  test area   {doc['areas']['test']}"]
    if doc["test_scopes"]:
        out.append(f"  in the test area now: {', '.join(doc['test_scopes'])}")
    else:
        out.append("  the test area is clean")
    if f.get("run_record"):
        out.append(f"  run record  {f['run_record']}")
    for c in f.get("capabilities") or []:
        out.append(f"  - {c}")
    for lim in f.get("limits") or []:
        out.append(f"  limit: {lim}")
    b = doc["bigquery"]
    if doc["backend"] != "bigquery":
        out.append("BigQuery: " + (f"connected to project {b['project']} ({b['location'] or 'default location'}), "
                                   "not in use" if doc["connected"] else "not connected"))
    if doc["key"]:
        out.append(f"  key         {doc['key']}")
    soon = [t for t in doc["tables"] if t.get("days_left") is not None]
    if soon:
        first = min(soon, key=lambda t: t["days_left"])
        out.append(f"  expiry      {len(soon)} table(s) expire; the first is {first['table']} in {first['days_left']:.0f} day(s)")
    lc = doc["last_check"]
    out.append(f"  last check  {lc['at']}: {'everything worked' if lc['ok'] else 'something failed'}" if lc
               else "  last check  never (run `pa storage test`)")
    return out
