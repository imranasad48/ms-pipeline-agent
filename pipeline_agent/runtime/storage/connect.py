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

from ...dashboard.ui.words import count as _count, counted as _counted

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

    def record(con, periods, check):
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
        store.replace_periods("probe", {"p2": b}, state["check"], record, "loaded_at")
        good = stored() == want(a, b)
        say(good, "New rows can be added to a table without touching the rows already there."
            if good else "Adding rows to a table did not leave the expected rows.")
        ok &= good
        c = frame(range(20, 22))
        store.replace_periods("probe", {"p1": c}, state["check"], record, "loaded_at")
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
    writers = _writers(ws, backend, cfg, say) if ok else None
    if ok and backend == cfg["backend"]:
        for ln in layers_text(layers(ws)):
            say(True, "Layer " + ln.strip() if not ln.startswith(" ") else "  " + ln.strip())
    doc = {"ok": bool(ok), "backend": backend, "at": dt.datetime.now().isoformat(timespec="seconds"),
           "lines": lines, "limits": limits, "expiry_days": expiry_days, "writers": writers}
    try:
        result_file(ws).parent.mkdir(parents=True, exist_ok=True)
        result_file(ws).write_text(json.dumps(doc, indent=1))
    except OSError:
        pass
    return doc


def _writers(ws, backend: str, cfg: dict, say) -> dict:
    """Who besides this system can write the live area (reported, not enforced)."""
    own = ""
    if backend == "bigquery":
        from . import credentials as CR
        own = (CR.key_summary(cfg["bigquery"]["project"]) or {}).get("client_email", "")
    try:
        w = SW.storage(ws, SW.LIVE, backend=backend).writers(own)
    except Exception as e:                                    # noqa: BLE001  (reported, not guessed)
        w = {"known": False, "who": [], "note": f"it could not be read: {_plain(e)}"}
    if w["known"]:
        say(True, "Besides this system, these can write the live tables: " + ("; ".join(w["who"]) or "nobody")
            + ". " + w["note"])
    else:
        say(True, f"Who else can write the live tables is not known: {w['note']}.")
    return w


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
                from .bigquery import SHORTEST_TIME_TRAVEL_HOURS
                d = api.create_dataset(f"pipeline-agent: the {area} area of workspace {ws.name}",
                                       SHORTEST_TIME_TRAVEL_HOURS)     # live too: see BigQueryStorage.time_travel_hours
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
        try:                                                  # the one query this system ever sends, counted
            SW.live(ws).used("query", 0, 0)                   # (it matches no row and reads no data: 0 bytes)
        except Exception:                                     # noqa: BLE001
            pass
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
                + (f" (a table made just now has {_count(round(left), 'day')})" if left else "")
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


def settle(ws, backend: str, project: str = "", location: str = "", key_file: str = "") -> tuple:
    """What a chosen storage needs before it can be tested, from what a person gave: for a warehouse
    its project, its location and (once) the path of a key file, which goes to the Keychain and is
    never kept, logged or shown. Returns (workspace, plain lines, project or "", where in plain
    words); ValueError says in plain words what is missing."""
    from pathlib import Path
    from . import StorageUnavailable
    from . import credentials as CR
    from . import workspace as SW
    if backend == "local":
        return ws, [], "", "this computer"
    project, location, lines = project.strip(), location.strip(), []
    if not SW.PROJECT_RE.match(project):
        raise ValueError("That is not a BigQuery project id (lower-case letters, digits and hyphens).")
    if not location:
        raise ValueError("Give the location of the project, for example EU or US.")
    if key_file.strip():
        p = Path(key_file.strip().strip('"')).expanduser()
        try:
            kd = CR.check_key_text(p.read_text())
            CR.keychain_set(kd["project_id"], p.read_text())
        except OSError:
            raise ValueError("The key file could not be read at that path.") from None
        except (ValueError, StorageUnavailable) as ex:
            raise ValueError(f"The key was not stored: {ex}") from None
        if kd["project_id"] != project:
            raise ValueError(f"That key belongs to another project ({kd['project_id']}), not to {project}.")
        lines.append("The key is stored in this computer's Keychain. You may delete the file now.")
    elif not CR.key_summary(project):
        raise ValueError("There is no key for this project in the Keychain yet. Give the path of the key file.")
    cfg = SW.config(ws)["bigquery"]
    ws = SW.save(ws, bigquery={"project": project, "location": location,
                               "live_dataset": cfg["live_dataset"], "test_dataset": cfg["test_dataset"]})
    return ws, lines, project, "BigQuery, project " + project


def last_check(ws) -> dict | None:
    try:
        return json.loads(result_file(ws).read_text())
    except (OSError, ValueError):
        return None


def layers(ws) -> list:
    """The three layers of the workspace's storage, without using the network:
    [{"layer", "holds", "live", "test", "used", "tables"}]."""
    cfg = SW.config(ws)
    bq = cfg["bigquery"]
    out = []
    for layer in SW.LAYERS:
        if cfg["backend"] == "bigquery":
            where = {a: f"dataset {bq.get('project')}.{SW.dataset_of(bq, a, layer)}" for a in (SW.LIVE, SW.TEST)}
        else:
            dot = "" if layer == SW.READY else f".{layer}"
            where = {SW.LIVE: str(SW.live(ws, layer).record_file),
                     SW.TEST: str(ws.warehouse_dir / SW.TEST) + f"/<scope>{dot}.db"}
        used, n = False, None
        try:
            st = SW.live(ws, layer)
            used = st.exists()
            if used:
                from . import watch as W
                n = len(W.expectations(st))
        except Exception:                                     # noqa: BLE001  (not connected: nothing is used)
            pass
        out.append({"layer": layer, "holds": SW.LAYER_TEXT[layer], "live": where[SW.LIVE], "test": where[SW.TEST],
                    "used": used, "tables": n})
    return out


def layers_text(rows: list) -> list:
    out = []
    for r in rows:
        state = (f"{_count(r['tables'], 'table')} loaded" if r["used"] and r["tables"] is not None else
                 "in use" if r["used"] else "nothing loaded yet" if r["layer"] == SW.READY else
                 "not used yet (made when a dbt pipeline first loads it)")
        out.append(f"{r['layer']:<8}{r['holds']}; {state}")
        out.append(f"        live {r['live']}")
        out.append(f"        test {r['test']}")
    return out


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
    held = {}                                         # bytes per layer of the live area, as its read copies last knew
    for layer in SW.LAYERS:
        try:
            st = SW.live(ws, layer)
            if hasattr(st, "table_states") and st.exists():
                held[layer] = sum(int(t.get("bytes") or 0) for t in st.table_states())
        except Exception:                             # noqa: BLE001  (not connected: nothing is known)
            pass
    last = last_check(ws)
    from . import keep as KP
    kept = KP.read(ws) if live is not None and live.capabilities.tables_expire else {}
    other = None
    if cfg["backend"] != "bigquery":
        other = (f"connected to project {bq['project']} ({bq.get('location') or 'default location'}), not in use"
                 if bq.get("project") else "not connected")
    usage = live.usage() if live is not None and live.exists() else []
    return {"backend": cfg["backend"], "facts": facts, "areas": areas, "key": key, "tables": tables,
            "layers": layers(ws), "held": held, "query_warn_fraction": cfg["query_warn_fraction"],
            "queries": queries(ws, usage, cfg["query_warn_fraction"]) if cfg["backend"] == "bigquery" else None,
            "bigquery_unused": other, "keep": kept,
            "usage": usage,
            "bigquery": {k: bq.get(k) for k in ("project", "location", "live_dataset", "test_dataset", "expiry_days")},
            "connected": bool(bq.get("project")), "test_scopes": SW.scopes(ws),
            "last_check": last if last and last.get("backend") == cfg["backend"] else None,
            "log": live.log(20) if live is not None and hasattr(live, "log") and live.exists() else []}


def writers_text(w: dict) -> str:
    """Who besides this system can write the live tables, in one line (from the last check)."""
    if not w.get("known"):
        return f"not known ({w.get('note', '')})"
    return "besides this system: " + ("; ".join(w["who"]) or "nobody") + ". " + w.get("note", "")


def missing_text(table: str, m: dict) -> str:
    """One plain sentence about a table that expired or was removed."""
    s = f"{table} is not in the warehouse since {m.get('since')}: it expired or was removed. "
    if m.get("run_id") and not m.get("waiting"):
        return s + f"Pipeline {m['pipeline_id']} was started to load it again from the sources (run {m['run_id']})."
    return s + (f"Pipeline {m['pipeline_id']} loads it again from the sources as soon as it can be started "
                f"({m.get('waiting') or 'not started yet'}).")


# ------------------------------------------------------------------ what queries cost (docs/dbt.md)
QUERY_USE_EVERY_S = 900


def query_use_file(ws):
    return ws.state / "storage_queries.json"


def refresh_query_use(ws, force: bool = False) -> dict | None:
    """Ask the warehouse what this month's queries were billed and keep the answer for the Storage
    card (<workspace>/state/storage_queries.json). None when the storage cannot say, or was asked
    less than a quarter of an hour ago."""
    f = query_use_file(ws)
    try:
        if not force and time.time() - f.stat().st_mtime < QUERY_USE_EVERY_S:
            return None
    except OSError:
        pass
    try:
        live = SW.live(ws)
        now = dt.datetime.now(dt.timezone.utc)
        got = live.query_use(now.replace(day=1, hour=0, minute=0, second=0, microsecond=0))
    except Exception:                                         # noqa: BLE001  (the card keeps what it had)
        return None
    if got is None:
        return None
    doc = {"month": f"{now:%Y-%m}", "at": now.isoformat(timespec="seconds"), **got}
    try:
        tmp = f.with_suffix(".tmp")
        tmp.write_text(json.dumps(doc))
        tmp.replace(f)
    except OSError:
        pass
    return doc


def queries(ws, usage: list, warn_fraction: float) -> dict:
    """This month's queries against the free allowance: {"month", "queries", "bytes", "allowance",
    "share", "warn_fraction", "warn", "source"}. The warehouse's own figure when it was asked this
    month (every query in the project, whoever ran it); else what this system's builds counted."""
    from .bigquery import FREE_QUERY_BYTES_PER_MONTH
    month = f"{dt.datetime.now(dt.timezone.utc):%Y-%m}"
    n = sum(u["n"] for u in usage if u["kind"] == "query" and u["day"].startswith(month))
    size = sum(u["bytes"] for u in usage if u["kind"] == "query" and u["day"].startswith(month))
    source = "counted by this system's builds"
    try:
        asked = json.loads(query_use_file(ws).read_text())
    except (OSError, ValueError):
        asked = None
    if asked and asked.get("month") == month:
        n, size = int(asked["queries"]), int(asked["bytes_billed"])
        source = f"as BigQuery reported at {str(asked['at'])[:16].replace('T', ' ')} UTC, for the whole project"
    share = size / FREE_QUERY_BYTES_PER_MONTH
    return {"month": month, "queries": n, "bytes": size, "allowance": FREE_QUERY_BYTES_PER_MONTH, "share": share,
            "warn_fraction": warn_fraction, "warn": share >= warn_fraction, "source": source}


def queries_text(q: dict) -> list:
    """The cost of queries in plain lines; a second line when the workspace's warning level is reached."""
    out = [f"Queries: {q['queries']:,}, reading {q['bytes']:,} bytes of the {q['allowance'] / 1024 ** 4:g} "
           f"TiB a month that are free ({q['share']:.2%} of it in {q['month']}, {q['source']}; this workspace warns "
           f"from {q['warn_fraction']:.0%})."]
    if q["warn"]:
        out.append(f"WARNING: this month's queries have used {q['share']:.0%} of the free allowance. Beyond it BigQuery "
                   "refuses queries in a project without billing: loads of dbt pipelines would stop until next month.")
    return out


def usage_text(doc: dict) -> list:
    """What this system sent to and read from the warehouse, in plain lines (where it is counted)."""
    use = doc.get("usage") or []
    if not use:
        return queries_text(doc["queries"]) if (doc.get("queries") or {}).get("queries") else []
    from .bigquery import FREE_QUERY_BYTES_PER_MONTH, FREE_STORAGE_BYTES
    month = max(u["day"] for u in use)[:7]
    tot = {}
    for u in use:
        if u["day"].startswith(month):
            k = tot.setdefault(u["kind"], {"n": 0, "bytes": 0, "rows": 0})
            for f in ("n", "bytes", "rows"):
                k[f] += u[f]
    ld, ls, q = tot.get("load job", {}), tot.get("rows listed", {}), tot.get("query", {})
    held = sum((doc.get("held") or {}).values()) or sum(t.get("bytes") or 0 for t in doc.get("tables") or [])
    return [f"In {month}: {_count(ld.get('n', 0), 'load job')} wrote {_count(ld.get('rows', 0), 'row')} "
            f"({ld.get('bytes', 0) / 1e6:.1f} MB sent, compressed); load jobs are free and are not counted as queries.",
            f"{_counted(ls.get('n', 0), 'table', 'was', 'were')} read back through the row-listing API ({_count(ls.get('rows', 0), 'row')}); "
            "that API is free and is not counted as a query.",
            *(queries_text(doc["queries"]) if doc.get("queries") else [
                f"Queries: {q.get('n', 0):,}, reading {q.get('bytes', 0):,} bytes of the "
                f"{FREE_QUERY_BYTES_PER_MONTH / 1024 ** 4:g} TiB a month that are free."]),
            f"Stored now in the live area's tables (every layer, as last recorded): {held / 1e6:.1f} MB of the "
            f"{FREE_STORAGE_BYTES / 1024 ** 3:g} GiB that are free. The warehouse also counts what this cannot see "
            "(the test area's tables, earlier versions of replaced tables), so it can refuse loads before this "
            "reaches the limit."]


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
    out += ["  layer       " + ln for ln in layers_text(doc.get("layers") or [])]
    if f.get("run_record"):
        out.append(f"  run record  {f['run_record']}")
    for c in f.get("capabilities") or []:
        out.append(f"  - {c}")
    for lim in f.get("limits") or []:
        out.append(f"  limit: {lim}")
    if doc["bigquery_unused"]:
        out.append("BigQuery: " + doc["bigquery_unused"])
    if doc["key"]:
        out.append(f"  key         {doc['key']}")
    soon = [t for t in doc["tables"] if t.get("days_left") is not None]
    if soon:
        first = min(soon, key=lambda t: t["days_left"])
        out.append(f"  expiry      {_counted(len(soon), 'table', 'expires', 'expire')}; the first is {first['table']} in {_count(round(first['days_left']), 'day')}")
    for t, m in sorted((doc["keep"].get("missing") or {}).items()):
        out.append("  MISSING     " + missing_text(t, m))
    lc = doc["last_check"]
    if lc and lc.get("writers"):
        out.append("  can write   " + writers_text(lc["writers"]))
    out.append(f"  last check  {lc['at']}: {'everything worked' if lc['ok'] else 'something failed'}" if lc
               else "  last check  never (run `pa storage test`)")
    out += ["  use         " + ln for ln in usage_text(doc)]
    return out


# ------------------------------------------------------------------ the command line
def command(ws, action: str, backend: str | None = None, project: str | None = None,
            location: str | None = None, print=print) -> int:
    """`pa storage show | connect bigquery | test | use`: what the command line does, said in plain lines."""
    from . import credentials as CR
    from ... import workspace as W
    from ... import service
    if action == "show":
        print("\n".join(text(describe(ws))))
        return 0
    if action == "connect":
        if backend != "bigquery":
            print("usage: pa storage connect bigquery --project <id> --location <location>")
            return 2
        if not project or not location:
            print("a project id and a location are needed: pa storage connect bigquery --project <id> --location <location>")
            return 2
        if not SW.PROJECT_RE.match(project):
            print(f"{project!r} is not a project id (lower-case letters, digits and hyphens, 6 to 63 characters)")
            return 2
        cfg = SW.config(ws)["bigquery"]
        if cfg.get("project") and cfg["project"] != project and SW.config(ws)["backend"] == "bigquery":
            print(f"this workspace is using BigQuery project {cfg['project']}: switch to local first (pa storage use local)")
            return 1
        old = cfg.get("project")
        moved = None
        if old and old != project:
            if service.service_state(ws):
                print(f"the service is running (pid {service.service_state(ws)['pid']}): stop it with `pa down` first. "
                      f"What this machine keeps about project {old} is set aside when the project changes.")
                return 1
            if SW.scopes(ws):
                print("the test area holds unfinished tries (" + ", ".join(SW.scopes(ws)[:5]) + "): decide the open "
                      "proposals first, or the change of project would leave them behind")
                return 1
            try:
                moved = SW.change_project(ws, old, project)
            except (OSError, ValueError) as ex:
                print(f"not connected: {ex}")
                return 1
        ws = SW.save(ws, bigquery={"project": project, "location": location,
                                   "live_dataset": cfg["live_dataset"], "test_dataset": cfg["test_dataset"]})
        cfg = SW.config(ws)["bigquery"]
        print(f"recorded in workspace.yaml: BigQuery project {project}, location {location}")
        if moved:
            print(f"  what this machine kept about project {old} ({_count(moved['set_aside'], 'file')}: the run record, what "
                  f"each table should hold, the read copies) is set aside in {ws.warehouse_dir / SW.SHELF / old}; "
                  f"nothing in project {old} itself was touched.")
            if moved["new"]:
                tables = SW.await_first_loads(ws)
                print(f"  project {project} starts with no table: {_counted(len(tables), 'table', 'awaits its', 'await their')} first load there, "
                      "by each pipeline's next run, from the sources. Until then they are \"not loaded yet\", not missing.")
            else:
                print(f"  what was set aside for project {project} earlier is back ({_count(moved['brought_back'], 'file')}).")
        print(f"  live area   dataset {cfg['live_dataset']}")
        print(f"  test area   dataset {cfg['test_dataset']}")
        print("No key is written there. " + ("The key for this project is in the Keychain." if CR.key_summary(project)
              else f"There is no key for this project in the Keychain yet: {CR.HOW_TO_STORE}."))
        print("The workspace still uses " + SW.config(ws)["backend"] + " storage. Next: pa storage test, then pa storage use bigquery")
        return 0
    if action == "test":
        cfg = SW.config(ws)
        which = [backend] if backend else ([cfg["backend"]] + (
            ["bigquery"] if cfg["backend"] != "bigquery" and cfg["bigquery"].get("project") else []))
        ok = True
        for b in which:
            print(f"{'BigQuery' if b == 'bigquery' else 'Local'} storage" + (" (in use)" if b == cfg["backend"] else " (not in use)"))
            doc = check(ws, b, log=lambda t: print("  " + t))
            print("  => " + ("everything a load depends on worked" if doc["ok"] else "not ready: see the lines marked FAIL"))
            ok = ok and doc["ok"]
            ws = W.load(ws.root)
        return 0 if ok else 1
    if action == "use":
        if backend not in SW.BACKENDS:
            print("usage: pa storage use local|bigquery")
            return 2
        cfg = SW.config(ws)
        if cfg["backend"] == backend:
            print(f"the workspace already uses {backend} storage")
            return 0
        svc = service.service_state(ws)
        if svc:
            print(f"the service is running (pid {svc['pid']}): stop it with `pa down`, switch, then start it with `pa up`. "
                  "A switch while loads run would split them between two storages.")
            return 1
        if SW.scopes(ws):
            print("the test area holds unfinished tries (" + ", ".join(SW.scopes(ws)[:5]) + "): decide the open "
                  "proposals first, or the switch would leave them behind")
            return 1
        if backend == "bigquery":
            print("checking BigQuery before the switch")
            doc = check(ws, "bigquery", log=lambda t: print("  " + t))
            if not doc["ok"]:
                print("not switched: the check failed. The workspace still uses local storage.")
                return 1
            ws = W.load(ws.root)
        ws = SW.save(ws, backend=backend)
        from ...airflow import compose
        try:
            compose.write(ws)
        except Exception as ex:                                # noqa: BLE001
            print(f"note: the Airflow files were not rewritten ({type(ex).__name__}: {ex}); `pa up` writes them")
        print(f"the workspace now uses {backend} storage")
        print("\n".join("  " + ln for ln in text(describe(ws))[1:4]))
        live = SW.live(ws)
        have = [t for t in (live.tables() if live.exists() else []) if not t.startswith("_pa_")]
        print(f"  the live area holds {_count(len(have), 'table')} now. Each pipeline's next run loads what is missing from the "
              "sources, through the normal path. The other storage is left as it was: switching back loses nothing.")
        print("Start the system with `pa up`.")
        return 0
    return 2
