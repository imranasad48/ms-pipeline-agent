"""Warehouse checks: does each live table hold what its loads wrote? Deterministic, no LLM, and
no query: a storage is asked for a table's metadata and, for the full comparison, its rows (the
row-listing API where the warehouse is remote, which costs no query allowance).

THE RECORD. Every load writes, with the table and in the same step as its load state, what the
table should now hold (``_pa_table_expect``): its columns with their stored types, its row count,
the identity the warehouse gave it, and an order-independent fingerprint of its content; and,
per source period where the table is loaded by period, the multiset of its rows' content keys
(``_pa_period_rows``, storage/rowkeys.py). Whatever wrote the table -- a scheduled load, a
reprocessing, an approved proposal brought to live by its normal load -- the record is the one
the load itself wrote.

THE WRITES. Where the table and its record cannot change in one step (a remote warehouse), a load
puts what it is about to write on record first (``_pa_table_writes``: columns, row count,
fingerprint) and marks its job with that record's id. A load stopped after the warehouse took the
table and before the load was recorded (a killed task, a computer that fell asleep) is then known:
the last change of the table was made by that job, and the table holds exactly what it announced.

TWO TIERS.
  cheap   every pass and right after each load: the table is there, its columns and their types,
          its row count, and its identity (when it last changed, as the warehouse says) against
          the identity the last load recorded. A change no load of ours explains is suspicious.
  full    at an interval the workspace sets (``warehouse_checks.full_every_hours``), and at once
          when the cheap tier is suspicious: every row read back and compared, by content, with
          what the loads recorded, period by period; and the local read copy (where there is one)
          against the warehouse.

FINDINGS (check ids ``warehouse.<kind>``, one source per table, ``table.<table>``):
  changed_outside_load  the table changed and no load of ours did it
  content_differs       the table holds other rows than its loads wrote (which periods, how many
                        rows are missing or extra, a sample)
  columns_changed       a column was added, removed or changed type
  table_missing         the table is gone, and not because the warehouse let it expire
  copy_differs          the read copy on this machine holds other rows than the warehouse

NOT FINDINGS: a table whose last-changed time moved while its rows, columns and types are exactly what
its loads wrote (the new time is recorded, once every row was read back); a write of this system that
its record does not hold yet (THE WRITES: the next run of its pipeline loads the table again); a
load still in flight (its pipeline's run is running: the table is looked at again
next pass), anything in the test area (only live is checked), and a load of any origin, since every
load writes the record its table is compared with.
"""
from __future__ import annotations

from ...dashboard.ui.words import count as _count, counted as _counted

import json
import time

from . import rowkeys as RK
from . import types as T

FAMILY = "warehouse"
OUTSIDE, CONTENT, COLUMNS, MISSING, COPY = ("warehouse.changed_outside_load", "warehouse.content_differs",
                                           "warehouse.columns_changed", "warehouse.table_missing",
                                           "warehouse.copy_differs")
KINDS = (OUTSIDE, CONTENT, COLUMNS, MISSING, COPY)
SAMPLE = 5
IN_FLIGHT_HOURS = 6                  # a run marked running for longer than this died: it explains nothing
DIED_AFTER_S = 60                    # Airflow shows no run under way this long after a run began: it died
EXPECT_DDL = """
CREATE TABLE IF NOT EXISTS _pa_table_expect (
  table_name TEXT PRIMARY KEY, columns_json TEXT NOT NULL, rows INTEGER NOT NULL, fingerprint TEXT NOT NULL,
  identity TEXT, loaded_at TEXT, expires_ms INTEGER);
"""
# only where the table and its record cannot change in one step (storage/bigquery.py makes it)
WRITES_DDL = """
CREATE TABLE IF NOT EXISTS _pa_table_writes (
  write_id TEXT PRIMARY KEY, table_name TEXT NOT NULL, at TEXT NOT NULL, columns_json TEXT NOT NULL,
  rows INTEGER NOT NULL, fingerprint TEXT NOT NULL, landed_at TEXT);
"""
WRITES_KEPT_DAYS = 7                 # an announced write is kept this long (a newer load prunes older ones)


def source_of(table: str) -> str:
    return f"table.{table}"


def key_of(layer: str, table: str) -> str:
    """The name a watched table goes by: its own in the ready layer (the layer a workspace always
    had), ``<layer>.<table>`` in the others."""
    return table if layer == "ready" else f"{layer}.{table}"


def watched(ws) -> list:
    """[(name, table, pipeline id, the live storage of its layer)] of every table the workspace's
    pipelines keep, from the contracts as written: a Python pipeline's destination table, and a dbt
    pipeline's raw, cleaned and ready tables. A table several pipelines keep (the raw and cleaned
    table of a source they share) is listed once, under the first of them by id."""
    from pathlib import Path

    import yaml

    from ...contracts import kinds as K
    from ...contracts import shared as SH
    from . import workspace as SW
    out, seen, layers = [], set(), {}
    for p in sorted(Path(ws.contracts).glob("*.yaml")):
        try:
            raw = SH.load(p) or {}
        except (OSError, yaml.YAMLError, SH.SharedError):
            continue
        if "orchestration" not in raw:
            continue
        pid = str(raw.get("pipeline_id") or p.stem)
        for layer, names in K.tables(raw).items():
            for table in names:
                name = key_of(layer, table)
                if name in seen:
                    continue
                seen.add(name)
                if layer not in layers:
                    layers[layer] = SW.live(ws, layer)
                out.append((name, table, pid, layers[layer]))
    return sorted(out, key=lambda t: t[0])


def readers(ws) -> dict:
    """{name of a watched table: every pipeline whose loads write it}. The raw and cleaned table of a
    source are written by the load of whichever table reads the source and comes first."""
    from pathlib import Path

    import yaml

    from ...contracts import kinds as K
    from ...contracts import shared as SH
    out: dict = {}
    for p in sorted(Path(ws.contracts).glob("*.yaml")):
        try:
            raw = SH.load(p) or {}
        except (OSError, yaml.YAMLError, SH.SharedError):
            continue
        if "orchestration" in raw:
            for layer, names in K.tables(raw).items():
                for table in names:
                    out.setdefault(key_of(layer, table), []).append(str(raw.get("pipeline_id") or p.stem))
    return out


def table_of(source_id: str) -> str:
    return source_id.split(".", 1)[1] if source_id.startswith("table.") else ""


# ------------------------------------------------------------------ the record (written by a load)
def record_expect(con, table: str, columns: list, identity: str, expires_ms=None) -> None:
    """In the load's transaction, after its periods were recorded: what the table now holds."""
    import datetime as dt
    held = con.execute("SELECT rows, fingerprint FROM _pa_period_rows WHERE table_name=?", (table,)).fetchall()
    if len(held) == 1:
        n, fp = held[0]                             # one part: what is recorded of it is the table's
    else:
        n, fp = RK.together(r[0] for r in con.execute("SELECT keys FROM _pa_period_rows WHERE table_name=?", (table,)))
    con.execute("INSERT OR REPLACE INTO _pa_table_expect VALUES (?,?,?,?,?,?,?)",
                (table, json.dumps(columns), n, fp, identity,
                 dt.datetime.now(dt.timezone.utc).replace(microsecond=0).isoformat(), expires_ms))


def _utc(days_ago: float = 0) -> str:
    import datetime as dt
    return (dt.datetime.now(dt.timezone.utc) - dt.timedelta(days=days_ago)).replace(microsecond=0).isoformat()


def write_statement(write_id: str, table: str, columns: list, keys: list) -> list:
    """The statement that puts a write on record before it is made."""
    return write_of(write_id, table, columns, len(keys), RK.fingerprint(keys))


def write_of(write_id: str, table: str, columns: list, rows: int, fingerprint: str) -> list:
    return ["INSERT INTO _pa_table_writes VALUES (?,?,?,?,?,?,NULL)",
            [write_id, table, _utc(), json.dumps(columns), rows, fingerprint]]


def write_landed(con, table: str, write_id: str | None) -> None:
    """In the load's transaction: this write is on record as a load now; old ones are forgotten."""
    if not write_id:
        return
    con.execute("UPDATE _pa_table_writes SET landed_at=? WHERE write_id=?", (_utc(), write_id))
    con.execute("DELETE FROM _pa_table_writes WHERE table_name=? AND at<?", (table, _utc(WRITES_KEPT_DAYS)))


def writes(st, table: str) -> list:
    """The writes on record for a table, newest first."""
    def q(con):
        if not con.execute("SELECT 1 FROM sqlite_master WHERE name='_pa_table_writes'").fetchone():
            return []
        return [{"write_id": r[0], "columns": json.loads(r[1]), "rows": r[2], "fingerprint": r[3], "landed": bool(r[4])}
                for r in con.execute("SELECT write_id, columns_json, rows, fingerprint, landed_at FROM _pa_table_writes "
                                     "WHERE table_name=? ORDER BY rowid DESC", (table,))]
    try:
        return st.read(q, timeout_s=30)
    except FileNotFoundError:
        return []


def own_write(st, table: str, lk: dict, deep: dict | None, change: dict | None) -> tuple:
    """(the write of this system the table now holds although no load of it is on record or None, calls).
    Both must hold: the warehouse names that write's job as the last change (where it names one; else
    only a write never recorded as landed is considered), and the table holds exactly the columns
    and rows the write announced. A table changed after such a write does not, and is a finding."""
    calls = 0
    named = (change or {}).get("job_id")
    for w in writes(st, table):
        if (change["write_id"] != w["write_id"]) if named else w["landed"]:
            continue
        if w["columns"] != lk.get("columns") or w["rows"] != lk.get("rows"):
            continue
        if not (deep and deep.get("comparable")):       # its columns are not the last load's: read it by its own
            deep = full(st, table, w, {})
            calls += deep["calls"]
        if deep.get("comparable") and deep.get("fingerprint") == w["fingerprint"]:
            return w, calls
    return None, calls


def settle(st, table: str, exp: dict, identity: str) -> None:
    """Every row was read back and the table is exactly what its last load wrote, but for the time (or
    row ids) the storage gives it: that is its identity from now on, for the checks and for the
    pipeline's own record of its last load. Conditional on the record still being that load's."""
    has_state = st.read(lambda con: con.execute("SELECT 1 FROM sqlite_master WHERE name='_pa_load_state'").fetchone(),
                        timeout_s=30)
    st.execute([["UPDATE _pa_table_expect SET identity=? WHERE table_name=? AND identity=?",
                 [identity, table, exp["identity"]]]]
               + ([["UPDATE _pa_load_state SET table_check=? WHERE table_name=? AND table_check=?",
                    [identity, table, exp["identity"]]]] if has_state else []))


def _load_of(exp: dict) -> str:
    """Which load an expectation is of. A rebuild may leave the same identity, time and content (the
    same rows, the same ids, within a second); every load writes its expectation anew (a new row)."""
    return f"{exp.get('written')}|{exp.get('identity')}|{exp.get('loaded_at')}"


def adopt(st, table: str) -> tuple:
    """A table loaded before the checks began has no expectation, yet the record keeps the content
    of every period its loads wrote. On the first look it is read back in full: when its rows are
    exactly those, what it is now becomes what it is expected to be. When they are not, the
    expectation stands for what the loads wrote, so the difference is a finding, and nothing is
    recorded until a load writes the table again. Returns (expectation or None, recorded, calls,
    the read-back when it differs)."""
    periods = st.periods(table)
    if not periods:
        return None, False, 0, None                 # the record does not say what the loads wrote
    info, ident, calls = st.look_at(table)
    if info is None:
        return None, False, calls, None             # nothing to look at: its next load builds it
    keys = [k for p in periods.values() for k in p["keys"]]

    def when(con):
        names = {r[0] for r in con.execute("SELECT name FROM sqlite_master")}
        if not {"_pa_load_state", "_pa_load_periods"} <= names:
            return None
        r = con.execute("SELECT MAX(p.loaded_at) FROM _pa_load_periods p JOIN _pa_load_state s "
                        "ON s.pipeline_id=p.pipeline_id WHERE s.table_name=?", (table,)).fetchone()
        return r[0] if r else None
    exp = {"columns": [list(c) for c in info["columns"]], "rows": len(keys), "fingerprint": RK.fingerprint(keys),
           "identity": ident, "loaded_at": st.read(when, timeout_s=30), "expires_ms": info.get("expires")}
    deep = full(st, table, exp, periods, ident)
    calls += deep["calls"]
    if not (deep.get("comparable") and deep.get("same")):
        return exp, False, calls, deep
    st.execute([["INSERT OR IGNORE INTO _pa_table_expect VALUES (?,?,?,?,?,?,?)",
                 [table, json.dumps(exp["columns"]), exp["rows"], exp["fingerprint"], ident, exp["loaded_at"],
                  exp["expires_ms"]]]], ddl=EXPECT_DDL)
    return exp, True, calls, None


def expectations(st) -> dict:
    """{table: {"columns", "rows", "fingerprint", "identity", "loaded_at", "expires_ms"}} as the loads
    recorded them ({} before the first load)."""
    def q(con):
        if not con.execute("SELECT 1 FROM sqlite_master WHERE name='_pa_table_expect'").fetchone():
            return {}
        return {r[0]: {"columns": json.loads(r[1]), "rows": r[2], "fingerprint": r[3], "identity": r[4],
                       "loaded_at": r[5], "expires_ms": r[6], "written": r[7]}
                for r in con.execute("SELECT table_name, columns_json, rows, fingerprint, identity, loaded_at, "
                                     "expires_ms, rowid FROM _pa_table_expect")}
    try:
        return st.read(q, timeout_s=30)
    except FileNotFoundError:
        return {}


def running(st, pipeline_id: str, airflow=None) -> bool:
    """Is a run of this pipeline in flight (its load may have written the warehouse and not yet
    the record)? A run the record calls running is in flight unless Airflow, looked at a minute or
    more after that run started, has no run of the pipeline under way (the run died: a killed task
    never writes its end). ``airflow``: (Airflow's status of every DAG, when it was fetched, epoch s)."""
    import datetime as dt

    def q(con):
        if not con.execute("SELECT 1 FROM sqlite_master WHERE name='_pa_runs'").fetchone():
            return []
        return [r[0] for r in con.execute("SELECT started_at FROM _pa_runs WHERE pipeline_id=? AND status='running' "
                                          "AND started_at>=?", (pipeline_id, since))]
    since = (dt.datetime.now(dt.timezone.utc) - dt.timedelta(hours=IN_FLIGHT_HOURS)).replace(microsecond=0).isoformat()
    try:
        started = st.read(q, timeout_s=30)
    except FileNotFoundError:
        return False
    if not started:
        return False
    dags, fetched = airflow if airflow else (None, None)
    info = (dags or {}).get(pipeline_id)
    if not isinstance(info, dict) or fetched is None:
        return True                                    # Airflow cannot say: the record decides
    newest = max(dt.datetime.fromisoformat(x).timestamp() for x in started)
    if fetched < newest + DIED_AFTER_S:
        return True                                    # Airflow was asked too soon to tell
    return str(info.get("last_run_state") or "") in ("running", "queued")


# ------------------------------------------------------------------ the cheap tier
def cheap(st, table: str, expect: dict) -> dict:
    """{"tier": "cheap", "present", "columns", "rows", "identity", "suspicious": [why], "seconds",
    "calls"}: what the warehouse says of the table, without reading a row."""
    t0 = time.monotonic()
    info, ident, calls = st.look_at(table)
    out = {"tier": "cheap", "present": info is not None, "calls": calls, "suspicious": []}
    if info is None:
        out["suspicious"].append("missing")
    else:
        out["columns"] = [list(c) for c in info["columns"]]
        out["rows"] = info["rows"]
        out["identity"] = ident
        out["modified_ms"] = info.get("modified")
        if out["columns"] != expect["columns"]:
            out["suspicious"].append("columns")
        if out["rows"] != expect["rows"]:
            out["suspicious"].append("rows")
        if out["identity"] != expect["identity"]:
            out["suspicious"].append("identity")
    out["seconds"] = round(time.monotonic() - t0, 3)
    return out


# ------------------------------------------------------------------ the full tier
def _types(columns: list, mapping: dict) -> list:
    back = {v: k for k, v in mapping.items()}
    return [T.LOCAL.get(back.get(t, "string"), "TEXT") for _, t in columns]


def full(st, table: str, expect: dict, periods: dict, identity: str | None = None) -> dict:
    """Every row read back and compared by content with what the loads recorded."""
    t0 = time.monotonic()
    types = _types(expect["columns"], st.mapping)
    names = [c for c, _ in expect["columns"]]
    out = {"tier": "full", "calls": 1}

    def seconds():
        return round(time.monotonic() - t0, 3)

    def keys(cols, rows):
        return (cols, RK.stream(rows, types), None) if cols == names else (cols, None, sum(1 for _ in rows))
    got = st.each_there(table, keys)
    if got is None:
        out.update(present=False, seconds=seconds())
        return out
    cols, have, n = got
    out.update(present=True, rows=n if have is None else len(have))
    if have is None:
        out.update(comparable=False, seconds=seconds())
        return out
    left, missing = have, {}
    for p in sorted(periods):
        left, gone = RK.minus(left, periods[p]["keys"])
        if gone:
            missing[p] = gone
    wanted = list(dict.fromkeys(left[:SAMPLE].tolist()))

    def looked_up(cols, rows):
        found: dict = {}
        for r in rows:
            k = RK.key(RK.canon_row(r, types))
            if k in wanted and k not in found:
                found[k] = dict(zip(cols, r))
                if len(found) == len(wanted):
                    break
        return found
    sample = (st.each_there(table, looked_up) or {}) if wanted else {}
    out.update(comparable=True, fingerprint=RK.fingerprint(have),
               missing=missing, missing_rows=sum(missing.values()), extra_rows=len(left),
               sample=[sample[k] for k in left[:SAMPLE].tolist() if k in sample], seconds=seconds())
    out["same"] = not missing and not len(left)
    copy = st.copy_rows(table, identity, keys) if identity and hasattr(st, "copy_rows") else None
    if copy is not None:
        ck = copy[1]
        only_copy, only_there = (None, None) if ck is None else (len(RK.minus(ck, have)[0]), len(RK.minus(have, ck)[0]))
        out["copy"] = {"rows": copy[2] if ck is None else len(ck), "same": only_copy == 0 and only_there == 0,
                       "only_copy": only_copy, "only_warehouse": only_there}
    return out


# ------------------------------------------------------------------ findings
def _plain_periods(missing: dict) -> str:
    items = sorted(missing.items())
    text = ", ".join(f"{p or 'the whole table'}: {n:,}" for p, n in items[:8])
    return text + (f" and {len(items) - 8} more period(s)" if len(items) > 8 else "")


def _columns_differ(expect: dict, look: dict) -> dict:
    want, now = dict(map(tuple, expect["columns"])), dict(map(tuple, look.get("columns") or []))
    return {"added": [c for c in now if c not in want], "removed": [c for c in want if c not in now],
            "retyped": [f"{c} ({want[c]} -> {now[c]})" for c in want if c in now and now[c] != want[c]]}


def differs(expect: dict, look: dict, deep: dict | None) -> list:
    """What of the table is not as its last load wrote it: of "rows", "columns", "types" (each only when
    seen to differ); [] when nothing but the time of the last change differs."""
    out = []
    want, now = dict(map(tuple, expect["columns"])), dict(map(tuple, look.get("columns") or []))
    if look.get("rows") != expect["rows"] or (deep and deep.get("comparable") and not deep["same"]):
        out.append("rows")
    if list(want) != list(now):
        out.append("columns")
    if any(c in now and now[c] != t for c, t in want.items()):
        out.append("types")
    return out


def findings(table: str, pipeline_id: str, expect: dict, look: dict, deep: dict | None, expired: bool = False,
             change: dict | None = None) -> list:
    """Finding dicts (lifecycle.apply_warehouse) from what the two tiers saw. ``change``: what the
    warehouse says made the last change (``Storage.last_change``)."""
    out = []
    src = source_of(table)
    last = f"its last load (at {expect.get('loaded_at') or 'an unknown time'}) left {_count(expect['rows'], 'row')}"

    def add(kind, expected, observed, fingerprint):
        out.append({"source_id": src, "check_id": kind, "family": FAMILY, "severity": "warn",
                    "expected": expected, "observed": observed, "files": [table], "fingerprint": fingerprint})
    if not look["present"]:
        if expired:
            return []                                  # the warehouse let it expire: the storage keeps it (storage/keep.py)
        add(MISSING, {"table": table, "rows": expect["rows"]},
            {"table": table, "text": f"{table} is not in the warehouse; {last}. It was removed from outside this "
                                     "system (it had not reached its expiry).", "tier": "cheap"},
            f"missing:{expect['identity']}")
        return out
    if "columns" in look["suspicious"]:
        added, removed, retyped = _columns_differ(expect, look).values()
        moved = not (added or removed or retyped)
        bits = ([f"added: {', '.join(added)}"] if added else []) + ([f"removed: {', '.join(removed)}"] if removed
                                                                     else []) + (
            [f"type changed: {', '.join(retyped)}"] if retyped else []) + (["the columns are in another order"]
                                                                          if moved else [])
        add(COLUMNS, {"columns": expect["columns"]},
            {"columns": look["columns"], "added": added, "removed": removed, "retyped": retyped, "tier": "cheap",
             "text": f"The columns of {table} are not those its loads wrote ({'; '.join(bits)})."},
            "columns:" + json.dumps(look["columns"]))
    if "identity" in look["suspicious"]:
        same = bool(deep and deep.get("comparable") and deep.get("same"))
        add(OUTSIDE, {"identity": expect["identity"], "loaded_at": expect.get("loaded_at")},
            {"identity": look["identity"], "rows": look.get("rows"), "tier": "cheap",
             "differs": differs(expect, look, deep), "compared": bool(deep), "modified_ms": look.get("modified_ms"),
             "loaded_rows": expect["rows"], "made_by": change,
             **{k: v for k, v in _columns_differ(expect, look).items() if v},
             "text": f"{table} was changed in the warehouse and no load of this system did it; {last}."
                     + (" Its rows are still exactly the rows the loads wrote." if same else "")},
            f"outside:{look['identity']}")
    if deep and deep.get("comparable") and not deep["same"]:
        n_miss, n_extra = deep["missing_rows"], deep["extra_rows"]
        changed = min(n_miss, n_extra) if deep["rows"] == expect["rows"] else 0
        parts = []
        if n_miss:
            parts.append(f"{_count(n_miss, 'row')} the loads wrote are not there (by period: {_plain_periods(deep['missing'])})")
        if n_extra:
            parts.append(f"{_counted(n_extra, 'row', 'is', 'are')} there that no load wrote")
        if changed:
            parts.append(f"the row count is the same, so {_counted(changed, 'row', 'holds', 'hold')} other values than the load wrote")
        add(CONTENT, {"rows": expect["rows"], "fingerprint": expect["fingerprint"]},
            {"rows": deep["rows"], "fingerprint": deep["fingerprint"], "missing": deep["missing"],
             "missing_rows": n_miss, "extra_rows": n_extra, "changed_rows": changed, "sample": deep["sample"],
             "tier": "full", "text": f"{table} holds {_count(deep['rows'], 'row')}; its loads wrote {expect['rows']:,}. "
                                     + "; ".join(parts) + "."},
            f"content:{deep['fingerprint']}")
    if deep and deep.get("copy") and not deep["copy"]["same"]:
        c = deep["copy"]
        add(COPY, {"rows": deep["rows"]},
            {"copy_rows": c["rows"], "only_copy": c["only_copy"], "only_warehouse": c["only_warehouse"], "tier": "full",
             "text": f"The read copy of {table} on this machine is not the table in the warehouse: "
                     + (f"{_counted(c['only_copy'], 'row', 'is', 'are')} only in the copy and " if c['only_copy'] is not None
                        else "some rows are only in the copy and ")
                     + f"{c['only_warehouse'] if c['only_warehouse'] is not None else 'some'} only in the warehouse. "
                     "Pages and checks that read the copy saw rows the warehouse does not hold."},
            f"copy:{deep['fingerprint']}:{c['rows']}")
    return out


# ------------------------------------------------------------------ one look at the live tables
STATE = "warehouse_checks.json"
OWN_STATE = ("a load of this system wrote it and was stopped before it could record that: its next load writes "
             "it again")
DEFAULTS = {"every_minutes": 5.0, "full_every_hours": 24.0}
EXPIRY_MARGIN_MS = 120_000           # a table gone this close to its expiry was removed by the storage


def settings(ws) -> dict:
    """workspace.yaml ``warehouse_checks: {every_minutes, full_every_hours}``: how often the cheap
    tier runs, and how often every table is also read back in full."""
    own = ((ws.cfg or {}).get("warehouse_checks") or {}) if ws is not None else {}
    if not isinstance(own, dict):
        raise ValueError("workspace.yaml warehouse_checks must be a mapping")
    out = dict(DEFAULTS)
    for k, v in own.items():
        if k not in DEFAULTS:
            raise ValueError(f"workspace.yaml warehouse_checks: unknown entry {k!r} (one of {', '.join(DEFAULTS)})")
        if isinstance(v, bool) or not isinstance(v, (int, float)) or v <= 0:
            raise ValueError(f"workspace.yaml warehouse_checks.{k} must be a number above 0")
        out[k] = float(v)
    return out


def state_file(ws):
    return ws.state / STATE


def read_state(ws) -> dict:
    try:
        return json.loads(state_file(ws).read_text())
    except (OSError, ValueError):
        return {}


def _write_state(ws, doc: dict) -> None:
    try:
        tmp = state_file(ws).with_suffix(".tmp")
        tmp.write_text(json.dumps(doc, indent=1, default=str))
        tmp.replace(state_file(ws))
    except OSError:
        pass


def due(ws, now: float | None = None) -> list:
    """The tables whose full comparison the interval asks for now."""
    now = time.time() if now is None else now
    last, hours = read_state(ws).get("last_full") or {}, settings(ws)["full_every_hours"]
    return [name for name, *_ in watched(ws) if now - float(last.get(name) or 0) >= hours * 3600]


def read_back(ws, name: str) -> dict | None:
    """Every row of one table compared with what its loads recorded, for a later ``look`` to use
    (``ready``): reading a large table takes minutes, and nothing waits for it meanwhile. None when there is
    nothing to compare yet."""
    for n, real, _pid, st in watched(ws):
        if n == name and st.exists():
            exp = expectations(st).get(real)
            if exp is None:
                return None
            lk = cheap(st, real, exp)
            if not lk["present"]:
                return None
            return {"expect": exp, "identity": lk["identity"], "deep": full(st, real, exp, st.periods(real), lk["identity"])}
    return None


def look(ws, now: float | None = None, full_now=(), only=None, interval: bool = True, airflow=None,
         confirm=(), ready: dict | None = None) -> dict:
    """One pass of the checks over the live tables (``only``: these tables). ``full_now``: tables
    read back in full whatever the interval says; ``interval=False``: in full only what the cheap
    tier finds suspicious (the look a load asks for before it starts). ``ready``: {table: read_back()} already
    made; one that a load has overtaken since is not used, and the table is read back at a later pass. Returns {"at", "tables": {table: what was seen},
    "pipelines": {pipeline id: {"findings", "sources"}}, "calls", "seconds"} and keeps it, for the
    Storage page, in <workspace>/state/warehouse_checks.json."""
    import datetime as dt

    now = time.time() if now is None else now
    t0 = time.monotonic()
    conf = settings(ws)
    record = ws.storage                                # the run record: which runs are in flight
    targets = watched(ws)
    old = read_state(ws)
    last_full = dict(old.get("last_full") or {})
    full_seen = dict(old.get("full_seen") or {})      # {table: the load identity its last read-back saw}
    own = dict(old.get("own") or {})                  # {table: [identity, load]} known as this system's own write
    confirm = set(confirm)
    tables = dict(old.get("tables") or {}) if only else {}
    out = {"pipelines": {}, "calls": 0}
    writers_of = readers(ws)

    def in_flight(name, pid) -> bool:
        """Is a load that may write this table under way: of any pipeline that keeps it, not only of the
        one it is listed under (brief X8: a load of a second table that reads the source was taken for
        a change from outside)."""
        return any(running(record, p, airflow) for p in writers_of.get(name) or [pid])
    expects_of = {}                                    # one read of each layer's expectations per pass
    for name, real, pid, st in targets:
        if only is not None and name not in only:
            continue
        if id(st) not in expects_of:
            expects_of[id(st)] = expectations(st) if st.exists() else {}
        at = dt.datetime.fromtimestamp(now).isoformat(timespec="seconds")
        exp = expects_of[id(st)].get(real)
        first = None                                   # the first look's read-back of a table not yet expected
        table = name                                   # what the table is called in what a person reads
        if exp is None and not in_flight(name, pid):
            exp, adopted, calls, first = adopt(st, real)
            out["calls"] += calls
            if adopted:
                tables[table] = {"pipeline_id": pid, "at": at, "tier": "full", "calls": calls,
                                 "state": "as its loads left it (first look: every row read back)",
                                 "suspicious": [], "rows": exp["rows"],
                                 "full_at": dt.datetime.fromtimestamp(now).isoformat(timespec="seconds")}
                last_full[table] = now
                continue
        if exp is None:
            tables[table] = {"pipeline_id": pid, "at": at, "state": "not loaded since the checks began"}
            continue
        if in_flight(name, pid):
            tables[table] = {"pipeline_id": pid, "at": at, "state": "a load is in flight: looked at next time"}
            continue
        lk = cheap(st, real, exp)
        out["calls"] += lk["calls"]
        if own.get(table) != [lk.get("identity"), _load_of(exp)]:
            own.pop(table, None)
        elif table not in full_now:                    # still the write known at an earlier look: not read again
            p = out["pipelines"].setdefault(pid, {"findings": [], "sources": [], "unchecked": {}})
            p["sources"].append(source_of(table))
            p["unchecked"][source_of(table)] = [COPY]
            tables[table] = {"pipeline_id": pid, "at": at, "tier": "cheap", "seconds": lk["seconds"],
                             "calls": lk["calls"], "state": OWN_STATE, "suspicious": [], "rows": lk.get("rows"),
                             "full_at": dt.datetime.fromtimestamp(float(last_full[table])).isoformat(timespec="seconds")
                             if last_full.get(table) else None}
            continue
        due = table in full_now or (interval and now - float(last_full.get(table) or 0) >= conf["full_every_hours"] * 3600)
        # a table with an open finding only a read-back can see is read back again once a load has
        # written it since the last read-back (a rebuild): that is how its end is known
        due = due or (table in confirm and full_seen.get(table) != _load_of(exp))
        deep = None
        if first is not None:
            deep = first
            last_full[table] = now
        elif lk["present"] and (lk["suspicious"] or due or name in (ready or {})):
            made = (ready or {}).get(name)
            if made and made["expect"] == exp and made["identity"] == lk["identity"]:
                deep = made["deep"]
            elif made and not lk["suspicious"] and not due:
                tables[table] = {"pipeline_id": pid, "at": at, "state": "a load landed while it was looked at: looked at "
                                                                       "next time"}
                continue
            else:
                deep = full(st, real, exp, st.periods(real), lk.get("identity"))
            out["calls"] += deep["calls"]
            last_full[table] = now
            if hasattr(st, "used"):
                try:
                    st.used("rows listed", int(deep.get("rows") or 0), 0)
                except Exception:                                 # noqa: BLE001  (counting never stops a check)
                    pass
        if expectations(st).get(real) != (None if first is not None else exp) or in_flight(name, pid):
            tables[table] = {"pipeline_id": pid, "at": at, "state": "a load landed while it was looked at: looked at "
                                                                   "next time"}
            continue
        expired = bool(not lk["present"] and st.capabilities.tables_expire and exp.get("expires_ms")
                       and st.now_ms() >= int(exp["expires_ms"]) - EXPIRY_MARGIN_MS)
        state, change, mine = "", None, None
        if lk["present"] and "identity" in lk["suspicious"]:
            if deep and deep.get("comparable") and deep["same"] and not differs(exp, lk, deep):
                settle(st, real, exp, lk["identity"])  # nothing differs but the time of its last change
                exp = {**exp, "identity": lk["identity"]}
                lk["suspicious"] = []
                state = "as its loads left it (written again with the same rows)"
            else:
                change = st.last_change(real, lk.get("modified_ms"))
                mine, calls = own_write(st, real, lk, deep, change)
                out["calls"] += calls + (change is not None)
        if mine:
            own[table] = [lk["identity"], _load_of(exp)]
            state, fs = OWN_STATE, []
        else:
            fs = findings(table, pid, exp, lk, deep, expired, change)
        p = out["pipelines"].setdefault(pid, {"findings": [], "sources": [], "unchecked": {}})
        p["findings"] += fs
        p["sources"].append(source_of(table))
        if deep is None or not deep.get("comparable"):
            p["unchecked"][source_of(table)] = [CONTENT] + ([] if deep is not None else [COPY])
        elif "copy" not in deep:
            p["unchecked"][source_of(table)] = [COPY]
        if deep is not None and deep.get("comparable"):
            full_seen[table] = _load_of(exp)
        tables[table] = {"pipeline_id": pid, "at": at, "tier": "full" if deep else "cheap",
                         "seconds": round(lk["seconds"] + (deep or {}).get("seconds", 0), 3),
                         "calls": lk["calls"] + (deep or {}).get("calls", 0),
                         "state": ("expired: the storage keeps it" if expired else
                                   "; ".join(sorted({f["check_id"].split(".", 1)[1] for f in fs})) or state
                                   or "as its loads left it"),
                         "suspicious": lk["suspicious"], "rows": lk.get("rows"),
                         "full_at": dt.datetime.fromtimestamp(float(last_full[table])).isoformat(timespec="seconds")
                         if last_full.get(table) else None}
    out["seconds"] = round(time.monotonic() - t0, 3)
    out["at"] = dt.datetime.fromtimestamp(now).isoformat(timespec="seconds")
    out["tables"] = tables
    _write_state(ws, {"at": out["at"], "seconds": out["seconds"], "calls": out["calls"], "tables": tables,
                      "last_full": last_full, "full_seen": full_seen, "own": own, "settings": conf})
    return out
