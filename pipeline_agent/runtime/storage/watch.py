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

NOT FINDINGS: a load still in flight (its pipeline's run is running: the table is looked at again
next pass), anything in the test area (only live is checked), and a load of any origin, since every
load writes the record its table is compared with.
"""
from __future__ import annotations

import collections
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
EXPECT_DDL = """
CREATE TABLE IF NOT EXISTS _pa_table_expect (
  table_name TEXT PRIMARY KEY, columns_json TEXT NOT NULL, rows INTEGER NOT NULL, fingerprint TEXT NOT NULL,
  identity TEXT, loaded_at TEXT, expires_ms INTEGER);
"""


def source_of(table: str) -> str:
    return f"table.{table}"


def table_of(source_id: str) -> str:
    return source_id.split(".", 1)[1] if source_id.startswith("table.") else ""


# ------------------------------------------------------------------ the record (written by a load)
def record_expect(con, table: str, columns: list, identity: str, expires_ms=None) -> None:
    """In the load's transaction, after its periods were recorded: what the table now holds."""
    import datetime as dt
    keys = []
    for (blob,) in con.execute("SELECT keys FROM _pa_period_rows WHERE table_name=?", (table,)):
        keys.extend(RK.unpack(blob))
    con.execute("INSERT OR REPLACE INTO _pa_table_expect VALUES (?,?,?,?,?,?,?)",
                (table, json.dumps(columns), len(keys), RK.fingerprint(keys), identity,
                 dt.datetime.now(dt.timezone.utc).replace(microsecond=0).isoformat(), expires_ms))


def expectations(st) -> dict:
    """{table: {"columns", "rows", "fingerprint", "identity", "loaded_at", "expires_ms"}} as the loads
    recorded them ({} before the first load)."""
    def q(con):
        if not con.execute("SELECT 1 FROM sqlite_master WHERE name='_pa_table_expect'").fetchone():
            return {}
        return {r[0]: {"columns": json.loads(r[1]), "rows": r[2], "fingerprint": r[3], "identity": r[4],
                       "loaded_at": r[5], "expires_ms": r[6]}
                for r in con.execute("SELECT table_name, columns_json, rows, fingerprint, identity, loaded_at, "
                                     "expires_ms FROM _pa_table_expect")}
    try:
        return st.read(q, timeout_s=30)
    except FileNotFoundError:
        return {}


def running(st, pipeline_id: str) -> bool:
    """Is a run of this pipeline in flight (its load may have written the warehouse and not yet
    the record)?"""
    def q(con):
        if not con.execute("SELECT 1 FROM sqlite_master WHERE name='_pa_runs'").fetchone():
            return False
        return con.execute("SELECT 1 FROM _pa_runs WHERE pipeline_id=? AND status='running' AND origin<>'runner' "
                           "LIMIT 1", (pipeline_id,)).fetchone() is not None
    try:
        return bool(st.read(q, timeout_s=30))
    except FileNotFoundError:
        return False


# ------------------------------------------------------------------ the cheap tier
def cheap(st, table: str, expect: dict) -> dict:
    """{"tier": "cheap", "present", "columns", "rows", "identity", "suspicious": [why], "seconds",
    "calls"}: what the warehouse says of the table, without reading a row."""
    t0 = time.monotonic()
    info = st.info(table)
    out = {"tier": "cheap", "present": info is not None, "calls": 1, "suspicious": []}
    if info is None:
        out["suspicious"].append("missing")
    else:
        out["columns"] = [list(c) for c in info["columns"]]
        out["rows"] = info["rows"]
        out["identity"] = st.identity(table)
        out["calls"] += 1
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


def full(st, table: str, expect: dict, periods: dict) -> dict:
    """Every row read back and compared by content with what the loads recorded."""
    t0 = time.monotonic()
    got = st.fetch(table)
    out = {"tier": "full", "calls": 1}
    if got is None:
        out.update(present=False, seconds=round(time.monotonic() - t0, 3))
        return out
    cols, rows = got
    types = _types(expect["columns"], st.mapping)
    names = [c for c, _ in expect["columns"]]
    out.update(present=True, rows=len(rows))
    if cols != names:
        out.update(comparable=False, seconds=round(time.monotonic() - t0, 3))
        return out
    have = collections.Counter()
    sample_of = {}
    for r in rows:
        k = RK.key(RK.canon_row(r, types))
        have[k] += 1
        sample_of.setdefault(k, r)
    left = collections.Counter(have)
    missing = {}
    for p in sorted(periods):
        gone = 0
        for k, n in collections.Counter(periods[p]["keys"]).items():
            take = min(n, left.get(k, 0))
            if take:
                left[k] -= take
            gone += n - take
        if gone:
            missing[p] = gone
    extra = [k for k, n in left.items() for _ in range(n)]
    out.update(comparable=True, fingerprint=RK.fingerprint(list(have.elements())),
               missing=missing, missing_rows=sum(missing.values()), extra_rows=len(extra),
               sample=[dict(zip(cols, sample_of[k])) for k in extra[:SAMPLE]],
               seconds=round(time.monotonic() - t0, 3))
    out["same"] = not missing and not extra
    copy = st.copy_rows(table) if hasattr(st, "copy_rows") else None
    if copy is not None:
        ck = collections.Counter(RK.key(RK.canon_row(r, types)) for r in copy[1]) if copy[0] == cols else None
        out["copy"] = {"rows": len(copy[1]), "same": ck == have,
                       "only_copy": None if ck is None else sum((ck - have).values()),
                       "only_warehouse": None if ck is None else sum((have - ck).values())}
    return out


# ------------------------------------------------------------------ findings
def _plain_periods(missing: dict) -> str:
    items = sorted(missing.items())
    text = ", ".join(f"{p or 'the whole table'}: {n:,}" for p, n in items[:8])
    return text + (f" and {len(items) - 8} more period(s)" if len(items) > 8 else "")


def findings(table: str, pipeline_id: str, expect: dict, look: dict, deep: dict | None, expired: bool = False) -> list:
    """Finding dicts (lifecycle.apply_warehouse) from what the two tiers saw."""
    out = []
    src = source_of(table)
    last = f"its last load (at {expect.get('loaded_at') or 'an unknown time'}) left {expect['rows']:,} row(s)"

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
        want = {c: t for c, t in expect["columns"]}
        now = {c: t for c, t in look["columns"]}
        added = [c for c in now if c not in want]
        removed = [c for c in want if c not in now]
        retyped = [f"{c} ({want[c]} -> {now[c]})" for c in want if c in now and now[c] != want[c]]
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
             "text": f"{table} was changed in the warehouse and no load of this system did it; {last}."
                     + (" Its rows are still exactly the rows the loads wrote." if same else "")},
            f"outside:{look['identity']}")
    if deep and deep.get("comparable") and not deep["same"]:
        n_miss, n_extra = deep["missing_rows"], deep["extra_rows"]
        changed = min(n_miss, n_extra) if deep["rows"] == expect["rows"] else 0
        parts = []
        if n_miss:
            parts.append(f"{n_miss:,} row(s) the loads wrote are not there (by period: {_plain_periods(deep['missing'])})")
        if n_extra:
            parts.append(f"{n_extra:,} row(s) are there that no load wrote")
        if changed:
            parts.append(f"the row count is the same, so {changed:,} row(s) hold other values than the load wrote")
        add(CONTENT, {"rows": expect["rows"], "fingerprint": expect["fingerprint"]},
            {"rows": deep["rows"], "fingerprint": deep["fingerprint"], "missing": deep["missing"],
             "missing_rows": n_miss, "extra_rows": n_extra, "changed_rows": changed, "sample": deep["sample"],
             "tier": "full", "text": f"{table} holds {deep['rows']:,} row(s); its loads wrote {expect['rows']:,}. "
                                     + "; ".join(parts) + "."},
            f"content:{deep['fingerprint']}")
    if deep and deep.get("copy") and not deep["copy"]["same"]:
        c = deep["copy"]
        add(COPY, {"rows": deep["rows"]},
            {"copy_rows": c["rows"], "only_copy": c["only_copy"], "only_warehouse": c["only_warehouse"], "tier": "full",
             "text": f"The read copy of {table} on this machine is not the table in the warehouse: "
                     f"{c['only_copy'] if c['only_copy'] is not None else 'some'} row(s) are only in the copy and "
                     f"{c['only_warehouse'] if c['only_warehouse'] is not None else 'some'} only in the warehouse. "
                     "Pages and checks that read the copy saw rows the warehouse does not hold."},
            f"copy:{deep['fingerprint']}:{c['rows']}")
    return out
