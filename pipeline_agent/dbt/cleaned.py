"""Who builds a cleaned table, and when (docs/dbt.md: "A cleaned table is built once").

A source's cleaned table is shared by every dbt pipeline that reads the source. It is built only
when it is not up to date, by the first run that finds it so (the run that landed the source's new
rows), and published by that run with its own tables when every test passed. Every other run reads
it where it is kept and does not build or test it again.

How a run knows a cleaned table is up to date: the table records what it was BUILT FROM, one key
made of
    the raw table's content as its loads recorded it (each period's row count and fingerprint),
    the cleaned model as the system wrote it from the source's declaration, and
    the system's macros (what a delivered text becomes),
kept in the cleaned layer's own record (``_pa_cleaned_state``). The table is up to date when it is
present and that key equals the key of the raw table now. A new delivery, a changed declaration or
a changed macro changes the key; nothing else does.

Two runs that find the same table out of date at the same moment (two pipelines over one source,
started by one delivery) do not both build it: the first CLAIMS it (``_pa_cleaned_claim``; the
record has one writer, so one claim wins), the other waits until the claim is gone and then reads
the table, or builds it itself when the first run failed. A claim a run left behind (its task was
killed) is no longer honoured after ``CLAIM_TTL_S``.
"""
from __future__ import annotations

import datetime as dt
import hashlib
import json
import time
from pathlib import Path

DDL = """
CREATE TABLE IF NOT EXISTS _pa_cleaned_state (
  table_name TEXT PRIMARY KEY, built_from TEXT NOT NULL, run_id TEXT, recorded_at TEXT, tests_json TEXT);
CREATE TABLE IF NOT EXISTS _pa_cleaned_claim (
  table_name TEXT PRIMARY KEY, built_from TEXT NOT NULL, run_id TEXT NOT NULL, claimed_at TEXT NOT NULL);
"""
CLAIM_TTL_S = 2700.0


def owner(pipeline_id: str, run_id: str) -> str:
    """Who claims a cleaned table: the load of ONE table. A delivery starts the loads of every table that
    reads the source under the same run id, so the run id alone names all of them (brief X8)."""
    return f"{run_id}~{pipeline_id}"


class WaitedEnough(RuntimeError):
    """A cleaned table another load builds did not come within the time a load waits for it."""


def _who(holder: str) -> str:
    run, _, pid = str(holder).rpartition("~")
    return f"of {pid} (run {run})" if run else str(holder)


WAIT_S = 1800.0
POLL_S = 2.0


def _now() -> str:
    return dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds")


def built_from(raw_store, source_id: str, project: Path) -> str:
    """The key of what the cleaned table of ``source_id`` is built from, now."""
    from .project import cleaned_name
    project = Path(project)
    h = hashlib.sha1()
    h.update(json.dumps(raw_store.parts(source_id), sort_keys=True).encode())
    model = project / "models" / "cleaned" / f"{cleaned_name(source_id)}.sql"
    h.update(model.read_bytes() if model.exists() else b"")
    for f in sorted((project / "macros").glob("*.sql")):
        h.update(f.name.encode())
        h.update(f.read_bytes())
    return h.hexdigest()


def _rows(store, sql: str, params=()) -> list:
    def q(con):
        if not con.execute("SELECT 1 FROM sqlite_master WHERE name='_pa_cleaned_claim'").fetchone():
            return []
        return [tuple(r) for r in con.execute(sql, params)]
    try:
        return store.read(q, timeout_s=30)
    except FileNotFoundError:
        return []


def state(store) -> dict:
    """{table: the key it was built from} as the cleaned layer records it."""
    return {t: bf for t, bf in _rows(store, "SELECT table_name, built_from FROM _pa_cleaned_state")}


def claims(store) -> dict:
    """{table: (key, run id, claimed at)}"""
    return {t: (bf, rid, at) for t, bf, rid, at in
            _rows(store, "SELECT table_name, built_from, run_id, claimed_at FROM _pa_cleaned_claim")}


def _expired(at: str) -> bool:
    try:
        return (dt.datetime.now(dt.timezone.utc) - dt.datetime.fromisoformat(at)).total_seconds() > CLAIM_TTL_S
    except ValueError:
        return True


def claim(store, table: str, key: str, run_id: str) -> str:
    """Claim the build of ``table`` for this run; returns the run id that holds the claim now."""
    held = claims(store).get(table)
    stmts = []
    if held and (_expired(held[2]) or held[0] != key):
        stmts.append(["DELETE FROM _pa_cleaned_claim WHERE table_name=? AND run_id=?", [table, held[1]]])
    stmts.append(["INSERT OR IGNORE INTO _pa_cleaned_claim VALUES (?,?,?,?)", [table, key, run_id, _now()]])
    store.execute(stmts, ddl=DDL)
    return (claims(store).get(table) or (None, ""))[1]


def release(store, run_id: str) -> None:
    """Give up every claim this run holds (it failed, or it published)."""
    try:
        store.execute([["DELETE FROM _pa_cleaned_claim WHERE run_id=?", [run_id]]], ddl=DDL)
    except FileNotFoundError:
        pass


def release_dead(store) -> list:
    """Give up every claim of a storage no load is working in (a trial area before its next load): what
    claimed them was stopped part-way, and the next load would wait for it. Returns the runs."""
    dead = sorted({c[1] for c in claims(store).values()})
    for run_id in dead:
        release(store, run_id)
    return dead


def tests_of(store, table: str) -> dict:
    """The raw and cleaned tests of the source as they were found when its cleaned table was built
    ({check id: {"id", "type", "passed", "rows_checked", "failing_rows", "sample", "message", "description"}})."""
    got = _rows(store, "SELECT tests_json FROM _pa_cleaned_state WHERE table_name=?", (table,))
    try:
        return json.loads(got[0][0] or "{}") if got else {}
    except ValueError:
        return {}


def record(store, table: str, key: str, run_id: str, tests: dict | None = None, parts: dict | None = None,
           shape: str = "", values: dict | None = None) -> None:
    """The table is published, built from ``key``, with what its tests found; the claim is done. ``parts``
    ({delivery: [rows, fingerprint]}) and ``shape``: what a later load may add its new rows to
    (dbt/onlynew.py); without them the next load builds the table whole. ``values``: what typing did to its values
    (dbt/values.py)."""
    from .onlynew import PARTS_DDL
    from .values import DDL as VALUES_DDL
    store.execute(record_statements(table, key, run_id, tests, parts, shape, values), ddl=DDL + PARTS_DDL + VALUES_DDL)


def record_statements(table, key, run_id, tests=None, parts=None, shape="", values=None) -> list:
    from .values import record as books
    return [books(table, run_id, values, _now()),
            ["INSERT OR REPLACE INTO _pa_cleaned_state VALUES (?,?,?,?,?)",
             [table, key, run_id, _now(), json.dumps(tests or {}, default=str)]],
            ["DELETE FROM _pa_cleaned_claim WHERE table_name=? AND run_id=?", [table, run_id]],
            ["DELETE FROM _pa_cleaned_parts WHERE table_name=?", [table]],
            *([["INSERT INTO _pa_cleaned_parts VALUES (?,?,?)", [table, shape, json.dumps(parts, sort_keys=True)]]]
              if parts is not None else [])]


def may_publish(raw_store, store, table: str, key: str, owner: str, project: Path) -> bool:
    """May this load still put its build of a cleaned table in place? Not when another load has claimed the
    table since (it saw newer raw rows, and its build must not be replaced by an older one), nor, once
    the claim was given up (a step that failed and is tried again), when raw has moved on."""
    held = claims(store).get(table)
    if held:
        return held[1] == owner
    return built_from(raw_store, table, project) == key


def plan(raw_store, cleaned_store, sources: list, project: Path, run_id: str, log=print,
         wait_s: float | None = None, poll_s: float | None = None) -> tuple:
    """Which cleaned tables this run builds: ({source: key} to build, [sources read as kept], why)."""
    build, kept, why = {}, [], {}
    keys = {sid: built_from(raw_store, sid, project) for sid in sources}
    pending = list(sources)
    wait_s = WAIT_S if wait_s is None else wait_s       # read when called: a setting, not a constant
    poll_s = POLL_S if poll_s is None else poll_s
    deadline, taken = time.monotonic() + wait_s, set()
    while pending:
        done = state(cleaned_store)
        waiting = []
        for sid in sorted(pending):
            if waiting:                                 # in one order, and none past one that is waited for: two loads
                waiting.append((sid, ""))               # that each hold what the other waits for would never end
                continue
            key = keys[sid]
            if done.get(sid) == key and cleaned_store.info(sid) is not None:
                kept.append(sid)
                continue
            holder = claim(cleaned_store, sid, key, run_id)
            if holder == run_id and state(cleaned_store).get(sid) == key and cleaned_store.info(sid) is not None:
                # published by another load between the look above and the claim, which was free again by then
                cleaned_store.execute([["DELETE FROM _pa_cleaned_claim WHERE table_name=? AND run_id=?", [sid, run_id]]], ddl=DDL)
                kept.append(sid)
            elif holder == run_id:
                build[sid] = key
                why[sid] = ("not built yet" if sid not in done else "absent from the warehouse"
                            if cleaned_store.info(sid) is None else "its raw table or its declaration changed")
            else:
                waiting.append((sid, holder))
        if not waiting:
            break
        if time.monotonic() > deadline:
            for sid, holder in waiting[:1]:              # the other run never finished: build it here
                if sid in taken:                         # taken over once already, and another load holds it again
                    raise WaitedEnough(f"the cleaned table of {sid} is being built by the load {_who(holder)}, and has not been "
                                       f"finished within {2 * wait_s / 60:g} minutes: this load stops waiting for it")
                taken.add(sid)
                cleaned_store.execute([["DELETE FROM _pa_cleaned_claim WHERE table_name=? AND run_id=?",
                                        [sid, holder]]], ddl=DDL)
            pending = [sid for sid, _ in waiting]
            deadline = time.monotonic() + wait_s
            continue
        log(f"[extract] cleaned.{waiting[0][0]} is being built by run {waiting[0][1]}; waiting for it, "
            f"{max(0, deadline - time.monotonic()) / 60:.0f} more minute(s) at most")
        time.sleep(poll_s)
        pending = [sid for sid, _ in waiting]
    return build, sorted(kept), why
