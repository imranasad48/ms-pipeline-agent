"""Loading what is new: the load state every pipeline keeps, and the incremental load mode.

LOAD STATE (both load modes). After every successful load the runtime records, in the warehouse,
the files the table was built from (``_pa_load_files``: content digest, status, rows, when the file
was ready). The next run compares the files it lists with that record, so every run knows which
files are new or changed since the last successful load (``_pa_run_plans`` and
``_pa_run_periods``: what the run processed and skipped, and how long after a file was ready its
rows were loaded). A failed run records nothing, so the next run sees the same files as new.

INCREMENTAL MODE (``destination.mode: incremental`` in the contract). A period is the label a
dated source's file name states (a day, an hour, an ISO week). The table is the union of what
every period produces when its files are processed ALONE (with every undated source read whole):

  * a run processes only the periods with a ready file that is new or changed (or that lost a
    loaded file to "not ready": the file is left out, exactly as a full rebuild leaves it out),
    replaces exactly those periods' rows in the destination in ONE transaction, and leaves every
    other row alone. A period's rows are found by their content: the storage records the keys of
    the rows each period loaded (runtime/storage/rowkeys.py), so no copy, reordering or rebuild
    of the table can make a load keep a period's old rows or take another period's;
  * a removed file changes nothing by itself: its period is not reprocessed until something else
    asks for it (a changed file of the period, a backfill, a full rebuild);
  * a FULL REBUILD happens on the first load, when the pipeline's code or contract changed, when a
    source that is not dated changed (every period reads it), when the destination table is not as
    the last load left it, and on request (``pa pipelines backfill``). A full rebuild builds the
    table twice, once from all files together and once period by period, and compares the two
    (``compare``): that is the independence proof, repeated on the current data every time. If the
    two differ the table built from all files together is loaded, the difference is recorded, and
    the pipeline keeps rebuilding in full until its code or contract changes or a backfill of
    everything proves it again. Incremental loading is never trusted further than it was proven.

What an incremental run cannot prove equal to a full rebuild, it does not do: ``eligibility``
names the contract features that rule the mode out before any data is read.

VALIDATION in an incremental run (pipeline.py, the validate phase):
  processed periods   not_null, accepted_values, range, format, foreign_key (the table side),
                      columns, and the quarantine bounds: each judges a row (or a file) by itself,
                      and the rows left alone passed the same check under the same contract and
                      code when they were loaded (a change to either forces a full rebuild);
  whole table         unique, row_count and custom: their verdict on a row depends on the other
                      rows, or cannot be known to be row-wise. They run on the table as it will be
                      after the load: the frames built for the periods left alone (kept beside the
                      parse cache, rebuilt from the files when absent) plus the new ones. Sources a
                      check reads (the parent of a foreign key, ``equals_distinct_of``, a custom
                      check's ``sources``) are read whole.
"""
from __future__ import annotations

import collections
import dataclasses
import hashlib
import json
import re
import os
import pickle
import time
from dataclasses import dataclass, field
from pathlib import Path

import pandas as pd

from . import metadata as M
from .load import _cell
from .storage import Changed  # noqa: F401  (raised by a load; named here for callers)
from .storage.local import table_check  # noqa: F401  (the local storage's identity of a table)
from .sources import NOT_READY, REMOVED, FileRead

FULL, INCREMENTAL = "full_refresh", "incremental"
ENGINE = "2"                                   # a change to how periods are stored forces a full rebuild
                                               # (2: periods found by content, not by row number)
WHOLE_TABLE = ("row_count", "unique", "custom")
NAMED = 5                                      # periods named when the proof fails

DDL = """
CREATE TABLE IF NOT EXISTS _pa_load_state (
  pipeline_id TEXT PRIMARY KEY, table_name TEXT, load_mode TEXT, fingerprint TEXT, proof TEXT,
  columns_json TEXT, table_check TEXT, request_id TEXT, full_run_id TEXT, full_at TEXT,
  last_run_id TEXT, last_at TEXT);
CREATE TABLE IF NOT EXISTS _pa_load_periods (
  pipeline_id TEXT NOT NULL, period TEXT NOT NULL, signature TEXT, rowid_lo INTEGER, rowid_hi INTEGER,
  rows INTEGER, run_id TEXT, loaded_at TEXT, load_time TEXT, PRIMARY KEY (pipeline_id, period));
CREATE TABLE IF NOT EXISTS _pa_load_files (
  pipeline_id TEXT NOT NULL, source_id TEXT NOT NULL, file TEXT NOT NULL, period TEXT, digest TEXT,
  status TEXT, rows INTEGER, run_id TEXT, ready_at TEXT, loaded_at TEXT,
  PRIMARY KEY (pipeline_id, source_id, file));
CREATE TABLE IF NOT EXISTS _pa_run_plans (
  pipeline_id TEXT NOT NULL, run_id TEXT NOT NULL, load_mode TEXT, kind TEXT, reason TEXT,
  periods_processed INTEGER, periods_skipped INTEGER, files_new INTEGER, files_not_ready INTEGER,
  newest_ready_at TEXT, loaded_at TEXT, seconds_after_ready REAL, parse_hits INTEGER, parse_misses INTEGER,
  PRIMARY KEY (pipeline_id, run_id));
CREATE TABLE IF NOT EXISTS _pa_run_periods (
  pipeline_id TEXT NOT NULL, run_id TEXT NOT NULL, period TEXT NOT NULL, action TEXT, rows INTEGER,
  reason TEXT, ready_at TEXT, PRIMARY KEY (pipeline_id, run_id, period));
"""
RECORDED_PERIODS = 200                         # periods listed per run (a full rebuild states the count)


def mode_of(raw: dict) -> str:
    return (raw.get("destination") or {}).get("mode", FULL)


def ensure(con) -> None:
    M.ensure(con)
    con.executescript(DDL)


# ------------------------------------------------------------------ what is ruled out beforehand
def eligibility(raw: dict, specs: dict) -> list:
    """Why this contract cannot load incrementally, before any data is read ([] = it may be tested)."""
    out = []
    if not any(s.dated for s in specs.values()):
        out.append("no source is delivered by period (no file name states a day, hour or week): there is "
                   "nothing to load incrementally by")
    for r in raw.get("quarantine") or []:
        if isinstance(r, dict) and r.get("rule") == "orphan":
            out.append(f"quarantine rule {r.get('id')!r} (orphan) judges a row by the rows of other files, "
                       "so a period processed alone cannot be proven to set aside the same rows")
    return out


# ------------------------------------------------------------------ fingerprints and signatures
def fingerprint(pipe, loc) -> str:
    """The pipeline's code (every .py beside its module), its contract file and the shared source
    declarations that contract references: a change to any of them means every period must be built
    again."""
    import inspect
    import yaml
    from ..contracts import shared as SH
    h = hashlib.sha1(ENGINE.encode())
    try:
        text = (Path(loc.contracts) / f"{pipe.id}.yaml").read_bytes()
        h.update(text)
        refs = SH.references(yaml.safe_load(text))
        if refs:
            decls = SH.declarations(loc.contracts)
            h.update(json.dumps([[r, SH.comparable(decls.get(r) or {})] for r in sorted(refs)], sort_keys=True,
                                default=str).encode())
    except (OSError, ValueError, yaml.YAMLError):
        h.update(b"?")
    fn = pipe._transform_fn
    src = inspect.getsourcefile(fn) if fn is not None else None
    if src:
        for p in sorted(Path(src).parent.rglob("*.py")):
            h.update(p.name.encode())
            text = p.read_bytes()
            h.update(text)
            if re.search(rb"\bsources\.today\b", text):    # the table is another one each day
                from ..clock import day_of_run
                h.update(day_of_run(loc).encode())
    return h.hexdigest()


def _sig(fp: str, period, entries: list, whole: list) -> str:
    return hashlib.sha1(json.dumps([fp, period, sorted(entries), sorted(whole)]).encode()).hexdigest()


def signature(fp: str, period: str, files: dict, specs: dict) -> str:
    """What a period's rows were built from: its files as processed, and every undated file."""
    mine, whole = [], []
    for sid, fl in files.items():
        for f in fl:
            ent = [sid, f.rel, "" if f.status in NOT_READY else f.digest, f.status]
            if not specs[sid].dated:
                whole.append(ent)
            elif f.period == period:
                mine.append(ent)
    return _sig(fp, period, mine, whole)


# ------------------------------------------------------------------ the load state
def read_state(db: Path, pid: str) -> dict:
    """{"meta": row or None, "periods": {period: row}, "files": {(source_id, file): row}}"""
    out = {"meta": None, "periods": {}, "files": {}}
    st = M.storage(db)
    if not st.exists():
        return out
    import sqlite3

    def q(con):
        con.row_factory = sqlite3.Row
        have = {r[0] for r in con.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        if "_pa_load_state" not in have:
            return out
        r = con.execute("SELECT * FROM _pa_load_state WHERE pipeline_id=?", (pid,)).fetchone()
        return {"meta": dict(r) if r else None,
                "periods": {r["period"]: dict(r) for r in con.execute(
                    "SELECT * FROM _pa_load_periods WHERE pipeline_id=?", (pid,))},
                "files": {(r["source_id"], r["file"]): dict(r) for r in con.execute(
                    "SELECT * FROM _pa_load_files WHERE pipeline_id=?", (pid,))}}
    try:
        return st.read(q, timeout_s=60)
    except FileNotFoundError:
        return out


def loaded_digests(db: Path, pid: str) -> dict | None:
    """{(source_id, data-root-relative file): content digest} the pipeline's table was last loaded
    from; None when no load is on record. Read-only (the service asks before starting a run)."""
    st = M.storage(db)
    if not st.exists():
        return None

    def q(con):
        if not con.execute("SELECT 1 FROM sqlite_master WHERE name='_pa_load_files'").fetchone():
            return None
        if not con.execute("SELECT 1 FROM _pa_load_state WHERE pipeline_id=?", (pid,)).fetchone():
            return None
        return {(r[0], r[1].split("#", 1)[0]): r[2] for r in con.execute(
            "SELECT source_id, file, digest FROM _pa_load_files WHERE pipeline_id=?", (pid,))}
    try:
        return st.read(q, timeout_s=5)
    except Exception:                                        # noqa: BLE001  (cannot tell: treat as not loaded)
        return None


def current_check(db, table: str) -> str:
    """The identity of the destination as it is now ("absent" when it is not there)."""
    return M.storage(db).identity(table)


def request_of(loc, pid: str) -> dict | None:
    """A reprocessing request a person made (``pa pipelines backfill``): {"id", "periods": [...] | None}."""
    if not loc.requests:
        return None
    try:
        doc = json.loads((Path(loc.requests) / f"{pid}.json").read_text())
    except (OSError, ValueError):
        return None
    return doc if isinstance(doc, dict) and doc.get("id") else None


def write_request(folder: Path, pid: str, periods: list | None, by: str = "") -> dict:
    import datetime as dt
    import secrets
    doc = {"id": f"{dt.datetime.now():%Y%m%dT%H%M%S}_{secrets.token_hex(3)}", "periods": periods,
           "requested_at": dt.datetime.now().isoformat(timespec="seconds"), "by": by}
    Path(folder).mkdir(parents=True, exist_ok=True)
    tmp = Path(folder) / f".{pid}.json.tmp"
    tmp.write_text(json.dumps(doc, indent=1))
    os.replace(tmp, Path(folder) / f"{pid}.json")
    return doc


def mark_started(folder: Path, pid: str, request_id: str, run_id: str) -> None:
    """A run was started for this request: nobody needs to start another for it."""
    f = Path(folder) / f"{pid}.json"
    try:
        doc = json.loads(f.read_text())
    except (OSError, ValueError):
        return
    if not isinstance(doc, dict) or doc.get("id") != request_id:
        return                                              # a newer request replaced it
    doc["started_run"] = run_id
    tmp = Path(folder) / f".{pid}.json.tmp"
    tmp.write_text(json.dumps(doc, indent=1))
    os.replace(tmp, f)


# ------------------------------------------------------------------ the plan of a run
@dataclass
class Plan:
    mode: str                                   # the contract's load mode
    kind: str                                   # full | periods | none | together
    reason: str = ""
    periods: list = field(default_factory=list)          # periods to process (kind periods)
    why: dict = field(default_factory=dict)               # period -> why it is processed
    new_files: list = field(default_factory=list)         # [(source_id, file)] new or changed since the last load
    skipped: int = 0                            # periods left as they are
    request_id: str | None = None
    fingerprint: str = ""
    proof: str = "ok"                           # set by the transform of a full rebuild


def periods_of(files: dict, specs: dict) -> list:
    return sorted({f.period for sid, fl in files.items() if specs[sid].dated for f in fl if f.period is not None})


def unrecorded_periods(state: dict) -> list:
    """Periods whose files the last loads took in, but of which the load record holds no rows (the
    table was loaded with all files together): a load of those periods alone would find nothing to
    take out, and would add their rows a second time (brief T2)."""
    loaded = {r.get("period") for r in state["files"].values()
              if r.get("period") is not None and r.get("status") not in NOT_READY and r.get("status") != REMOVED}
    return sorted(p for p in loaded if p not in state["periods"])


def changed_files(files: dict, state: dict) -> list:
    """[(source_id, FileRead)] ready and new or changed since the last successful load, and files
    that were loaded and are not ready now (their rows leave the table until they are)."""
    out = []
    for sid, fl in files.items():
        for f in fl:
            was = state["files"].get((sid, f.rel))
            if f.status in NOT_READY:
                if was is not None and was["status"] not in NOT_READY:
                    out.append((sid, f))
            elif was is None or was["digest"] != f.digest or was["status"] in NOT_READY:
                out.append((sid, f))
    return out


def make_plan(raw: dict, specs: dict, files: dict, state: dict, fp: str, request: dict | None,
              check_now: str, rewrite: bool = False) -> Plan:
    mode = mode_of(raw)
    changed = changed_files(files, state)
    plan = Plan(mode, "full", fingerprint=fp,
                new_files=[(sid, f.rel) for sid, f in changed if f.status not in NOT_READY])
    meta = state["meta"]
    asked = request if request and (meta is None or meta.get("request_id") != request["id"]) else None
    plan.request_id = asked["id"] if asked else None
    if mode != INCREMENTAL:
        plan.reason = "full rebuild: the contract's load mode"
        return plan
    blocked = eligibility(raw, specs)
    if blocked:
        plan.kind, plan.reason = "together", "all files together: " + blocked[0]
        return plan
    known = periods_of(files, specs)
    if rewrite:
        plan.reason = "a test run on rewritten data"
    elif meta is None or meta.get("load_mode") != INCREMENTAL:
        plan.reason = "first incremental load"
    elif meta.get("fingerprint") != fp:
        plan.reason = "the pipeline's code or contract changed"
    elif asked and not asked.get("periods"):
        plan.reason = "a backfill of every period was requested"
    elif (meta.get("proof") or "ok") != "ok":
        plan.kind, plan.reason = "together", ("all files together: periods were found not to be independent "
                                              f"({meta['proof'][:300]})")
        plan.proof = meta["proof"]           # carried: together until the code or contract changes or a
        return plan                          # backfill of everything proves independence again (a "together"
                                             # load records no period, so a period load after it would add a
                                             # period's rows without taking out the ones it holds)
    elif meta.get("table_check") != check_now:
        plan.reason = "the destination table is not as the last load left it"
    elif unrecorded_periods(state):
        gone = unrecorded_periods(state)
        plan.reason = (f"the table holds no record of the rows of {len(gone)} period(s) loaded before "
                       f"(e.g. {gone[0]}), so a period cannot be replaced alone")
    else:
        whole = [f"{sid} ({f.rel})" for sid, f in changed if not specs[sid].dated]
        if whole:
            plan.reason = f"{whole[0]} changed and every period reads it"
        else:
            why = {}
            for sid, f in changed:
                why.setdefault(f.period, f"{f.rel} " + (
                    "is not ready any more" if f.status in NOT_READY else
                    "is new" if (sid, f.rel) not in state["files"] else "changed"))
            for p in (asked or {}).get("periods") or []:
                if p in known or p in state["periods"]:
                    why.setdefault(p, "backfill requested")
            plan.periods, plan.why = sorted(why), why
            plan.skipped = len(set(known) | set(state["periods"])) - len(plan.periods)
            plan.kind = "periods" if plan.periods else "none"
            plan.reason = (f"{len(plan.periods)} period(s) with new or changed files" if plan.periods
                           else "no file is new or changed since the last load")
            return plan
    plan.periods = known
    return plan


# ------------------------------------------------------------------ the independence proof
def _rows(frame: pd.DataFrame) -> collections.Counter:
    return collections.Counter(tuple(_cell(v) for v in rec) for rec in frame.itertuples(index=False, name=None))


def compare(together: pd.DataFrame, parts: dict) -> dict:
    """Is the table built from all files together the union of the tables built period by period?
    {"ok", "message", "periods": [periods whose rows differ], "only_together": n, "only_alone": n}"""
    cols = [str(c) for c in together.columns]
    wrong = sorted(p for p, fr in parts.items() if [str(c) for c in fr.columns] != cols)
    if wrong:
        return {"ok": False, "periods": wrong[:NAMED], "only_together": 0, "only_alone": 0,
                "message": f"{len(wrong)} period(s) processed alone return other columns than all files "
                           f"together (e.g. {wrong[0]})"}
    whole = _rows(together)
    left = collections.Counter(whole)
    surplus: dict = {}
    for p in sorted(parts):
        for row, n in _rows(parts[p]).items():
            have = left.get(row, 0)
            if have >= n:
                left[row] = have - n
            else:
                left[row] = 0
                surplus[p] = surplus.get(p, 0) + n - have
    missing = sum(left.values())
    if not surplus and not missing:
        return {"ok": True, "periods": [], "only_together": 0, "only_alone": 0,
                "message": f"{len(parts)} period(s): every period processed alone gives exactly its rows of "
                           f"the table built from all files together ({len(together)} row(s))"}
    bits = []
    if surplus:
        bits.append(f"{sum(surplus.values())} row(s) appear only when a period is processed alone "
                    f"({len(surplus)} period(s), e.g. {', '.join(sorted(surplus)[:NAMED])})")
    if missing:
        eg = next(row for row, n in left.items() if n)
        bits.append(f"{missing} row(s) appear only when all periods are processed together "
                    f"(e.g. {str(dict(zip(cols, eg)))[:200]})")
    return {"ok": False, "periods": sorted(surplus)[:NAMED], "only_together": missing,
            "only_alone": sum(surplus.values()), "message": "; ".join(bits)}


def differing_periods(build, files: dict, specs: dict, together: pd.DataFrame, parts: dict,
                      limit: int = NAMED) -> list:
    """Name periods whose rows differ when nothing was produced alone that is not in the whole
    (rows exist only together): a period's rows within the whole are the whole minus the table
    built without it. Tried on a few periods spread over the history (each costs one build)."""
    labels = sorted(parts)
    if not labels:
        return []
    picks = sorted({labels[int(i * (len(labels) - 1) / max(limit * 2 - 1, 1))] for i in range(limit * 2)})
    whole, out = _rows(together), []
    for p in picks:
        rest = {sid: [f for f in fl if not (specs[sid].dated and f.period == p)] for sid, fl in files.items()}
        try:
            within = whole - _rows(build(rest)[0])
        except Exception:                                    # noqa: BLE001  (cannot be built without it: it differs)
            out.append(p)
            continue
        if within != _rows(parts[p]):
            out.append(p)
        if len(out) >= limit:
            break
    return out


# ------------------------------------------------------------------ built periods kept between runs
def part_path(loc, pid: str, sig: str, load_time: str | None) -> Path | None:
    if not loc.cache:
        return None
    name = hashlib.sha1(f"{sig}|{load_time or ''}".encode()).hexdigest()
    return Path(loc.cache) / "periods" / pid / f"{name}.pkl"


def save_part(loc, pid: str, sig: str, load_time, frame: pd.DataFrame) -> None:
    p = part_path(loc, pid, sig, load_time)
    if p is None:
        return
    try:
        p.parent.mkdir(parents=True, exist_ok=True)
        tmp = p.with_name(f".{p.name}.{os.getpid()}.{time.monotonic_ns()}.tmp")
        with open(tmp, "wb") as fh:
            pickle.dump(frame, fh, protocol=pickle.HIGHEST_PROTOCOL)
        os.replace(tmp, p)
    except OSError:
        pass


def load_part(loc, pid: str, sig: str, load_time) -> pd.DataFrame | None:
    p = part_path(loc, pid, sig, load_time)
    if p is None:
        return None
    try:
        with open(p, "rb") as fh:
            frame = pickle.load(fh)
        os.utime(p, None)
    except Exception:                                        # noqa: BLE001  (absent or damaged: build it again)
        return None
    return frame if isinstance(frame, pd.DataFrame) else None


# ------------------------------------------------------------------ files not loaded by this run
def defer(sid: str, f: FileRead, state: dict) -> FileRead:
    """A file left as it was loaded: listed with the status and rows the last load recorded."""
    was = state["files"].get((sid, f.rel)) or {}
    return dataclasses.replace(f, status=was.get("status") or f.status, rows=int(was.get("rows") or 0),
                               deferred=True, records=[], corrupt=[], quarantined=[])


def removed_files(specs: dict, files: dict, state: dict, plan: "Plan") -> dict:
    """source_id -> [FileRead] of the files the table was loaded from that are gone from the data
    root, in periods this run leaves alone: their rows stay loaded, so the run still counts them."""
    listed = {(sid, f.rel) for sid, fl in files.items() for f in fl}
    out: dict = {}
    for (sid, rel), was in sorted(state["files"].items()):
        if (sid, rel) in listed or sid not in specs or not specs[sid].dated:
            continue
        if was["period"] in plan.periods or was["status"] in NOT_READY:
            continue
        out.setdefault(sid, []).append(FileRead(
            rel, was["period"], REMOVED, "no longer in the data root; its rows stay loaded until its period is "
            "reprocessed", rows=int(was["rows"] or 0), digest=was["digest"] or "", deferred=True))
    return out


def has_removed(files: dict) -> bool:
    return any(f.status == REMOVED for fl in files.values() for f in fl)


def materialise(raw: dict, specs: dict, files: dict, sid: str, loc, tokens, cache, drop_removed: bool = False) -> None:
    """Load the files of a source this run left alone (a check reads the whole source): parsed (or
    taken from the parse cache) and passed through the contract's quarantine rules, in place. A
    removed file is read from the parse cache if its parsed content is still there (the cache is
    kept by content); otherwise no read sees it. A full rebuild drops removed files."""
    from . import cache as PC
    from . import quarantine as Q
    from .sources import parse_file
    if drop_removed:
        files[sid] = [f for f in files.get(sid, []) if f.status != REMOVED]
    spec, todo = specs[sid], [f for f in files.get(sid, []) if f.deferred]
    for f in todo:
        if f.status == REMOVED:
            hit = cache.get(PC.settings_key(spec, tokens), f.digest) if cache is not None and f.digest else None
            f.deferred = False
            if hit is not None:
                for k in ("status", "detail", "rows", "size", "columns", "records", "corrupt", "rows_as_read"):
                    setattr(f, k, hit[k])
            continue
        rel = f.rel.split("#", 1)[0]
        got = parse_file(spec, loc.data_root, rel, f.period, tokens, cache)
        for k in ("status", "detail", "rows", "size", "columns", "records", "corrupt", "rows_as_read", "digest"):
            setattr(f, k, getattr(got, k))
        f.deferred = False
    if todo:
        Q.apply(raw, specs, {sid: todo}, tokens)            # the rules of this source, on these files only


# ------------------------------------------------------------------ writing
def _columns(frame: pd.DataFrame, db=None, load_time_column: str | None = None) -> list:
    """[[column, type]] the frame would be stored with in the storage at ``db`` (the local types
    when no storage is named)."""
    from .storage import types as T
    if db is None:
        return [[c, T.LOCAL[k]] for c, k in T.kinds(frame, load_time_column)]
    return M.storage(db).column_types(frame, load_time_column)


def fits(frame: pd.DataFrame, columns_json: str | None, db=None, load_time_column: str | None = None) -> str:
    """'' when the frame can be added to the table as loaded; else why not (a full rebuild decides)."""
    try:
        want = json.loads(columns_json or "null")
    except ValueError:
        want = None
    if not want:
        return "the table's columns were not recorded"
    have = _columns(frame, db, load_time_column)
    if [c for c, _ in have] != [c for c, _ in want]:
        return f"the columns changed ({[c for c, _ in have]} instead of {[c for c, _ in want]})"
    for (c, t), (_, w) in zip(have, want):
        if t != w and frame[c].notna().any():
            return f"column {c} would be stored as {t}, the table holds {w}"
    return ""


def _file_rows(pid: str, run_id: str, files: dict, at: str, only_periods=None, specs=None) -> list:
    out = []
    for sid, fl in files.items():
        for f in fl:
            if only_periods is not None and not (specs[sid].dated and f.period in only_periods):
                continue
            out.append((pid, sid, f.rel, f.period, "" if f.status in NOT_READY else f.digest, f.status,
                        int(f.rows or 0), run_id, getattr(f, "ready_at", None), at))
    return out


def _state_statement(pid, table, mode, plan: Plan, columns_json, run_id, at, full: bool) -> list:
    """The load state row; the table's identity is filled in by the writer (storage ``CHECK``)."""
    from .storage import CHECK
    old = "(SELECT {} FROM _pa_load_state WHERE pipeline_id=?)"
    cols = "?" if full else old.format("columns_json")
    frun = "?" if full else old.format("full_run_id")
    fat = "?" if full else old.format("full_at")
    sql = (f"INSERT OR REPLACE INTO _pa_load_state VALUES (?,?,?,?,?,{cols},?,COALESCE(?, {old.format('request_id')}),"
           f"{frun},{fat},?,?)")
    params = [pid, table, mode, plan.fingerprint, plan.proof]
    params += [columns_json] if full else [pid]
    params += [CHECK, plan.request_id, pid]
    params += [run_id, at] if full else [pid, pid]
    params += [run_id, at]
    return [sql, params]


def _quarantine(pid: str, run_id: str, entries: list, at: str, periods=None) -> list:
    st = ([["DELETE FROM _pa_quarantine WHERE pipeline_id=?", [pid]]] if periods is None else
          [["DELETE FROM _pa_quarantine WHERE pipeline_id=? AND period=?", [[pid, p] for p in periods], "many"]])
    st.append(["INSERT INTO _pa_quarantine VALUES (?,?,?,?,?,?,?,?,?,?,?)",
               [[pid, run_id, q["rule_id"], q["rule"], q["reason"], q["source_id"], q["source_file"],
                 q["period"], q["row"], q["original"], at] for q in entries], "many"])
    return st


def load_full(db, pid: str, run_id: str, table: str, together: pd.DataFrame, parts: dict | None,
              sigs: dict, plan: Plan, files: dict, entries: list, load_time: str | None,
              load_time_column: str | None = None) -> int:
    """Swap the whole table in, through the storage at ``db``. With ``parts`` (the proof held) the
    storage records which rows each period holds; without, the table built from all files
    together is stored as it is. The load state and the quarantine are written with the table: in
    the same transaction where the storage can (``atomic_run_record``), right after the load where
    it cannot."""
    st = M.storage(db)
    record = full_record(pid, run_id, table, _columns(together, st, load_time_column), parts, sigs, plan, files, entries,
                         load_time)
    st.execute([], ddl=M.DDL + DDL)
    return st.replace_table(table, together, record, parts, load_time_column)


def full_record(pid: str, run_id: str, table: str, columns: list, parts, sigs: dict, plan: Plan, files: dict,
                entries: list, load_time: str | None) -> list:
    """The statements that record a load after which the table holds all the files (written with the table).
    ``columns``: [[name, stored type]]."""
    at = M.utc_now()
    columns_json = json.dumps(columns)
    record = [["DELETE FROM _pa_load_periods WHERE pipeline_id=?", [pid]],
              ["INSERT INTO _pa_load_periods VALUES (?,?,?,?,?,?,?,?,?)",
               [[pid, p, sigs.get(p), None, None, len(fr), run_id, at, load_time] for p, fr in sorted((parts or {}).items())],
               "many"],
              ["DELETE FROM _pa_load_files WHERE pipeline_id=?", [pid]],
              ["INSERT OR REPLACE INTO _pa_load_files VALUES (?,?,?,?,?,?,?,?,?,?)",
               [list(r) for r in _file_rows(pid, run_id, files, at)], "many"]]
    if entries is not None:                                    # None: the caller keeps them itself (dbt/aside.py)
        record += _quarantine(pid, run_id, entries, at)
    record.append(_state_statement(pid, table, plan.mode, plan, columns_json, run_id, at, True))
    return record


def load_periods(db, pid: str, run_id: str, table: str, parts: dict, sigs: dict, plan: Plan,
                 files: dict, specs: dict, entries: list, load_time: str | None, expect_check: str,
                 load_time_column: str | None = None) -> int:
    """Replace exactly the processed periods' rows (found by their content), through the storage
    at ``db``, with the load state. ``Changed`` when the table is not as the plan saw it."""
    st = M.storage(db)
    record = periods_record(pid, run_id, table, parts, sigs, plan, files, specs, entries, load_time, sorted(parts))
    st.execute([], ddl=M.DDL + DDL)
    return st.replace_periods(table, parts, expect_check, record, load_time_column)


def periods_record(pid: str, run_id: str, table: str, parts: dict, sigs: dict, plan: Plan, files: dict, specs: dict,
                   entries: list, load_time: str | None, periods: list, columns_json: str | None = None) -> list:
    """The statements that record a load of some periods (written with the table). ``parts``: {period: its rows}
    of those the table holds now; one of ``periods`` that is not among them left it. ``columns_json``: the
    table's columns, when the load gave it new ones."""
    at = M.utc_now()
    left = [p for p in periods if p not in parts]
    record = [["INSERT OR REPLACE INTO _pa_load_periods VALUES (?,?,?,?,?,?,?,?,?)",
               [[pid, p, sigs.get(p), None, None, len(fr), run_id, at, load_time] for p, fr in sorted(parts.items())],
               "many"],
              ["DELETE FROM _pa_load_periods WHERE pipeline_id=? AND period=?", [[pid, p] for p in left], "many"],
              ["DELETE FROM _pa_load_files WHERE pipeline_id=? AND period=?", [[pid, p] for p in periods], "many"],
              ["INSERT OR REPLACE INTO _pa_load_files VALUES (?,?,?,?,?,?,?,?,?,?)",
               [list(r) for r in _file_rows(pid, run_id, files, at, set(periods), specs)], "many"]]
    record += _quarantine(pid, run_id, entries, at, periods)
    record.append(_state_statement(pid, table, plan.mode, plan, None, run_id, at, False))
    if columns_json is not None:
        record.append(["UPDATE _pa_load_state SET columns_json=? WHERE pipeline_id=?", [columns_json, pid]])
    return record


def note_load(db: Path, pid: str, run_id: str, plan: Plan) -> None:
    """A run that had nothing to load still answers a request and keeps the state current."""
    st = []
    if plan.request_id:
        st.append(["UPDATE _pa_load_state SET request_id=? WHERE pipeline_id=?", [plan.request_id, pid]])
    st.append(["UPDATE _pa_load_state SET last_run_id=?, last_at=? WHERE pipeline_id=?", [run_id, M.utc_now(), pid]])
    M.storage(db).execute(st, ddl=M.DDL + DDL)


# ------------------------------------------------------------------ what a run did (dashboards)
def record_plan(db: Path, pid: str, run_id: str, plan: Plan, files: dict, cache=None) -> None:
    not_ready = sum(f.status in NOT_READY for fl in files.values() for f in fl)
    M.storage(db).execute([
        ["DELETE FROM _pa_run_periods WHERE pipeline_id=? AND run_id=?", [pid, run_id]],
        ["INSERT OR REPLACE INTO _pa_run_plans (pipeline_id, run_id, load_mode, kind, reason, "
         "periods_processed, periods_skipped, files_new, files_not_ready, parse_hits, parse_misses) "
         "VALUES (?,?,?,?,?,?,?,?,?,?,?)",
         [pid, run_id, plan.mode, plan.kind, plan.reason[:500], len(plan.periods), plan.skipped,
          len(plan.new_files), not_ready, getattr(cache, "hits", None), getattr(cache, "misses", None)]]],
        ddl=M.DDL + DDL)


def record_done(db: Path, pid: str, run_id: str, plan: Plan, files: dict, specs: dict, rows: dict) -> None:
    """After the load: the periods processed (rows each), and how long after the newest new file
    was ready its rows were in the table."""
    import datetime as dt
    new = set(plan.new_files)
    ready = {}
    for sid, fl in files.items():
        for f in fl:
            if (sid, f.rel) in new and getattr(f, "ready_at", None):
                ready[f.period] = max(ready.get(f.period) or "", f.ready_at)
    newest = max(ready.values(), default=None)
    at = M.utc_now()
    after = None
    if newest:
        try:
            after = round((dt.datetime.fromisoformat(at) - dt.datetime.fromisoformat(newest)).total_seconds(), 1)
        except ValueError:
            after = None
    shown = sorted(plan.periods)[-RECORDED_PERIODS:]
    M.storage(db).execute([
        ["INSERT OR REPLACE INTO _pa_run_periods VALUES (?,?,?,?,?,?,?)",
         [[pid, run_id, p, "processed", rows.get(p), plan.why.get(p, plan.reason)[:300], ready.get(p)] for p in shown],
         "many"],
        ["UPDATE _pa_run_plans SET newest_ready_at=?, loaded_at=?, seconds_after_ready=? "
         "WHERE pipeline_id=? AND run_id=?", [newest, at, after, pid, run_id]]], ddl=M.DDL + DDL)
