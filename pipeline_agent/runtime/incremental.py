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
    other row alone. Each period's rows occupy one range of rowids, recorded in
    ``_pa_load_periods``;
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
import os
import pickle
import time
from dataclasses import dataclass, field
from pathlib import Path

import pandas as pd

from . import metadata as M
from .load import BUILD_SUFFIX, TABLE_RE, _cell, sql_type
from .sources import NOT_READY, REMOVED, FileRead

FULL, INCREMENTAL = "full_refresh", "incremental"
ENGINE = "1"                                   # a change to how periods are stored forces a full rebuild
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
            h.update(p.read_bytes())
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
    if not Path(db).exists():
        return out
    import sqlite3
    con = M.connect(db)
    try:
        con.row_factory = sqlite3.Row
        have = {r[0] for r in con.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        if "_pa_load_state" not in have:
            return out
        r = con.execute("SELECT * FROM _pa_load_state WHERE pipeline_id=?", (pid,)).fetchone()
        out["meta"] = dict(r) if r else None
        out["periods"] = {r["period"]: dict(r) for r in con.execute(
            "SELECT * FROM _pa_load_periods WHERE pipeline_id=?", (pid,))}
        out["files"] = {(r["source_id"], r["file"]): dict(r) for r in con.execute(
            "SELECT * FROM _pa_load_files WHERE pipeline_id=?", (pid,))}
        return out
    finally:
        con.close()


def loaded_digests(db: Path, pid: str) -> dict | None:
    """{(source_id, data-root-relative file): content digest} the pipeline's table was last loaded
    from; None when no load is on record. Read-only (the service asks before starting a run)."""
    if not Path(db).exists():
        return None
    from .. import sqlite_read

    def q(con):
        if not con.execute("SELECT 1 FROM sqlite_master WHERE name='_pa_load_files'").fetchone():
            return None
        if not con.execute("SELECT 1 FROM _pa_load_state WHERE pipeline_id=?", (pid,)).fetchone():
            return None
        return {(r[0], r[1].split("#", 1)[0]): r[2] for r in con.execute(
            "SELECT source_id, file, digest FROM _pa_load_files WHERE pipeline_id=?", (pid,))}
    try:
        return sqlite_read.read(db, q, timeout_s=5)
    except Exception:                                        # noqa: BLE001  (cannot tell: treat as not loaded)
        return None


def table_check(con, table: str) -> str:
    """A cheap identity of the destination as a load left it: rows and their rowids."""
    if not con.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name=?", (table,)).fetchone():
        return "absent"
    n, lo, hi, tot = con.execute(f'SELECT COUNT(*), MIN(rowid), MAX(rowid), SUM(rowid) FROM "{table}"').fetchone()
    return json.dumps([n, lo, hi, tot])


def current_check(db: Path, table: str) -> str:
    if not Path(db).exists():
        return "absent"
    con = M.connect(db)
    try:
        return table_check(con, table)
    finally:
        con.close()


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
        return plan
    elif meta.get("table_check") != check_now:
        plan.reason = "the destination table is not as the last load left it"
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
def _columns(frame: pd.DataFrame) -> list:
    return [[str(c), sql_type(frame[c].dtype)] for c in frame.columns]


def fits(frame: pd.DataFrame, columns_json: str | None) -> str:
    """'' when the frame can be added to the table as loaded; else why not (a full rebuild decides)."""
    try:
        want = json.loads(columns_json or "null")
    except ValueError:
        want = None
    if not want:
        return "the table's columns were not recorded"
    have = _columns(frame)
    if [c for c, _ in have] != [c for c, _ in want]:
        return f"the columns changed ({[c for c, _ in have]} instead of {[c for c, _ in want]})"
    for (c, t), (_, w) in zip(have, want):
        if t != w and frame[c].notna().any():
            return f"column {c} would be stored as {t}, the table holds {w}"
    return ""


def _check_names(table: str, cols: list) -> None:
    if not TABLE_RE.match(table or ""):
        raise ValueError(f"not a valid table name: {table!r}")
    bad = [c for c in cols if not TABLE_RE.match(c)]
    if bad:
        raise ValueError(f"column names must be identifiers (letters, digits, _): {bad}")
    if len(set(c.lower() for c in cols)) != len(cols):
        raise ValueError(f"duplicate column names (SQLite ignores case): {cols}")


def _insert(con, table: str, cols: list, frame: pd.DataFrame, first: int) -> tuple:
    """Insert the frame's rows at rowids first.. ; returns (lo, hi) or (None, None) when empty."""
    rows = [(first + i, *(_cell(v) for v in rec)) for i, rec in enumerate(frame.itertuples(index=False, name=None))]
    if not rows:
        return None, None
    names = ", ".join(f'"{c}"' for c in cols)
    con.executemany(f'INSERT INTO "{table}" (rowid, {names}) VALUES ({",".join("?" * (len(cols) + 1))})', rows)
    return first, first + len(rows) - 1


def _file_rows(pid: str, run_id: str, files: dict, at: str, only_periods=None, specs=None) -> list:
    out = []
    for sid, fl in files.items():
        for f in fl:
            if only_periods is not None and not (specs[sid].dated and f.period in only_periods):
                continue
            out.append((pid, sid, f.rel, f.period, "" if f.status in NOT_READY else f.digest, f.status,
                        int(f.rows or 0), run_id, getattr(f, "ready_at", None), at))
    return out


def _state_row(con, pid, table, mode, plan: Plan, columns_json, run_id, at, full: bool) -> None:
    old = con.execute("SELECT request_id, full_run_id, full_at FROM _pa_load_state WHERE pipeline_id=?",
                      (pid,)).fetchone() or (None, None, None)
    con.execute("INSERT OR REPLACE INTO _pa_load_state VALUES (?,?,?,?,?,?,?,?,?,?,?,?)",
                (pid, table, mode, plan.fingerprint, plan.proof, columns_json, table_check(con, table),
                 plan.request_id or old[0], run_id if full else old[1], at if full else old[2], run_id, at))


def _quarantine(con, pid: str, run_id: str, entries: list, at: str, periods=None) -> None:
    if periods is None:
        con.execute("DELETE FROM _pa_quarantine WHERE pipeline_id=?", (pid,))
    else:
        con.executemany("DELETE FROM _pa_quarantine WHERE pipeline_id=? AND period=?", [(pid, p) for p in periods])
    con.executemany("INSERT INTO _pa_quarantine VALUES (?,?,?,?,?,?,?,?,?,?,?)",
                    [(pid, run_id, q["rule_id"], q["rule"], q["reason"], q["source_id"], q["source_file"],
                      q["period"], q["row"], q["original"], at) for q in entries])


def load_full(db: Path, pid: str, run_id: str, table: str, together: pd.DataFrame, parts: dict | None,
              sigs: dict, plan: Plan, files: dict, entries: list, load_time: str | None) -> int:
    """Swap the whole table in. With ``parts`` (the proof held) the rows are written period by
    period, each period in one range of rowids; without, the table built from all files together
    is written as it is. The table, the load state and the quarantine change in one transaction."""
    cols = [str(c) for c in together.columns]
    _check_names(table, cols)
    build = table + BUILD_SUFFIX
    defs = ", ".join(f'"{c}" {sql_type(together[c].dtype)}' for c in cols)
    at = M.utc_now()
    con = M.connect(db)
    try:
        ensure(con)
        ranges = {}
        with con:
            con.execute(f'DROP TABLE IF EXISTS "{build}"')
            con.execute(f'CREATE TABLE "{build}" ({defs})')
            if parts is None:
                _insert(con, build, cols, together, 1)
            else:
                nxt = 1
                for p in sorted(parts):
                    lo, hi = _insert(con, build, cols, parts[p], nxt)
                    ranges[p] = (lo, hi, len(parts[p]))
                    nxt += len(parts[p])
        con.isolation_level = None
        con.execute("BEGIN IMMEDIATE")
        try:
            con.execute(f'DROP TABLE IF EXISTS "{table}"')
            con.execute(f'ALTER TABLE "{build}" RENAME TO "{table}"')
            con.execute("DELETE FROM _pa_load_periods WHERE pipeline_id=?", (pid,))
            con.executemany("INSERT INTO _pa_load_periods VALUES (?,?,?,?,?,?,?,?,?)",
                            [(pid, p, sigs.get(p), lo, hi, n, run_id, at, load_time) for p, (lo, hi, n) in ranges.items()])
            con.execute("DELETE FROM _pa_load_files WHERE pipeline_id=?", (pid,))
            con.executemany("INSERT OR REPLACE INTO _pa_load_files VALUES (?,?,?,?,?,?,?,?,?,?)",
                            _file_rows(pid, run_id, files, at))
            _quarantine(con, pid, run_id, entries, at)
            _state_row(con, pid, table, plan.mode, plan, json.dumps(_columns(together)), run_id, at, True)
            con.execute("COMMIT")
        except Exception:
            con.execute("ROLLBACK")
            raise
        return int(con.execute(f'SELECT COUNT(*) FROM "{table}"').fetchone()[0])
    finally:
        con.close()


class Changed(RuntimeError):
    """The destination or its load state changed between the plan and the load."""


def load_periods(db: Path, pid: str, run_id: str, table: str, parts: dict, sigs: dict, plan: Plan,
                 files: dict, specs: dict, entries: list, load_time: str | None, expect_check: str) -> int:
    """Replace exactly the processed periods' rows, in one transaction with the load state."""
    at = M.utc_now()
    con = M.connect(db)
    try:
        ensure(con)
        con.isolation_level = None
        con.execute("BEGIN IMMEDIATE")
        try:
            if table_check(con, table) != expect_check:
                raise Changed(f"{table} changed while the run was building; nothing was loaded (the next run "
                              "rebuilds it)")
            cols = [r[1] for r in con.execute(f'PRAGMA table_info("{table}")')]
            for p in sorted(parts):
                if [str(c) for c in parts[p].columns] != cols:
                    raise Changed(f"period {p} has other columns than {table}")
                old = con.execute("SELECT rowid_lo, rowid_hi FROM _pa_load_periods WHERE pipeline_id=? AND period=?",
                                  (pid, p)).fetchone()
                if old and old[0] is not None:
                    con.execute(f'DELETE FROM "{table}" WHERE rowid BETWEEN ? AND ?', old)
                nxt = (con.execute(f'SELECT MAX(rowid) FROM "{table}"').fetchone()[0] or 0) + 1
                lo, hi = _insert(con, table, cols, parts[p], nxt)
                con.execute("INSERT OR REPLACE INTO _pa_load_periods VALUES (?,?,?,?,?,?,?,?,?)",
                            (pid, p, sigs.get(p), lo, hi, len(parts[p]), run_id, at, load_time))
                con.execute("DELETE FROM _pa_load_files WHERE pipeline_id=? AND period=?", (pid, p))
            con.executemany("INSERT OR REPLACE INTO _pa_load_files VALUES (?,?,?,?,?,?,?,?,?,?)",
                            _file_rows(pid, run_id, files, at, set(parts), specs))
            _quarantine(con, pid, run_id, entries, at, sorted(parts))
            cj = con.execute("SELECT columns_json FROM _pa_load_state WHERE pipeline_id=?", (pid,)).fetchone()
            _state_row(con, pid, table, plan.mode, plan, cj[0] if cj else None, run_id, at, False)
            con.execute("COMMIT")
        except Exception:
            con.execute("ROLLBACK")
            raise
        return int(con.execute(f'SELECT COUNT(*) FROM "{table}"').fetchone()[0])
    finally:
        con.close()


def note_load(db: Path, pid: str, run_id: str, plan: Plan) -> None:
    """A run that had nothing to load still answers a request and keeps the state current."""
    def w(con):
        con.executescript(DDL)
        if plan.request_id:
            con.execute("UPDATE _pa_load_state SET request_id=? WHERE pipeline_id=?", (plan.request_id, pid))
        con.execute("UPDATE _pa_load_state SET last_run_id=?, last_at=? WHERE pipeline_id=?",
                    (run_id, M.utc_now(), pid))
    M._write(db, w)


# ------------------------------------------------------------------ what a run did (dashboards)
def record_plan(db: Path, pid: str, run_id: str, plan: Plan, files: dict, cache=None) -> None:
    not_ready = sum(f.status in NOT_READY for fl in files.values() for f in fl)

    def w(con):
        con.executescript(DDL)
        con.execute("DELETE FROM _pa_run_periods WHERE pipeline_id=? AND run_id=?", (pid, run_id))
        con.execute("INSERT OR REPLACE INTO _pa_run_plans (pipeline_id, run_id, load_mode, kind, reason, "
                    "periods_processed, periods_skipped, files_new, files_not_ready, parse_hits, parse_misses) "
                    "VALUES (?,?,?,?,?,?,?,?,?,?,?)",
                    (pid, run_id, plan.mode, plan.kind, plan.reason[:500], len(plan.periods), plan.skipped,
                     len(plan.new_files), not_ready, getattr(cache, "hits", None), getattr(cache, "misses", None)))
    M._write(db, w)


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

    def w(con):
        con.executescript(DDL)
        con.executemany("INSERT OR REPLACE INTO _pa_run_periods VALUES (?,?,?,?,?,?,?)",
                        [(pid, run_id, p, "processed", rows.get(p), plan.why.get(p, plan.reason)[:300],
                          ready.get(p)) for p in shown])
        con.execute("UPDATE _pa_run_plans SET newest_ready_at=?, loaded_at=?, seconds_after_ready=? "
                    "WHERE pipeline_id=? AND run_id=?", (newest, at, after, pid, run_id))
    M._write(db, w)
