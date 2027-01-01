"""What the four Health pages show, read from what the workspace already records.

    contracts/            sources, schedules, delivery kinds, destinations, versions, change logs
    the data root         which files are there, their size and arrival time (listing only: a file
                          is never opened here)
    learned/              the normal band of rows per file
    warehouse             _pa_runs, _pa_run_files, _pa_check_results, _pa_run_quarantine,
                          _pa_quarantine, _pa_table_states and the destination tables (aggregates
                          in SQL, never a table in memory)
    state/incidents.db    incidents and their events (read-only)
    state/internal/holds.json   the loads held now
    proposals/            the healing record

Two clocks. Anything about the data (which period is due, late or missing) is judged against the
workspace clock, which may be a replayed time; anything about what the platform did (runs,
incidents, queries) happened on the wall clock. Every loader says which one it used.

Reads are cached for a few seconds and keyed on the files they come from, so a page that is
reloaded or auto-refreshed does not repeat them.
"""
from __future__ import annotations

from ..dashboard.ui.words import count as _count

import datetime as dt
import json
import os
import shutil
import sqlite3
import threading
import time
from dataclasses import dataclass, field
from pathlib import Path

from .data import Paths, load_audit, load_holds, read_manifest

TTL_S = 15.0
RANGES = (("7", "7 days"), ("30", "30 days"), ("90", "90 days"), ("all", "all"))
DEFAULT_RANGE = "30"
# arrival states, worst first (the colour of a cell that stands for several files is the worst)
MISSING, INCOMPLETE, LATE, ARRIVING, ON_TIME, NOT_DUE = "missing", "incomplete", "late", "still arriving", "on time", "not due"
ARRIVAL_ORDER = (MISSING, INCOMPLETE, LATE, ARRIVING, ON_TIME, NOT_DUE)
INCOMPLETE_CHECKS = ("freshness.incomplete_file", "freshness.empty_file", "freshness.truncated_file", "freshness.unreadable_file")
METADATA_PREFIX = "_pa_"

_cache: dict = {}
_cache_lock = threading.Lock()


def cached(key: tuple, fn, ttl: float = TTL_S):
    now = time.monotonic()
    with _cache_lock:
        hit = _cache.get(key)
        if hit and now - hit[0] < ttl:
            return hit[1]
    value = fn()
    with _cache_lock:
        if len(_cache) > 400:
            _cache.clear()
        _cache[key] = (time.monotonic(), value)          # from when it is known: an answer that took long is not old at once
    return value


GENERATION = [0]                   # bumped by clear_cache: a gathering begun before it is not kept


def clear_cache() -> None:
    with _cache_lock:
        _cache.clear()
        GENERATION[0] += 1


def _stat_key(p) -> tuple:
    try:
        st = Path(p).stat()
        return (str(p), st.st_size, st.st_mtime_ns)
    except OSError:
        return (str(p), None, None)


# ---------------------------------------------------------------- scope: filters, range, clocks
@dataclass
class Scope:
    pipeline: str = ""
    source: str = ""
    range: str = DEFAULT_RANGE
    clock_now: dt.datetime = field(default_factory=lambda: dt.datetime.now().replace(microsecond=0))
    replay: bool = False
    wall_now: dt.datetime = field(default_factory=lambda: dt.datetime.now().replace(microsecond=0))

    @property
    def days(self) -> int | None:
        return None if self.range == "all" else int(self.range)

    def data_from(self) -> dt.date | None:
        """First source-period day in range (workspace clock)."""
        return None if self.days is None else self.clock_now.date() - dt.timedelta(days=self.days - 1)

    def wall_from(self) -> str:
        """First wall-clock instant in range, as the local ISO text the state store writes."""
        return "" if self.days is None else (self.wall_now - dt.timedelta(days=self.days)).isoformat(timespec="seconds")

    def wall_from_utc(self) -> str:
        """The same instant as the UTC ISO text the runtime writes into the warehouse."""
        if self.days is None:
            return ""
        t = self.wall_now.astimezone(dt.timezone.utc) - dt.timedelta(days=self.days)
        return t.replace(microsecond=0).isoformat()

    def params(self, **over) -> dict:
        p = {"pipeline": self.pipeline, "source": self.source,
             "range": self.range if self.range != DEFAULT_RANGE else ""}
        p.update(over)
        return {k: v for k, v in p.items() if v}


def scope_of(paths: Paths, query: dict, now: dt.datetime | None = None) -> Scope:
    def one(k):
        v = query.get(k)
        return str((v[0] if v else "") if isinstance(v, list) else (v or "")).strip()
    rng = one("range")
    if rng not in {k for k, _ in RANGES}:
        rng = DEFAULT_RANGE
    wall = (now or dt.datetime.now()).replace(microsecond=0)
    clock_now, replay = wall, False
    if paths.root is not None:
        from .. import clock as CK
        try:
            ck = CK.load(paths.root)
            clock_now, replay = ck.now(), ck.replay
        except Exception:
            pass
    return Scope(one("pipeline"), one("source"), rng, clock_now, replay, wall)


# ---------------------------------------------------------------- contracts
@dataclass
class Model:
    """The contracts as the pages need them."""
    manifests: list = field(default_factory=list)
    specs: dict = field(default_factory=dict)             # source id -> SourceSpec
    readers: dict = field(default_factory=dict)           # source id -> [pipeline id]
    raw: dict = field(default_factory=dict)               # pipeline id -> contract as a mapping
    config: dict = field(default_factory=dict)            # detection config (tolerances, learned values)
    error: str = ""

    @property
    def pipelines(self) -> list:
        return sorted(self.raw)

    def sources_in(self, scope: Scope) -> list:
        out = []
        for sid in sorted(self.specs):
            if scope.source and sid != scope.source:
                continue
            if scope.pipeline and scope.pipeline not in self.readers.get(sid, []):
                continue
            out.append(sid)
        return out

    def pipelines_in(self, scope: Scope) -> list:
        out = []
        for pid in self.pipelines:
            if scope.pipeline and pid != scope.pipeline:
                continue
            if scope.source and scope.source not in [s.get("id") for s in self.raw[pid].get("sources") or []]:
                continue
            out.append(pid)
        return out


def load_model(paths: Paths) -> Model:
    def build() -> Model:
        m = Model()
        for p in sorted(Path(paths.manifests).glob("*.yaml")):
            raw = read_manifest(p)
            if raw:
                m.raw[str(raw["pipeline_id"])] = raw
        try:
            from ..detection import config as C
            from ..detection.manifest import load_manifests, sources_by_id
            base = Path(paths.manifests).parent
            m.config = C.load_config(learned=paths.learned or base / "learned",
                                     thresholds=paths.thresholds or base / "thresholds.yaml", workspace=False)
            m.manifests = load_manifests(paths.manifests)
            m.specs = dict(sources_by_id(m.manifests))
            for man in m.manifests:
                for s in man.sources:
                    m.readers.setdefault(s.source_id, []).append(man.pipeline_id)
        except Exception as ex:                       # contracts or thresholds that do not load
            m.error = f"{type(ex).__name__}: {ex}"
        return m
    from ..contracts import shared as SH
    key = ("model", tuple(_stat_key(p) for p in [*sorted(Path(paths.manifests).glob("*.yaml")),
                                                 *(q for q in [SH.path(paths.manifests)] if q.is_file())]),
           str(paths.learned), str(paths.thresholds))
    return cached(key, build)


# ---------------------------------------------------------------- warehouse reads
def _warehouse(paths: Paths, fn, default, tables=()):
    """fn(connection) on the last committed state of the workspace's storage (the run record, and
    the destination tables named in ``tables``); `default` when there is none or it cannot be read
    right now. The storage layer is the only thing that opens it."""
    from ..runtime import storage as ST
    try:
        if not ST.exists(paths.warehouse):
            return default
        return ST.read(paths.warehouse, fn, tables=tables, timeout_s=5)
    except (ST.StorageUnavailable, sqlite3.Error, FileNotFoundError):
        return default


def _wh_key(paths: Paths) -> tuple:
    from ..runtime import storage as ST
    return ST.open_storage(paths.warehouse).change_key()


def _tables(con) -> set:
    return {r[0] for r in con.execute("SELECT name FROM sqlite_master WHERE type='table'")}


def _rows(con, sql: str, args=()) -> list:
    cur = con.execute(sql, args)
    cols = [d[0] for d in cur.description]
    return [dict(zip(cols, r)) for r in cur]


def _seconds(a, b) -> float | None:
    try:
        return (dt.datetime.fromisoformat(str(b)) - dt.datetime.fromisoformat(str(a))).total_seconds()
    except (TypeError, ValueError):
        return None


# ---------------------------------------------------------------- 1. ingestion
def arrivals(paths: Paths) -> tuple:
    """When something last came into, or went out of, the data folder and the folders two levels into it: a file
    that arrives changes the time of its folder. A few stats, no listing of the files' own."""
    data = getattr(paths, "data_root", None)
    out, level = [], [str(data)] if data else []
    for depth in range(3):
        below: list = []
        for d in level:
            try:
                out.append((d, os.stat(d).st_mtime_ns))
                if depth < 2:
                    with os.scandir(d) as it:
                        below += sorted(e.path for e in it if e.is_dir())
            except OSError:
                pass
        level = below
    return tuple(out)


def source_files(paths: Paths, spec) -> list:
    """[(rel, FilePeriod | None, bytes, arrived)] of the files of one source present in the data
    root, by listing only. `arrived` is the file's modification time (naive local), which is what
    the freshness check judges."""
    if paths.data_root is None:
        return []

    def build():
        from ..contracts import periods as P
        from ..workspace import is_restricted
        root = Path(paths.data_root)
        if spec.dated:
            found = P.files(spec, root, paths.restricted)
        else:
            rel = P.relative(spec.path_pattern)
            found = [(rel, None)] if (root / rel).is_file() and not is_restricted(rel, paths.restricted) else []
        out = []
        for rel, per in found:
            try:
                st = (root / rel).stat()
            except OSError:
                continue
            out.append((rel, per, st.st_size, dt.datetime.fromtimestamp(st.st_mtime).replace(microsecond=0)))
        return out
    return cached(("files", str(paths.data_root), spec.fingerprint, tuple(paths.restricted), arrivals(paths)), build, ttl=3)


def _tolerance(model: Model, spec) -> dt.timedelta:
    from ..detection.config import source_config
    if spec.lateness_tolerance_hours is not None:
        return dt.timedelta(hours=spec.lateness_tolerance_hours)
    try:
        return dt.timedelta(hours=source_config(model.config, spec.source_id)["freshness"]["late_tolerance_hours"])
    except Exception:
        return dt.timedelta(0)


def schedule_text(spec) -> str:
    from .. import rhythm as R
    from ..contracts import periods as P
    if spec.cadence == "static":
        return "one file, no schedule" if not spec.rhythm else R.ARRIVES[spec.rhythm]
    days = ("Monday", "Tuesday", "Wednesday", "Thursday", "Friday", "Saturday", "Sunday")
    text = {"hourly": "every hour", "daily": "every day", "irregular": R.ARRIVES[spec.rhythm] if spec.rhythm else "irregular", **{c: R.ARRIVES[c] for c in P.LONG}}.get(spec.cadence, spec.cadence)
    if spec.cadence == "weekly":
        text = "weekly" + (f", {days[spec.weekday]}" if spec.weekday is not None else "")
    if spec.available_after_hours is not None:
        text += (f", due {spec.available_after_hours / 24:,.0f} days after the {P.SPAN[spec.cadence]} begins" if spec.cadence in P.LONG else
                 f", due {spec.available_after_hours:g} h after the period starts")
    if spec.cadence == "irregular" and spec.max_silence_days:
        text += f", at most {_count(spec.max_silence_days, 'day')} of silence"
    return text


def not_ready(paths: Paths, model: Model) -> dict:
    """{rel: {"state", "reason", "since"}} of the files that are present but not ready to be read
    (pipeline_agent/readiness.py), judged now."""
    def build():
        from .. import clock as CK
        from .. import readiness as R
        from .. import workspace as W
        if paths.root is None or paths.data_root is None:
            return {}
        try:
            ws = W.load(paths.root)
            gate = R.Gate.for_workspace(ws, clock_now=CK.load(ws.root).now())
            return {rel: r.to_doc() for rel, (_, r) in R.assess_all(model.specs, gate, paths.restricted).items()}
        except Exception:                     # noqa: BLE001  (a page never fails on this)
            return {}
    return cached(("not_ready", str(paths.root)), build, ttl=3)


def source_slots(paths: Paths, model: Model, spec, scope: Scope, incidents: dict, holds: set) -> list:
    """Every file the schedule expects from one source in the range, with its state at the
    workspace clock: [{rel, period, day, hour, state, arrived, due, bytes, held, why}].
    A scheduled source has a slot per expected file from its first file
    on; an irregular or static source has the files that are there."""
    from ..contracts import periods as PER
    from ..detection import schedule as SC
    from ..detection.watch import period_key
    files = {rel: (per, size, at) for rel, per, size, at in source_files(paths, spec)}
    now, tol = scope.clock_now, _tolerance(model, spec)
    lo = scope.data_from()
    today = now.date()
    out = []

    waiting = not_ready(paths, model)

    long_ = spec.cadence in PER.LONG

    def state_of(slot, present):
        w = waiting.get(slot.rel.split("#", 1)[0]) if present is not None else None
        if w is not None:                     # there, but not ready to be read yet
            return INCOMPLETE if w["state"] == "incomplete" else ARRIVING
        if present is None:
            if slot.available_at is None:
                return MISSING if not spec.dated else ARRIVING
            if slot.start is not None and now < slot.start:
                return NOT_DUE
            if long_ and now.date() < slot.available_at.date():
                return NOT_DUE                # a month, a quarter or a year is under way: nobody waits for its file yet
            return MISSING if now >= slot.available_at + tol else ARRIVING
        arrived = present[2]
        if scope.replay and slot.available_at is not None and arrived > now and now < slot.available_at + tol:
            return ARRIVING                   # the replayed day has not come to it yet: neither expected nor on time
        if slot.available_at is None or (scope.replay and arrived > now):
            return ON_TIME                    # no schedule, or written after the replayed time: no arrival to judge
        return LATE if arrived - slot.available_at > tol else ON_TIME

    def add(slot, day):
        rel = slot.rel.split("#", 1)[0]
        present = files.get(rel)
        period = period_key(spec, day) if day is not None else "-"
        st = state_of(slot, present)
        inc = incidents.get((spec.source_id, period), [])
        why = [i["check_id"] for i in inc]
        if present is not None and any(c.startswith(INCOMPLETE_CHECKS) for c in why):    # an unusual count is no lateness
            st = INCOMPLETE
        if long_ and day is not None:         # shown on the day it came, or is due: not on the first day of its month or year
            day = (present[2] if present is not None else slot.available_at).date()
        out.append({"rel": rel, "ref": slot.rel, "period": period, "day": day, "hour": slot.start.hour if (
            slot.start is not None and spec.cadence == "hourly") else None,
            "state": st, "arrived": present[2] if present else None, "due": slot.available_at,
            "bytes": present[1] if present else None, "held": (spec.source_id, period) in holds, "why": why,
            "note": waiting[rel]["reason"] if rel in waiting and present is not None else ""})

    if not spec.dated:
        for slot in SC.expected_files(spec, today, paths.data_root or Path("."), cache={}):
            add(slot, None)
        return out
    days = sorted({d for _, per, _, _ in source_files(paths, spec) if per is not None
                   and (d := SC.due_date(spec, per)) is not None})
    if not days:
        return out
    listing = {("listing", spec.fingerprint, str(paths.data_root)): [(rel, per) for rel, per, _, _ in
                                                                    source_files(paths, spec)]}
    if spec.cadence == "irregular":
        for day in days:
            if day <= today and (lo is None or day >= lo):
                for slot in SC.expected_files(spec, day, paths.data_root, cache=listing):
                    add(slot, day)
        return out
    back = dt.timedelta(days=(spec.available_after_hours or 0) // 24 + PER.LONGEST[PER.SPAN[spec.cadence]]) if long_ else dt.timedelta(0)
    day = max(days[0], lo - back) if lo is not None else days[0]
    while day <= today:
        for slot in SC.expected_files(spec, day, paths.data_root, cache=listing):
            if slot.start is None or slot.start <= now:
                add(slot, day)
        day += dt.timedelta(days=1)
    if long_ and lo is not None:              # the range is one of days on which files come; the newest delivery is always shown
        kept = [x for x in out if x["day"] >= lo or x["state"] in (MISSING, INCOMPLETE)]
        out = kept if any(x["state"] != NOT_DUE for x in kept) else [x for x in out if x["state"] != NOT_DUE][-1:] + kept
    return out


def _seen_now(paths: Paths, spec) -> int:
    return hash(tuple((rel, size, at) for rel, _, size, at in source_files(paths, spec)))


def _waiting_now(paths: Paths, model: Model, spec) -> tuple:
    mine = {rel for rel, *_ in source_files(paths, spec)}
    return tuple(sorted((rel, w["state"]) for rel, w in not_ready(paths, model).items() if rel in mine))


def not_checked_yet(paths: Paths, model: Model) -> dict:
    """{source id: [file]} of the files that are there and that no check has looked at yet as they are now (the
    last pass keeps the size and the time of every file it saw). Before the first pass: nothing is said."""
    rows = _state(paths, "SELECT rel, size, mtime_ns FROM files")
    if not rows:
        return {}
    known = {r["rel"]: (int(r["size"]), int(r["mtime_ns"]) // 10 ** 9) for r in rows}
    out: dict = {}
    for sid, spec in model.specs.items():
        new = [rel for rel, _, size, at in source_files(paths, spec) if known.get(rel) != (size, int(at.timestamp()))]
        if new:
            out[sid] = sorted(new)
    return out


def places(paths: Paths, model: Model) -> list:
    """Where every file of the data folder belongs now (ledger.py ``Place``), by the names on disk: also of a file
    no check has looked at yet."""
    if paths.data_root is None or not model.specs:
        return []

    def build():
        from .. import ledger as LG
        from .. import workspace as W
        root = Path(paths.root) if paths.root else Path(paths.manifests).parent
        coming = []
        try:
            coming = LG.coming(W.load(root)) if paths.root else []
        except Exception:                             # noqa: BLE001  (a folder that is no whole workspace)
            pass
        return LG.places(model.specs, paths.data_root, paths.restricted, root, coming)
    from .. import ledger as LG
    root = Path(paths.root) if paths.root else Path(paths.manifests).parent
    return cached(("places", str(paths.data_root), tuple(sorted((s, x.fingerprint) for s, x in model.specs.items())),
                   tuple(paths.restricted), arrivals(paths), _stat_key(LG.path(root)),
                   _stat_key(root / "state" / "setup" / "session.json")), build, ttl=10)


def books(paths: Paths, model: Model, sid: str) -> list:
    """Every file of one source, and every file beside it that has no place, with the one state it is in and the
    reason: [{"rel", "state", "why", "at", "key"}] (ledger.py ``STATES``)."""
    from .. import ledger as LG
    from ..runtime import incremental as INC
    spec, pids = model.specs[sid], model.readers.get(sid, [])
    seen = {r["rel"]: r for r in _state(paths, "SELECT rel, size, mtime_ns, sha FROM files")}
    said = LG.aside(Path(paths.root) if paths.root else Path(paths.manifests).parent)
    late = not_ready(paths, model)
    loaded = {p: INC.loaded_digests(paths.warehouse, p) or {} for p in pids}
    holds = load_holds(paths)
    held = {h.get("incident_id"): h for p in pids for h in holds.get(p) or []}
    bad = {}
    for i in _state(paths, "SELECT incident_id, check_id, affected_files_json FROM incidents WHERE source_id=? AND status != 'resolved'", (sid,)):
        if i["check_id"].split(":", 1)[0] in REFUSING:
            for f in json.loads(i["affected_files_json"] or "[]"):
                bad[str(f).split("#", 1)[0]] = i
    out = []
    for p in places(paths, model):
        x = {"rel": p.rel, "state": LG.LOADED, "why": "", "key": "", "at": dt.datetime.fromtimestamp(p.mtime_ns / 1e9).replace(microsecond=0)}
        if p.kind == LG.UNPLACED and p.near == sid:
            x.update(state=LG.UNPLACED, why=LG.reason(p, spec))
        elif p.kind == LG.ASIDE and nearest_of(model, p.rel) == sid:
            r = said.get(p.why) or {}
            x.update(state=LG.ASIDE, key=p.why, why=f"by {r.get('by') or 'somebody'}" + (f": {r['why']}" if r.get("why") else ""))
        elif p.kind == LG.COMPANION and sid in p.sources:
            x.update(state=LG.ASIDE, why="it says that another file is complete; it is read for that and never loaded")
        elif sid not in p.sources or p.kind != LG.PLACED:
            continue
        else:
            f = seen.get(p.rel)
            now = f is not None and (int(f["size"]), int(f["mtime_ns"])) == (p.size, p.mtime_ns)
            missing = [q for q in pids if not now or loaded[q].get((sid, p.rel)) != f["sha"]]
            if not missing:
                pass
            elif p.rel in bad:
                x.update(state=LG.REFUSED, why=bad[p.rel]["check_id"], key=bad[p.rel]["incident_id"])
            elif p.rel in late:
                x.update(state=LG.WAITING, why="it is not complete yet: " + str(late[p.rel].get("reason") or "it is still arriving"))
            elif not now:
                x.update(state=LG.WAITING, why="the next check has not looked at it yet")
            elif held:
                x.update(state=LG.HELD, why="an open finding holds the load", key=next(iter(held)))
            else:
                x.update(state=LG.WAITING, why="the next load has not read it yet", missing=missing)
        out.append(x)
    return out


def nearest_of(model: Model, rel: str) -> str:
    from .. import ledger as LG
    return LG.nearest(model.specs, rel)


# what is found in a file because it could not be read, so that its rows are in no table
REFUSING = ("freshness.unreadable_file", "freshness.truncated_file", "freshness.empty_file", "schema.header",
            "schema.sheet_renamed", "schema.header_row_shift")


def open_schedule_incidents(paths: Paths) -> dict:
    """{(source id, period): [{incident_id, check_id, status}]} for the incidents still open."""
    def build():
        out: dict = {}
        for r in _state(paths, "SELECT incident_id, source_id, period, check_id, status FROM incidents "
                               "WHERE status != 'resolved'"):
            out.setdefault((r["source_id"], r["period"]), []).append(r)
        return out
    return cached(("open_inc", _stat_key(paths.incidents)), build, ttl=5)


def held_periods(paths: Paths) -> tuple:
    holds = load_holds(paths)
    return holds, {(h.get("source_id"), h.get("period")) for hs in holds.values() for h in hs}


def run_file_rows(paths: Paths) -> dict:
    """{source id: {file: (rows, status)}} as the latest run that read each source recorded it."""
    def build():
        def q(con):
            if "_pa_run_files" not in _tables(con):
                return {}
            out: dict = {}
            latest = dict(con.execute(
                "SELECT s.source_id, MAX(r.started_at) FROM _pa_run_sources s JOIN _pa_runs r "
                "ON r.pipeline_id=s.pipeline_id AND r.run_id=s.run_id WHERE r.status IN ('succeeded','failed') "
                "GROUP BY s.source_id"))
            for sid, at in latest.items():
                run = con.execute(
                    "SELECT r.pipeline_id, r.run_id FROM _pa_runs r JOIN _pa_run_sources s ON r.pipeline_id=s.pipeline_id "
                    "AND r.run_id=s.run_id WHERE s.source_id=? AND r.started_at=? LIMIT 1", (sid, at)).fetchone()
                if run:
                    out[sid] = {f: (rows, st) for f, rows, st in con.execute(
                        "SELECT file, rows, status FROM _pa_run_files WHERE pipeline_id=? AND run_id=? AND source_id=?",
                        (run[0], run[1], sid))}
            return out
        return _warehouse(paths, q, {})
    return cached(("run_files", _wh_key(paths)), build)


def learned_band(model: Model, spec) -> tuple | None:
    v = (((model.config.get("learned") or {}).get(spec.source_id) or {}).get("values") or {}).get("row_count")
    if isinstance(v, dict) and v.get("min") is not None and v.get("max") is not None:
        return (v["min"], v["max"])
    return None


def loads(paths: Paths, model, pids: list) -> list:
    """Per pipeline: its load mode, what its last successful load processed, and how long after the
    newest new file was ready its rows were in the table (runtime/incremental.py records both)."""
    def build():
        def q(con):
            have = _tables(con)
            if not {"_pa_run_plans", "_pa_runs"} <= have:
                return {}
            out = {}
            for r in _rows(con, "SELECT p.*, r.finished_at, r.rows_written, r.rows_built FROM _pa_run_plans p JOIN _pa_runs r "
                                "ON r.pipeline_id=p.pipeline_id AND r.run_id=p.run_id WHERE r.status='succeeded' "
                                "ORDER BY r.started_at, r.rowid"):
                d = out.setdefault(r["pipeline_id"], {"last": None, "last_new": None, "after": []})
                d["last"] = r
                if r["files_new"] or r["kind"] == "periods" or d["last_new"] is None:
                    d["last_new"] = r                       # the last load that had something new to load
                if r["seconds_after_ready"] is not None and r["files_new"]:
                    d["after"].append(r["seconds_after_ready"])
            for pid, d in out.items():
                ln = d["last_new"]
                d["periods"] = [x["period"] for x in _rows(
                    con, "SELECT period FROM _pa_run_periods WHERE pipeline_id=? AND run_id=? ORDER BY period DESC LIMIT 4",
                    (pid, ln["run_id"]))] if ln and "_pa_run_periods" in have else []
                st = _rows(con, "SELECT proof, full_at FROM _pa_load_state WHERE pipeline_id=?", (pid,)) if (
                    "_pa_load_state" in have) else []
                d["proof"], d["full_at"] = (st[0]["proof"], st[0]["full_at"]) if st else (None, None)
            return out
        return _warehouse(paths, q, {})
    got = cached(("loads", _wh_key(paths)), build) or {}
    out = []
    for pid in pids:
        d = got.get(pid) or {}
        ln = d.get("last_new") or {}
        after = d.get("after") or []
        out.append({"pipeline_id": pid,
                    "load_mode": ((model.raw.get(pid) or {}).get("destination") or {}).get("mode", "full_refresh"),
                    "proof": d.get("proof"), "full_at": d.get("full_at"), "kind": ln.get("kind"),
                    "reason": ln.get("reason"), "loaded_at": ln.get("loaded_at") or ln.get("finished_at"),
                    "periods_processed": ln.get("periods_processed"), "periods_skipped": ln.get("periods_skipped"),
                    "periods": d.get("periods") or [], "files_new": ln.get("files_new"),
                    "seconds_after_ready": ln.get("seconds_after_ready") if ln.get("files_new") else None,
                    "median_after_ready": sorted(after)[len(after) // 2] if after else None,
                    "parse_hits": ln.get("parse_hits"), "parse_misses": ln.get("parse_misses"),
                    "last_checked": (d.get("last") or {}).get("finished_at")})
    return out


def ingestion(paths: Paths, scope: Scope) -> dict:
    """Everything the Ingestion page shows."""
    model = load_model(paths)
    incidents = open_schedule_incidents(paths)
    holds, held = held_periods(paths)
    rows_of = run_file_rows(paths)
    sources = []
    for sid in model.sources_in(scope):
        spec = model.specs[sid]
        slots = cached(("slots", str(paths.data_root), spec.fingerprint, scope.range, scope.clock_now.isoformat()[:13],
                        _stat_key(paths.incidents), tuple(sorted(held)), _seen_now(paths, spec), _waiting_now(paths, model, spec)),
                       lambda spec=spec: source_slots(paths, model, spec, scope, incidents, held))
        counts = {s: 0 for s in ARRIVAL_ORDER}
        for s in slots:
            counts[s["state"]] += 1
        present = [s for s in slots if s["arrived"] is not None]
        all_files = source_files(paths, spec)
        by_now = [f for f in all_files if not scope.replay or f[3] <= scope.clock_now]    # what the workspace's day has seen
        last = max(by_now or all_files, key=lambda f: f[3]) if all_files else None
        latest = next((s for s in reversed(slots) if s["state"] != NOT_DUE), slots[-1] if slots else None)
        frows = rows_of.get(sid, {})
        sources.append({
            "source_id": sid, "pipelines": model.readers.get(sid, []), "cadence": spec.cadence,
            "delivery": spec.delivery if spec.dated else "static", "schedule": schedule_text(spec),
            "format": spec.format, "slots": slots, "counts": counts,
            "files": len(present), "bytes": sum(s["bytes"] or 0 for s in present),
            "rows": sum((frows.get(s["ref"]) or (0,))[0] or 0 for s in present) if frows else None,
            "last_arrival": last[3] if last else None, "last_file": last[0] if last else None,
            "latest": latest, "band": learned_band(model, spec),
            "held": sorted({s["period"] for s in slots if s["held"]}),
            "file_rows": frows})
    bad = [s for s in sources if s["counts"][MISSING] or s["counts"][LATE] or s["counts"][INCOMPLETE]]
    waiting = not_ready(paths, model)
    wanted = {s["source_id"] for s in sources}
    by_file = {sl["rel"]: s["source_id"] for s in sources for sl in s["slots"]}
    return {"model": model, "sources": sources, "bad": bad, "holds": holds,
            "loads": loads(paths, model, model.pipelines_in(scope)),
            "not_ready": [{"rel": rel, "source_id": by_file.get(rel, ""), **w} for rel, w in sorted(waiting.items())
                          if not (scope.source or scope.pipeline) or by_file.get(rel) in wanted],
            "runs": runs(paths, scope, model), "totals": {
                "sources": len(sources), "files": sum(s["files"] for s in sources),
                **{k: sum(s["counts"][k] for s in sources) for k in (LATE, MISSING, INCOMPLETE, ARRIVING)},
                "held": sum(len(v) for v in holds.values())}}


def failed_tries(paths: Paths, scope: Scope, pids=None) -> list:
    """The failed tries another try of the same run followed (runtime/metadata.py), newest first: a run
    that loaded at its second try did fail once, and the list of loads keeps saying so (brief X8)."""
    from ..runtime import metadata as M
    since = scope.wall_from_utc() if scope.days is not None else ""
    return [r for r in M.tries(paths.warehouse) if str(r["finished_at"] or "") >= since and (pids is None or r["pipeline_id"] in pids)]


def runs(paths: Paths, scope: Scope, model: Model | None = None, status: str = "", limit: int = 400) -> dict:
    """Pipeline runs in the range (wall clock), newest first, and a summary per pipeline."""
    model = model or load_model(paths)
    pids = model.pipelines_in(scope) if (scope.pipeline or scope.source) else None

    def build():
        def q(con):
            have = _tables(con)
            if "_pa_runs" not in have:
                return []
            where, args = ["1=1"], []
            if scope.days is not None:
                where.append("r.started_at >= ?")
                args.append(scope.wall_from_utc())
            # what each run found to do (runtime/incremental.py): "none" = nothing new arrived (brief X1, D4)
            plan, join = (("p.kind AS plan_kind, p.files_new AS files_new",
                           "LEFT JOIN _pa_run_plans p ON p.pipeline_id=r.pipeline_id AND p.run_id=r.run_id")
                          if "_pa_run_plans" in have else ("NULL AS plan_kind, NULL AS files_new", ""))
            return _rows(con, "SELECT r.pipeline_id, r.run_id, r.origin, r.status, r.phase, r.started_at, r.finished_at, "
                              "r.destination_table, r.contract_version, r.rows_read, r.rows_built, r.rows_written, "
                              f"r.checks_total, r.checks_failed, r.error, {plan} FROM _pa_runs r {join} "
                              f"WHERE {' AND '.join(where)} ORDER BY r.started_at DESC, r.rowid DESC LIMIT 5000", args)
        return _warehouse(paths, q, [])
    rows = cached(("runs", _wh_key(paths), scope.range, scope.wall_now.isoformat()[:13]), build)
    if pids is not None:
        rows = [r for r in rows if r["pipeline_id"] in pids]
    for r in rows:
        r["seconds"] = _seconds(r["started_at"], r["finished_at"])
    per: dict = {}
    for r in rows:
        p = per.setdefault(r["pipeline_id"], {"pipeline_id": r["pipeline_id"], "runs": 0, "succeeded": 0, "failed": 0,
                                               "held": 0, "running": 0, "last": r, "durations": [], "rows": []})
        p["runs"] += 1
        if r["status"] in p:
            p[r["status"]] += 1
        if r["seconds"] is not None and r["status"] == "succeeded":
            p["durations"].append(r["seconds"])
        if r["rows_written"] is not None:
            p["rows"].append(r["rows_written"])
    shown = [r for r in rows if not status or r["status"] == status]
    return {"rows": shown[:limit], "total": len(shown), "per_pipeline": [per[k] for k in sorted(per)],
            "counts": {s: sum(r["status"] == s for r in rows) for s in ("succeeded", "failed", "held", "running")}}


# ---------------------------------------------------------------- 2. storage
def storage(paths: Paths, scope: Scope) -> dict:
    model = load_model(paths)
    owner = {(raw.get("destination") or {}).get("table"): pid for pid, raw in model.raw.items()}

    def build():
        def q(con):
            have = _tables(con)
            tables = []
            for name in sorted(have):
                cols = [(r[1], r[2] or "") for r in con.execute(f'PRAGMA table_info("{name}")')]
                n = con.execute(f'SELECT COUNT(*) FROM "{name}"').fetchone()[0]
                tables.append({"table": name, "rows": n, "columns": cols, "metadata": name.startswith(METADATA_PREFIX)})
            last = {}
            growth, quarantine_runs, quarantine_now, states = [], [], [], []
            if "_pa_runs" in have:
                for r in _rows(con, "SELECT pipeline_id, destination_table, MAX(finished_at) AS at, load_mode FROM _pa_runs "
                                    "WHERE status='succeeded' GROUP BY pipeline_id, destination_table"):
                    last[r["destination_table"]] = r
                growth = _rows(con, "SELECT pipeline_id, destination_table, started_at, rows_written, contract_version "
                                    "FROM _pa_runs WHERE status='succeeded' AND rows_written IS NOT NULL ORDER BY started_at")
            if "_pa_run_quarantine" in have and "_pa_runs" in have:
                quarantine_runs = _rows(con, "SELECT q.pipeline_id, q.rule_id, q.rule, q.source_id, q.rows, q.max_fraction, "
                                             "q.worst_fraction, q.within_bound, r.started_at, r.status, r.destination_table "
                                             "FROM _pa_run_quarantine q JOIN _pa_runs r ON r.pipeline_id=q.pipeline_id "
                                             "AND r.run_id=q.run_id ORDER BY r.started_at")
            if "_pa_quarantine" in have:
                quarantine_now = _rows(con, "SELECT pipeline_id, rule_id, rule, source_id, COUNT(*) AS rows, "
                                            "MAX(quarantined_at) AS at FROM _pa_quarantine GROUP BY pipeline_id, rule_id")
            if "_pa_table_states" in have:
                states = _rows(con, "SELECT pipeline_id, table_name, run_id, recorded_at, contract_version, schema_hash, "
                                    "columns_json, warehouse_bytes FROM _pa_table_states ORDER BY recorded_at, rowid")
            return {"tables": tables, "last": last, "growth": growth, "quarantine_runs": quarantine_runs,
                    "quarantine_now": quarantine_now, "states": states, "recording": "_pa_table_states" in have}
        return _warehouse(paths, q, None, tables=ST.ALL)
    from ..runtime import storage as ST
    store = ST.open_storage(paths.warehouse)
    d = cached(("storage", _wh_key(paths)), build)
    exists = store.exists()
    size = (store.size_bytes() or 0) if exists else 0
    disk = None
    if store.capabilities.reads_in_place:                     # the tables are on this machine's disk
        folder = Path(store.address).parent
        try:
            disk = shutil.disk_usage(folder if folder.exists() else Path.home())
        except OSError:
            disk = None
    out = {"model": model, "exists": exists, "readable": d is not None, "bytes": size, "disk": disk,
           "tables": [], "platform": [], "unowned": [], "growth": {}, "quarantine_runs": [], "quarantine_now": [],
           "states": [], "recording": False, "owner": owner}
    if d is None:
        return out
    wanted = set(model.pipelines_in(scope)) if (scope.pipeline or scope.source) else None
    for t in d["tables"]:
        pid = owner.get(t["table"])
        row = {**t, "pipeline_id": pid, "last": (d["last"].get(t["table"]) or {}).get("at"),
               "load_mode": ((model.raw.get(pid) or {}).get("destination") or {}).get("mode", "full_refresh") if pid else "",
               "load_time_column": ((model.raw.get(pid) or {}).get("destination") or {}).get("load_time_column") if pid else None}
        if t["metadata"]:
            out["platform"].append(row)
        elif pid is None:
            out["unowned"].append(row)
        elif wanted is None or pid in wanted:
            out["tables"].append(row)
    since = scope.wall_from_utc()
    keep = lambda pid, at: (wanted is None or pid in wanted) and (not since or str(at) >= since)   # noqa: E731
    for g in d["growth"]:
        if keep(g["pipeline_id"], g["started_at"]):
            out["growth"].setdefault(g["destination_table"], []).append(g)
    out["quarantine_runs"] = [r for r in d["quarantine_runs"] if keep(r["pipeline_id"], r["started_at"])]
    out["quarantine_now"] = [r for r in d["quarantine_now"] if wanted is None or r["pipeline_id"] in wanted]
    out["states"] = [r for r in d["states"] if wanted is None or r["pipeline_id"] in wanted]
    out["recording"] = d["recording"]
    return out


def rows_books(paths: Paths, pipeline_id: str, table: str) -> dict:
    """The books on the rows of one table (brief AC, stage 1), as its last load left them:
    {"rows", "sources": [{"source_id", "rows", "files"}], "aside": [{"source_id", "rule", "rows"}], "flow": what
    dbt/flow.py kept or None, "own": (read, built) of a pipeline whose own code works the rows out}."""
    def q(con):
        have = _tables(con)
        out = {"rows": None, "sources": [], "aside": [], "flow": None, "own": None}
        if table in have:
            out["rows"] = con.execute(f'SELECT COUNT(*) FROM "{table}"').fetchone()[0]
        run = next(iter(_rows(con, "SELECT run_id, rows_read, rows_built, finished_at FROM _pa_runs WHERE pipeline_id=? AND status='succeeded' "
                                   "ORDER BY started_at DESC, rowid DESC LIMIT 1", (pipeline_id,))), None) if "_pa_runs" in have else None
        if run:
            out["run"] = run
            out["own"] = (run["rows_read"], run["rows_built"])
            if "_pa_run_sources" in have:
                out["sources"] = _rows(con, "SELECT source_id, rows, files, bad_files FROM _pa_run_sources WHERE pipeline_id=? AND run_id=?",
                                       (pipeline_id, run["run_id"]))
        if "_pa_quarantine" in have:
            out["aside"] = _rows(con, "SELECT source_id, rule, COUNT(*) AS rows FROM _pa_quarantine WHERE pipeline_id=? "
                                      "GROUP BY source_id, rule_id, rule", (pipeline_id,))
        if "_pa_row_flow" in have:
            r = next(iter(_rows(con, "SELECT * FROM _pa_row_flow WHERE pipeline_id=?", (pipeline_id,))), None)
            out["flow"] = {**json.loads(r["doc_json"]), "at": r["recorded_at"]} if r else None
        return out
    return cached(("rows_books", _wh_key(paths), pipeline_id), lambda: _warehouse(paths, q, {}, tables=(table,)))


def schema_history(paths: Paths, model: Model, st: dict, scope: Scope) -> list:
    """What is known about how each destination's schema came to be, oldest first per pipeline:
    contract versions as runs first used them, the contract's change log, applied proposals, and
    (from the first load after this recording was added) every change of the table's columns."""
    wanted = set(model.pipelines_in(scope)) if (scope.pipeline or scope.source) else None
    events = []
    first_seen: dict = {}
    for rows in st["growth"].values():
        for g in rows:
            k = (g["pipeline_id"], g["contract_version"])
            if g["contract_version"] is not None and k not in first_seen:
                first_seen[k] = g["started_at"]
    for (pid, ver), at in first_seen.items():
        events.append({"pipeline_id": pid, "at": at, "kind": "contract version",
                       "what": f"version {ver} first used by a load"})
    for pid, raw in model.raw.items():
        if wanted is not None and pid not in wanted:
            continue
        for i, note in enumerate(raw.get("change_log") or []):
            events.append({"pipeline_id": pid, "at": "", "kind": "change log", "order": i,
                           "what": str(note if not isinstance(note, dict) else
                                       note.get("note") or note.get("change") or json.dumps(note, default=str))})
    for a in cached(("audit", _stat_key(paths.proposals)), lambda: load_audit(paths.proposals)):
        if a["status"] == "APPLIED" and (wanted is None or a["pipeline_id"] in wanted):
            events.append({"pipeline_id": a["pipeline_id"], "at": a["decided_at"], "kind": "applied proposal",
                           "what": f"{a['decision']} for {a['check_id']}", "proposal_id": a["proposal_id"]})
    prev: dict = {}
    for s in st["states"]:
        cols = json.loads(s["columns_json"] or "[]")
        before = prev.get(s["table_name"])
        if before is None:
            events.append({"pipeline_id": s["pipeline_id"], "at": s["recorded_at"], "kind": "table schema",
                           "what": f"{s['table_name']}: {_count(len(cols), 'column')} recorded (first recording)"})
        elif before != cols:
            b, c = dict(before), dict(cols)
            added = [k for k in c if k not in b]
            gone = [k for k in b if k not in c]
            retyped = [f"{k} {b[k]} -> {c[k]}" for k in c if k in b and b[k] != c[k]]
            parts = ([f"added {', '.join(added)}"] if added else []) + ([f"removed {', '.join(gone)}"] if gone else []) + (
                [f"type changed: {', '.join(retyped)}"] if retyped else []) or ["column order changed"]
            events.append({"pipeline_id": s["pipeline_id"], "at": s["recorded_at"], "kind": "table schema",
                           "what": f"{s['table_name']}: " + "; ".join(parts)})
        prev[s["table_name"]] = cols
    events.sort(key=lambda r: (r["pipeline_id"], r["at"] == "", str(r["at"]), r.get("order", 0)))
    return events


def quarantine_rows(paths: Paths, pipeline: str, rule: str = "", limit: int = 200) -> list:
    def q(con):
        if "_pa_quarantine" not in _tables(con):
            return []
        where, args = ["pipeline_id=?"], [pipeline]
        if rule:
            where.append("rule_id=?")
            args.append(rule)
        return _rows(con, "SELECT rule_id, rule, reason, source_id, source_file, period, row, original, quarantined_at "
                          f"FROM _pa_quarantine WHERE {' AND '.join(where)} ORDER BY source_file, row LIMIT ?", (*args, limit))
    return _warehouse(paths, q, [])


# ---------------------------------------------------------------- 3. quality
def _state(paths: Paths, sql: str, args=()) -> list:
    """Rows of the state store, read-only; [] when there is none (or one of an older shape)."""
    if not Path(paths.incidents).is_file():
        return []
    try:
        con = sqlite3.connect(f"file:{Path(paths.incidents).as_posix()}?mode=ro", uri=True, timeout=2)
    except sqlite3.Error:
        return []
    try:
        return _rows(con, sql, args)
    except sqlite3.Error:
        return []
    finally:
        con.close()


def check_results(paths: Paths, scope: Scope, model: Model) -> dict:
    """Validation checks of the pipeline runs in range (wall clock): pass rate per run and per
    pipeline, and every check that failed at least once."""
    wanted = set(model.pipelines_in(scope)) if (scope.pipeline or scope.source) else None

    def build():
        def q(con):
            have = _tables(con)
            if "_pa_runs" not in have or "_pa_check_results" not in have:
                return {"runs": [], "checks": []}
            w, args = ("AND r.started_at >= ?", [scope.wall_from_utc()]) if scope.days is not None else ("", [])
            runs_ = _rows(con, "SELECT pipeline_id, run_id, started_at, status, checks_total, checks_failed FROM _pa_runs r "
                               f"WHERE checks_total IS NOT NULL {w} ORDER BY started_at", args)
            checks = _rows(con, "SELECT c.pipeline_id, c.check_id, c.check_type, COUNT(*) AS runs, SUM(c.passed) AS passed, "
                                "MAX(CASE WHEN c.passed=0 THEN r.started_at END) AS last_failed, "
                                "MAX(CASE WHEN c.passed=0 THEN c.failing_rows END) AS worst_rows "
                                "FROM _pa_check_results c JOIN _pa_runs r ON r.pipeline_id=c.pipeline_id AND r.run_id=c.run_id "
                                f"WHERE 1=1 {w} GROUP BY c.pipeline_id, c.check_id", args)
            return {"runs": runs_, "checks": checks}
        return _warehouse(paths, q, {"runs": [], "checks": []})
    d = cached(("checks", _wh_key(paths), scope.range, scope.wall_now.isoformat()[:13]), build)
    rr = [r for r in d["runs"] if wanted is None or r["pipeline_id"] in wanted]
    cc = [c for c in d["checks"] if wanted is None or c["pipeline_id"] in wanted]
    per: dict = {}
    for r in rr:
        p = per.setdefault(r["pipeline_id"], {"pipeline_id": r["pipeline_id"], "runs": 0, "total": 0, "failed": 0, "rates": []})
        p["runs"] += 1
        p["total"] += r["checks_total"] or 0
        p["failed"] += r["checks_failed"] or 0
        if r["checks_total"]:
            p["rates"].append((r["started_at"], 100.0 * (r["checks_total"] - (r["checks_failed"] or 0)) / r["checks_total"]))
    total = sum(p["total"] for p in per.values())
    failed = sum(p["failed"] for p in per.values())
    return {"runs": rr, "per_pipeline": [per[k] for k in sorted(per)], "checks": cc,
            "failing": sorted((c for c in cc if (c["runs"] - (c["passed"] or 0)) > 0),
                              key=lambda c: (str(c["last_failed"] or ""), c["pipeline_id"]), reverse=True),
            "total": total, "failed": failed, "rate": (100.0 * (total - failed) / total) if total else None}


def check_rows(paths: Paths, pipeline: str, check: str = "", only_failed: bool = False, limit: int = 300) -> list:
    def q(con):
        have = _tables(con)
        if "_pa_runs" not in have or "_pa_check_results" not in have:
            return []
        where, args = ["1=1"], []
        for col, v in (("c.pipeline_id", pipeline), ("c.check_id", check)):
            if v:
                where.append(f"{col}=?")
                args.append(v)
        if only_failed:
            where.append("c.passed=0")
        return _rows(con, "SELECT c.pipeline_id, c.run_id, r.started_at, c.check_id, c.check_type, c.passed, c.rows_checked, "
                          "c.failing_rows, c.message FROM _pa_check_results c JOIN _pa_runs r ON r.pipeline_id=c.pipeline_id "
                          f"AND r.run_id=c.run_id WHERE {' AND '.join(where)} ORDER BY r.started_at DESC LIMIT ?", (*args, limit))
    return _warehouse(paths, q, [])


OUTCOMES = ("fixed", "contained", "contained, pending confirmation", "released", "no change needed",
            "went away by itself", "recorded only", "closed by a person", "escalated", "in progress")


def outcome_of(inc: dict, decisions: dict) -> str:
    """How an incident ended (or where it stands)."""
    if inc["status"] == "resolved":
        res = inc.get("resolution") or ""
        if res == "fix_verified":
            return "contained" if decisions.get(inc.get("proposal_id")) == "CONTAIN" else "fixed"
        if res in ("contained_confirmed", "released"):
            return "contained" if res == "contained_confirmed" else "released"
        if res == "resolved_by_person":
            return "closed by a person"
        if res == "no_change_needed":
            return "no change needed"
        if res == "recorded":
            return "recorded only"
        return "went away by itself"
    if inc["status"] == "contained_pending":
        return "contained, pending confirmation"
    if inc["status"] == "escalated" or int(inc.get("needs_human") or 0):
        return "escalated"
    return "in progress"


def quality(paths: Paths, scope: Scope) -> dict:
    model = load_model(paths)
    wanted_p = set(model.pipelines_in(scope)) if (scope.pipeline or scope.source) else None
    incs = cached(("incidents", _stat_key(paths.incidents)), lambda: _state(
        paths, "SELECT incident_id, pipeline_id, source_id, check_id, check_family, severity, period, status, resolution, "
               "needs_human, backlog, proposal_id, detected_at, resolved_at, affected_files_json FROM incidents"), ttl=5)
    incs = [i for i in incs if (not scope.pipeline or i["pipeline_id"] == scope.pipeline)
            and (not scope.source or i["source_id"] == scope.source)]
    audit = cached(("audit", _stat_key(paths.proposals)), lambda: load_audit(paths.proposals))
    audit = [a for a in audit if wanted_p is None or a["pipeline_id"] in wanted_p]
    decisions = {a["proposal_id"]: a["decision"] for a in audit}
    since = scope.wall_from()
    active = [i for i in incs if i["status"] != "resolved"]
    in_range = [i for i in incs if not since or str(i["detected_at"]) >= since]
    resolved = [i for i in incs if i["status"] == "resolved" and i["resolved_at"] and (not since or str(i["resolved_at"]) >= since)]
    ages = {"under 1 day": 0, "1 to 7 days": 0, "over 7 days": 0}
    by_sev_age: dict = {}
    for i in active:
        age = (_seconds(i["detected_at"], scope.wall_now.isoformat()) or 0) / 86400
        bucket = "under 1 day" if age < 1 else "1 to 7 days" if age <= 7 else "over 7 days"
        ages[bucket] += 1
        by_sev_age.setdefault(i["severity"], dict.fromkeys(ages, 0))[bucket] += 1
    days: dict = {}
    for i in in_range:
        days.setdefault(str(i["detected_at"])[:10], [0, 0])[0] += 1
    for i in resolved:
        days.setdefault(str(i["resolved_at"])[:10], [0, 0])[1] += 1
    family: dict = {}
    for i in in_range:
        f = family.setdefault(i["check_family"], {"total": 0, "open": 0})
        f["total"] += 1
        f["open"] += i["status"] != "resolved"
    outcomes = dict.fromkeys(OUTCOMES, 0)
    for i in in_range:
        outcomes[outcome_of(i, decisions)] += 1
    ttr = sorted(s for i in resolved if (s := _seconds(i["detected_at"], i["resolved_at"])) is not None and s >= 0)
    ttd = None if scope.replay else _time_to_detect(paths, in_range)
    index = cached(("index", _stat_key(paths.proposals)), lambda: _read_index(paths.proposals))
    red = [(pid, v.get("redefined_checks") or []) for pid, v in index.items()
           if v.get("redefined_checks") and (wanted_p is None or v.get("pipeline_id") in wanted_p)]
    coverage = []
    if not model.error:
        from ..detection.status import status_table
        try:
            coverage = [r for r in status_table(model.config, model.manifests) if r[0] in set(model.sources_in(scope))]
        except Exception:
            coverage = []
    return {"model": model, "checks": check_results(paths, scope, model), "incidents": incs, "active": active,
            "in_range": in_range, "resolved": resolved, "ages": ages, "by_sev_age": by_sev_age,
            "days": sorted(days.items()), "family": dict(sorted(family.items(), key=lambda kv: -kv[1]["total"])),
            "outcomes": outcomes, "ttr": ttr, "ttd": ttd, "audit": audit, "redefined": red, "coverage": coverage}


def _read_index(index_path) -> dict:
    try:
        return json.loads(Path(index_path).read_text())
    except (OSError, ValueError):
        return {}


def _time_to_detect(paths: Paths, incs: list) -> list | None:
    """Seconds from the arrival of an incident's newest affected file to its detection, for the
    incidents whose files are still there (live clock only: under a replayed clock the files carry
    their original times and the difference means nothing)."""
    if paths.data_root is None:
        return None
    out = []
    for i in incs[:500]:
        try:
            files = json.loads(i.get("affected_files_json") or "[]")
        except ValueError:
            continue
        times = []
        for rel in files[:20]:
            try:
                times.append(os.stat(Path(paths.data_root) / str(rel).split("#", 1)[0]).st_mtime)
            except OSError:
                continue
        if not times:
            continue
        try:
            found = dt.datetime.fromisoformat(str(i["detected_at"])).timestamp()
        except ValueError:
            continue
        if found >= max(times):
            out.append(found - max(times))
    return sorted(out)


def percentile(sorted_values: list, p: float):
    if not sorted_values:
        return None
    return sorted_values[min(len(sorted_values) - 1, int(round(p * (len(sorted_values) - 1))))]


# ---------------------------------------------------------------- 4. querying
def browser(paths: Paths) -> list:
    """[{table, rows, columns: [(name, type)], metadata}] for the table browser."""
    def build():
        def q(con):
            out = []
            for name in sorted(_tables(con)):
                cols = [(r[1], r[2] or "") for r in con.execute(f'PRAGMA table_info("{name}")')]
                out.append({"table": name, "rows": con.execute(f'SELECT COUNT(*) FROM "{name}"').fetchone()[0],
                            "columns": cols, "metadata": name.startswith(METADATA_PREFIX)})
            return out
        from ..runtime import storage as ST
        return _warehouse(paths, q, [], tables=ST.ALL)
    return cached(("browser", _wh_key(paths)), build)


def quote_ident(name: str) -> str:
    return '"' + str(name).replace('"', '""') + '"'


def example_queries(tables: list) -> list:
    """A few queries written from the workspace's own tables: [(label, sql)]."""
    own = [t for t in tables if not t["metadata"]]
    out = []
    if own:
        big = max(own, key=lambda t: t["rows"])
        out.append((f"First rows of {big['table']}", f"SELECT * FROM {quote_ident(big['table'])} LIMIT 20"))
        out.append(("Rows per table", " UNION ALL ".join(
            f"SELECT '{t['table']}' AS table_name, COUNT(*) AS row_count FROM {quote_ident(t['table'])}" for t in own[:12])))
        text = [c for c, typ in big["columns"] if typ.upper() in ("TEXT", "") and not c.lower().endswith(("_at", "_id", "id"))]
        if text:
            c = quote_ident(text[0])
            out.append((f"{big['table']} by {text[0]}",
                        f"SELECT {c}, COUNT(*) AS row_count FROM {quote_ident(big['table'])} GROUP BY {c} "
                        "ORDER BY row_count DESC LIMIT 20"))
    names = {t["table"] for t in tables}
    if "_pa_runs" in names:
        out.append(("Latest runs", "SELECT pipeline_id, status, started_at, rows_written FROM _pa_runs "
                                   "ORDER BY started_at DESC LIMIT 20"))
    if "_pa_check_results" in names:
        out.append(("Checks that failed", "SELECT pipeline_id, check_id, COUNT(*) AS failures FROM _pa_check_results "
                                          "WHERE passed = 0 GROUP BY pipeline_id, check_id ORDER BY failures DESC"))
    return out
