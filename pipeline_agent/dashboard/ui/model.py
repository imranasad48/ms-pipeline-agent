"""What the everyday pages say, worked out once from what the workspace already records.

`world(paths)` gathers it (kept for a few seconds, so the pages of one look agree with each other
and a page that refreshes does not read everything again): the sources and their arrival, the
tables of each layer and how they are built from each other, the latest load of each, what is
waiting for a person, what the system handled, and the four health questions.

Nothing here writes, and nothing here asks a warehouse: the readings come from the state store,
the storages' local read copies, the run record, the contracts and the dbt project's own files.

THE STATUS LINE OF HOME (`status_line`)
    "Your data is healthy" only when NOTHING needs you and EVERY ready-to-use table is fresh: its
    last load succeeded, nothing holds its loads, and no file one of its sources owed is missing or
    incomplete right now. When something waits for a decision the line says so first ("1 thing
    needs you"); otherwise a table that is not fresh makes it "Your data needs attention". A table a
    person confirmed that is not there (ledger.py) is said by its name, and until it is built, or left
    out by a person, the line is never healthy.
    When the system itself has stopped looking (`not_watching`: no check for new files for three
    of its intervals, the scheduler cannot be reached, or a part of the service has stalled), the
    line says that and is not healthy: what the pages show is then what was true when it last looked.

WHAT "NEEDS YOU" MEANS (`World.needs`, the one definition every page counts; brief X1, F5)
    A change ready for approval; an open incident that offers a decision, holds a load, is marked
    as needing a person, or ended escalated / heal failed; and anything a person sent back, from
    the moment it is sent back until it is closed. Found in data that was already there when the
    system first looked (backlog) does not wait for anybody unless it holds a load.
"""
from __future__ import annotations

import datetime as dt
import json
import os
import threading
import time
from pathlib import Path

from ... import plain as P
from .. import health_data as HD
from ..data import Paths, assemble, load_holds, load_incidents, seen_at, unresolved
from . import words as W

KEEP_S = 8.0                      # how long one gathering is reused
RECENT_DAYS = 7                   # "this week", "the last 7 days"


def _safe(fn, default):
    try:
        return fn()
    except Exception:                                   # noqa: BLE001 (a page says less; it never fails)
        return default


STALE_S = 300.0                   # older than this, a gathering is never shown: the page waits for a new one
_refreshing: set = set()
_flight_lock = threading.Lock()
_build_locks: dict = {}


def world(paths: Paths, now: dt.datetime | None = None) -> "World":
    """The one gathering of the records the pages read (brief X1, speed). Younger than KEEP_S it is
    reused, unless a file came since (brief X9, C5: "up to date" is never said over a file that is
    there). Older, up to STALE_S, it is shown at once only if nothing it was gathered from has
    changed since (the times of its files, ``inputs``), while a fresh one is gathered in the
    background; the clock moving on alone does not make a page wait for a gathering (1-5 s on
    supply_chain). When anything it read has changed (a load, a detection pass, a build, a
    decision), the page waits for a fresh gathering. After any button press (HD.clear_cache) the
    next page is gathered afresh, and a gathering begun before the press is thrown away."""
    key = ("ui-world", str(paths.manifests), str(paths.incidents), str(now))
    if now is not None:
        return HD.cached(key, lambda: World(paths, now), ttl=0.0)
    with HD._cache_lock:
        hit = HD._cache.get(key)
    if hit is not None:
        age = time.monotonic() - hit[0]
        if age < KEEP_S and getattr(hit[1], "_arrived", None) == HD.arrivals(paths):
            return hit[1]
        if age < STALE_S and getattr(hit[1], "_inputs", None) == inputs(paths):
            _refresh(key, paths)
            return hit[1]
    return _gather_now(key, paths)


def _stat(p) -> tuple:
    try:
        st = os.stat(p)
        return (st.st_mtime_ns, st.st_size)
    except (OSError, TypeError, ValueError):
        return (None, None)


def folders_key(*places) -> int:
    """The times and sizes of these files, and of the files in these folders, as one number: what a
    result read from them is kept by (the pages keep parsed contracts and limits by it)."""
    out = []
    for d in places:
        if not d:
            continue
        out.append((str(d), _stat(d)))
        if Path(d).is_dir():
            try:
                out.extend((f.name, _stat(f)) for f in sorted(Path(d).iterdir()))
            except OSError:
                pass
    return hash(tuple(out))


def _incidents_key(f: Path):
    """What the pages show from the incident store: each incident's state, every event, decisions,
    acknowledgements, groups, jobs and alerts. Not the file's time: the Airflow poller and the
    run-health checks write the store every minute (``meta``, ``units``, ``updated_at``) when
    nothing a person sees has changed. One small read (~1 ms on supply_chain's 76 incidents)."""
    import sqlite3
    from contextlib import closing
    try:
        with closing(sqlite3.connect(f"file:{f}?mode=ro", uri=True, timeout=2)) as c:
            rows = c.execute("SELECT incident_id, status, occurrence, needs_human, backlog, confirmed, "
                             "coalesce(resolution, ''), coalesce(proposal_id, ''), coalesce(group_id, ''), "
                             "severity, reason FROM incidents ORDER BY incident_id").fetchall()
            # a failed load's recorded reason, which a later poll may add to the same finding (X4, 4.2).
            # Only of failed loads: other run-health findings rewrite their evidence every minute
            said = c.execute("SELECT incident_id, observed_json FROM incidents WHERE check_id = "
                             "'run_health.airflow_run_failed' ORDER BY incident_id").fetchall()
            more = []
            for t in ("events", "feed_acks", "groups", "jobs", "business_alerts", "alert_intents", "digest_items"):
                try:
                    more.append(c.execute(f"SELECT count(*), max(rowid) FROM {t}").fetchone())
                except sqlite3.Error:
                    more.append(None)
        return hash((tuple(rows), tuple(said), tuple(more)))
    except sqlite3.Error:
        return _stat(f)


def _snapshot_key(f: Path):
    """The Airflow run snapshot without the time it was written (rewritten every poll)."""
    try:
        d = json.loads(f.read_text())
        if isinstance(d, dict):
            d.pop("written_at", None)
        return hash(json.dumps(d, sort_keys=True, default=str))
    except (OSError, ValueError):
        return _stat(f)


# files of the state folder followed by what they hold, and those no page shows
_BY_CONTENT = {"incidents.db": _incidents_key, "airflow_runs.json": _snapshot_key}
_NOT_SHOWN = ("alerts.db", "alerts.", "incidents.", "query_log", "service.json", "storage_keep",
              "warehouse_checks", ".DS_Store")


def _jobs_dir(paths: Paths) -> Path:
    from ... import workspace as WS
    return Path(getattr(_safe(lambda: WS.load(paths.root), None), "jobs", None) or Path(paths.incidents).parent / "jobs")


def inputs(paths: Paths) -> tuple:
    """The times and sizes of what a gathering reads: the incident and state stores, the run records
    (the local warehouse, or a remote storage's companion file), the contracts, pipelines, learned
    limits, thresholds, clock and settings, the proposal and generation records, and the data
    folders (a file that arrives, changes or goes changes its folder or starts a detection pass,
    which writes the state). About thirty stats: far cheaper than a gathering."""
    out = []
    state = Path(paths.incidents).parent
    try:
        for f in sorted(state.iterdir()):
            if f.name in _BY_CONTENT:
                out.append((f.name, _BY_CONTENT[f.name](f)))
            elif f.is_file() and not f.name.startswith(_NOT_SHOWN):
                out.append((f.name, _stat(f)))
    except OSError:
        pass
    wh = str(paths.warehouse)
    if "://" in wh:
        from urllib.parse import parse_qs, urlparse
        wh = (parse_qs(urlparse(wh).query).get("companion") or [""])[0]
    for f in (wh, wh + "-wal") if wh else ():
        out.append((f, _stat(f)))
    for d in (paths.manifests, paths.pipelines_dir, paths.learned, Path(paths.root) / "policy" if paths.root else None):
        if not d:
            continue
        out.append((str(d), _stat(d)))
        try:
            for f in sorted(Path(d).iterdir()):
                out.append((f.name, _stat(f)))
        except OSError:
            pass
    root = Path(paths.root) if paths.root else None
    from ..jobs import active_job_on_disk, waiting_versions
    job = _safe(lambda: active_job_on_disk(_jobs_dir(paths)), None) if root else None      # a table being built
    out.append(("job", (job or {}).get("job_id"), (job or {}).get("status")))
    out.append(("versions", tuple(_safe(lambda: [j["job_id"] for j in waiting_versions(_jobs_dir(paths))], []) if root else ())))
    for f in (paths.proposals, paths.history, paths.eval_summary, paths.thresholds,
              root / "workspace.yaml" if root else None, root / "clock.yaml" if root else None,
              state / "internal" / "loads.json"):              # a load asked for that has not begun yet (X8)
        if f:
            out.append((str(f), _stat(f)))
    out.append(("data", HD.arrivals(paths)))
    return tuple(out)


def beside(paths: Paths) -> int:
    """What pages show that no World holds: the dashboards (drafts, the one being made, the record) and the
    evidence of the checks the system ran."""
    root = Path(paths.root) if paths.root else None
    return folders_key(root / "dashboards" if root else None, Path(paths.proposals).parent / "_triage" if paths.proposals else None)


def version(seen, other: int) -> str:
    """One word for what a page was made from (brief X7, part 2): a page carries it, and asks the service
    every few seconds whether it is still the one (``version_now``)."""
    return f"{hash((seen, other)) & 0xffffffffffffffff:x}" if seen is not None else ""


def version_now(paths: Paths) -> str:
    """The same word for what is on record now. File times and one small read of the incident store
    (3 ms on 1,600 alerts): no gathering, no warehouse."""
    return version(inputs(paths), beside(paths))


def _store(key, w, gen: int) -> None:
    with HD._cache_lock:
        if gen != HD.GENERATION[0]:                       # a button was pressed meanwhile: not kept
            return
        if len(HD._cache) > 400:
            HD._cache.clear()
        HD._cache[key] = (time.monotonic(), w)


def _refresh(key, paths) -> None:
    with _flight_lock:
        if key in _refreshing:
            return
        _refreshing.add(key)
    gen = HD.GENERATION[0]

    def run():
        try:
            came, seen = HD.arrivals(paths), inputs(paths)                          # taken before: a change meanwhile is seen next time
            w = World(paths, None)
            w._inputs, w._arrived = seen, came
            _store(key, w, gen)
        except Exception:                                 # noqa: BLE001  (the next page gathers it itself)
            pass
        finally:
            with _flight_lock:
                _refreshing.discard(key)
    threading.Thread(target=run, name="world-refresh", daemon=True).start()


def _gather_now(key, paths) -> "World":
    """Gathered while the page waits; several pages asking at once wait for one gathering."""
    with _flight_lock:
        lock = _build_locks.setdefault(key, threading.Lock())
    with lock:
        with HD._cache_lock:
            hit = HD._cache.get(key)
        if hit is not None and time.monotonic() - hit[0] < KEEP_S and getattr(hit[1], "_arrived", None) == HD.arrivals(paths):
            return hit[1]
        gen = HD.GENERATION[0]
        came, seen = HD.arrivals(paths), inputs(paths)
        w = World(paths, None)
        w._inputs, w._arrived = seen, came
        _store(key, w, gen)
        return w


def keep_fresh(paths: Paths, stop: threading.Event, every: float = 5.0, log=None) -> None:
    """Run by the service in the background (brief X1, speed): every few seconds, when something the
    gathering read has changed (a detection pass, a load, a decision) or it is about to grow too old
    to show, gather again now, so the next page finds it ready instead of waiting 2-5 s. Page speed
    only: it reads what the pages read, and nothing is checked, loaded or changed."""
    key = ("ui-world", str(paths.manifests), str(paths.incidents), "None")
    while not stop.wait(every):
        try:
            with HD._cache_lock:
                hit = HD._cache.get(key)
            if hit is not None:
                age = time.monotonic() - hit[0]
                if age < KEEP_S or (age < STALE_S - 60 and getattr(hit[1], "_inputs", None) == inputs(paths)):
                    continue
            with _flight_lock:
                lock = _build_locks.setdefault(key, threading.Lock())
            with lock:                                     # a page asking meanwhile waits for this one
                gen = HD.GENERATION[0]
                came, seen = HD.arrivals(paths), inputs(paths)
                w = World(paths, None)
                w._inputs, w._arrived = seen, came
                _store(key, w, gen)
        except Exception as ex:                            # noqa: BLE001  (a page gathers for itself then)
            if log:
                log(f"page records: background gathering failed: {type(ex).__name__}: {ex}")
            stop.wait(60)


def concerned(inc: dict | None) -> list:
    """The other tables a finding is about: it is kept once for all that read its source (brief X8, D3)."""
    import json
    try:
        return list((json.loads((inc or {}).get("observed_json") or "{}") or {}).get("tables") or [])
    except (ValueError, TypeError, AttributeError):
        return []


class World:
    def __init__(self, paths: Paths, now: dt.datetime | None = None):
        self.paths = paths
        self.now = now or dt.datetime.now()
        self.root = Path(paths.root) if paths.root else Path(paths.manifests).parent
        self.ws = _safe(self._workspace, None)
        self.d = assemble(paths)
        self.scope = HD.scope_of(paths, {"range": [str(RECENT_DAYS)]}, now)
        self.clock_now = self.scope.clock_now          # the workspace's clock (replay: not the wall clock)
        if self.scope.replay:                          # "today" is the workspace's day: a real time is said by its date
            self.now = W.RealTime.fromisoformat(self.now.replace(tzinfo=None).isoformat())
        self.ing = _safe(lambda: HD.ingestion(paths, self.scope), {"sources": [], "loads": [], "totals": {}, "holds": {}})
        self.sto = _safe(lambda: HD.storage(paths, self.scope), {"tables": [], "quarantine_now": [], "bytes": None})
        self.qua = _safe(lambda: HD.quality(paths, self.scope), {"checks": {"runs": [], "checks": []}})
        self.holds = _safe(lambda: load_holds(paths), {})
        df = load_incidents(paths.incidents)
        self.incidents = df.to_dict("records") if len(df) else []
        self.open = unresolved(df).to_dict("records") if len(df) else []
        self.feed = self.d.get("feed") or []
        self.business = self.d.get("business") or {}
        self.ready = self.d.get("ready") or []
        self.tried = self.d.get("tried") or []           # tried in the test area, with an objection: a person may still take it
        self.pipelines = self.d.get("pipelines") or []
        self.by_pid = {p["pipeline_id"]: p for p in self.pipelines}
        self.runs = {p["pipeline_id"]: _safe(lambda p=p: self._latest_run(p["pipeline_id"]), None) for p in self.pipelines}
        self.layers = {p["pipeline_id"]: _safe(lambda p=p: self._layers(p["pipeline_id"]), None) for p in self.pipelines}
        self.contracts = {c["pipeline_id"]: c for c in _safe(self._contracts, [])}
        self._names()
        self.needs = self._needs()
        self.working = self._working()
        for n in self.needs:                               # the cause's address, from the one finding_state (4.1)
            if n.get("related"):
                n["related"] = self.related_sentence(n["incident"])[1]
        self.sources = self._sources()
        self.tables = self._tables()
        self.missing = self._missing()                     # confirmed by a person and not there (ledger.py)
        self.cleaned = self._cleaned()
        self.health = self._health()
        self.status = self.status_line()

    # ------------------------------------------------------------------ reading
    def _workspace(self):
        from ... import workspace as WS
        return WS.load(self.paths.root) if self.paths.root else None

    def _latest_run(self, pid: str):
        from ...runtime import metadata as M
        return M.latest_run(self.paths.warehouse, pid)

    def _layers(self, pid: str):
        from ..layers import tables_of
        return tables_of(self.ws, pid) if self.ws is not None else None

    def _contracts(self) -> list:
        from ..governance import load_contracts
        return load_contracts(self.paths.manifests)

    def _names(self) -> None:
        """What each source, table and column is called: the workspace's own friendly names
        (pipeline_agent/names.py) where it gives them; otherwise the id shown as words."""
        from ... import names as N
        self.names = _safe(lambda: N.load(self.paths.manifests), N.Names())

    def source_name(self, sid: str) -> str:
        """The source's friendly name; when a table is called the same, it says it is the source (X6)."""
        name = W.name(sid, self.names.name("source", sid))
        if not hasattr(self, "_table_names"):
            self._table_names = {self.table_name(p.get("destination") or p["pipeline_id"]).lower() for p in self.pipelines
                                 if not p.get("landing")} if hasattr(self, "pipelines") else set()
        return f"{name} (source)" if name.lower() in self._table_names else name

    def table_name(self, table: str) -> str:
        return W.name(table, self.names.name("table", table))

    def column_name(self, kind: str, ident: str, column: str) -> str:
        """A column of a source (``kind`` "source") or of a ready-to-use table ("table"). A table's
        column that has no words of its own takes those of the source column it carries, when the
        sources the table is built from agree on them."""
        own = self.names.column(kind, ident, column)
        if not own and kind == "table":
            t = self.table(ident) if hasattr(self, "tables") else None
            own = self.names.column_anywhere(column, sources=(t or {}).get("sources") or ()) if t else ""
        return W.name(column, own)

    def column_meaning(self, kind: str, ident: str, column: str) -> str:
        own = self.names.column_meaning(kind, ident, column)
        if not own and kind == "table":
            t = self.table(ident) if hasattr(self, "tables") else None
            found = {self.names.column_meaning("source", s, column) for s in (t or {}).get("sources") or ()} - {""}
            own = found.pop() if len(found) == 1 else ""
        return own

    def said(self, inc: dict) -> str:
        """What was seen, in this workspace's own words."""
        return P.said(inc, self.where(inc), self.names)

    def pipeline_table(self, pid: str) -> str:
        p = self.by_pid.get(pid)
        return (p or {}).get("destination") or pid

    def where(self, inc: dict) -> str:
        """Where something was found, in the workspace's own names (never an internal id)."""
        sid = str(inc.get("source_id") or "")
        if sid.startswith(("airflow.", "warehouse.")) or not sid:
            return self.table_name(self.pipeline_table(str(inc.get("pipeline_id") or "")))
        if sid.startswith("table."):                       # a table the warehouse checks watch (storage/watch.py)
            from ... import names as N
            return N.watched(self.names, sid)
        return self.source_name(sid)

    # ------------------------------------------------------------------ what waits for a person
    WORKING = ("open", "heal_queued", "healing", "applied", "verifying", "contained_pending")

    def _working(self) -> list:
        """What the system is still working on by itself (brief X3, 1.4): an open finding, found in new
        data, that does not wait for the person (yet). Home lists each as "being worked on", so an
        amber headline always has a visible reason; it is never counted as needing the person."""
        taken = {(n.get("incident") or {}).get("incident_id") for n in self.needs}
        out = []
        for inc in self.open:
            if inc["incident_id"] in taken or int(inc.get("backlog") or 0) or str(inc.get("status")) not in self.WORKING:
                continue
            if str(inc.get("status")) == "open" and str(inc.get("severity")) == "info":
                continue                              # noted and nothing more: no job works on it (brief X9, A6)
            if settling(inc):
                after = P.next_try(P._obs(inc)) or "The system tries it again by itself."
                out.append({"key": "working:" + inc["incident_id"], "kind": "working",
                            "title": f"{self.where(inc)}: a load failed and is tried again",
                            "text": f"{self.said(inc)} {after} Nothing is needed from you.",
                            "at": seen_at(inc), "pipeline_id": inc.get("pipeline_id"), "source_id": inc.get("source_id") or "",
                            "incident": inc})
                continue
            if self.nobody_works_on(inc):
                continue
            out.append({"key": "working:" + inc["incident_id"], "kind": "working",
                        "title": f"{P.name(inc.get('check_id') or '')}: being worked on",
                        "text": f"{self.said(inc)} Found in {self.where(inc)}. The system is working on it; "
                                "nothing is needed from you yet.",
                        "at": seen_at(inc), "pipeline_id": inc.get("pipeline_id"), "source_id": inc.get("source_id") or "",
                        "incident": inc})
        out.sort(key=lambda x: str(x["at"] or ""), reverse=True)
        return out

    def nobody_works_on(self, inc: dict) -> bool:
        """An open finding that no job has or will take up: it is never said to be worked on (brief X9, C5). The jobs
        are read from the state itself; where they cannot be read nothing is claimed here."""
        if str(inc.get("status")) != "open" or settling(inc) or getattr(self, "paths", None) is None:
            return False
        if getattr(self, "_jobs_of", None) is None:
            from ...state import read_only
            def read():
                rows = read_only(self.paths.incidents, "SELECT payload_json FROM jobs WHERE status IN ('queued','running')")
                return {i for r in rows for i in json.loads(r["payload_json"] or "{}").get("incident_ids") or []}
            self._jobs_of = _safe(read, False)
        return self._jobs_of is not False and inc["incident_id"] not in self._jobs_of

    def related_finding(self, inc: dict) -> dict | None:
        """For a failed load: the OPEN finding whose source and column its recorded reason names (brief
        X4, 4.2), or None. Only recorded fields are matched: the load's own words "<source>: <file> has
        no column '<column>'" against a finding of the same source whose check names that column (the
        column the contract expects, or the old name of a rename). Presentation only: nothing here
        changes what a finding is, or how many there are."""
        import re as _re
        if P.kind_of(str(inc.get("check_id") or "")) != "run_health.airflow_run_failed":
            return None
        text = str(P._obs(inc).get("text") or "")
        m = _re.search(r"(?:^|[\s:])([\w.\-]+): \S+ has no column '([^']+)'", text)
        if not m:
            return None
        src, col = m.group(1), m.group(2)
        # the failed table's own finding first: the same source can be read by other tables, each with its own
        mine = str(inc.get("pipeline_id") or "")
        for other in sorted(self.open, key=lambda o: str(o.get("pipeline_id") or "") != mine):
            if other.get("incident_id") == inc.get("incident_id") or str(other.get("source_id") or "") != src:
                continue
            kind = P.kind_of(str(other.get("check_id") or ""))
            if kind not in ("schema.columns_changed", "schema.renamed", "schema.missing_column"):
                continue                              # only these say that a column is not there under its name
            named = P.column_of(str(other.get("check_id") or ""))
            expected = {}
            try:
                expected = json.loads(other.get("expected_json") or "{}") or {}
            except ValueError:
                pass
            cols = {named.split("->", 1)[0], str((expected.get("column_contract") or {}).get("column") or "")}
            if kind == "schema.columns_changed":
                cols |= {c for x in (P._obs(other).get("per_file") or {}).values() for c in x.get("gone") or []}
            if col in cols:
                return other
        return None

    def related_sentence(self, inc: dict) -> tuple:
        """(sentence, address) for a failed load whose reason is an open finding, else ("", "")."""
        rel = self.related_finding(inc)
        if rel is None:
            return "", ""
        col = P.column_label(rel, P.column_of(str(rel.get("check_id") or "")), self.names)
        # while Home's lists are being made (``_needs`` asks this) there is no finding_state yet: the evidence
        # page; __init__ sets the address again from finding_state once both lists exist
        st = self.finding_state(rel) if hasattr(self, "working") else {}
        addr = f"/review/{st['review']}" if st.get("review") else f"/evidence/{rel['incident_id']}"
        return (f"It stopped because of the finding “{P.name(rel['check_id'])}” in {self.where(rel)}{f': {col}' if col else ''}; "
                "it closes when that is settled."), addr

    def _at_the_latest(self) -> str:
        """How long the system can be at it, so that a person knows when it is theirs again: the same limits the worker
        ends a repair by (workspace.yaml, limits)."""
        lim = getattr(self.ws, "limits", None) or {}
        return (f"A try that shows no sign of work for {W.count(int(lim.get('heal_time_limit_min', 30)), 'minute')}, or takes more than "
                f"{W.count(int(lim.get('heal_most_min', 240)), 'minute')} in all, is ended, and then it waits for you here.")

    def finding_state(self, inc: dict) -> dict:
        """Where one finding stands, ONE definition for Home, the evidence page, the review and the
        assistant (brief X4, 4.1): {"word", "next", "review"}. It reads the same lists Home shows: a
        finding that waits for the person (``needs``), one the system is working on (``working``), or
        the finding's own record (closed, or one that closes by itself)."""
        iid = inc.get("incident_id")
        need = next((n for n in self.needs if (n.get("incident") or {}).get("incident_id") == iid), None)
        prop = (need or {}).get("proposal") or {}
        # a review exists for a fix or a rule that waits for approval, or one approved and being verified; an
        # escalated proposal has none (its address said "This change is no longer waiting", found in X4, 7c)
        review = str(prop.get("proposal_id") or inc.get("proposal_id") or "") if (
            (need or {}).get("kind") in ("fix", "set_aside_proposal") or prop
            or str(inc.get("status")) in ("proposal_ready", "applied", "verifying")) else ""
        if need is not None:
            if need.get("kind") in ("fix", "set_aside_proposal"):
                return {"word": "a fix is ready for your approval" if need["kind"] == "fix" else
                        "a rule to set rows aside is ready for your approval",
                        "next": "It waits for you: open the review, then approve or reject the change. Nothing is changed "
                                "until you approve it.", "review": review, "need": need}
            if need.get("kind") == "sent_back":           # it stays on the person's list, and the system has it now
                return {"word": "being worked on, as you asked", "next": "The system is writing a change and trying it in the "
                        "test area; when it is ready you are asked to approve it.", "review": review, "need": need}
            if prop:
                return {"word": "a change was tried, and there is an objection to it: you decide", "next": "Open the change to see what was tried, "
                        "what speaks against it, and every table before and after. It can be approved all the same in the Engineer "
                        "view; or send it back with your own words, or close it.", "review": review, "need": need}
            return {"word": "waiting for you", "next": P.goes_away(inc), "review": review, "need": need}
        if any((x.get("incident") or {}).get("incident_id") == iid for x in self.working):
            st = str(inc.get("status") or "")
            word = ("approved fix being verified" if st in ("applied", "verifying") else "being worked on")
            nxt = ("The approved fix is being checked against the next load." if st in ("applied", "verifying") else
                   "The system is working on a fix. When it has one that passes every check in the test area, you "
                   "are asked to approve it; nothing is changed until then. It closes by itself when nothing has to be changed, or "
                   "when the cause goes away first (for example the source sends the file again, corrected). "
                   f"{self._at_the_latest()}")
            return {"word": word, "next": nxt, "review": review, "need": None}
        if str(inc.get("status")) == "open" and str(inc.get("severity")) == "info" and not int(inc.get("backlog") or 0):
            return {"word": "noted: nothing is being done about it, and nothing has to be", "next": P.goes_away(inc),
                    "review": review, "need": None}
        return {"word": P.state(inc), "next": P.goes_away(inc), "review": review, "need": None}

    def _needs(self) -> list:
        """Everything that waits for a person's decision, newest first. Each item:
        {key, kind, title, text, at, pipeline_id, source_id, incident (the record), proposal (the
        record), choices: [(action, case)], hold: the held load}."""
        from ..render import incident_choices
        out, taken = [], set()
        for r in self.ready:                                             # a change is ready for approval
            ids = r.get("incident_ids") or [r.get("incident_id")]
            taken.update(ids)
            inc = next((i for i in self.incidents if i["incident_id"] in ids), None) or {
                "check_id": r.get("check_id") or "", "source_id": "", "pipeline_id": r.get("pipeline_id"), "period": r.get("period")}
            contain = str(r.get("decision") or "").upper().startswith("CONTAIN")
            out.append({"key": "proposal:" + r["proposal_id"], "kind": "set_aside_proposal" if contain else "fix",
                        "title": P.fix_ready(inc, contain, self.where(inc), self.names)[0],
                        "text": P.fix_ready(inc, contain, self.where(inc), self.names)[1],
                        "at": r.get("created_at") or seen_at(inc), "pipeline_id": r.get("pipeline_id"),
                        "source_id": inc.get("source_id") or "", "incident": inc, "proposal": r, "choices": [], "hold": None})
        held = {h.get("incident_id"): (pid, h) for pid, hs in (self.holds or {}).items() for h in hs}
        tried = {r["proposal_id"]: r for r in self.tried}
        sent = self.sent_back()
        for inc in self.open:
            iid = inc["incident_id"]
            if iid in taken:
                continue
            back = sent.get(iid)
            if back is not None and back.get("occurrence") == inc.get("occurrence"):
                change = tried.get(inc.get("proposal_id")) if str(inc.get("status")) == "escalated" else None
                if change is None:
                    out.append(self._sent_back_need(inc, back))
                elif not any(x["proposal"] is change for x in out):      # one change, however many findings it is for
                    asked = str(back.get("instruction") or "").strip()
                    out.append({"key": "proposal:" + change["proposal_id"], "kind": "stuck", "at": seen_at(inc),
                                "title": f"What you asked for in {self.where(inc)} was tried, and there is an objection to it",
                                "text": (f"You asked: “{asked}”" + ("" if asked[-1:] in ".!?" else ".") + " " if asked else "")
                                + "The change is ready to look at, with what speaks against it and the tables before and after. "
                                  "You can approve it all the same, ask for something else, or close it.",
                                "table": self.pipeline_table(str(inc.get("pipeline_id") or "")), "pipeline_id": inc.get("pipeline_id"),
                                "source_id": inc.get("source_id") or "", "incident": inc, "proposal": change,
                                "choices": self.ways_out(inc), "hold": None})
                continue
            choices = incident_choices(inc)
            hold = held.get(iid)
            # something found in data that was already there when the system first looked is on record
            # (the engineers' incident list) and is not acted on: it does not wait for anybody
            decide = [c for c in choices if c[1] != "queue"
                      and not (c[1] == "column" and int(inc.get("backlog") or 0) and not int(inc.get("needs_human") or 0))]
            waits = bool(decide) or hold is not None or int(inc.get("needs_human") or 0) or \
                str(inc.get("status")) in ("escalated", "heal_failed")
            if not waits:
                continue
            if choices == [("load_again", "load")]:                  # its own title and words stay: a load failed
                choices = [*choices, ("report", "load")]
            col = P.column_label(inc, P.column_of(inc["check_id"]), self.names)
            kind = choices[0][1] if choices and choices[0][1] != "load" else ("hold" if hold else "stuck")
            title = {"column": f"A new column appeared in {self.where(inc)}",
                     "set_aside": f"Rows were set aside in {self.where(inc)}",
                     "table": f"{self.where(inc)} was changed outside a load",
                     "files": (lambda n: ("A file" if n == 1 else f"{n:,} files") + f" I cannot place, beside {self.where(inc)}")(
                         int(P._obs(inc).get("files") or 1)),
                     "reported": f"A problem was reported in {self.where(inc)}"}.get(kind, f"{P.name(inc['check_id'])}: {self.where(inc)}")
            text = {"column": f"It is called {col}. {self._ignoring(inc)}{self._while_undecided(inc)}",
                    "set_aside": self.said(inc) + " The good rows loaded; these are kept until you say whether they are bad or real.",
                    }.get(kind, self.said(inc))
            if hold is not None:
                text += (f" {self.table_name(self.pipeline_table(hold[0]))} is on hold: it keeps what it had "
                         + ("until you decide." if P.loadable(inc["check_id"]) else "until then. " + P.NOT_LOADABLE_WHY))
            rel_said, rel_at = self.related_sentence(inc)
            if rel_said:                                   # a failed load caused by an open finding: said once
                text += " " + rel_said
            short, found = text, ""
            if kind == "stuck" and not rel_said:           # what the agent found is never kept from the person (X6)
                found, why = self.agent_said(inc)
                text += " " + P.not_settled(inc, found, why)
            elif kind == "reported" and P.CONFIRMED in str(inc.get("reason") or ""):
                title = f"What you reported in {self.where(inc)} was repaired: is it right now?"
                text += (" The change you approved was installed, the table was loaded again, and every check passes. Look at the "
                         "table, then close this.")
            out.append({"key": "incident:" + iid, "kind": kind, "title": title, "text": text, "related": rel_at,
                        "table": self.pipeline_table(str(inc.get("pipeline_id") or "")),
                        "at": seen_at(inc), "pipeline_id": inc.get("pipeline_id"), "found": found, "short": short,
                        "source_id": inc.get("source_id") or "", "incident": inc,
                        "proposal": tried.get(inc.get("proposal_id")) if str(inc.get("status")) == "escalated" else None,
                        "choices": choices or (self.ways_out(inc) if kind == "stuck" else []), "hold": hold[1] if hold else None,
                        **({"tables": self.could_take(inc)} if ("load_column", "column") in choices else {})})
        out += self._versions()
        out.sort(key=lambda x: str(x["at"] or ""), reverse=True)
        return out

    def _versions(self) -> list:
        """New versions of tables that would take a column away or change what it holds, waiting for a yes or a no."""
        from ..jobs import waiting_versions
        out = []
        for j in _safe(lambda: waiting_versions(_jobs_dir(self.paths)), []) if getattr(self, "paths", None) and self.paths.root else []:
            pid = j["pipeline_id"]
            name = self.table_name(self.pipeline_table(pid))
            out.append({"key": "version:" + j["job_id"], "kind": "version", "title": f"A new version of {name} would change its columns",
                        "text": f"The rebuilt table was tried and {j['difference']['text']} The table in use stays as it is until you decide.",
                        "at": j.get("finished_at"), "pipeline_id": pid, "source_id": "", "incident": {}, "proposal": None,
                        "choices": [], "hold": None, "job": j["job_id"]})
        return out

    @staticmethod
    def ways_out(inc: dict) -> list:
        """What a person can do about a finding the system could not settle, where it is shown first: ask again in
        their own words, and close it (brief AC, stage 1: no state without a way out)."""
        from ...lifecycle import person_can
        can = person_can(inc, None)
        return [*([("treat", "stuck")] if not can["send_back"] else []), *([("close", "stuck")] if not can["close"] else [])]

    def could_take(self, inc: dict) -> list:
        """[(pipeline, its table's name)] of every table that could take a new column of this source: those that
        read it and do not leave the column out already (brief X9, A2)."""
        from ...lifecycle import optional_columns
        col, sid = P.column_of(inc.get("check_id") or ""), str(inc.get("source_id") or "")
        if getattr(self, "paths", None) is None:
            return []
        try:
            ign = optional_columns(self.paths.manifests, "ignored_columns")
        except (OSError, ValueError):
            ign = {}
        pids = [p["pipeline_id"] for p in self.pipelines if sid in (p.get("sources") or [])
                and col not in ((ign.get(p["pipeline_id"]) or {}).get(sid) or [])]
        return [(p, self.table_name(self.pipeline_table(p))) for p in pids]

    def _ignoring(self, inc: dict) -> str:
        """Which other tables of the source leave this column out already: loading it for one table changes
        nothing for them (brief X8, C5)."""
        from ...lifecycle import optional_columns
        col = P.column_of(inc.get("check_id") or "")
        try:
            ign = optional_columns(self.paths.manifests, "ignored_columns")
        except (OSError, ValueError):
            return ""
        them = [self.table_name(self.pipeline_table(p)) for p, by in sorted(ign.items()) if col in (by.get(inc.get("source_id")) or [])]
        if not them:
            return ""
        return (f"{" and ".join(them)} {'leaves' if len(them) == 1 else 'leave'} this column out, as you decided; "
                "loading it here does not change that. ")

    def _while_undecided(self, inc: dict) -> str:
        """What happens to the tables that read this source until a person decides, from their last loads: never
        that they keep loading when one of them did not (brief X8)."""
        readers = [p for p in self.pipelines if inc.get("source_id") in (p.get("sources") or [])] or \
            [p for p in self.pipelines if p["pipeline_id"] == inc.get("pipeline_id")]
        stopped = [p for p in readers if str((self.runs.get(p["pipeline_id"]) or {}).get("status")) == "failed"
                   or (self.holds or {}).get(p["pipeline_id"])]
        if not stopped:
            return "Your tables keep loading as before until you decide."
        said = ", ".join(self.table_name(p.get("destination") or p["pipeline_id"]) for p in stopped[:4])
        one = len(stopped) == 1
        return (f"The newest data is not in {said}{f' and {len(stopped) - 4} more' if len(stopped) > 4 else ''}: "
                + ("its last load did not go through, and it keeps" if one else "their last loads did not go through, and they keep")
                + " what was there before.")

    @property
    def cards(self) -> list:
        """``_cards`` of ``needs`` as it is now: one count can never be of an older list than the other."""
        if getattr(self, "_cards_of", None) is None or self._cards_of[0] is not self.needs:
            self._cards_of = (self.needs, self._cards())
        return self._cards_of[1]

    def _cases(self) -> dict:
        """{finding: the case it belongs to} (cases.py); {} for a workspace whose record has none yet."""
        from ...state import read_only
        rows = _safe(lambda: read_only(self.paths.incidents, "SELECT c.incident_id, c.case_id FROM cases c JOIN incidents i ON "
                                       "i.incident_id=c.incident_id AND i.occurrence=c.occurrence"), []) if getattr(self, "paths", None) else []
        return {r["incident_id"]: r["case_id"] for r in rows}

    def case(self, case_id: str) -> list:
        """The findings of one case, in the order of the deliveries."""
        of = self._cases()
        got = [i for i in self.incidents if of.get(i["incident_id"], i["incident_id"]) == case_id]
        return sorted(got, key=lambda i: (str(i.get("period") or ""), str(i["incident_id"])))

    def _cards(self) -> list:
        """``needs`` as Home and Activity show and count them (brief X6): one bad file is ONE card that
        lists its parts, however many checks and tables found something in it. Presentation only: every
        finding, and every decision about it, is as it was. [{"key", "title", "text", "at", "parts": [need]}]."""
        groups, cases = {}, self._cases()
        for n in self.needs:
            if not n.get("incident"):                                         # a decision about no finding: a card of its own
                groups[n.get("key") or f"need-{len(groups)}"] = [n]
                continue
            inc = self.related_finding(n["incident"]) or n["incident"]        # a failed load goes with its cause
            sid, per = str(inc.get("source_id") or ""), str(inc.get("period") or "-")
            one_file = sid and per not in ("", "-") and not sid.startswith(("table.", "airflow.", "warehouse.")) \
                and P.kind_of(str(inc.get("check_id") or "")) != "person.report"
            own = cases.get(str(inc.get("incident_id") or ""))
            groups.setdefault(("case", own) if one_file and own else (sid, per) if one_file else n["key"], []).append(n)
        out = []
        for key, parts in groups.items():
            card = {**{k: parts[0].get(k) for k in ("key", "title", "text", "at")}, "parts": parts}
            if len(parts) > 1:
                same = [n["title"] for n in parts]
                for n in parts:                                   # two parts never read the same: each names its table
                    if same.count(n["title"]) > 1:
                        n["title"] += f" (for the table {self.table_name(self.pipeline_table(str(n['pipeline_id'] or '')))})"
                about = [self.related_finding(n["incident"]) or n["incident"] for n in parts]
                sid, days = str(about[0].get("source_id") or ""), sorted({str(x.get("period") or "") for x in about})
                if len(days) == 1:
                    card.update(title=f"{self.source_name(sid)}, {W.period_word(days[0])}: one file, {len(parts)} things to decide",
                                text="Everything below comes from this one delivered file.")
                else:
                    card.update(title=f"{self.source_name(sid)}: the same in {len(days)} deliveries, {W.period_word(days[0])} to "
                                f"{W.period_word(days[-1])}", text=f"{len(parts)} findings, one case: what is decided for the first is "
                                "tried on the others too, and those it answers close with it.")
                if isinstance(key, tuple) and key[0] == "case":
                    card["case"] = key[1]
                found = {n.get("found") or "" for n in parts}            # one explanation of them all is said once
                if len(found) == 1 and (one := found.pop()):
                    card["text"] += f" What the system found: {one}"
                    for n in parts:
                        n["text"] = n.get("short") or n["text"]
            out.append(card)
        return out

    # ---- something a person sent back ("Treat this differently"), brief X1 F3
    def sent_back(self) -> dict:
        """{incident id: what the person asked} for every incident a person sent back with an instruction."""
        from ...state import read_only
        out = {}
        for r in _safe(lambda: read_only(self.paths.incidents, "SELECT key, value FROM meta WHERE key LIKE 'owned:%'"), []):
            try:
                doc = json.loads(r["value"])
            except (ValueError, TypeError):
                continue
            if isinstance(doc, dict) and doc.get("why") == "instruction":
                out[str(r["key"]).split(":", 1)[1]] = doc
        return out

    def _sent_back_need(self, inc: dict, back: dict) -> dict:
        """A sent-back incident stays under "needs you" from the moment it is sent back: while the
        system works on it, and with the outcome when no change can be offered (why, and what next)."""
        iid, status = inc["incident_id"], str(inc.get("status") or "")
        said = str(back.get("instruction") or "").strip()
        # the person's words end the sentence when they end with a stop of their own
        asked = (f"You chose “{back['pressed']}”." if back.get("pressed") else
                 f"You asked: “{said}”" + ("" if said[-1:] in ".!?" else "."))
        base = {"key": "incident:" + iid, "at": back.get("at") or seen_at(inc),
                "pipeline_id": inc.get("pipeline_id"), "source_id": inc.get("source_id") or "", "incident": inc,
                "proposal": None, "hold": None, "instruction": back.get("pressed") or back.get("instruction") or ""}
        choices, rest = [("resolve", "sent_back"), ("treat", "sent_back")], "You can close this, or send it back with different words."
        if str(inc.get("check_id") or "").startswith("schema.new_column:"):      # its two decisions stay open (brief X9, A8)
            base["also"] = [("load_column", "column"), ("ignore_column", "column")]
            rest = "You can still have it loaded or ignore the column, close this, or send it back with different words."
            base["tables"] = self.could_take(inc)
        if status in ("heal_failed", "escalated"):
            why = self.trial_why(inc.get("proposal_id"), status)
            return {**base, "kind": "sent_back_ended", "choices": choices,
                    "title": f"What you asked for in {self.where(inc)} could not be offered as a change",
                    "text": f"{asked} {why} Nothing was changed. {rest}"}
        if status == "open" and P.CONFIRMED in str(inc.get("reason") or ""):     # only the person closes it
            return {**base, "kind": "sent_back_ended", "choices": choices,
                    "title": f"The change you asked for in {self.where(inc)} is in place: is it right now?",
                    "text": f"{asked} The change you approved was installed, the table was loaded again, and every check passes. "
                            "Look at the table, then close this, or send it back with different words."}
        if status == "open" and int(inc.get("needs_human") or 0):        # the change it led to was rejected: nothing runs
            return {**base, "kind": "sent_back_ended", "choices": choices,
                    "title": f"You rejected the change for {self.where(inc)}: say what should happen instead",
                    "text": f"{asked} The change that came of it was rejected, so nothing was changed and nothing is "
                            f"being worked on. {rest}"}
        return {**base, "kind": "sent_back", "choices": [],
                "title": f"You sent back {self.where(inc)}: the system is working on it",
                "text": f"{asked} It is writing a change and trying it in the test area; when it is ready you are "
                        "asked to approve it here. If no change can be made, this says why."}

    def agent_said(self, inc: dict) -> tuple[str, str]:
        """(what the healing agent found, why no fix is offered) of a finding it could not fix ("" each)."""
        pid = str(inc.get("proposal_id") or "")
        if not pid:
            return "", ""
        return self.diagnosis_of(pid), (self.trial_why(pid, str(inc.get("status") or ""))
                                        if str(inc.get("status")) in ("heal_failed", "escalated") else "")

    def diagnosis_of(self, proposal_id: str) -> str:
        """What the agent found, in a sentence or two, for one proposal ("" when it said nothing)."""
        from ...healing import diagnosis as D
        b = Path(self.paths.proposals).parent
        d = next((x for x in (b / proposal_id, b / "_archive" / proposal_id) if x.is_dir()), None)
        return W.scrub(D.short(d)) if d else ""

    def trial_why(self, proposal_id, status: str = "") -> str:
        """Why a change could not be offered, in plain words, from what its trial recorded."""
        d = Path(self.paths.proposals).parent / str(proposal_id or "-")
        try:
            v = json.loads((d / "validation.json").read_text())
        except (OSError, ValueError):
            v = None
        try:
            dec = json.loads((d / "decision.json").read_text())
        except (OSError, ValueError):
            dec = {}
        if str(dec.get("decision") or "").upper().startswith("NO_CHANGE"):
            said = str(dec.get("root_cause") or "").strip()
            left = (v or {}).get("no_change") or {}
            if status == "heal_failed" and left:
                return ("The system looked at it and would change nothing" + (f": “{W.scrub(said)}”" if said else "") + ". But the "
                        f"pipeline as it is does not get through all the files: {W.scrub(left.get('why') or 'no reason was recorded')}.")
            return ("The system looked at it again and recommends changing nothing"
                    + (f": “{said}”" if said else "") + ".")
        if str(dec.get("decision") or "").upper().startswith("ESCALATE"):
            from . import change as C
            if C.decide(dec, {}):
                return ("What the right change is depends on your answer to what only you can decide. Send it back with your "
                        "answer, and a change is made from it.")
            return "The system decided this is not something a change to the pipeline can fix."
        if not proposal_id or v is None:
            return "The system could not finish its work on it (it stopped before it had a change to try)."
        if v.get("skipped") == "no decision":              # an agent run always ends in an answer (brief AC, stage 1)
            said = " ".join(str(v.get("said") or "").split())
            if said:
                return ("The agent looked at it and ended without a decision, so no change was made. The last thing it said: "
                        f"“{W.scrub(said)}”")
            return "The agent stopped without an answer, so no change was made. You can ask it again."
        if v.get("skipped") == "live files changed":
            return ("Files of the workspace were changed from outside while the system worked on it, so its change was not trusted "
                    "and not tried.")
        if v.get("skipped") == "changed meanwhile":
            return ("This table was changed by an approval while the system worked on it, so the change was made for an earlier "
                    "version of the table and was not tried. Send it back to have it worked on again.")
        from . import change as C
        pid = self._pipeline_of_proposal(d)
        desc = {str(c.get("id")): str(c.get("description") or "") for c in (self.contracts.get(pid) or {}).get("checks") or []
                if isinstance(c, dict) and c.get("description")}
        why = C.refused(v, self.source_name, desc, self.tables_by_pipeline())
        if why:
            head = ("A change was tried in the test area: all the files load with it and every check of the tables passes, but there is an "
                    "objection to it. " if v.get("outcome") == "TRIED_NOT_PROVEN" else "The change was tried in the test area and is not offered. ")
            return head + " ".join(why[:4]) + (
                f" And {len(why) - 4} more." if len(why) > 4 else "")
        return "The trial of the change did not pass."

    def _pipeline_of_proposal(self, folder: Path) -> str:
        try:
            return str(json.loads((folder / "case.json").read_text())["pipeline_id"])
        except (OSError, ValueError, KeyError):
            return ""

    def tables_by_pipeline(self) -> dict:
        """{pipeline: the name its table is shown under}."""
        return {p["pipeline_id"]: self.table_name(p.get("destination") or p["pipeline_id"]) for p in self.pipelines}

    def needs_for(self, pid: str = "", sid: str = "") -> list:
        return [n for n in self.needs if (pid and (n["pipeline_id"] == pid or pid in concerned(n.get("incident"))))
                or (sid and n["source_id"] == sid)]

    # ------------------------------------------------------------------ coming in
    def _sources(self) -> list:
        """One entry per source: {id, name, cadence, schedule, state, pipelines, counts, latest,
        files, last_arrival, format}. The state is one of the words of words.py."""
        out = []
        for s in self.ing.get("sources") or []:
            sid = s["source_id"]
            latest = s.get("latest") or {}
            st = {"missing": W.MISSING, "incomplete": W.INCOMPLETE, "late": W.LATE, "still arriving": W.ARRIVING,
                  "on time": W.ON_TIME}.get(str(latest.get("state") or ""), None)
            if st is None:                              # no schedule (or nothing due yet): it is there, or it is not
                st = W.AVAILABLE if (s.get("files") or s.get("cadence") == "static") else W.MISSING
            if self.needs_for(sid=sid):
                st = W.NEEDS_YOU
            out.append({"id": sid, "name": self.source_name(sid), "cadence": s.get("cadence"), "schedule": s.get("schedule"),
                        "state": st, "pipelines": list(s.get("pipelines") or []), "counts": dict(s.get("counts") or {}),
                        "latest": latest, "files": s.get("files") or 0, "last_arrival": s.get("last_arrival"),
                        "format": s.get("format"), "slots": s.get("slots") or []})
        return out

    def source(self, sid: str) -> dict | None:
        return next((s for s in self.sources if s["id"] == sid), None)

    # ------------------------------------------------------------------ ready to use
    def _tables(self) -> list:
        """One entry per ready-to-use table: {table, name, pipeline_id, state, why, rows, loaded_at,
        brief, sources, run, checks: (passed, total)}."""
        out, making = [], self._being_built()
        problem = {s["id"]: s["state"] for s in self.sources if s["state"] in (W.MISSING, W.INCOMPLETE)}
        unseen = self.not_checked
        for p in self.pipelines:
            if p.get("landing"):                         # it only lands sources: it keeps no ready-to-use table
                continue
            pid, run = p["pipeline_id"], self.runs.get(p["pipeline_id"])
            checks = (run or {}).get("checks") or []
            state, why = W.FRESH, ""
            if pid in making and p.get("rows") is None and not p.get("last_loaded_at"):
                state, why = W.BUILDING, "its first load is on its way"
            elif p.get("rows") is None and not p.get("last_loaded_at"):
                state, why = W.NOT_LOADED, "it has never been loaded"
            elif self.holds.get(pid):
                state, why = W.ON_HOLD, "its loads are held until you decide"
            elif run and str(run.get("status")) == "failed":
                state, why = W.BEHIND, self._failed_why(run)
            elif run and str(run.get("status")) == "running" and run.get("tries"):
                state, why = W.BEHIND, "its last load failed and is being tried again now"
            elif self._loading(pid, run):
                state, why = W.LOADING, "new files are here and their load is under way"
            else:
                owed = [self.source_name(s) for s in p.get("sources") or [] if s in problem]
                new = [s for s in p.get("sources") or [] if s in unseen]
                if new:
                    state, why = W.LOADING, WAITS_FOR_CHECK
                elif lost := [s for s in p.get("sources") or [] if s in self.unplaced]:
                    n = sum(len(self.unplaced[s]) for s in lost)
                    state, why = W.BEHIND, (f"{W.count(n, 'file')} beside {', '.join(self.source_name(s) for s in lost)} "
                                            f"{'belongs' if n == 1 else 'belong'} nowhere, so {'its rows are' if n == 1 else 'their rows are'} in no table")
                elif owed:
                    state, why = W.BEHIND, f"a file of {', '.join(owed)} is {problem[next(s for s in p['sources'] if s in problem)]}"
            out.append({"table": p.get("destination") or pid, "name": self.table_name(p.get("destination") or pid),
                        "pipeline_id": pid, "state": state, "why": why, "rows": p.get("rows"),
                        "loaded_at": p.get("last_loaded_at"), "brief": str(p.get("brief") or ""),
                        "sources": list(p.get("sources") or []), "run": run, "load_mode": p.get("load_mode"),
                        "version": p.get("version"),
                        "checks": (sum(1 for c in checks if c.get("passed")), len(checks))})
        return out

    def _failed_why(self, run: dict) -> str:
        """What a failed load means for its table now: when it is tried again, or what it waits for."""
        from ...runtime import settle as SE
        if SE.same_answer(run.get("error")):
            return "its last load failed on what the files hold; it loads again when a file or a rule changes"
        at = _safe(lambda: SE.again_at(run, SE.times_again(self.paths.warehouse, run["run_id"])), None)
        if at is None:
            return "its last load failed"
        t = W.parse_time(at)
        return "its last load failed; the system tries it again " + (
            f"by itself, at {t:%H:%M} at the latest" if t and t > dt.datetime.now() else "by itself, now")

    @property
    def not_checked(self) -> dict:
        """{source: [file]} that arrived since the last check (health_data.not_checked_yet)."""
        if getattr(self, "_not_checked", None) is None:
            self._not_checked = _safe(lambda: HD.not_checked_yet(self.paths, self.ing["model"]), {}) if self.ing.get("model") else {}
        return self._not_checked

    @property
    def unplaced(self) -> dict:
        """{source: [file]} of the files in the data folder that belong nowhere (ledger.py), as the folder is now:
        while there is one, nobody can say that the tables hold everything that was delivered."""
        if getattr(self, "_unplaced", None) is None:
            from ... import ledger as LG
            self._unplaced = {}
            for p in _safe(lambda: HD.places(self.paths, self.ing["model"]), []) if self.ing.get("model") else []:
                if p.kind == LG.UNPLACED:
                    self._unplaced.setdefault(p.near, []).append(p.rel)
        return self._unplaced

    def _loading(self, pid: str, run: dict | None) -> bool:
        """Are new files of this table here whose load has not ended? A load that runs (unless it already
        found nothing new to do), or one the service asked for that has not begun yet."""
        if run and str(run.get("status")) == "running":
            asked = str(run.get("run_id") or "").startswith(("arrival__", "rerun__", "anyway__", "released__"))
            return run.get("plan_kind") != "none" and bool(run.get("plan_kind") or asked)
        if getattr(self, "_load_asks", None) is None:
            def read():
                return json.loads((self.root / "state" / "internal" / "loads.json").read_text())["loads"]
            self._load_asks = {}
            for r in _safe(read, []) if self.root else []:
                if r.get("run_id") and not r.get("skipped"):
                    self._load_asks[r.get("pipeline_id")] = r
        r = self._load_asks.get(pid)
        if not r or (run and run.get("run_id") == r["run_id"]):
            return False
        t, began = W.parse_time(r.get("requested_at")), W.parse_time((run or {}).get("started_at"))
        return bool(t and dt.datetime.now() - t < dt.timedelta(minutes=30) and (began is None or began < t))

    def _being_built(self) -> set:
        """The pipelines a job is making now (the setup's build, or New pipeline)."""
        from ..jobs import active_job_on_disk
        job = active_job_on_disk(_jobs_dir(self.paths))
        return {str(job["pipeline_id"])} if job and job.get("pipeline_id") else set()

    def _missing(self) -> list:
        """The tables a person confirmed that are not there: being built, or not built with the reason (ledger.missing)."""
        from ... import ledger as LG
        root = getattr(self.paths, "root", None)
        have = {t["pipeline_id"] for t in self.tables}
        return [t for t in _safe(lambda: LG.missing(root, self.paths.manifests, self._being_built()), []) if t["table"] not in have] if root else []

    def missing_said(self) -> str:
        """The tables that are not there, for the headline ("" when every confirmed table is)."""
        from ... import ledger as LG
        out = []
        for state, one, many in ((LG.MISSING, "is not built", "are not built"), (LG.MAKING, "is being built", "are being built")):
            names = [t["name"] for t in self.missing if t["state"] == state]
            if names:
                out.append(", ".join(names[:3]) + (f" and {len(names) - 3} more" if len(names) > 3 else "") + f" {one if len(names) == 1 else many}")
        return ". ".join(out) + "." if out else ""

    def not_up_to_date(self) -> list:
        """THE one definition of "up to date" (brief X3, 1.1): a ready-to-use table is up to date when
        its state is fresh. Home's headline, the Storage vital, the Storage page and the assistant
        all count from here; "loaded" (ever loaded at least once) is a different figure."""
        return [t for t in self.tables if t["state"] not in (W.FRESH, W.BUILDING, W.LOADING)]

    def table(self, table: str) -> dict | None:
        return next((t for t in self.tables if t["table"] == table or t["pipeline_id"] == table), None)

    # ------------------------------------------------------------------ cleaned
    def _cleaned(self) -> list:
        """One entry per cleaned table (the dbt project's cleaned layer): {source_id, name, state,
        set_aside, rows, loaded_at, pipelines}. Empty when the workspace has no cleaned layer."""
        aside = {}
        for q in self.sto.get("quarantine_now") or []:
            aside[q.get("source_id")] = aside.get(q.get("source_id"), 0) + int(q.get("rows") or 0)
        seen = {}
        for pid, lay in self.layers.items():
            for t in (lay or {}).get("tables") or []:
                if t.get("layer") != "cleaned":
                    continue
                sid = t["table"]
                x = seen.setdefault(sid, {"source_id": sid, "name": self.source_name(sid), "rows": t.get("rows"),
                                          "loaded_at": t.get("loaded_at"), "pipelines": [], "failed": 0, "checked": 0})
                x["pipelines"].append(pid)
                if str(t.get("loaded_at") or "") > str(x.get("loaded_at") or ""):
                    x["rows"], x["loaded_at"] = t.get("rows"), t.get("loaded_at")
                for c in (self.runs.get(pid) or {}).get("checks") or []:
                    if str(c.get("check_id") or "").startswith(f"cleaned.{sid}."):
                        x["checked"] += 1
                        x["failed"] += 0 if c.get("passed") else 1
        out = []
        for sid, x in seen.items():
            n = aside.get(sid, 0)
            x["set_aside"] = n
            x["state"] = (W.NOT_LOADED if x["rows"] is None else W.CHECK_FAILED if x["failed"]
                          else f"{W.count(n, 'row')} set aside" if n else W.PASSED)
            out.append(x)
        order = {s["id"]: i for i, s in enumerate(self.sources)}
        out.sort(key=lambda x: order.get(x["source_id"], 999))
        return out

    def business_groups(self) -> list:
        """The open business alerts by kind (business.by_kind): [{"rule_id", "name", "open", "new",
        "newest": [what it says], "at"}], the kinds with something new first."""
        from ... import business as B
        if getattr(self, "_biz", None) is None:
            self._biz = [{**g, "newest": [self.alert_says(a) for a in g["newest"]]} for g in
                         B.by_kind(_safe(lambda: B.alerts(self.paths.incidents, status="open", limit=10 ** 6), []),
                                   _safe(lambda: B.beyond(self.paths.incidents), {}))]
        return self._biz

    def alert_says(self, a: dict) -> str:
        """One business alert in its one wording (business.details)."""
        from ... import business as B
        rules = {r["id"]: r for r in _safe(lambda: B.load(self.root)["rules"], [])}
        return B.details(a, rules.get(a.get("rule_id")), self.names)

    def worth(self) -> list:
        """What is worth knowing and told (worth.py): [{at, title, text, key, kind}], newest first."""
        from ... import worth as WO
        out = []
        for n in _safe(lambda: WO.told(self.paths.incidents, self.root), []):
            title, text = WO.says(n, self.source_name(n["source_id"]),
                                  self.column_name("source", n["source_id"], n["column"]) if n["column"] else "")
            out.append({"at": n["at"], "title": title, "text": text, "key": n["key"], "kind": n["kind"]})
        return out

    def business_news(self) -> str:
        """What happened in the business in the last days and is still open, for the headline: ""
        when nothing did. What was already in the data when its rule was set up is not news."""
        from ... import business as B
        since = (self.now - dt.timedelta(days=RECENT_DAYS)).isoformat(timespec="seconds")
        new = B.by_kind([a for a in _safe(lambda: B.alerts(self.paths.incidents, status="open", limit=10 ** 6), [])
                         if not a.get("existing") and str(a.get("raised_at") or "") >= since])
        if not new:
            return ""
        n = sum(g["new"] for g in new)
        if n == 1:
            return f"New in your business: {new[0]['name']}. {self.alert_says(new[0]['newest'][0])}"
        return "New in your business: " + ", ".join(f"{g['name']} ({g['new']:,})" for g in new[:4]) + (
            f" and {len(new) - 4} more kinds" if len(new) > 4 else "") + "."

    def set_aside_now(self, pid: str = "") -> int:
        return sum(int(q.get("rows") or 0) for q in self.sto.get("quarantine_now") or []
                   if not pid or q.get("pipeline_id") == pid)

    # ------------------------------------------------------------------ how a table is built
    def built_from(self, pid: str) -> list:
        """The steps that give a ready table, from the dbt project's own record of what depends on
        what: [{"source_id", "name", "cleaned": bool}] in the order the contract names them. A
        pipeline that is not a dbt one is built straight from its sources."""
        p = self.by_pid.get(pid) or {}
        lay = self.layers.get(pid) or {}
        nodes = {n["name"]: n for n in ((lay.get("lineage") or {}).get("nodes") or [])}
        target = next((n for n in nodes.values() if n.get("layer") == "ready" and n.get("kind") == "model"
                       and n["name"] == (p.get("destination") or pid)), None)
        found = []
        if target:
            stack, seen = list(target.get("depends_on") or []), set()
            while stack:
                n = nodes.get(stack.pop(0))
                if not n or n["name"] in seen:
                    continue
                seen.add(n["name"])
                if n.get("layer") == "cleaned":
                    src = next((d for d in n.get("depends_on") or [] if (nodes.get(d) or {}).get("kind") == "source"), None)
                    found.append({"source_id": src or n.get("table") or n["name"], "cleaned": True})
                elif n.get("kind") == "source":
                    found.append({"source_id": n["name"], "cleaned": False})
                else:
                    stack.extend(n.get("depends_on") or [])
        if not found:
            found = [{"source_id": s, "cleaned": False} for s in p.get("sources") or []]
        order = {s: i for i, s in enumerate(p.get("sources") or [])}
        found.sort(key=lambda f: order.get(f["source_id"], 999))
        for f in found:
            f["name"] = self.source_name(f["source_id"])
        return found

    # ------------------------------------------------------------------ the four health questions
    def _health(self) -> dict:
        now = self.now
        today = self.clock_now.date().isoformat()
        slots = [x for s in self.sources for x in s["slots"]]
        due_today = [x for x in slots if str(x.get("day")) == today and x.get("state") != "not due"]
        on_time = sum(1 for x in due_today if x.get("state") == "on time")
        late = sum(1 for x in due_today if x.get("state") in ("late", "missing", "incomplete"))
        arriving = sum(1 for x in due_today if x.get("state") == "still arriving")
        bad_sources = [s for s in self.sources if s["state"] in (W.MISSING, W.INCOMPLETE, W.LATE)]
        why = [f"{s['name']} is {s['state']}" for s in bad_sources]
        if late and not why:
            why = [f"{W.count(late, 'file')} due today {'is' if late == 1 else 'are'} late or missing"]
        ingestion = {"state": W.LOOK if why else W.GOOD, "expected": len(due_today), "on_time": on_time,
                     "late": late, "arriving": arriving, "why": why,
                     "rows": [self._on_time_row(s) for s in self.sources]}
        ingestion["line"] = self._ingestion_line(ingestion)

        loaded = [t for t in self.tables if t["state"] != W.NOT_LOADED]
        held = sum(len(v) for v in (self.holds or {}).values())
        meds = sorted(x["median_after_ready"] for x in self.ing.get("loads") or [] if x.get("median_after_ready") is not None)
        typical = meds[len(meds) // 2] if meds else None
        not_fresh = self.not_up_to_date()
        absent = [t for t in self.missing if t["state"] == "not built"]
        storage = {"state": W.LOOK if not_fresh or absent else W.GOOD, "missing": self.missing, "loaded": len(loaded), "tables": len(self.tables),
                   "up_to_date": sum(1 for t in self.tables if t["state"] == W.FRESH),
                   "held": held, "typical_s": typical, "why": [f"{t['name']} is {t['state']}" for t in [*not_fresh, *absent]],
                   "rows": [{"name": t["name"], "table": t["table"], "loaded_at": t["loaded_at"], "state": t["state"],
                             "fraction": self._recency(t["loaded_at"], now), "value": W.ago(t["loaded_at"], now)}
                            for t in self.tables]}

        runs = (self.qua.get("checks") or {}).get("runs") or []
        day = now.date()
        passed_today = sum(int(r.get("checks_total") or 0) - int(r.get("checks_failed") or 0) for r in runs
                           if (W.parse_time(r.get("started_at")) or dt.datetime.min).date() == day)
        quality = {**self.quality_of(), "passed_today": passed_today}
        querying = self._querying()
        return {"ingestion": ingestion, "storage": storage, "quality": quality, "querying": querying}

    def quality_of(self, pid: str = "") -> dict:
        """What the last load of every table (``pid``: of one pipeline's table) says of its data. A load that
        failed, data that is held and a problem found in the newest data are never "every check passed"."""
        tables = [t for t in self.tables if not pid or t["pipeline_id"] == pid]
        kinds, failing = {}, []
        for t in tables:
            for c in (t["run"] or {}).get("checks") or []:
                a = kinds.setdefault(check_kind(c.get("check_type")), [0, 0])
                a[1] += 1
                if c.get("passed"):
                    a[0] += 1
                else:
                    failing.append((t["name"], c))
        mine = [i for i in self.open if not pid or i.get("pipeline_id") == pid or pid in concerned(i)]
        failed = {i.get("pipeline_id") for i in mine if P.kind_of(i["check_id"]) == "run_health.airflow_run_failed"}
        unchecked = [t for t in tables if t["state"] == W.ON_HOLD or t["pipeline_id"] in failed
                     or str((t["run"] or {}).get("status")) == "failed"]
        found = [i for i in mine if not int(i.get("backlog") or 0) and not str(i["check_id"]).startswith("run_health.")]
        return {"state": W.LOOK if failing or unchecked or found else W.GOOD, "waiting": len(self.cards),
                "set_aside": self.set_aside_now(pid),
                "why": [f"a check of {n} failed at its last load" for n, _ in failing[:5]]
                + [f"the newest data of {t['name']} is not loaded yet" for t in unchecked[:5]]
                + [f"{P.name(i['check_id'])}: {self.where(i)}" for i in found[:5]],
                "line": (f"{W.count(len(failing), 'check')} failed at the last load" if failing else
                         f"{W.count(len(found), 'problem')} found in the newest data" if found else
                         f"The newest load of {W.count(len(unchecked), 'table')} did not finish its checks" if unchecked else
                         "Every check passed at the last load"),
                "rows": [{"name": k, "passed": a[0], "total": a[1]} for k, a in
                         sorted(kinds.items(), key=lambda kv: KIND_ORDER.index(kv[0]) if kv[0] in KIND_ORDER else 99)],
                "failing": failing}

    @staticmethod
    def _ingestion_line(ing: dict) -> str:
        """The Ingestion vital's sentence (brief X3, 1.5): it never disagrees with its status word.
        Good: every file due today so far is on time, the rest are still to come. Needs a look: the
        sentence says what is late or missing."""
        n, ok, late, coming = ing["expected"], ing["on_time"], ing["late"], ing["arriving"]
        if ing["state"] == W.GOOD:
            if not n:
                return "No file was due today"
            if not ok and coming:
                return f"{W.count(coming, 'file')} due today, all still to come"
            return f"{ok} of {n} files on time today" + (f", {coming} still to come" if coming else "")
        if late:
            return (f"{ok} of {n} files on time today, {late} late or missing"
                    + (f", {coming} still to come" if coming else ""))
        return ing["why"][0][:1].upper() + ing["why"][0][1:]

    def _on_time_row(self, s: dict) -> dict:
        c = s["counts"]
        due = sum(int(c.get(k) or 0) for k in ("missing", "incomplete", "late", "on time"))
        ok = int(c.get("on time") or 0)
        return {"name": s["name"], "id": s["id"], "due": due, "on_time": ok,
                "fraction": (ok / due) if due else None, "unit": "file",
                "scheduled": bool(due) or s.get("cadence") not in ("static", None, "")}

    @staticmethod
    def _recency(ts, now: dt.datetime) -> float | None:
        t = W.parse_time(ts)
        if t is None:
            return None
        return max(0.02, 1.0 - min(1.0, (now - t).total_seconds() / (RECENT_DAYS * 86400)))

    def _querying(self) -> dict:
        """What the system records about queries: its own use of the warehouse's free monthly query
        allowance (a cloud warehouse) and the questions asked in the engineer view's query box. It
        does not record how fast a table answers a dashboard, or which dashboards read it."""
        out = {"state": W.GOOD, "why": [], "line": "", "month": None, "used": None, "allowance": None, "queries": None,
               "asked": None, "warn_at": None, "backend": None}
        state = Path(self.paths.incidents).parent
        doc = _safe(lambda: json.loads((state / "storage_queries.json").read_text()), None)
        test = _safe(lambda: json.loads((state / "storage_test.json").read_text()), None) or {}
        out["backend"] = test.get("backend")
        if doc:
            out.update(month=doc.get("month"), used=doc.get("bytes_billed"), queries=doc.get("queries"))
        if self.ws is not None:
            cfg = _safe(lambda: __import__("pipeline_agent.runtime.storage.workspace", fromlist=["config"]).config(self.ws), {})
            out["warn_at"] = cfg.get("query_warn_fraction")
            out["backend"] = cfg.get("backend") or out["backend"]
        if out["backend"] == "bigquery" and out["allowance"] is None:
            out["allowance"] = _safe(self._free_query_bytes, None)
        if out["used"] is not None and out["allowance"] and out["warn_at"] is not None \
                and out["used"] / out["allowance"] >= float(out["warn_at"]):
            out["state"] = W.LOOK
            out["why"].append("more than the warning share of this month's free query allowance is used")
        out["asked"] = _safe(self._asked, None)
        # F6: what is not recorded is not judged. Speed is never recorded; use is known only as the
        # warehouse's own query allowance (a cloud warehouse) or the questions asked in the query box.
        if out["used"] is not None and out["allowance"]:
            out["line"] = (f"{out['used'] / out['allowance']:.1%} of this month's free query allowance used"
                           if out["state"] == W.GOOD else out["why"][0][:1].upper() + out["why"][0][1:])
        elif out["asked"]:
            out["state"] = W.NOT_MEASURED
            out["line"] = f"{W.count(out['asked'], 'question')} asked in the query box this week; speed is not measured"
        else:
            out["state"] = W.NOT_MEASURED
            out["line"] = "How fast tables answer is not measured yet"
        return out

    @staticmethod
    def _free_query_bytes():
        from ...runtime.storage.bigquery import FREE_QUERY_BYTES_PER_MONTH
        return int(FREE_QUERY_BYTES_PER_MONTH)

    def _asked(self):
        """Queries run through the engineer view's query box in the last days (its own log)."""
        from .. import query as Q
        since = (self.now - dt.timedelta(days=RECENT_DAYS)).isoformat(timespec="seconds")
        return int(Q.load_log(self.paths.query_log_db, since, limit=1)["totals"]["queries"] or 0)

    # ------------------------------------------------------------------ the one status line
    def not_watching(self, runtime: dict | None) -> str:
        """Why the system itself is not doing its work right now, in one sentence ("" when it is,
        or when this process is not the running service and cannot know). ``runtime``: what the
        service says about itself (Service.status)."""
        if not runtime:
            return ""
        det = runtime.get("detection") or {}
        last = W.parse_time(det.get("last_pass_at"))
        every = float(det.get("interval_minutes") or 5)
        if last is not None and (self.now - last).total_seconds() > max(3 * every, STALE_MINUTES) * 60:
            return (f"The system has not checked for new files since {W.when(last, self.now).lower()}: "
                    + (self.part_down(runtime) or "its checking job is not running. " + REPAIR))
        err = str(((runtime.get("parts") or {}).get("airflow_poller") or {}).get("error") or "")
        if err and err != "not polled yet":
            why = self.part_down(runtime)
            return "The system cannot reach the scheduler that runs its loads right now" + (f": {why}" if why else
                                                                                           f". {REPAIR}")
        for part, at in sorted((runtime.get("beats") or {}).items()):
            t = W.parse_time(at)
            if t is not None and self.now - t > dt.timedelta(minutes=PART_STALE_MINUTES):
                return (f"Part of the system ({PARTS.get(part, part)}) has not finished its work since "
                        f"{W.when(t, self.now).lower()}. {REPAIR}")
        return ""

    def part_down(self, runtime: dict | None, minutes: float = 0) -> str:
        """Which part of the stack is not running and the one thing to do, as the end of a sentence ("" when
        the service found none, or none that has been down for ``minutes``: while the checking goes on, a
        part that restarts is not down; a scheduler that is not reached was asked for long enough already)."""
        down = ((((runtime or {}).get("parts") or {}).get("airflow_poller") or {}).get("down")) or {}
        now = dt.datetime.now()                       # not self.now: what a page reads may be kept from before the part went down
        down = [p for p, at in down.items() if (t := W.parse_time(at)) is not None
                and (minutes == 0 or (now - t).total_seconds() >= minutes * 60)]
        if not down:
            return ""
        if "docker" in down:
            return "Docker is not running. Open Docker Desktop, then run pa up."
        from ...airflow.compose import PART_NAMES
        names = [PART_NAMES.get(p, p) for p in down]
        return (names[0] if len(names) == 1 else ", ".join(names[:-1]) + " and " + names[-1]) + (
            " is" if len(names) == 1 else " are") + f" not running. {REPAIR}"

    def restarted_note(self, runtime: dict | None) -> str:
        """One sentence when the service stopped answering and started again by itself in the last
        day ("" otherwise): a person must know it happened, even when all is well again."""
        r = (runtime or {}).get("restarted_itself")
        t = W.parse_time((r or {}).get("at"))
        if t is None:
            return ""
        return (f"The system stopped answering and started again by itself {W.when(t, self.now).lower()}; "
                "nothing was lost.")

    def status_line(self, runtime: dict | None = None) -> dict:
        """{"healthy", "title", "text", "bad"}: see the top of this file for the rule."""
        out = self._status_line(runtime)
        news = self.business_news()                       # what happened in the business reaches the headline (X6)
        if news:
            out = {**out, "text": f"{out['text']} {news}", "news": news,
                   "title": "Your data is healthy, and something happened in your business" if out["healthy"] else out["title"]}
        note = self.restarted_note(runtime)
        if not self.not_watching(runtime):                # a part that is down while the checking goes on
            part = self.part_down(runtime, PART_DOWN_MINUTES)
            note = " ".join(x for x in (part[:1].upper() + part[1:], note) if x)
        return {**out, "text": f"{out['text']} {note}"} if note else out

    def _status_line(self, runtime: dict | None = None) -> dict:
        """The headline of Home. ``tone``: ok (healthy), warn (something needs you or a table is
        behind), bad (the system has stopped looking). Healthy only when nothing needs you AND every
        ready-to-use table is fresh (brief X1, F5: never "healthy" while something is open)."""
        tables = self.tables
        bad = self.not_up_to_date()
        n = len(self.cards)
        fresh = (f"{self.health['storage']['up_to_date']} of {len(tables)} tables are up to date." if tables else "")
        if bad:
            fresh += " " + ", ".join(f"{t['name']} is {t['state'].lower()}" for t in bad[:3]) + (
                f" and {len(bad) - 3} more are not up to date" if len(bad) > 3 else "") + "."
        lost = sorted(f for fs in self.unplaced.values() for f in fs)
        if lost:                                       # never "healthy" while a file is in no state (brief AC, stage 1)
            fresh += (f" {W.count(len(lost), 'file')} in your data folder {'belongs' if len(lost) == 1 else 'belong'} to no "
                      "source I know: " + ", ".join(f.rsplit("/", 1)[-1] for f in lost[:3])
                      + (f" and {len(lost) - 3} more" if len(lost) > 3 else "") + ".")
        absent = [t for t in self.missing if t["state"] == "not built"]
        fresh = f"{fresh} {self.missing_said()}".strip()   # never "healthy" while a confirmed table is not there (brief AC2, stage 1)
        coming = [t["name"] for t in self.missing if t not in absent]
        making = [t["name"] for t in tables if t["state"] == W.BUILDING]
        if making:
            fresh += f" {', '.join(making)} {'is' if len(making) == 1 else 'are'} being built."
        waiting = [t["name"] for t in tables if t["state"] == W.LOADING and t["why"] == WAITS_FOR_CHECK]
        if waiting:
            files = sorted({f for fs in self.not_checked.values() for f in fs})
            fresh += (f" {W.count(len(files), 'new file')} {'has' if len(files) == 1 else 'have'} arrived and "
                      f"{'waits' if len(files) == 1 else 'wait'} to be checked; until then "
                      + ", ".join(waiting[:3]) + (f" and {len(waiting) - 3} more" if len(waiting) > 3 else "")
                      + f" {'holds' if len(waiting) == 1 else 'hold'} what came before.")
        loading = [t["name"] for t in tables if t["state"] == W.LOADING and t["why"] != WAITS_FOR_CHECK]
        if loading:
            fresh += f" New files of {', '.join(loading[:3])}" + (f" and {len(loading) - 3} more" if len(loading) > 3 else "") \
                + " are being loaded now."
        stopped = self.not_watching(runtime)
        if stopped:
            return {"healthy": False, "tone": "bad", "title": "The system has stopped checking", "bad": bad,
                    "text": stopped + " What is shown below is what was true when it last looked."
                            + ("" if n == 0 else f" {needs_you(n)}.")}
        if not tables:
            return {"healthy": False, "tone": "warn" if n or absent else "ok", "title": "No tables yet",
                    "text": " ".join(x for x in ("This workspace has no ready-to-use table yet.", self.missing_said(),
                                                 f"{needs_you(n)}." if n else "") if x), "bad": []}
        if n:
            return {"healthy": False, "tone": "warn", "title": needs_you(n), "text": fresh.strip(), "bad": bad}
        if bad:
            busy = len(getattr(self, "working", []) or [])
            return {"healthy": False, "tone": "warn", "title": "Your data needs attention", "bad": bad,
                    "text": fresh.strip() + (f" The system is working on {W.count(busy, 'finding')}; nothing is needed "
                                             "from you yet." if busy else "")}
        if absent:
            k = len(absent)
            return {"healthy": False, "tone": "warn", "title": f"{W.count(k, 'table')} you asked for {'is' if k == 1 else 'are'} not built",
                    "bad": bad, "text": fresh.strip()}
        making += coming
        if making:                                     # a build is under way: nobody is asked for anything yet, nor told "healthy"
            return {"healthy": False, "tone": "warn", "title": f"{', '.join(making)} {'is' if len(making) == 1 else 'are'} being built",
                    "bad": bad, "text": fresh.strip()}
        if lost:
            return {"healthy": False, "tone": "warn", "title": "Your data needs attention", "bad": bad, "text": fresh.strip()}
        if loading or waiting:
            return {"healthy": True, "tone": "ok", "title": "Your data is healthy", "text": fresh.strip(), "bad": []}
        all_ = "The one table is" if len(tables) == 1 else f"All {len(tables)} tables are"
        # brief X4, 4.7: Home lists what is low priority (a dashboard draft) and what the system is working
        # on below this line; the line stays green and says so, and never "nothing needs you" above them
        try:
            from . import dashboardspage as DP
            low = len(DP.waiting(self.root))
        except Exception:                              # the line never fails because of the dashboards
            low = 0
        busy = len(getattr(self, "working", []) or [])
        if low or busy:
            said = []
            if low:
                said.append(("1 low-priority item waits" if low == 1 else f"{low} low-priority items wait")
                            + " for you when you have time")
            if busy:
                said.append(f"the system is working on {W.count(busy, 'finding')}")
            return {"healthy": True, "tone": "ok", "title": "Your data is healthy", "low": low, "bad": [],
                    "text": f"{all_} up to date. Nothing is urgent: " + " and ".join(said) + "."}
        return {"healthy": True, "tone": "ok", "title": "Your data is healthy",
                "text": f"{all_} up to date and nothing needs you.", "bad": []}


WAITS_FOR_CHECK = "a new file is here and waits to be checked"


def settling(inc: dict) -> bool:
    """Is this a failed load the system tries again by itself shortly (lifecycle.settling)?"""
    from ...lifecycle import settling as is_settling
    return is_settling(inc)


def needs_you(n: int) -> str:
    """"1 thing needs you", "3 things need you" (the one way the count is said)."""
    return "Nothing needs you" if n == 0 else "1 thing needs you" if n == 1 else f"{n} things need you"


RULE = ("Healthy means nothing needs you and every ready-to-use table is fresh: its last load succeeded, nothing "
        "holds its loads, no file one of its sources owed is missing or incomplete right now, and every file in the "
        "data folder belongs to a source or was set aside. Anything waiting "
        "for your decision is named first (“1 thing needs you”). Before all of that: when the "
        "system itself has stopped looking (no check for new files for three of its intervals, at least "
        f"{20} minutes, or the scheduler cannot be reached), the line says so and is never “healthy”.")
STALE_MINUTES = 20
REPAIR = "Run pa up: it starts what is down."       # the one thing to do, wherever checking has stopped
PART_DOWN_MINUTES = 2
PART_STALE_MINUTES = 60           # a background part that has not finished a round for this long has stalled
PARTS = {"airflow-poller": "watching the scheduler", "file-watcher": "watching for new files",
         "alerts": "sending alerts", "storage-keeper": "looking after the storage",
         "warehouse-checks": "checking the warehouse"}

KIND_ORDER = ["Structure", "Completeness", "Valid values", "References", "No repeats", "Other rules"]
CHECK_KINDS = {"columns": "Structure", "types_hold": "Structure", "lines_parsed": "Structure", "schema": "Structure",
               "not_null": "Completeness", "row_count": "Completeness", "completeness": "Completeness",
               "accepted_values": "Valid values", "format": "Valid values", "range": "Valid values",
               "value_range": "Valid values", "relationships": "References", "referential": "References",
               "reference": "References", "foreign_key": "References", "reconcile": "Completeness", "unique": "No repeats"}


def check_kind(check_type) -> str:
    """The kind of a check, as a person would group it."""
    return CHECK_KINDS.get(str(check_type or "").lower(), "Other rules")
