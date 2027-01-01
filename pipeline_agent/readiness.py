"""When is a source file ready to be read? One rule, used by detection, the runtime and the watcher.

A file is READY when both hold:

  settled     it has not changed (size, modification time, content fingerprint) for the source's
              settle time (workspace.yaml ``detection.settle_seconds``, or the contract's
              ``ready.settle_seconds``). If the contract declares a completion signal
              (``ready.signal``), the signal decides instead of the settle time:
                  marker        a marker file beside the data file exists
                  checksum      a checksum file beside it holds the data file's digest
                  record_count  the record count stated inside the file equals its records
  complete    the shared reader (detection/readers.py) can read it whole: delimited text whose
              final record is whole, line-delimited JSON whose last line parses, a JSON document
              that parses (and holds its declared record count), a spreadsheet whose archive and
              declared sheet open, a database file that opens with no write in progress.

Until then the file is ARRIVING: nothing reads it and nothing is raised. Once its lateness
tolerance has passed it is no longer waited for: a file whose completion signal still has not come
is INCOMPLETE (an incident), and a file that has settled is read as it is, so a cut-off file is
reported by the reader as truncated or unreadable (the same incident it has always been).

A file that is being written is never an incident by that alone. A delivery that begins after its
tolerance has passed (a late file, a file put back, a re-send) changed less than its settle time
ago: it is ARRIVING until it settles, whatever the clock says. Under the settle-time rule a file
is INCOMPLETE only when it has gone on changing, without ever settling, for longer than its
tolerance since that delivery began (wall clock; the watcher notes when it began).

Time. The settle time is physical: it is measured on the wall clock, from the file's own
modification time and from what the watcher saw (state/internal/arrivals.json, when the service
runs). A modification time later than the wall clock is a stamped time and says nothing about a
recent change. The lateness tolerance is the contract's and is judged on the workspace clock; a file
without a due time is given the tolerance from its last change, on the wall clock.

A source that is a table in a database file is watched through the change signal its contract
declares (``ready.change``: the table's row count or the largest value of a column); a write to the
file that leaves that value alone is not a change. The default is the file's own change.
"""
from __future__ import annotations

import contextlib
import datetime as dt
import hashlib
import json
import os
import sqlite3
import time
from dataclasses import dataclass
from pathlib import Path

READY, ARRIVING, INCOMPLETE = "ready", "arriving", "incomplete"
SIGNALS = ("marker", "checksum", "record_count")
CHANGES = ("file", "row_count", "last_value")
DEFAULT_SETTLE_S = 10.0
DEFAULT_MARKER, DEFAULT_CHECKSUM = "{file}.done", "{file}.sha256"
_DIGESTS = {32: "md5", 40: "sha1", 64: "sha256"}


@dataclass
class Readiness:
    state: str                    # ready | arriving | incomplete
    reason: str = ""
    since: float = 0.0            # wall-clock time of the last change known (0: long ago)
    settled: bool = True
    ready_at: float | None = None  # wall-clock time from which the file counted as settled, if known

    @property
    def ready(self) -> bool:
        return self.state == READY

    def to_doc(self) -> dict:
        return {"state": self.state, "reason": self.reason,
                "since": dt.datetime.fromtimestamp(self.since).isoformat(timespec="seconds") if self.since else None}


def rule_of(spec) -> dict:
    return dict(getattr(spec, "ready", None) or {})


def settle_seconds(spec, default: float = DEFAULT_SETTLE_S) -> float:
    v = rule_of(spec).get("settle_seconds")
    return float(default if v is None else v)


def beside(path: Path, pattern: str) -> Path:
    """The marker or checksum file of a data file: ``{file}`` is its name, ``{stem}`` its name
    without the last extension. Always in the data file's own folder."""
    name = pattern.replace("{file}", path.name).replace("{stem}", path.stem)
    return path.with_name(Path(name).name)


def companion_patterns(spec) -> list:
    """The name patterns of the files that are a source's completion signal (never data)."""
    r = rule_of(spec)
    if r.get("signal") == "marker":
        return [r.get("marker") or DEFAULT_MARKER]
    if r.get("signal") == "checksum":
        return [r.get("checksum") or DEFAULT_CHECKSUM]
    return []


def file_digest(path: Path, algo: str = "sha1") -> str:
    h = hashlib.new(algo)
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def signal_state(path: Path, spec) -> tuple[bool, str] | None:
    """(given, why not) for the source's completion signal; None when it declares none."""
    r = rule_of(spec)
    kind = r.get("signal")
    if kind == "marker":
        m = beside(path, r.get("marker") or DEFAULT_MARKER)
        return (True, "") if m.is_file() else (False, f"waiting for its marker file {m.name}")
    if kind == "checksum":
        c = beside(path, r.get("checksum") or DEFAULT_CHECKSUM)
        try:
            stated = (c.read_text(errors="replace").split() or [""])[0].strip().lower()
        except OSError:
            return False, f"waiting for its checksum file {c.name}"
        algo = _DIGESTS.get(len(stated))
        if algo is None:
            return False, f"its checksum file {c.name} holds no md5, sha1 or sha256 digest"
        try:
            same = file_digest(path, algo) == stated
        except OSError as ex:
            return False, f"cannot be read ({ex})"
        return (True, "") if same else (False, f"its content does not match the checksum in {c.name} yet")
    if kind == "record_count":
        return _stated_count(path, spec)
    return None


def _stated_count(path: Path, spec) -> tuple[bool, str]:
    from .detection.readers import _at
    rd = spec.reader or {}
    try:
        doc = json.loads(path.read_bytes().decode(rd.get("encoding") or "utf-8"))
    except (OSError, ValueError) as ex:
        return False, f"does not parse yet ({type(ex).__name__})"
    declared, records = _at(doc, rd.get("record_count_path"))[1], _at(doc, rd.get("records_path"))[1]
    if not isinstance(declared, int) or not isinstance(records, list):
        return False, "states no record count yet"
    if declared != len(records):
        return False, f"states {declared} records and holds {len(records)}"
    return True, ""


def change_value(path: Path, spec):
    """The value of a table source's declared change signal (None: the file's own change is used,
    or the value cannot be read)."""
    r = rule_of(spec).get("change") or {}
    kind = r.get("kind", "file")
    table = getattr(spec, "table", None)
    if kind == "file" or not table:
        return None
    q = '"' + str(table).replace('"', '""') + '"'
    sql = (f"SELECT COUNT(*) FROM {q}" if kind == "row_count"
           else 'SELECT MAX("' + str(r.get("column", "")).replace('"', '""') + f'") FROM {q}')
    try:
        con = sqlite3.connect(f"file:{path.as_posix()}?mode=ro", uri=True, timeout=0.5)
        try:
            v = con.execute(sql).fetchone()[0]
        finally:
            con.close()
    except sqlite3.Error:
        return None
    return f"{kind}={v}"


def write_in_progress(path: Path) -> str:
    """Why a database file cannot be read whole right now ('' when it can)."""
    journal = Path(str(path) + "-journal")
    with contextlib.suppress(OSError):
        if journal.is_file() and journal.stat().st_size > 0:
            return "a write is in progress (its rollback journal is in use)"
    try:
        con = sqlite3.connect(f"file:{path.as_posix()}?mode=ro", uri=True, timeout=0)
        try:
            con.execute("SELECT COUNT(*) FROM sqlite_master").fetchone()
        finally:
            con.close()
    except sqlite3.OperationalError as ex:
        if "locked" in str(ex).lower() or "busy" in str(ex).lower():
            return "a write is in progress (the database is locked)"
        return f"does not open ({ex})"
    except sqlite3.DatabaseError as ex:
        return f"does not open ({ex})"
    return ""


def structure(path: Path, spec, tokens=(), cache: dict | None = None, rel: str | None = None) -> tuple[bool, str]:
    """(complete, why not): can the shared reader read the file whole? ``rel``: its name below the data root, the
    name every check knows it by (what is read here is kept in ``cache`` for them)."""
    from .detection.readers import CONTENT_FORMATS, cached_profile, profile_file
    from .detection.schedule import ExpectedFile
    table = getattr(spec, "table", None)
    if spec.format == "sqlite":
        why = write_in_progress(path)
        if why:
            return False, why
    slot = ExpectedFile(path, (rel or path.name) + (f"#{table}" if table else ""), table, None)
    try:
        prof = cached_profile(slot, spec, tokens, cache) if cache is not None else profile_file(slot, spec, tokens)
    except Exception as ex:                                           # noqa: BLE001  (half a file can break any parser)
        return False, f"cannot be read yet ({type(ex).__name__})"
    if prof.status == "ok" or (spec.format not in CONTENT_FORMATS and prof.status != "empty"):
        return True, ""
    return False, {"empty": "is empty", "missing": "is gone"}.get(prof.status, prof.detail or prof.status)


# ---------------------------------------------------------------- what the watcher saw
def arrivals_path(state_dir) -> Path:
    return Path(state_dir) / "internal" / "arrivals.json"


def load_seen(state_dir) -> dict | None:
    """{rel: {"size", "mtime_ns", "changed_at", "value"}} published by the watcher; None when no
    watcher has written (then a file's own modification time decides)."""
    try:
        doc = json.loads(arrivals_path(state_dir).read_text())
    except (OSError, ValueError):
        return None
    return doc.get("files") if isinstance(doc.get("files"), dict) else None


def load_whole(state_dir) -> dict:
    """{rel: [size, time of the last change, how it is read]} of the files the watcher has read whole."""
    try:
        got = json.loads(arrivals_path(state_dir).read_text()).get("whole")
    except (OSError, ValueError, AttributeError):
        return {}
    return got if isinstance(got, dict) else {}


# files this program has read whole: (path, how it is read) -> (size, time of the last change). Whether a file is complete is asked
# again and again until the day it is due has passed: hours for the file of a day, most of a year for the file of a year. The answer
# for a file that has not changed is the one it had, and it is not read once more for it (brief AC2, stage 5).
_WHOLE: dict = {}


def _reading(spec) -> str:
    return hashlib.sha256(json.dumps([spec.format, getattr(spec, "table", None), getattr(spec, "reader", None) or {}],
                                     sort_keys=True, default=str).encode()).hexdigest()[:12]


class Gate:
    """Judges files against the rule above. One per detection pass, pipeline run or watcher poll."""

    def __init__(self, data_root, *, settle_default: float = DEFAULT_SETTLE_S, tolerance_hours=lambda spec: 0.0,
                 seen: dict | None = None, clock_now: dt.datetime | None = None, wall_now: float | None = None,
                 tokens=(), cache: dict | None = None, whole: dict | None = None):
        self.root = Path(data_root)
        self.whole = whole or {}
        self.settle_default, self.tolerance_hours = float(settle_default), tolerance_hours
        self.seen = seen
        self.wall = time.time() if wall_now is None else float(wall_now)
        self.clock_now = clock_now if clock_now is not None else dt.datetime.fromtimestamp(self.wall)
        self.tokens, self.cache = tokens, cache

    @classmethod
    def for_workspace(cls, ws, cfg: dict | None = None, clock_now: dt.datetime | None = None,
                      cache: dict | None = None, seen="load") -> "Gate":
        from .detection import config as C
        cfg = cfg or C.load_config(workspace=ws)

        def tol(spec):
            own = spec.lateness_tolerance_hours
            return own if own is not None else C.source_config(cfg, spec.source_id)["freshness"]["late_tolerance_hours"]
        return cls(Path(ws.data_root).resolve(), settle_default=workspace_settle(ws), tolerance_hours=tol,
                   seen=load_seen(ws.state) if seen == "load" else seen, clock_now=clock_now,
                   tokens=tuple(cfg["nulls"]["null_tokens"]), cache=cache, whole=load_whole(ws.state))

    def last_change(self, rel: str, st, value=None) -> float:
        """Wall-clock time of the file's last change, as far as it is known (0: long ago)."""
        own = st.st_mtime if st.st_mtime <= self.wall + 1 else 0.0
        obs = (self.seen or {}).get(rel)
        if obs is None:
            return own
        if value is not None:
            return float(obs.get("changed_at") or 0.0) if obs.get("value") == value else self.wall
        if obs.get("size") == st.st_size and obs.get("mtime_ns") == st.st_mtime_ns:
            return float(obs.get("changed_at") or 0.0)
        return max(own, float(obs.get("changed_at") or 0.0)) if own else self.wall

    def assess(self, spec, rel: str, available_at: dt.datetime | None = None) -> Readiness | None:
        """The readiness of one file of a source; None when the file is absent."""
        rel = rel.split("#", 1)[0]
        path = self.root / rel
        try:
            st = path.stat()
        except OSError:
            return None
        since = self.last_change(rel, st, change_value(path, spec))
        tol_s = float(self.tolerance_hours(spec) or 0.0) * 3600
        if available_at is not None:
            overdue = self.clock_now >= available_at + dt.timedelta(seconds=tol_s)
        else:
            overdue = self.wall - since >= tol_s
        sig = signal_state(path, spec)
        if sig is not None:
            settled, why, ready_at = sig[0], sig[1], None
        else:
            settle = settle_seconds(spec, self.settle_default)
            quiet = self.wall - since
            settled, ready_at = quiet >= settle, (since + settle if since else None)
            why = "" if settled else f"still changing (last change {max(quiet, 0):.0f} s ago, settle time {settle:g} s)"
        if not settled:
            if sig is None and overdue:
                # being written right now: overdue only once this delivery has gone on changing for
                # longer than the tolerance (the settle time is physical, the clock is not)
                began = (self.seen or {}).get(rel, {}).get("unsettled_since") or since
                overdue = self.wall - float(began) >= max(tol_s, settle)
            return Readiness(INCOMPLETE if overdue else ARRIVING, why, since, False)
        if overdue:
            return Readiness(READY, "", since, True, ready_at)       # no longer waited for: read as it is
        how, now_ = _reading(spec), (st.st_size, st.st_mtime_ns)
        if spec.format != "sqlite" and (_WHOLE.get((path.as_posix(), how)) == now_ or self.whole.get(rel) == [*now_, how]):
            _WHOLE[path.as_posix(), how] = now_                       # read whole before, and not changed since
            return Readiness(READY, "", since, True, ready_at)
        ok, detail = structure(path, spec, self.tokens, self.cache, rel)
        if ok:
            if spec.format != "sqlite":                               # (a database is asked whether someone writes to it just now)
                _WHOLE[path.as_posix(), how] = now_
            return Readiness(READY, "", since, True, ready_at)
        return Readiness(ARRIVING, f"not complete yet: {detail}", since, True)


def workspace_settle(ws) -> float:
    try:
        return max(0.0, float(ws.detection.get("settle_seconds", DEFAULT_SETTLE_S)))
    except (TypeError, ValueError, AttributeError):
        return DEFAULT_SETTLE_S


def source_files(spec, data_root, restricted=()) -> list:
    """[(rel, FilePeriod | None)] of the files of one source that are present."""
    from .contracts import periods as P
    from .workspace import is_restricted
    if spec.dated:
        return P.files(spec, data_root, restricted)
    rel = P.relative(spec.path_pattern)
    return [(rel, None)] if (Path(data_root) / rel).is_file() and not is_restricted(rel, restricted) else []


def available_at(spec, rel: str, per, data_root) -> dt.datetime | None:
    """When the calendar says this file is due (None: it has no due time)."""
    from .detection.schedule import due_date
    if per is None or not spec.dated or spec.available_after_hours is None:
        return None
    day = due_date(spec, per)
    if day is None:
        return None
    # as detection/schedule.py expected_files: an hourly (or irregular) file is due from its own
    # hour, a daily file from its day's midnight, a weekly file from the midnight of its due day
    start = dt.datetime.combine(day, dt.time.min)
    if spec.cadence in ("hourly", "irregular"):
        start += dt.timedelta(hours=per.hour or 0)
    return start + dt.timedelta(hours=spec.available_after_hours)


def assess_all(specs: dict, gate: Gate, restricted=(), listing: dict | None = None) -> dict:
    """{rel: (source_id, Readiness)} for every file of every source that is not ready."""
    out: dict = {}
    for sid, spec in specs.items():
        found = listing[sid] if listing is not None and sid in listing else source_files(spec, gate.root, restricted)
        for rel, per in found:
            r = gate.assess(spec, rel, available_at(spec, rel, per, gate.root))
            if r is not None and not r.ready:
                out[rel] = (sid, r)
    return out


# ---------------------------------------------------------------- the watcher (service side)
class Watcher:
    """Watches the data root with ``stat`` and says when files became ready.

    ``poll()`` returns the batch of files to start a detection run for, or []: files that became
    ready, and files that were there and are gone (``batch_removed`` names those). Files that become
    ready close together are coalesced: the batch is released once no further file has become ready
    for ``quiet_s``, or ``max_wait_s`` after the first one, whichever comes first, and not while a
    file is still arriving unless ``max_wait_s`` has passed. The first poll only takes stock.
    """

    def __init__(self, ws, *, quiet_s: float = 3.0, max_wait_s: float = 30.0, now=None, log=lambda *_: None):
        self.ws, self.quiet_s, self.max_wait_s, self.log = ws, float(quiet_s), float(max_wait_s), log
        self.now = now or (lambda: time.time())
        self.batch_ready_at: dict = {}
        self.seen: dict = {}              # rel -> {"size", "mtime_ns", "changed_at", "value", "sha", "state"}
        self.pending: dict = {}           # rel -> wall time it became ready
        self.first_at = self.last_at = None
        self.started = False
        self._specs_key, self._specs, self._cfg = None, {}, None
        self.read_as: dict = {}           # rel -> (path, how it is read), of every file of the last poll
        self.arriving: dict = {}          # rel -> (source_id, Readiness), as of the last poll
        self.removed: set = set()         # files that disappeared and wait in `pending` for the next batch
        self.batch_removed: set = set()   # those of the batch last released
        self.strays: dict = {}            # rel -> what a file that belongs to no source was when it was last seen
        self.watched: set = set()         # the sources looked at before: a source new to the watcher (its
                                          # contract just written) gets a first look of its own

    def _load_specs(self) -> dict:
        from .detection import config as C
        from .detection.manifest import load_manifests, sources_by_id
        from .contracts import shared as SH
        files = [*Path(self.ws.contracts).glob("*.yaml"), *(p for p in [SH.path(self.ws.contracts)] if p.is_file())]
        key = tuple(sorted((p.name, p.stat().st_mtime_ns) for p in files))
        if key != self._specs_key:
            self._cfg = C.load_config(workspace=self.ws)
            try:
                self._specs = sources_by_id(load_manifests(self.ws.contracts, self._cfg))
            except Exception as ex:                                   # noqa: BLE001  (a contract being edited)
                self.log(f"watcher: contracts not readable ({type(ex).__name__}: {ex}); keeping the last ones")
            self._specs_key = key
        return self._specs

    def poll(self) -> list:
        from . import clock as CK
        from . import ledger as LG
        specs = self._load_specs()
        now = self.now()
        first = not self.started
        self.started = True
        present, arriving, became = set(), {}, []
        files = []
        for sid, spec in specs.items():
            # files met for the first time because their source is new to the watcher were not just
            # delivered: like everything at the first poll they are dated by their own time ("long ago"
            # when that is unknown or ahead of now), else a load started at once reads them as still
            # being written. They are still new to detection (dirty), so they are looked at.
            stock = first or sid not in self.watched
            for rel, per in source_files(spec, self.ws.data_root, self.ws.restricted_files):
                if rel in present:
                    continue
                present.add(rel)
                path = Path(self.ws.data_root) / rel
                try:
                    st = path.stat()
                except OSError:
                    continue
                value = change_value(path, spec)
                old = self.seen.get(rel)
                if old is None:
                    own = st.st_mtime if st.st_mtime <= now + 1 else 0.0
                    # one that lay here without a place and got it now (an approved change of its source) was not
                    # delivered now either: it is dated by when it was first seen, or a load started at once skips it
                    lay = self.strays.get(rel)
                    known = lay is not None and lay["evidence"] == LG.evidence_of(st)
                    since = own if stock else (lay["at"] or own) if known else now
                    obs = {"size": st.st_size, "mtime_ns": st.st_mtime_ns, "value": value, "sha": None,
                           "changed_at": since, "state": None, "dirty": not first,
                           "unsettled_since": None if stock or known else now}
                else:
                    obs = old
                    changed = (value != old["value"]) if value is not None else (
                        st.st_size != old["size"] or st.st_mtime_ns != old["mtime_ns"])
                    # the change happened when the file says it did, if that is since the last look
                    when = st.st_mtime if value is None and (old["changed_at"] or 0) < st.st_mtime <= now else now
                    if not changed and old["state"] != READY and value is None:
                        sha = _quiet_digest(path)                     # an arriving file: its content is watched too
                        changed, obs["sha"] = (old["sha"] is not None and sha != old["sha"]), sha
                        when = now
                    if value is None and (st.st_size != old["size"] or st.st_mtime_ns != old["mtime_ns"]):
                        obs["sha"] = None                             # a digest belongs to one size and time
                    obs.update(size=st.st_size, mtime_ns=st.st_mtime_ns, value=value)
                    if changed:
                        obs["changed_at"], obs["dirty"] = when, True
                        if not obs.get("unsettled_since"):            # a delivery begins: it has not settled since
                            obs["unsettled_since"] = when
                self.seen[rel] = obs
                files.append((sid, spec, rel, per))
        self.watched = set(specs)
        self._strays(specs, now, first)
        for rel in set(self.seen) - present:
            self.seen.pop(rel)
            self.pending.pop(rel, None)
            if not first:                 # a file that was there is gone: detection has to look, as for a change
                self.pending[rel] = now
                self.removed.add(rel)
        gate = Gate.for_workspace(self.ws, self._cfg, clock_now=CK.load(self.ws.root).now(), seen=self.seen)
        gate.wall = now
        for sid, spec, rel, per in files:
            r = gate.assess(spec, rel, available_at(spec, rel, per, gate.root))
            if r is None:
                continue
            obs = self.seen[rel]
            if not r.ready and obs["state"] in (READY, None) and not first:
                obs["dirty"] = True                                   # e.g. its completion signal was withdrawn
            if r.ready and obs.get("dirty"):                          # new or changed, and now ready to be read
                became.append(rel)
                # ready since it settled, or since whatever else it waited for (its signal, its
                # last record, its tolerance) was last seen missing
                self.pending[rel] = max(r.ready_at or 0.0, obs.get("waited_until") or 0.0) or now
                obs["dirty"] = False
            if not r.ready:
                arriving[rel] = (sid, r)
                self.pending.pop(rel, None)
                obs["waited_until"] = now
            if r.settled:
                obs["unsettled_since"] = None                         # it settled: that delivery is over
            obs["state"] = r.state
        self.arriving = arriving
        self.read_as = {rel: ((gate.root / rel).as_posix(), _reading(spec)) for _sid, spec, rel, _per in files}
        self._publish(now)
        if not self.pending:
            self.first_at = self.last_at = None
            return []
        # the wait is counted from when the files were ready, not from when that was noticed
        self.first_at, self.last_at = min(self.pending.values()), max(self.pending.values())
        waited, quiet = now - self.first_at, now - self.last_at
        writing = any(not r.settled for _, r in arriving.values())
        if waited >= self.max_wait_s or (quiet >= self.quiet_s and not writing):
            batch = sorted(self.pending)
            self.batch_ready_at = dict(self.pending)
            self.batch_removed, self.removed = self.removed & set(batch), set()
            self.pending, self.first_at, self.last_at = {}, None, None
            return batch
        return []

    def _strays(self, specs: dict, now: float, first: bool) -> None:
        """Files that belong to no source (ledger.py): a new one, a changed one and one that went away start a
        check like any delivery, so that it is told when it arrives and not at the next timed check."""
        from . import ledger as LG
        try:
            here = {p.rel: p for p in LG.places(specs, self.ws.data_root, self.ws.restricted_files, self.ws.root,
                                                LG.coming(self.ws)) if p.kind == LG.UNPLACED} if specs else {}
        except OSError as ex:
            self.log(f"watcher: the data folder could not be listed ({ex})")
            return
        settle = workspace_settle(self.ws)
        for rel, p in here.items():
            old = self.strays.get(rel)
            if old is None or old["evidence"] != p.evidence:
                self.strays[rel] = {"evidence": p.evidence, "at": 0.0 if first else now, "told": first}
            elif not old["told"] and now - old["at"] >= settle:
                old["told"], self.pending[rel] = True, now
        for rel in set(self.strays) - set(here):
            self.strays.pop(rel)
            if not first and rel not in self.seen and not (Path(self.ws.data_root) / rel).exists():
                self.pending[rel] = now
                self.removed.add(rel)

    def _publish(self, now: float) -> None:
        """What detection and the runtime need to judge the same way: files that are not ready, and
        files that changed within the last hour."""
        keep = {rel: {**{k: o[k] for k in ("size", "mtime_ns", "changed_at", "value")},
                      **({"unsettled_since": o["unsettled_since"]} if o.get("unsettled_since") else {})}
                for rel, o in self.seen.items() if o["state"] != READY or now - (o["changed_at"] or 0) < 3600}
        doc = {"at": dt.datetime.fromtimestamp(now).isoformat(timespec="seconds"), "files": keep,
               "arriving": {rel: {"source_id": sid, **r.to_doc()} for rel, (sid, r) in sorted(self.arriving.items())},
               "whole": {rel: [*known, how] for rel, (path, how) in sorted(self.read_as.items()) if (known := _WHOLE.get((path, how)))}}
        text = json.dumps(doc, indent=1, sort_keys=True)
        path = arrivals_path(self.ws.state)
        try:
            if path.is_file() and _strip_at(path.read_text()) == _strip_at(text):
                return
            path.parent.mkdir(parents=True, exist_ok=True)
            tmp = path.with_suffix(".tmp")
            tmp.write_text(text)
            os.replace(tmp, path)
        except OSError as ex:
            self.log(f"watcher: could not publish arrivals ({ex})")


def _strip_at(text: str) -> str:
    return "\n".join(line for line in text.splitlines() if '"at":' not in line)


def _quiet_digest(path: Path) -> str | None:
    try:
        return file_digest(path)
    except OSError:
        return None
