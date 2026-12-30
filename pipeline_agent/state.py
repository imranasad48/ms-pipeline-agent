"""The runtime state store: incidents and their life cycle, groups, the detection ledger, the job
queue and pending alerts. One SQLite file, <workspace>/state/incidents.db.

OWNERSHIP: only the host service (`pa up`) and host commands write this file. Work that runs in
Airflow never opens it: the container reads data, contracts and learned values through read-only
mounts and reports to the service's internal API (pipeline_agent/internal_api.py), so the file is
never written from two sides of a bind mount.

Tables
    incidents   one row per (pipeline, source, check, source period); `occurrence` counts how often
                the problem came back; `fingerprint` is the content fingerprint of the evidence the
                current occurrence was raised on
    events      every state change of every incident (the audit trail)
    groups      incidents raised from the same source period in the same pass; `occurrence` counts
                the passes that raised or re-raised something there
    cases       which findings are one case (cases.py): one line per finding
    files       detection ledger: content hash of every source file as last seen
    units       detection ledger: the signature each (source, period) was last evaluated with
    jobs        the durable queue: generate, replace, remove, orchestrate, heal, verify, learn
    alert_intents  alerts decided by the life cycle, delivered at most once by the alerter
    meta        counters, and what a person decided about one occurrence of an incident
    feed_acks   the entries of the "handled automatically" feed a person has acknowledged
    business_alerts  real-world events the workspace's business rules found in loaded data
                (business.py); never incidents: not triaged, not healed, closed only by a person

The offline tools (`pa detect replay`, calibration, the evaluation) keep their own per-date table
(detection/incidents.py) in files of their own; a file of that older shape found at this path is
moved aside, never read as runtime state.
"""
from __future__ import annotations

import contextlib
import datetime as dt
import hashlib
import json
import os
import sqlite3
import threading
import uuid
from pathlib import Path

# ---- incident states ---------------------------------------------------------------------------
OPEN, HEAL_QUEUED, HEALING = "open", "heal_queued", "healing"
PROPOSAL_READY, ESCALATED, HEAL_FAILED = "proposal_ready", "escalated", "heal_failed"
APPLIED, VERIFYING, RESOLVED = "applied", "verifying", "resolved"
# rows are set aside by an approved rule, and a person still has to say whether they are bad
CONTAINED = "contained_pending"
STATES = (OPEN, HEAL_QUEUED, HEALING, PROPOSAL_READY, ESCALATED, HEAL_FAILED, APPLIED, VERIFYING, CONTAINED, RESOLVED)
ACTIVE = tuple(s for s in STATES if s != RESOLVED)
# how an incident was resolved
GONE, FIXED, NO_CHANGE = "condition_gone", "fix_verified", "no_change_needed"
# a person's decisions: the contained rows are bad; the contained rows are real and were released
# into the table; an incident a person reported was closed by a person
CONFIRMED_BAD, RELEASED, BY_PERSON = "contained_confirmed", "released", "resolved_by_person"
# the workspace's treatment policy says this kind of finding is only recorded
RECORDED = "recorded"
ACCEPTED = (FIXED, NO_CHANGE, CONFIRMED_BAD, RELEASED, RECORDED, BY_PERSON)   # the same evidence never raises the incident again
# ended by the system with no person involved: what the "handled automatically" feed lists (feed.py)
QUIET = (GONE, NO_CHANGE, RECORDED)

# ---- job states --------------------------------------------------------------------------------
QUEUED, RUNNING, SUCCEEDED, FAILED, CANCELLED, INTERRUPTED = (
    "queued", "running", "succeeded", "failed", "cancelled", "interrupted")
JOB_TERMINAL = (SUCCEEDED, FAILED, CANCELLED, INTERRUPTED)
AGENT_KINDS = ("generate", "replace", "heal")
JOB_KINDS = ("generate", "replace", "remove", "orchestrate", "heal", "verify", "learn")

SCHEMA = """
CREATE TABLE IF NOT EXISTS incidents (
    incident_id         TEXT PRIMARY KEY,
    pipeline_id         TEXT NOT NULL,
    source_id           TEXT NOT NULL,
    check_id            TEXT NOT NULL,
    check_family        TEXT NOT NULL,
    severity            TEXT NOT NULL CHECK (severity IN ('info','warn','critical')),
    period              TEXT NOT NULL,
    occurrence          INTEGER NOT NULL DEFAULT 1,
    fingerprint         TEXT NOT NULL DEFAULT '',
    status              TEXT NOT NULL DEFAULT 'open',
    reason              TEXT NOT NULL DEFAULT '',
    needs_human         INTEGER NOT NULL DEFAULT 0,
    backlog             INTEGER NOT NULL DEFAULT 0,
    confirmed           INTEGER NOT NULL DEFAULT 0,
    resolution          TEXT,
    accepted_fingerprint TEXT,
    group_id            TEXT,
    group_occurrence    INTEGER,
    proposal_id         TEXT,
    detected_at         TEXT NOT NULL,
    updated_at          TEXT NOT NULL,
    resolved_at         TEXT,
    expected_json       TEXT NOT NULL DEFAULT '{}',
    observed_json       TEXT NOT NULL DEFAULT '{}',
    affected_files_json TEXT NOT NULL DEFAULT '[]'
);
CREATE INDEX IF NOT EXISTS ix_incidents_unit ON incidents(source_id, period);
CREATE INDEX IF NOT EXISTS ix_incidents_status ON incidents(status);
CREATE TABLE IF NOT EXISTS events (
    id INTEGER PRIMARY KEY AUTOINCREMENT, at TEXT NOT NULL, incident_id TEXT NOT NULL,
    occurrence INTEGER NOT NULL, from_status TEXT, to_status TEXT NOT NULL, reason TEXT NOT NULL DEFAULT '');
CREATE INDEX IF NOT EXISTS ix_events_incident ON events(incident_id);
CREATE TABLE IF NOT EXISTS groups (
    group_id TEXT PRIMARY KEY, source_id TEXT NOT NULL, period TEXT NOT NULL,
    occurrence INTEGER NOT NULL DEFAULT 0, created_at TEXT NOT NULL, updated_at TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS cases (
    incident_id TEXT PRIMARY KEY, occurrence INTEGER NOT NULL, case_id TEXT NOT NULL, how TEXT NOT NULL, lead TEXT, at TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS files (
    rel TEXT PRIMARY KEY, size INTEGER NOT NULL, mtime_ns INTEGER NOT NULL, sha TEXT NOT NULL, seen_at TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS units (
    source_id TEXT NOT NULL, period TEXT NOT NULL, signature TEXT NOT NULL, parts_json TEXT NOT NULL DEFAULT '{}',
    evaluated_at TEXT NOT NULL, PRIMARY KEY (source_id, period));
CREATE TABLE IF NOT EXISTS jobs (
    job_id TEXT PRIMARY KEY, kind TEXT NOT NULL, dedupe_key TEXT UNIQUE, payload_json TEXT NOT NULL DEFAULT '{}',
    status TEXT NOT NULL DEFAULT 'queued', attempts INTEGER NOT NULL DEFAULT 0, max_attempts INTEGER NOT NULL DEFAULT 1,
    created_at TEXT NOT NULL, started_at TEXT, finished_at TEXT, owner_pid INTEGER, child_pid INTEGER,
    timeout_s REAL, result_json TEXT, error TEXT NOT NULL DEFAULT '');
CREATE INDEX IF NOT EXISTS ix_jobs_status ON jobs(status, created_at);
CREATE TABLE IF NOT EXISTS alert_intents (
    group_id TEXT NOT NULL, occurrence INTEGER NOT NULL, stage TEXT NOT NULL, trigger TEXT NOT NULL,
    payload_json TEXT NOT NULL, created_at TEXT NOT NULL, PRIMARY KEY (group_id, occurrence, stage));
CREATE TABLE IF NOT EXISTS notes (
    source_id TEXT NOT NULL, period TEXT NOT NULL, kind TEXT NOT NULL, col TEXT NOT NULL DEFAULT '',
    data_json TEXT NOT NULL, at TEXT NOT NULL, PRIMARY KEY (source_id, period, kind, col));
CREATE TABLE IF NOT EXISTS meta (key TEXT PRIMARY KEY, value TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS feed_acks (
    key TEXT PRIMARY KEY, at TEXT NOT NULL, by TEXT NOT NULL DEFAULT '', via TEXT NOT NULL DEFAULT '');
CREATE TABLE IF NOT EXISTS business_alerts (
    alert_id TEXT PRIMARY KEY, rule_id TEXT NOT NULL, rule_name TEXT NOT NULL, kind TEXT NOT NULL,
    table_name TEXT NOT NULL, entity_json TEXT NOT NULL, day TEXT NOT NULL, rows INTEGER NOT NULL,
    worst REAL, limit_value REAL, first_at TEXT, last_at TEXT, message TEXT NOT NULL,
    treatment TEXT NOT NULL, status TEXT NOT NULL, existing INTEGER NOT NULL DEFAULT 0,
    present INTEGER NOT NULL DEFAULT 1, raised_at TEXT NOT NULL, updated_at TEXT NOT NULL,
    closed_at TEXT, closed_by TEXT, closed_via TEXT, note TEXT, about_json TEXT NOT NULL DEFAULT '');
CREATE INDEX IF NOT EXISTS business_alerts_status ON business_alerts (status, rule_id);
"""

_local = threading.local()


def now_iso() -> str:
    return dt.datetime.now().isoformat(timespec="seconds")


def incident_id(period: str, pipeline_id: str, source_id: str, check_id: str) -> str:
    """Deterministic: the same pipeline, source, check and source period -> the same id, always."""
    blob = "|".join([str(period), pipeline_id, source_id, check_id])
    return "inc_" + hashlib.sha1(blob.encode()).hexdigest()[:16]


def group_id(source_id: str, period: str) -> str:
    return "grp_" + hashlib.sha1(f"{source_id}|{period}".encode()).hexdigest()[:12]


def evidence_fingerprint(files: dict, extra=None) -> str:
    """Fingerprint of the evidence an occurrence was raised on: the content hash of each affected
    file (None for a file that is absent), plus `extra` for evidence that is not a file."""
    blob = json.dumps([sorted((str(k), v) for k, v in (files or {}).items()), extra], sort_keys=True, default=str)
    return hashlib.sha1(blob.encode()).hexdigest()[:16]


def _is_replay_shape(path: Path) -> bool:
    try:
        con = sqlite3.connect(f"file:{path}?mode=ro", uri=True)
        try:
            cols = [r[1] for r in con.execute("PRAGMA table_info(incidents)")]
        finally:
            con.close()
    except sqlite3.Error:
        return False
    return bool(cols) and "period" not in cols


class Store:
    def __init__(self, path):
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        if self.path.exists() and _is_replay_shape(self.path):
            aside = self.path.with_name(f"{self.path.stem}.replay-{dt.datetime.now():%Y%m%d%H%M%S}.db")
            os.replace(self.path, aside)
        con = self._connect()
        try:
            con.executescript(SCHEMA)          # its own implicit transaction; idempotent
        finally:
            con.close()

    # ------------------------------------------------------------------ connections
    def _connect(self) -> sqlite3.Connection:
        con = sqlite3.connect(self.path, timeout=30, isolation_level=None)
        con.row_factory = sqlite3.Row
        con.execute("PRAGMA busy_timeout=30000")
        return con

    @contextlib.contextmanager
    def tx(self):
        """One write transaction (re-entrant per thread: a nested tx joins the outer one)."""
        key = f"tx:{self.path}"
        outer = getattr(_local, key, None)
        if outer is not None:
            yield outer
            return
        con = self._connect()
        try:
            con.execute("BEGIN IMMEDIATE")
            setattr(_local, key, con)
            yield con
            con.execute("COMMIT")
        except BaseException:
            try:
                con.execute("ROLLBACK")
            except sqlite3.Error:
                pass
            raise
        finally:
            setattr(_local, key, None)
            con.close()

    def query(self, sql: str, args=()) -> list:
        key = f"tx:{self.path}"
        outer = getattr(_local, key, None)
        if outer is not None:
            return [dict(r) for r in outer.execute(sql, args)]
        con = self._connect()
        try:
            return [dict(r) for r in con.execute(sql, args)]
        finally:
            con.close()

    # ------------------------------------------------------------------ meta
    def meta(self, key: str, default: str = "") -> str:
        r = self.query("SELECT value FROM meta WHERE key=?", (key,))
        return r[0]["value"] if r else default

    def set_meta(self, key: str, value) -> None:
        with self.tx() as con:
            con.execute("INSERT OR REPLACE INTO meta VALUES (?,?)", (key, str(value)))

    def meta_like(self, prefix: str) -> dict:
        return {r["key"]: r["value"] for r in self.query("SELECT key, value FROM meta WHERE key LIKE ?", (prefix + "%",))}

    # ------------------------------------------------------------------ the feed
    def acknowledge(self, keys, by: str = "", via: str = "") -> int:
        """A person has seen these feed entries. Returns how many were not acknowledged before."""
        n = 0
        with self.tx() as con:
            for k in keys:
                n += con.execute("INSERT OR IGNORE INTO feed_acks VALUES (?,?,?,?)", (str(k), now_iso(), by, via)).rowcount
        return n

    def acknowledged(self) -> dict:
        return {r["key"]: r for r in self.query("SELECT * FROM feed_acks")}

    # ------------------------------------------------------------------ incidents
    def incident(self, iid: str) -> dict | None:
        r = self.query("SELECT * FROM incidents WHERE incident_id=?", (iid,))
        return r[0] if r else None

    def incidents(self, where: str = "", args=(), order: str = "period, detected_at, incident_id") -> list:
        return self.query(f"SELECT * FROM incidents {('WHERE ' + where) if where else ''} ORDER BY {order}", args)

    def active(self) -> list:
        return self.incidents(f"status<>'{RESOLVED}'")

    def events(self, iid: str | None = None) -> list:
        if iid:
            return self.query("SELECT * FROM events WHERE incident_id=? ORDER BY id", (iid,))
        return self.query("SELECT * FROM events ORDER BY id")

    def trail(self, iid: str) -> list:
        """The incident's states in order, e.g. ['open', 'heal_queued', ..., 'resolved']."""
        return [e["to_status"] for e in self.events(iid)]

    def insert_incident(self, *, pipeline_id: str, source_id: str, check_id: str, period: str,
                        severity: str = "warn", check_family: str = "", expected=None, observed=None,
                        files=(), fingerprint: str = "", status: str = OPEN, backlog: bool = False,
                        incident_id_: str | None = None, detected_at: str | None = None,
                        reason: str = "raised") -> str:
        iid = incident_id_ or incident_id(period, pipeline_id, source_id, check_id)
        at = detected_at or now_iso()
        with self.tx() as con:
            con.execute(
                "INSERT INTO incidents (incident_id, pipeline_id, source_id, check_id, check_family, severity, "
                "period, occurrence, fingerprint, status, reason, backlog, detected_at, updated_at, "
                "expected_json, observed_json, affected_files_json) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                (iid, pipeline_id, source_id, check_id, check_family or check_id.split(".", 1)[0], severity,
                 period, 1, fingerprint, status, reason, int(backlog), at, at,
                 _dump(expected or {}), _dump(observed or {}), _dump(sorted(files))))
            con.execute("INSERT INTO events (at, incident_id, occurrence, from_status, to_status, reason) "
                        "VALUES (?,?,?,?,?,?)", (at, iid, 1, None, status, reason))
        return iid

    def transition(self, iid: str, to: str, reason: str = "", **fields) -> dict:
        """Move an incident to `to` (recording the event) and set any other columns given."""
        if to not in STATES:
            raise ValueError(f"unknown incident state {to!r}")
        with self.tx() as con:
            cur = self.incident(iid)
            if cur is None:
                raise KeyError(iid)
            at = now_iso()
            cols = {"status": to, "reason": reason, "updated_at": at, **fields}
            if to == RESOLVED:
                cols.setdefault("resolved_at", at)
            con.execute(f"UPDATE incidents SET {', '.join(k + '=?' for k in cols)} WHERE incident_id=?",
                        (*cols.values(), iid))
            occ = cols.get("occurrence", cur["occurrence"])
            if to != cur["status"] or occ != cur["occurrence"]:
                con.execute("INSERT INTO events (at, incident_id, occurrence, from_status, to_status, reason) "
                            "VALUES (?,?,?,?,?,?)", (at, iid, occ, cur["status"], to, reason))
            return self.incident(iid)

    def note(self, iid: str, reason: str) -> None:
        """An entry in the incident's audit trail that is not a state change."""
        with self.tx() as con:
            cur = self.incident(iid)
            if cur is None:
                raise KeyError(iid)
            con.execute("INSERT INTO events (at, incident_id, occurrence, from_status, to_status, reason) "
                        "VALUES (?,?,?,?,?,?)", (now_iso(), iid, cur["occurrence"], cur["status"], cur["status"], reason))

    def update_incident(self, iid: str, **fields) -> None:
        if not fields:
            return
        with self.tx() as con:
            fields["updated_at"] = now_iso()
            con.execute(f"UPDATE incidents SET {', '.join(k + '=?' for k in fields)} WHERE incident_id=?",
                        (*fields.values(), iid))

    # ------------------------------------------------------------------ groups
    def bump_group(self, source_id: str, period: str) -> tuple[str, int]:
        gid = group_id(source_id, period)
        with self.tx() as con:
            at = now_iso()
            con.execute("INSERT OR IGNORE INTO groups VALUES (?,?,?,?,?,?)", (gid, source_id, period, 0, at, at))
            con.execute("UPDATE groups SET occurrence=occurrence+1, updated_at=? WHERE group_id=?", (at, gid))
            occ = con.execute("SELECT occurrence FROM groups WHERE group_id=?", (gid,)).fetchone()[0]
        return gid, int(occ)

    def group_incidents(self, gid: str, occurrence: int | None = None) -> list:
        if occurrence is None:
            return self.incidents("group_id=?", (gid,))
        return self.incidents("group_id=? AND group_occurrence=?", (gid, occurrence))

    # ------------------------------------------------------------------ detection ledger
    def ledger(self) -> dict:
        return {"files": {r["rel"]: [r["size"], r["mtime_ns"], r["sha"]] for r in self.query("SELECT * FROM files")},
                "units": {f"{r['source_id']}|{r['period']}": {"signature": r["signature"],
                                                              "parts": json.loads(r["parts_json"])}
                          for r in self.query("SELECT * FROM units")}}

    def sources_seen(self) -> set:
        return {r["source_id"] for r in self.query("SELECT DISTINCT source_id FROM units")}

    # ------------------------------------------------------------------ jobs
    def enqueue(self, kind: str, payload: dict | None = None, *, dedupe_key: str | None = None,
                max_attempts: int = 1, timeout_s: float | None = None, job_id: str | None = None) -> str | None:
        """Add a job. With `dedupe_key`, a second job for the same key is never created (None)."""
        if kind not in JOB_KINDS:
            raise ValueError(f"unknown job kind {kind!r}")
        jid = job_id or f"j-{dt.datetime.now():%Y%m%d-%H%M%S}-{uuid.uuid4().hex[:6]}"
        with self.tx() as con:
            cur = con.execute(
                "INSERT OR IGNORE INTO jobs (job_id, kind, dedupe_key, payload_json, status, max_attempts, "
                "created_at, timeout_s) VALUES (?,?,?,?,?,?,?,?)",
                (jid, kind, dedupe_key, _dump(payload or {}), QUEUED, max_attempts, now_iso(), timeout_s))
            return jid if cur.rowcount == 1 else None

    def job(self, jid: str) -> dict | None:
        r = self.query("SELECT * FROM jobs WHERE job_id=?", (jid,))
        return _job(r[0]) if r else None

    def jobs(self, status=None, kind=None, limit: int = 500) -> list:
        where, args = [], []
        for col, val in (("status", status), ("kind", kind)):
            if val:
                vals = [val] if isinstance(val, str) else list(val)
                where.append(f"{col} IN ({','.join('?' * len(vals))})")
                args += vals
        sql = "SELECT * FROM jobs" + (" WHERE " + " AND ".join(where) if where else "")
        return [_job(r) for r in self.query(sql + " ORDER BY created_at, job_id LIMIT ?", (*args, limit))]

    def lease(self, kinds, owner_pid: int | None = None) -> dict | None:
        """Take the oldest queued job of one of `kinds`: it becomes running, owned by this process."""
        kinds = list(kinds)
        with self.tx() as con:
            r = con.execute(f"SELECT job_id FROM jobs WHERE status=? AND kind IN ({','.join('?' * len(kinds))}) "
                            "ORDER BY created_at, job_id LIMIT 1", (QUEUED, *kinds)).fetchone()
            if r is None:
                return None
            con.execute("UPDATE jobs SET status=?, attempts=attempts+1, started_at=?, owner_pid=?, child_pid=NULL, "
                        "error='' WHERE job_id=?", (RUNNING, now_iso(), owner_pid or os.getpid(), r[0]))
            return self.job(r[0])

    def update_job(self, jid: str, **fields) -> None:
        if "payload" in fields:
            fields["payload_json"] = _dump(fields.pop("payload"))
        if "result" in fields:
            fields["result_json"] = _dump(fields.pop("result"))
        with self.tx() as con:
            con.execute(f"UPDATE jobs SET {', '.join(k + '=?' for k in fields)} WHERE job_id=?", (*fields.values(), jid))

    def finish_job(self, jid: str, status: str, result: dict | None = None, error: str = "") -> None:
        self.update_job(jid, status=status, finished_at=now_iso(), result=result or {}, error=error or "",
                        child_pid=None)

    def requeue(self, jid: str, error: str = "") -> None:
        self.update_job(jid, status=QUEUED, owner_pid=None, child_pid=None, error=error or "")

    def queue_summary(self) -> dict:
        out = {s: 0 for s in (QUEUED, RUNNING, SUCCEEDED, FAILED, CANCELLED, INTERRUPTED)}
        for r in self.query("SELECT status, COUNT(*) n FROM jobs GROUP BY status"):
            out[r["status"]] = r["n"]
        return out

    # ------------------------------------------------------------------ alerts
    def add_alert_intent(self, gid: str, occurrence: int, stage: str, trigger: str, payload: dict) -> bool:
        """Decide an alert. At most one per group, occurrence and stage (raised / healed / verified)."""
        with self.tx() as con:
            cur = con.execute("INSERT OR IGNORE INTO alert_intents VALUES (?,?,?,?,?,?)",
                              (gid, occurrence, stage, trigger, _dump(payload), now_iso()))
            return cur.rowcount == 1

    def alert_intents(self) -> list:
        out = self.query("SELECT * FROM alert_intents ORDER BY created_at, group_id, occurrence, stage")
        for r in out:
            r["payload"] = json.loads(r.pop("payload_json"))
        return out


def _dump(obj) -> str:
    return json.dumps(obj, sort_keys=True, default=str)


def _job(r: dict) -> dict:
    r = dict(r)
    r["payload"] = json.loads(r.pop("payload_json") or "{}")
    r["result"] = json.loads(r.pop("result_json") or "{}")
    return r


def read_only(path, sql: str, args=()) -> list:
    """Rows for a reader that must never create or change the file (dashboard pages, `pa status`)."""
    p = Path(path)
    if not p.exists() or _is_replay_shape(p):
        return []
    con = sqlite3.connect(f"file:{p}?mode=ro", uri=True, timeout=10)
    con.row_factory = sqlite3.Row
    try:
        return [dict(r) for r in con.execute(sql, args)]
    except sqlite3.Error:
        return []
    finally:
        con.close()
