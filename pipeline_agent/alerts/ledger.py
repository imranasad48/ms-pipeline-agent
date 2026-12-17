"""At-most-once ledger, one row per alert: a group, its occurrence and the stage it was decided at
(raised / healed / verified). Its own SQLite file, written only by the host service."""
from __future__ import annotations

import contextlib
import datetime as dt
import os
import sqlite3
from pathlib import Path

SCHEMA = """
CREATE TABLE IF NOT EXISTS alerts (
  key TEXT PRIMARY KEY, group_id TEXT, occurrence INTEGER, stage TEXT, trigger TEXT NOT NULL,
  subject TEXT, proposal_id TEXT, recipient TEXT, backend TEXT, sent_at TEXT NOT NULL, outcome TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS meta (key TEXT PRIMARY KEY, value TEXT NOT NULL);
"""
SEEDED = "seeded"


def _now() -> str:
    return dt.datetime.now().isoformat(timespec="seconds")


def alert_key(group_id: str, occurrence: int, stage: str) -> str:
    return f"{group_id}:{occurrence}:{stage}"


class Ledger:
    def __init__(self, path: Path):
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        if self.path.exists() and self._per_incident_shape():
            os.replace(self.path, self.path.with_name(f"{self.path.stem}.per-incident-{dt.datetime.now():%Y%m%d%H%M%S}.db"))
        with self._con() as con:
            con.executescript(SCHEMA)

    def _per_incident_shape(self) -> bool:
        """A ledger written before alerts followed groups (one row per incident): kept aside."""
        try:
            with contextlib.closing(sqlite3.connect(self.path)) as con:
                cols = [r[1] for r in con.execute("PRAGMA table_info(alerts)")]
        except sqlite3.Error:
            return False
        return bool(cols) and "key" not in cols

    @contextlib.contextmanager
    def _con(self):
        """One transaction on its own connection, closed when it ends. ``with sqlite3.connect()``
        alone commits but leaves the file open until the garbage collector runs: in a quiet service
        that is rarely, and the open files piled up until the process could open none (brief X1, F1/F2)."""
        con = sqlite3.connect(self.path, timeout=10)
        try:
            with con:
                yield con
        finally:
            con.close()

    def first_run(self) -> bool:
        with self._con() as con:
            return con.execute("SELECT 1 FROM meta WHERE key='seeded_at'").fetchone() is None

    def seed(self, keys: list) -> int:
        """Mark alerts already decided as seen so they can never be sent (backlog guard)."""
        with self._con() as con:
            con.executemany("INSERT OR IGNORE INTO alerts (key, trigger, sent_at, outcome) VALUES (?,?,?,?)",
                            [(k, SEEDED, _now(), SEEDED) for k in keys])
            con.execute("INSERT OR REPLACE INTO meta VALUES ('seeded_at', ?)", (_now(),))
        return len(keys)

    def claim(self, key: str, trigger: str, proposal_id: str | None, recipient: str, subject: str = "",
              group_id: str | None = None, occurrence: int | None = None, stage: str | None = None) -> bool:
        """Reserve the alert BEFORE sending (a crash mid-send never causes a re-send)."""
        with self._con() as con:
            cur = con.execute("INSERT OR IGNORE INTO alerts VALUES (?,?,?,?,?,?,?,?,?,?,?)",
                              (key, group_id, occurrence, stage, trigger, subject, proposal_id, recipient, None,
                               _now(), "pending"))
            return cur.rowcount == 1

    def finish(self, key: str, backend: str, outcome: str) -> None:
        with self._con() as con:
            con.execute("UPDATE alerts SET backend=?, outcome=?, sent_at=? WHERE key=?", (backend, outcome, _now(), key))

    def seen(self, key: str) -> bool:
        with self._con() as con:
            return con.execute("SELECT 1 FROM alerts WHERE key=?", (key,)).fetchone() is not None

    def rows(self, include_seeded: bool = False) -> list[dict]:
        with self._con() as con:
            con.row_factory = sqlite3.Row
            q = "SELECT * FROM alerts" + ("" if include_seeded else f" WHERE trigger<>'{SEEDED}'")
            return [dict(r) for r in con.execute(q + " ORDER BY sent_at DESC, key")]

    def seeded_count(self) -> int:
        with self._con() as con:
            return con.execute(f"SELECT COUNT(*) FROM alerts WHERE trigger='{SEEDED}'").fetchone()[0]
