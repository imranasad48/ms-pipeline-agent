"""The storage layer: the one way the system reads and writes what it loads.

Everything a pipeline run stores goes through a ``Storage``: the destination tables, the rows set
aside (quarantine) and the run record (what every run read, built, checked and wrote, and the load
state the next run plans from). Nothing else opens a warehouse.

    storage = open_storage(address)        # a path (local file) or a "bigquery://..." address

Two backends:

  local      one SQLite file holds the tables and the run record (storage/local.py).
  bigquery   the tables live in a BigQuery dataset, written only by batch load jobs and whole-table
             replacement, so it works in a project without billing (storage/bigquery.py).

WHAT A BACKEND CAN DO is stated by ``storage.capabilities``; callers adapt to those statements and
never ask a backend for its name:

  row_level          a period's rows can be changed in place. Without it a changed period is
                     loaded by replacing the whole table (a new period is still appended).
  atomic_run_record  a table and its load state change in one transaction. Without it the table
                     is loaded first and the state recorded after; a crash between the two is
                     seen by the next run ("the table is not as the last load left it") and
                     repaired by a full rebuild.
  reads_in_place     a reader's query runs on the tables themselves. Without it, it runs on a read
                     copy kept beside the run record, checked against the warehouse's own record
                     of each table before it is used and fetched again when they differ.
  tables_expire      the warehouse may remove a table after a time (a project without billing).

THE RUN RECORD is small and written many times in every run (a row per phase, per file, per
check). It is always a SQLite file, because a warehouse without row-level statements cannot hold
it: for the local backend it is the warehouse file itself (one transaction covers a table and its
state); for BigQuery it is a companion file in the workspace's warehouse folder, which also holds
the read copy. ``storage.write`` and ``storage.read`` are how every component reaches it.

AREAS. A workspace has a live area and a test area on its storage (storage/workspace.py): loads on
schedule or on arrival write to live; everything that tries something writes to a scope of the
test area and is compared with live before anyone approves it.
"""
from __future__ import annotations

import sqlite3
from dataclasses import dataclass
from pathlib import Path

ALL = "*"                                      # read(): every destination table


class Changed(RuntimeError):
    """The destination or its load state changed between the plan and the load."""


class StorageUnavailable(RuntimeError):
    """The storage could not be reached or read; the message says why in plain words."""


@dataclass(frozen=True)
class Capabilities:
    row_level: bool
    atomic_run_record: bool
    reads_in_place: bool
    tables_expire: bool

    def plain(self) -> list:
        """What these mean for a person, one sentence each."""
        return [
            "A changed period is replaced in place." if self.row_level else
            "Rows cannot be changed in place: a new period is appended, a changed period replaces the whole table.",
            "A table and the record of its load change together." if self.atomic_run_record else
            "A table is loaded first and the load recorded after; an interrupted load is rebuilt by the next run.",
            "Questions are answered from the tables themselves." if self.reads_in_place else
            "Questions are answered from a read copy on this machine, checked against the warehouse before use.",
            "Tables expire: the system rebuilds a table that has gone." if self.tables_expire else
            "Tables are kept until they are replaced.",
        ]


class Storage:
    """The interface (see the module text). ``address`` round-trips through ``open_storage``."""
    label = "storage"                           # for people
    capabilities: Capabilities
    mapping: dict                               # contract type -> this storage's type (storage/types.py)

    # ---------------------------------------------------------------- identity
    @property
    def address(self):
        raise NotImplementedError

    def exists(self) -> bool:
        """Has anything been stored here (is there a run record to read)?"""
        raise NotImplementedError

    @property
    def name(self) -> str:
        """A short name for evidence and messages (never a secret)."""
        return str(self.address)

    # ---------------------------------------------------------------- the run record
    def connect(self) -> sqlite3.Connection:
        """A read-write connection to the run record (created when absent)."""
        raise NotImplementedError

    def write(self, fn, ddl: str = "") -> None:
        """``fn(con)`` in one short transaction on the run record (``ddl`` is ensured first)."""
        con = self.connect()
        try:
            if ddl:
                con.executescript(ddl)
            with con:
                fn(con)
        finally:
            con.close()

    def read(self, fn, tables=(), timeout_s: float = 30.0):
        """``fn(con)`` on a consistent read-only view of the run record and of the destination
        tables named in ``tables`` (``ALL`` for every one). FileNotFoundError when nothing is stored."""
        raise NotImplementedError

    # ---------------------------------------------------------------- destination tables
    def tables(self) -> list:
        raise NotImplementedError

    def info(self, table: str) -> dict | None:
        """{"columns": [[name, type]], "rows", "bytes", "modified", "expires"} or None if absent."""
        raise NotImplementedError

    def identity(self, table: str) -> str:
        """A cheap identity of the table as a load left it ("absent" when it is not there)."""
        raise NotImplementedError

    def column_types(self, frame, load_time_column: str | None = None) -> list:
        """[[column, this storage's type]] the frame would be stored with."""
        from . import types as T
        return [[c, self.mapping[k]] for c, k in T.kinds(frame, load_time_column)]

    def replace_table(self, table: str, frame, record=None, parts: dict | None = None,
                      load_time_column: str | None = None) -> int:
        """Swap the whole table in; a failure leaves the table as it was. With ``parts`` (period ->
        frame, together the same rows as ``frame``) the rows are stored period by period.
        ``record(con, ranges, identity)`` writes the caller's load state: ``ranges`` is
        {period: (first row, last row, rows)}. Returns the rows now in the table."""
        raise NotImplementedError

    def replace_periods(self, table: str, parts: dict, old: dict, expect: str, record=None,
                        load_time_column: str | None = None) -> int:
        """Replace exactly these periods' rows (``old``: period -> (first row, last row) of the
        rows it holds now) and leave every other row alone. ``Changed`` when the table's identity
        is not ``expect``. ``record`` as for ``replace_table``."""
        raise NotImplementedError

    def period_rows(self, table: str, lo: int, hi: int):
        """The rows a period holds, as a DataFrame (the range a load recorded for it)."""
        raise NotImplementedError

    def fetch(self, table: str) -> tuple | None:
        """(columns, rows) read from the warehouse itself, as canonical values; None if absent."""
        raise NotImplementedError

    def rows(self, table: str) -> tuple | None:
        """(columns, rows) of a table as a reader sees it (canonical values); None if absent."""
        def q(con):
            cols = [r[1] for r in con.execute(f'PRAGMA table_info("{table}")')]
            return (cols, con.execute(f'SELECT * FROM "{table}"').fetchall()) if cols else None
        try:
            return self.read(q, tables=[table], timeout_s=120)
        except FileNotFoundError:
            return None

    def drop_table(self, table: str) -> None:
        raise NotImplementedError

    def discard_build(self, table: str) -> None:
        """Remove what a failed load of this table left behind (the table itself is untouched)."""

    def size_bytes(self) -> int | None:
        raise NotImplementedError

    def clone_to(self, other: "Storage") -> bool:
        """Make ``other`` an exact copy of this storage, tables and run record, if this backend can
        do that in one step; False when it cannot (the caller then loads ``other`` the normal way)."""
        return False

    def destroy(self) -> None:
        """Remove everything stored here (a scope of the test area, when it is cleaned)."""
        raise NotImplementedError

    def presence(self, tables) -> dict:
        """Asked now, without reading any row: {table: {"present", "rows", "expires_ms" (None: kept)}}."""
        out = {}
        for t in tables:
            i = self.info(t)
            out[t] = {"present": i is not None, "rows": (i or {}).get("rows"), "expires_ms": None}
        return out

    def now_ms(self) -> int:
        """The storage's own clock (what an expiry is measured against)."""
        import time
        return int(time.time() * 1000)

    def note(self, table: str | None, event: str, detail: str = "") -> None:
        """One line in the storage's log, where it keeps one."""

    def being_restored(self, table: str, within_s: float = 1800) -> bool:
        """True while this storage knows the table has gone and its reload is in hand (a storage
        whose tables expire); a caller then need not tell a person the table is missing."""
        return False

    def usage(self) -> list:
        """What this system sent to and read from the storage, per day, where that is counted:
        [{"day", "kind", "n", "bytes", "rows"}]."""
        return []

    def facts(self) -> dict:
        """What a person is shown about this storage (the Storage card, `pa storage show`)."""
        raise NotImplementedError

    def change_key(self) -> tuple:
        """Something that differs whenever what this storage holds may have changed (a page keeps
        what it built for as long as this stays the same)."""
        raise NotImplementedError


def is_address(value) -> bool:
    return isinstance(value, str) and "://" in value


def open_storage(address) -> Storage:
    """The storage an address names: a ``Storage`` (returned as is), a "bigquery://" address, or the
    path of a local warehouse file."""
    if isinstance(address, Storage):
        return address
    if is_address(address):
        scheme = address.split("://", 1)[0]
        if scheme == "bigquery":
            from .bigquery import BigQueryStorage
            return BigQueryStorage.from_address(address)
        raise ValueError(f"unknown storage address: {scheme}://...")
    from .local import LocalStorage
    return LocalStorage(Path(address))


def read(address, fn, tables=(), timeout_s: float = 30.0):
    """``fn(con)`` on the storage at ``address`` (see ``Storage.read``)."""
    return open_storage(address).read(fn, tables, timeout_s)


def exists(address) -> bool:
    """Has anything been stored at this address?"""
    return bool(address) and open_storage(address).exists()


def address_text(address) -> str:
    """An address as one string (an argument or an environment variable of a child process)."""
    return str(open_storage(address).address)
