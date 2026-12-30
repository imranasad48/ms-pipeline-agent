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


class ScanTooLarge(RuntimeError):
    """A chart's statement would scan more than it may (a dry run said so; nothing was run)."""

    def __init__(self, scanned: int, limit: int):
        super().__init__(f"it would scan {scanned / 1e6:.1f} MB, more than the {limit / 1e6:.0f} MB a chart may")
        self.scanned, self.limit = scanned, limit


class StorageUnavailable(RuntimeError):
    """The storage could not be reached or read; the message says why in plain words."""


CHECK = "\u0000the table's identity after the load\u0000"   # a statement parameter: filled in by the writer


def check_statement(sql: str) -> None:
    """A statement sent for the run record may only change the record's own tables."""
    import re
    m = re.match(r"\s*(INSERT(?:\s+OR\s+\w+)?\s+INTO|UPDATE|DELETE\s+FROM|CREATE\s+TABLE\s+IF\s+NOT\s+EXISTS|"
                 r"CREATE\s+INDEX\s+IF\s+NOT\s+EXISTS\s+\w+\s+ON)\s+\"?(\w+)", sql or "", re.I)
    if not m or not m.group(2).startswith("_pa_"):
        raise ValueError(f"not a statement on the run record: {str(sql)[:80]!r}")


def run_statements(con, statements: list, check: str | None = None) -> None:
    def fill(params):
        return [check if p == CHECK else p for p in params]
    for s in statements:
        if len(s) > 2 and s[2] == "many":
            con.executemany(s[0], [fill(p) for p in s[1]])
        elif len(s) > 2 and s[2] == "file":            # its rows are in a file, read as they are written
            import json
            with open(s[1]) as fh:
                con.executemany(s[0], (fill(json.loads(line)) for line in fh))
        else:
            con.execute(s[0], fill(s[1] if len(s) > 1 else []))


def canonical_parts(frame, parts, kinds) -> list:
    """[[period, rows]] of canonical values under the stored types of ``kinds`` (storage/types.py);
    a table not loaded by period is one part, period ""."""
    from . import rowkeys as RK
    from . import types as T
    local = [T.LOCAL[k] for _, k in kinds]

    def rows(fr):
        return [list(RK.canon_row(tuple(T.cell(v) for v in rec), local))
                for rec in fr.itertuples(index=False, name=None)]
    if parts is None:
        return [[RK.WHOLE, rows(frame)]]
    names = [c for c, _ in kinds]
    out = []
    for p in sorted(parts):
        fr = parts[p]
        if [str(c) for c in fr.columns] != names:
            raise Changed(f"period {p} has other columns than the table")
        out.append([p, rows(fr)])
    return out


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

    def ensure(self) -> None:
        """Make the place this storage keeps its tables exist, where that has to be made (a
        dataset); nothing to do where the first load makes it (a file)."""

    @property
    def name(self) -> str:
        """A short name for evidence and messages (never a secret)."""
        return str(self.address)

    # ---------------------------------------------------------------- the run record
    @property
    def record_file(self) -> Path:
        """The file on this machine that holds the run record (storage/owner.py: one writer)."""
        raise NotImplementedError

    def connect(self) -> sqlite3.Connection:
        """A read-write connection to the run record (created when absent). Only its writer uses
        one (storage/owner.py); everyone else reads with ``read``."""
        raise NotImplementedError

    def writes_here(self) -> bool:
        from . import owner
        return owner.writes_here(self)

    def write(self, fn, ddl: str = "") -> None:
        """``fn(con)`` in one short transaction on the run record (``ddl`` is ensured first). Only
        in the process that writes the record file; everyone else uses ``execute``."""
        if not self.writes_here():
            from .owner import Reported
            raise Reported(f"this process does not write {self.record_file.name}: send statements with execute()")
        self._write_here(fn, ddl)

    def _write_here(self, fn, ddl: str = "") -> None:
        con = self.connect()
        try:
            if ddl:
                con.executescript(ddl)
            with con:
                fn(con)
        finally:
            con.close()

    def execute(self, statements: list, ddl: str = "") -> None:
        """Statements on the run record's ``_pa_`` tables, in one transaction: here when this
        process writes the record file, else sent to the process that does (storage/owner.py).
        A statement is [sql, params] or [sql, [params, ...], "many"]."""
        statements = [list(s) for s in statements]
        for s in statements:
            check_statement(s[0])
        if self.writes_here():
            self._write_here(lambda con: run_statements(con, statements), ddl)
        else:
            from . import owner
            owner.send(self, "write", {"ddl": ddl, "statements": statements})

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

    def writers(self, own: str = "") -> dict:
        """Who besides this system can write the live tables, where the storage lets that be read:
        {"known", "who": [plain words], "note"}. Reported, never enforced."""
        return {"known": False, "who": [], "note": "this storage does not say who can write it"}

    def look_at(self, table: str) -> tuple:
        """(info, identity) of a table with as few calls as this storage allows: (None, "absent")
        when it is not there. Returns also the number of calls made."""
        info = self.info(table)
        return info, (self.identity(table) if info is not None else "absent"), 1 if info is None else 2

    def column_types(self, frame, load_time_column: str | None = None) -> list:
        """[[column, this storage's type]] the frame would be stored with."""
        from . import types as T
        return [[c, self.mapping[k]] for c, k in T.kinds(frame, load_time_column)]

    def replace_table(self, table: str, frame, record=None, parts: dict | None = None,
                      load_time_column: str | None = None) -> int:
        """Swap the whole table in; a failure leaves the table as it was. With ``parts`` (period ->
        frame, together the same rows as ``frame``) the storage records which rows each period
        loaded, by their content (storage/rowkeys.py). ``record`` is the caller's load state,
        written with the table: statements (``execute``) in which the parameter ``CHECK`` stands
        for the table's identity after the load, or, in the process that writes the record file,
        ``record(con, periods, identity)`` with periods {period: {"rows", "fingerprint"}}.
        Returns the rows now in the table."""
        from . import types as T
        cols = [str(c) for c in frame.columns]
        from .local import check_names
        check_names(table, cols)
        kinds = T.kinds(frame, load_time_column)
        doc = {"op": "table", "table": table, "columns": [list(k) for k in kinds],
               "parts": canonical_parts(frame, parts, kinds)}
        doc["write_id"] = self._announce(doc)
        doc["warehouse"] = self._send_table(table, frame, parts, kinds, write_id=doc["write_id"])
        return self._land_or_send(doc, record)

    def replace_periods(self, table: str, parts: dict, expect: str, record=None,
                        load_time_column: str | None = None) -> int:
        """Replace exactly these periods' rows -- found by their content, as the loads of those
        periods recorded it -- and leave every other row alone. ``Changed`` when the table's
        identity is not ``expect``, or when it does not hold the rows a period was loaded with.
        ``record`` as for ``replace_table``."""
        kinds = self._kinds_of(table, parts)
        doc = {"op": "periods", "table": table, "expect": expect, "columns": [list(k) for k in kinds],
               "parts": canonical_parts(None, parts, kinds)}
        doc["write_id"] = self._announce(doc)
        doc["warehouse"] = self._send_periods(table, parts, expect, kinds, write_id=doc["write_id"])
        return self._land_or_send(doc, record)

    def change_rows(self, table: str, columns: list, *, added, n_added: int, gone=None, n_gone: int = 0,
                    expect: str | None = None, stamp=None, record=None, made_there: str | None = None,
                    hand: Path | None = None) -> int:
        """Change some rows of a table, or (``expect`` None) put a whole table in place, from files of rows
        (storage/changes.py). ``columns``: [[name, contract type]] of the table, the load-time column last
        when ``stamp`` gives its value. ``made_there``: a query of the warehouse itself that gives the
        table as it will be, for a warehouse that can write it without the rows passing through this
        computer. ``hand``: where files are handed to the process that writes the record. All or
        nothing, like every load; ``Changed`` when the table is not the one the rows were worked out from."""
        doc = {"op": "rows", "table": table, "columns": [list(c) for c in columns], "whole": expect is None,
               "added": str(added) if added else None, "n_added": int(n_added), "gone": str(gone) if gone else None,
               "n_gone": int(n_gone), "expect": expect, "stamp": stamp}
        doc["write_id"] = self._announce(doc)
        doc["warehouse"] = self._send_rows(doc, made_there)
        if self.writes_here() or hand is None:
            return self._land_or_send(doc, record)
        return self._handed(doc, record, Path(hand))

    def take_deliveries(self, table: str, columns: list, order: list, parts: list, marks: dict, *, expect: str | None,
                        record=None, hand: Path | None = None) -> int:
        """Put whole deliveries in place, together or not at all, from one file of rows each (storage/changes.py).
        ``columns``: [[name, contract type]] the table will have, those it has first; ``order``: what the values
        of a line stand for; ``parts``: [[period, file or None, rows]]; ``marks``: {period: what it was made from}
        (a period without one leaves the table); ``expect`` None: the table is made anew from them."""
        doc = {"op": "deliveries", "table": table, "columns": [list(c) for c in columns], "order": list(order),
               "whole": expect is None, "expect": expect, "marks": dict(marks),
               "parts": [[p, str(f) if f else None, int(n)] for p, f, n in parts]}
        doc["write_id"] = self._announce(doc)
        doc["warehouse"] = self._send_deliveries(doc)
        if self.writes_here() or hand is None:
            return self._land_or_send(doc, record)
        return self._handed(doc, record, Path(hand))

    def _handed(self, doc: dict, record, hand: Path) -> int:
        from . import changes as CH
        doc["record"] = [list(s) for s in (record or [])]
        sent = CH.hand_over(doc, hand)
        try:
            return self._land_or_send(sent, sent["record"])
        finally:
            CH.cleared(sent, hand)

    def _send_deliveries(self, doc: dict) -> dict:
        """As ``_send_table`` for a load of deliveries."""
        return {}

    def _send_rows(self, doc: dict, made_there: str | None = None) -> dict:
        """As ``_send_table`` for a load of some rows."""
        return {}

    def period_file(self, table: str, periods, path) -> dict | None:
        """The rows of these deliveries (None: every row) as JSON lines, one object per row, written as they
        are read: {"columns", "rows"}; None when the table is not there."""
        import json

        def q(con):
            cols = [r[1] for r in con.execute(f'PRAGMA table_info("{table}")')]
            if not cols:
                return None
            n, names = 0, [json.dumps(c, ensure_ascii=False) for c in cols]
            wanted = [None] if periods is None else [list(periods)[i:i + 500] for i in range(0, len(periods), 500)]
            with open(path, "w") as fh:
                for part in wanted:
                    cur = con.execute(f'SELECT * FROM "{table}"' + ("" if part is None else
                                      f" WHERE _period IN ({','.join('?' * len(part))})"), part or [])
                    for r in cur:
                        fh.write("{" + ", ".join(f"{c}: {json.dumps(v, ensure_ascii=False)}" for c, v in zip(names, r)) + "}\n")
                        n += 1
            return {"columns": cols, "rows": n}
        try:
            return self.read(q, tables=[table], timeout_s=120)
        except FileNotFoundError:
            return None

    def parts(self, table: str) -> dict:
        """{period: [rows, what they are]} the table's loads recorded, without the keys of every row: the mark of
        a delivery where it has one (the same files give the same, whatever columns the table got since)."""
        def q(con):
            if not con.execute("SELECT 1 FROM sqlite_master WHERE name='_pa_period_rows'").fetchone():
                return {}
            out = {r[0]: [r[1], r[2]] for r in con.execute(
                "SELECT period, rows, fingerprint FROM _pa_period_rows WHERE table_name=?", (table,))}
            if con.execute("SELECT 1 FROM sqlite_master WHERE name='_pa_deliveries'").fetchone():
                for p, mark in con.execute("SELECT period, mark FROM _pa_deliveries WHERE table_name=?", (table,)):
                    if p in out:
                        out[p][1] = mark
            return out
        try:
            return self.read(q, timeout_s=30)
        except FileNotFoundError:
            return {}

    def _kinds_of(self, table, parts) -> list:
        """[(column, contract type)] of the table as stored (for a load of periods into it);
        ``Changed`` when it is not there."""
        raise NotImplementedError

    def _announce(self, doc: dict) -> str | None:
        """Put on record what a load is about to write, before it writes it (storage/watch.py THE
        WRITES): needed where the table and its record cannot change in one step, so that a load
        stopped between the two is known as this system's own. None where they change together."""
        return None

    def last_change(self, table: str, modified_ms: int | None) -> dict | None:
        """What the warehouse says made the change of ``table`` at ``modified_ms``: {"job_id", "kind",
        "user", "write_id", "ended_ms"}; {} when it lists no job for it; None when it cannot say."""
        return None

    def _send_table(self, table, frame, parts, kinds, write_id=None) -> dict:
        """What a full load does to the warehouse itself, before its record file is written:
        nothing where the record file IS the warehouse; a load job elsewhere. Returns what the
        writer of the record file needs to know about it."""
        return {}

    def _send_periods(self, table, parts, expect, kinds, write_id=None) -> dict:
        """As ``_send_table`` for a load of periods."""
        return {}

    def _land_or_send(self, doc: dict, record) -> int:
        if callable(record):
            if not self.writes_here():
                raise TypeError("a load state given as a function can only be written by the record file's writer")
            doc["record"] = []
            return self.land(doc, record)
        doc["record"] = [list(s) for s in (record or [])]
        for s in doc["record"]:
            check_statement(s[0])
        if self.writes_here():
            return self.land(doc)
        from . import owner
        return owner.send(self, "land", {"doc": doc})

    def land(self, doc: dict, record_fn=None) -> int:
        """Write what a load did into the record file (run by its writer only): the table or its
        copy, which rows each period holds, and the load state, in one transaction."""
        raise NotImplementedError

    def periods(self, table: str) -> dict:
        """What the loads recorded the table holds: {period: {"rows", "fingerprint", "keys"}}
        (period "" for a table not loaded by period); {} when nothing is recorded."""
        from . import rowkeys as RK

        def q(con):
            if not con.execute("SELECT 1 FROM sqlite_master WHERE name='_pa_period_rows'").fetchone():
                return {}
            return {r[0]: {"rows": r[1], "fingerprint": r[2], "keys": RK.unpack(r[3])} for r in con.execute(
                "SELECT period, rows, fingerprint, keys FROM _pa_period_rows WHERE table_name=?", (table,))}
        try:
            return self.read(q, timeout_s=30)
        except FileNotFoundError:
            return {}

    def period_rows(self, table: str, period: str):
        """The rows a period holds now, as a DataFrame, found by their content; None when the
        table does not hold them all (the caller builds them again)."""
        raise NotImplementedError

    def fetch(self, table: str) -> tuple | None:
        """(columns, rows) read from the warehouse itself, as canonical values; None if absent."""
        raise NotImplementedError

    def head(self, table: str, n: int = 20) -> tuple | None:
        """(columns, the first ``n`` rows) of a live table, as stored; None if absent. Never a paid
        query (the Data page's "Preview rows", brief X2)."""
        raise NotImplementedError

    def spread(self, table: str, n: int = 20) -> tuple | None:
        """(columns, ``n`` rows) taken at even steps through a live table, as stored, so a table kept in the order
        of one column does not show one value of it only (X6). Never a paid query."""
        return self.head(table, n)

    def each(self, table: str, fn):
        """``fn(columns, rows)`` with the rows of a table as a reader sees them, one by one as they are read; None if
        the table is absent. For whatever looks at every row: no table has to fit in memory."""
        def q(con):
            cols = [r[1] for r in con.execute(f'PRAGMA table_info("{table}")')]
            return fn(cols, con.execute(f'SELECT * FROM "{table}"')) if cols else None
        try:
            return self.read(q, tables=[table], timeout_s=600)
        except FileNotFoundError:
            return None

    def each_there(self, table: str, fn):
        """The same with the rows as the warehouse itself has them (``fetch``)."""
        return self.each(table, fn)

    def rows(self, table: str) -> tuple | None:
        """(columns, rows) of a table as a reader sees it (canonical values), all of them at once; None if absent."""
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

    def awaiting_first_load(self, table: str) -> bool:
        """True while this storage was begun empty on purpose (a workspace moved to another
        project) and the table has not been loaded into it yet: it is "not loaded yet", which the
        pages say, and not a table that went missing."""
        return False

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

    # ---------------------------------------------------------------- layers and building (docs/dbt.md)
    @property
    def layer(self) -> str:
        return layer_of(self.record_file)

    def sibling(self, layer: str) -> "Storage":
        """The storage of another layer in the same area as this one (the same try, or live)."""
        raise NotImplementedError

    def sql_target(self) -> dict | None:
        """How dbt reaches this storage to build in it: {"name", "env": {...}}; None when the
        storage does not run SQL itself (the build then happens in a local engine)."""
        return None

    def build_area(self, key: str, scratch) -> "Storage":
        """Where a build of this layer's tables is made before it is published: tables beside
        nothing live, under a name of their own (``key``). Only for a storage with a ``sql_target``."""
        raise NotImplementedError

    def place(self) -> dict:
        """Where this storage's tables are, as SQL names them: {"schema", "prefix"}."""
        raise NotImplementedError

    def clear(self) -> None:
        """Remove every table of a build area."""
        raise NotImplementedError

    def kind_of_type(self, type_name: str) -> str:
        """The contract type (storage/types.py) of one of this storage's own column types."""
        back = {}
        for k, v in self.mapping.items():                 # the plainest type that is stored this way
            back.setdefault(v, k)
        return back.get(str(type_name), "string")

    # ---------------------------------------------------------------- charts of dashboards (brief X3)
    def chart_engine(self):
        """Where a dashboard chart's one SELECT runs (storage/charts.py Engine)."""
        raise NotImplementedError

    def select(self, sql: str, params: list, tables, *, row_limit: int = 1000, time_limit_s: float = 30.0,
               max_bytes: int | None = None, label: str = "dashboards") -> dict:
        """Run ONE read-only SELECT made by storage/charts.py, reading only ``tables`` of this
        storage. {"columns", "rows", "bytes_processed", "bytes_billed", "cut_off"}. A statement that
        would scan more than ``max_bytes`` is refused before it runs (``ScanTooLarge``)."""
        raise NotImplementedError

    def count_queries(self, queries: int, bytes_billed: int) -> None:
        """Count what a build asked of the warehouse (nothing where asking costs nothing)."""

    def query_use(self, since) -> dict | None:
        """What the warehouse itself says its queries were billed since ``since``:
        {"queries", "bytes_billed", "bytes_processed"}; None when it cannot say."""
        return None

    def change_key(self) -> tuple:
        """Something that differs whenever what this storage holds may have changed (a page keeps
        what it built for as long as this stays the same)."""
        raise NotImplementedError


LAYERS = ("raw", "cleaned", "ready")


def steps(total: int, n: int) -> list:
    """At most ``n`` row numbers at even steps through ``total`` rows, the first one included."""
    n = min(int(n), int(total))
    return [i * int(total) // n for i in range(n)] if n > 0 else []


def layer_file(file, layer: str) -> Path:
    """The record file of another layer in the same area as ``file`` (a record file of any layer):
    the ready layer's file is the one a storage always had; raw and cleaned stand beside it with
    the layer in their name (warehouse.db -> warehouse.raw.db; t1.bq.db -> t1.raw.bq.db)."""
    f = Path(file)
    end = ".bq.db" if f.name.endswith(".bq.db") else f.suffix
    stem = f.name[:-len(end)] if end else f.name
    for known in LAYERS:
        if stem.endswith(f".{known}"):
            stem = stem[:-len(known) - 1]
    if layer not in LAYERS:
        raise ValueError(f"no such layer: {layer} (layers: {', '.join(LAYERS)})")
    return f.with_name(stem + ("" if layer == "ready" else f".{layer}") + end)


def layer_of(file) -> str:
    """The layer a record file belongs to, from its name."""
    f = Path(file)
    end = ".bq.db" if f.name.endswith(".bq.db") else f.suffix
    stem = f.name[:-len(end)] if end else f.name
    return next((k for k in LAYERS if stem.endswith(f".{k}")), "ready")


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
