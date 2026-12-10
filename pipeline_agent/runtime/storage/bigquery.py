"""The BigQuery backend: tables in a dataset, written only by load jobs and whole-table replacement.

It is built to work in a project WITHOUT BILLING, where BigQuery refuses row-level statements
(INSERT, UPDATE, DELETE, MERGE) and streaming, and removes a table 60 days after it was made:

  full load          one load job that replaces the table (WRITE_TRUNCATE). A load job is atomic:
                     readers see the old table until it succeeds, and a failed job changes nothing.
  a new period       one load job that appends its rows (WRITE_APPEND), atomic in the same way.
  a changed period   the table without that period's old rows, plus its new rows, loaded as one
                     replacement of the whole table. The rows kept are taken from the read copy
                     (below), which is first checked against BigQuery's own record of the table.
  expiry             after every load the table's expiry is moved as far out as the project
                     allows. A table that has gone is "absent": the next run of its pipeline
                     rebuilds it from the sources through the normal load path.

THE COMPANION FILE (SQLite, in the workspace's warehouse folder) holds two things:

  the run record     every run's rows in the ``_pa_*`` tables, the load state and the rows set
                     aside. They are written many times per run, which a warehouse without
                     row-level statements cannot take.
  the read copy      each destination table as it was loaded, with the identity BigQuery gave it
                     (row count, created and last-modified time). A reader's query runs on the copy
                     after that identity was compared with BigQuery's (at most every FRESH_SECONDS in
                     one process; a comparison that finds nothing new writes nothing);
                     when they differ the table is fetched again through the row-listing API,
                     which costs no query allowance. BigQuery stays the one place the tables live.

A table and its load state cannot change in one transaction here: the load job runs first, the
state is recorded after. If the process dies between the two, the recorded identity no longer
matches the table and the next run rebuilds it in full.

THE API SEAM. Everything this backend asks of BigQuery is the few calls of ``GoogleApi``. Tests
put a stand-in with the same calls in ``API_FACTORY`` and run without a network.
"""
from __future__ import annotations

import datetime as dt
import json
import os
import threading
import time
import urllib.parse
from pathlib import Path

from . import ALL, Capabilities, Changed, Storage, StorageUnavailable
from . import types as T
from .local import BUILD_SUFFIX, LocalStorage, build_and_swap, check_names, swap_periods

API_FACTORY = None                              # tests: callable(project, dataset, location) -> an Api
FRESH_SECONDS = 30.0
SCOPE = "https://www.googleapis.com/auth/bigquery"
FREE_QUERY_BYTES_PER_MONTH = 1024 ** 4          # 1 TiB of query processing a month at no charge
FREE_STORAGE_BYTES = 10 * 1024 ** 3             # 10 GiB of storage at no charge

_CHECKED: dict = {}                             # (companion file, table) -> when this process last compared it

COPY_DDL = """
CREATE TABLE IF NOT EXISTS _pa_copy_state (
  table_name TEXT PRIMARY KEY, identity TEXT, checked_at REAL, rows INTEGER, bytes INTEGER,
  expires_ms INTEGER, columns_json TEXT);
CREATE TABLE IF NOT EXISTS _pa_storage_log (
  at TEXT NOT NULL, table_name TEXT, event TEXT NOT NULL, detail TEXT);
CREATE TABLE IF NOT EXISTS _pa_storage_use (
  day TEXT NOT NULL, kind TEXT NOT NULL, n INTEGER NOT NULL, bytes INTEGER NOT NULL, rows INTEGER NOT NULL,
  PRIMARY KEY (day, kind));
"""


# A copy fetched from BigQuery holds the same rows under other row numbers than the load that wrote
# them recorded. Its identity says so, so that the next load does not trust those numbers (it would
# leave a period's old rows in place beside the new ones) and builds the whole table again.
RENUMBERED = "~rows renumbered"
BUSY_WAIT_S = 20.0                              # how long a read waits for a load before using the copy as it is


def identity_of(info: dict | None) -> str:
    if info is None:
        return "absent"
    return json.dumps([info.get("rows"), info.get("modified_ms"), info.get("created_ms")])


def plain_error(e: Exception) -> str:
    """A warehouse error as one plain sentence, with nothing secret in it."""
    text = " ".join(str(getattr(e, "message", None) or e).split())
    low = text.lower()
    if "billing" in low and ("not been enabled" in low or "not enabled" in low or "free tier" in low):
        return "this project has no billing: BigQuery refused a statement that needs it"
    if "not found" in low or "notfound" in type(e).__name__.lower():
        return "BigQuery does not have it (not found)"
    if "access denied" in low or "permission" in low or "forbidden" in type(e).__name__.lower():
        return "the key is not allowed to do this in the project (permission denied)"
    if "invalid_grant" in low or "invalid jwt" in low or "unauthenticated" in low:
        return "BigQuery did not accept the key"
    return text[:300]


# ------------------------------------------------------------------- one writer at a time
TURN_WAIT_S = 120.0                             # how long a writer waits for its turn
TURN_STALE_S = 900.0                            # a turn older than this was left by a writer that died
_HELD = threading.local()


class Turn:
    """One writer of a companion file at a time, on whichever machine it runs.

    The companion is written by the service on this machine (a read copy brought up to date, a
    note, the usage counters) and by the loads inside the Airflow containers, through a folder
    shared with them. SQLite's own locks are not seen across that share: two writers could both
    believe they hold the file, and one's pages overwrite the other's (a table gone from the copy
    while its record says it is there). Creating a file that must not exist IS atomic across the
    share, so that is the turn: ``<companion>.turn``, removed when the writer is done. A turn left
    by a writer that died is taken over after ``TURN_STALE_S``."""

    def __init__(self, companion, wait_s: float | None = None):
        self.path = Path(f"{companion}.turn")
        self.wait_s = wait_s

    def __enter__(self):
        held = getattr(_HELD, "paths", None)
        if held is None:
            held = _HELD.paths = {}
        key = str(self.path)
        held[key] = held.get(key, 0) + 1
        if held[key] > 1:                                     # this thread already has the turn
            return self
        wait = TURN_WAIT_S if self.wait_s is None else self.wait_s
        deadline = time.monotonic() + wait
        self.path.parent.mkdir(parents=True, exist_ok=True)
        while True:
            try:
                fd = os.open(self.path, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o666)
                os.write(fd, f"{os.getpid()} {time.time():.0f}".encode())
                os.close(fd)
                return self
            except FileExistsError:
                try:
                    if time.time() - self.path.stat().st_mtime > TURN_STALE_S:
                        self.path.unlink(missing_ok=True)     # its writer died: the turn is free
                        continue
                except FileNotFoundError:
                    continue
                if time.monotonic() >= deadline:
                    held[key] -= 1
                    raise StorageUnavailable(f"{self.path.name}: another writer has held the read copy for over "
                                             f"{wait:.0f} s")
                time.sleep(0.05)

    def __exit__(self, *exc):
        held = _HELD.paths
        key = str(self.path)
        held[key] -= 1
        if held[key] == 0:
            self.path.unlink(missing_ok=True)
        return False


# ------------------------------------------------------------------- a connection that drops
RETRY_WAITS = (2.0, 8.0, 20.0)                  # seconds before the 2nd, 3rd and 4th try of one call
TRANSIENT = ("ConnectionError", "ConnectionResetError", "ConnectionAbortedError", "RemoteDisconnected", "Timeout",
             "TimeoutError", "ReadTimeout", "ConnectTimeout", "ChunkedEncodingError", "ProtocolError", "SSLError",
             "TransportError", "ServiceUnavailable", "InternalServerError", "BadGateway", "GatewayTimeout",
             "TooManyRequests", "RetryError")


def is_transient(e: BaseException) -> bool:
    """A failure of the connection or of the service for a moment, not of what was asked: the
    network dropped, the request timed out, the warehouse said "try again"."""
    return isinstance(e, (ConnectionError, TimeoutError)) or any(
        k.__name__ in TRANSIENT for k in type(e).__mro__)


class Steady:
    """The API with every call tried again when the connection drops (``RETRY_WAITS``). A call
    that changes nothing or replaces something is simply sent again. An APPEND that failed this
    way may have arrived: the table is looked at before the rows are sent a second time, and if
    it changed, the append is taken as done (were it not, the planner sees a table that is not as
    the load left it and rebuilds it: rows are never added twice)."""

    def __init__(self, api):
        self._inner = api

    def __getattr__(self, name):
        fn = getattr(self._inner, name)
        if not callable(fn) or name in ("rows", "now_ms"):
            return fn

        def call(*a, **k):
            return self._again(lambda: fn(*a, **k))
        return call

    def _again(self, fn, landed=None):
        for wait in (*RETRY_WAITS, None):
            try:
                return fn()
            except Exception as e:                            # noqa: BLE001
                if wait is None or not is_transient(e):
                    raise
                time.sleep(wait)
                if landed is not None:
                    done = landed()
                    if done is not None:
                        return done

    def load(self, name: str, schema: list, rows, replace: bool) -> dict:
        rows = list(rows)                                     # sent again as they are
        before = None if replace else identity_of(self.get_table(name))

        def landed():
            if replace:
                return None
            return {"bytes": 0} if identity_of(self.get_table(name)) != before else None
        return self._again(lambda: self._inner.load(name, schema, rows, replace), landed)


# ---------------------------------------------------------------------------------------- the API
class GoogleApi:
    """The calls this backend makes, on google-cloud-bigquery. One instance per dataset."""

    def __init__(self, project: str, dataset: str, location: str | None, credentials=None):
        from google.cloud import bigquery as bq
        from . import credentials as CR
        self.bq = bq
        self.project, self.dataset_id, self.location = project, dataset, location
        self.client = bq.Client(project=project, credentials=credentials or CR.for_project(project),
                                location=location or None)
        self.ref = bq.DatasetReference(project, dataset)

    def now_ms(self) -> int:
        return int(time.time() * 1000)

    # -- dataset
    def dataset(self) -> dict | None:
        from google.api_core.exceptions import NotFound
        try:
            d = self.client.get_dataset(self.ref)
        except NotFound:
            return None
        return {"location": d.location, "default_expiration_ms": d.default_table_expiration_ms,
                "created_ms": int(d.created.timestamp() * 1000) if d.created else None}

    def create_dataset(self, description: str = "") -> dict:
        d = self.bq.Dataset(self.ref)
        if self.location:
            d.location = self.location
        d.description = description or None
        self.client.create_dataset(d, exists_ok=True)
        return self.dataset()

    def delete_dataset(self) -> None:
        self.client.delete_dataset(self.ref, delete_contents=True, not_found_ok=True)

    # -- tables
    def list_tables(self, prefix: str = "") -> list:
        from google.api_core.exceptions import NotFound
        try:
            return sorted(t.table_id for t in self.client.list_tables(self.ref) if t.table_id.startswith(prefix))
        except NotFound:
            return []

    def get_table(self, name: str) -> dict | None:
        from google.api_core.exceptions import NotFound
        try:
            t = self.client.get_table(self.ref.table(name))
        except NotFound:
            return None
        ms = lambda d: int(d.timestamp() * 1000) if d else None            # noqa: E731
        return {"schema": [[f.name, T.BIGQUERY_ALIASES.get(f.field_type, f.field_type)] for f in t.schema],
                "rows": int(t.num_rows or 0), "bytes": int(t.num_bytes or 0), "created_ms": ms(t.created),
                "modified_ms": ms(t.modified), "expires_ms": ms(t.expires)}

    def load(self, name: str, schema: list, rows, replace: bool) -> dict:
        """One load job of newline-delimited JSON: replace the table, or append to it.
        Returns {"bytes": uploaded bytes}."""
        import gzip
        import io
        bq = self.bq
        buf = io.BytesIO()
        n = 0
        with gzip.GzipFile(fileobj=buf, mode="wb", compresslevel=5) as gz:
            cols = [c for c, _ in schema]
            for rec in rows:
                gz.write(json.dumps(dict(zip(cols, rec)), ensure_ascii=False, allow_nan=False).encode("utf-8"))
                gz.write(b"\n")
                n += 1
        fields = [bq.SchemaField(c, t, mode="NULLABLE") for c, t in schema]
        ref = self.ref.table(name)
        if n == 0:                                # a load job needs at least one row: make the empty table
            if replace:
                self.client.delete_table(ref, not_found_ok=True)
            self.client.create_table(bq.Table(ref, schema=fields), exists_ok=True)
            return {"bytes": 0}
        cfg = bq.LoadJobConfig(
            schema=fields, source_format=bq.SourceFormat.NEWLINE_DELIMITED_JSON,
            write_disposition=bq.WriteDisposition.WRITE_TRUNCATE if replace else bq.WriteDisposition.WRITE_APPEND,
            create_disposition=bq.CreateDisposition.CREATE_IF_NEEDED)
        size = buf.tell()
        buf.seek(0)
        self.client.load_table_from_file(buf, ref, job_config=cfg, rewind=True).result()
        return {"bytes": size}

    def rows(self, name: str):
        """Every row as a tuple of the API's values (the row-listing API: no query is run)."""
        for r in self.client.list_rows(self.ref.table(name), page_size=50_000):
            yield tuple(r.values())

    def delete_table(self, name: str) -> None:
        self.client.delete_table(self.ref.table(name), not_found_ok=True)

    def set_expiry(self, name: str, expires_ms: int | None) -> None:
        t = self.client.get_table(self.ref.table(name))
        t.expires = (dt.datetime.fromtimestamp(expires_ms / 1000, dt.timezone.utc) if expires_ms else None)
        self.client.update_table(t, ["expires"])

    def row_level_allowed(self, name: str) -> tuple:
        """(allowed, why not): try a row-level statement that matches no row."""
        try:
            self.client.query(f"DELETE FROM `{self.project}.{self.dataset_id}.{name}` WHERE FALSE").result()
            return True, ""
        except Exception as e:                                # noqa: BLE001  (the refusal is the answer)
            return False, plain_error(e)


def api_for(project: str, dataset: str, location: str | None):
    if API_FACTORY is not None:
        return Steady(API_FACTORY(project, dataset, location))
    try:
        return Steady(GoogleApi(project, dataset, location))
    except ImportError as e:
        raise StorageUnavailable("the BigQuery library is not installed here (google-cloud-bigquery): "
                                 f"{e}") from None


# ------------------------------------------------------------------------------------ the backend
class BigQueryStorage(Storage):
    label = "BigQuery"
    mapping = T.BIGQUERY

    def __init__(self, project: str, dataset: str, companion, location: str | None = None, prefix: str = "",
                 expiry_days: float | None = None):
        self.project, self.dataset, self.location = project, dataset, location or None
        self.companion, self.prefix = Path(companion), prefix or ""
        self.expiry_days = float(expiry_days) if expiry_days else None
        self.copy = LocalStorage(self.companion)
        self._api = None

    def __repr__(self):
        return f"BigQueryStorage({self.project}.{self.dataset}, prefix={self.prefix!r})"

    @property
    def capabilities(self) -> Capabilities:
        return Capabilities(row_level=False, atomic_run_record=False, reads_in_place=False,
                            tables_expire=bool(self.expiry_days))

    # ---------------------------------------------------------------- address
    @property
    def address(self) -> str:
        q = {"companion": str(self.companion)}
        if self.location:
            q["location"] = self.location
        if self.prefix:
            q["prefix"] = self.prefix
        if self.expiry_days:
            q["expiry_days"] = f"{self.expiry_days:g}"
        return f"bigquery://{self.project}/{self.dataset}?{urllib.parse.urlencode(q)}"

    @classmethod
    def from_address(cls, address: str) -> "BigQueryStorage":
        u = urllib.parse.urlsplit(address)
        q = {k: v[0] for k, v in urllib.parse.parse_qs(u.query).items()}
        if not u.netloc or not u.path.strip("/") or not q.get("companion"):
            raise ValueError("a BigQuery address is bigquery://<project>/<dataset>?companion=<file>")
        return cls(u.netloc, u.path.strip("/"), q["companion"], q.get("location"), q.get("prefix", ""),
                   q.get("expiry_days"))

    @property
    def api(self):
        if self._api is None:
            self._api = api_for(self.project, self.dataset, self.location)
        return self._api

    def _name(self, table: str) -> str:
        return self.prefix + table

    def exists(self) -> bool:
        return self.companion.exists()

    @property
    def name(self) -> str:
        return f"{self.project}.{self.dataset}"

    # ---------------------------------------------------------------- the run record
    def connect(self):
        return self.copy.connect()

    def turn(self, wait_s: float | None = None) -> Turn:
        return Turn(self.companion, wait_s)

    def write(self, fn, ddl: str = "") -> None:
        with self.turn():
            self.copy.write(fn, ddl=ddl)

    def read(self, fn, tables=(), timeout_s: float = 30.0):
        if tables:
            try:
                self.refresh(tables)
            except StorageUnavailable:
                raise
            except Exception as e:                            # noqa: BLE001  (the warehouse did not answer)
                raise StorageUnavailable(f"BigQuery could not be asked about {self.dataset}: {plain_error(e)}") from None
        return self.copy.read(fn, timeout_s=timeout_s)

    def change_key(self) -> tuple:
        # the companion changes with every load and every run; what changes in BigQuery without
        # this system is noticed at the next comparison, so a page is rebuilt at least every minute
        return (*self.copy.change_key(), int(time.time() // 60))

    # ---------------------------------------------------------------- the read copy
    def _state(self) -> dict:
        if not self.companion.exists():
            return {}

        def q(con):
            if not con.execute("SELECT 1 FROM sqlite_master WHERE name='_pa_copy_state'").fetchone():
                return {}
            return {r[0]: {"identity": r[1], "checked_at": r[2] or 0.0, "rows": r[3], "bytes": r[4],
                           "expires_ms": r[5], "columns": json.loads(r[6] or "[]")}
                    for r in con.execute("SELECT table_name, identity, checked_at, rows, bytes, expires_ms, "
                                         "columns_json FROM _pa_copy_state")}
        return self.copy.read(q, timeout_s=10)

    @staticmethod
    def _set_state(con, table: str, info: dict | None, renumbered: bool = False) -> None:
        if info is None:
            con.execute("DELETE FROM _pa_copy_state WHERE table_name=?", (table,))
            return
        con.execute("INSERT OR REPLACE INTO _pa_copy_state VALUES (?,?,?,?,?,?,?)",
                    (table, identity_of(info) + (RENUMBERED if renumbered else ""), time.time(), info.get("rows"), info.get("bytes"),
                     info.get("expires_ms"), json.dumps(info.get("schema") or [])))

    def note(self, table: str | None, event: str, detail: str = "") -> None:
        """One line in the storage log (what the Storage page tells a person happened)."""
        at = dt.datetime.now(dt.timezone.utc).replace(microsecond=0).isoformat()
        self.write(lambda con: con.execute("INSERT INTO _pa_storage_log VALUES (?,?,?,?)",
                                                (at, table, event, detail[:500])), ddl=COPY_DDL)

    def now_ms(self) -> int:
        return self.api.now_ms()

    def presence(self, tables) -> dict:
        names = list(tables)
        try:
            self.refresh(names, max_age=0)
        except StorageUnavailable:
            raise
        except Exception as e:                                # noqa: BLE001
            raise StorageUnavailable(f"BigQuery could not be asked about {self.dataset}: {plain_error(e)}") from None
        state = self._state()
        return {t: {"present": t in state, "rows": (state.get(t) or {}).get("rows"),
                    "expires_ms": (state.get(t) or {}).get("expires_ms")} for t in names}

    def _used(self, con, kind: str, rows: int = 0, size: int = 0) -> None:
        """Count one use of BigQuery (a load job, a listing of rows, a query) on today's line."""
        day = dt.datetime.now(dt.timezone.utc).date().isoformat()
        con.execute("INSERT INTO _pa_storage_use VALUES (?,?,1,?,?) ON CONFLICT(day, kind) DO UPDATE SET "
                    "n=n+1, bytes=bytes+excluded.bytes, rows=rows+excluded.rows", (day, kind, int(size), int(rows)))

    def used(self, kind: str, rows: int = 0, size: int = 0) -> None:
        self.write(lambda con: self._used(con, kind, rows, size), ddl=COPY_DDL)

    def usage(self) -> list:
        if not self.companion.exists():
            return []

        def q(con):
            if not con.execute("SELECT 1 FROM sqlite_master WHERE name='_pa_storage_use'").fetchone():
                return []
            return [{"day": r[0], "kind": r[1], "n": r[2], "bytes": r[3], "rows": r[4]} for r in con.execute(
                "SELECT day, kind, n, bytes, rows FROM _pa_storage_use ORDER BY day, kind")]
        return self.copy.read(q, timeout_s=10)

    def refresh(self, tables=ALL, max_age: float | None = None) -> dict:
        """Bring the read copy of these tables in step with BigQuery. A table checked less than
        ``max_age`` seconds ago is taken as it is. Returns {table: "same"|"fetched"|"gone"}."""
        max_age = FRESH_SECONDS if max_age is None else max_age
        state = self._state()
        now = time.time()
        key = str(self.companion)
        if tables == ALL or tables is True:
            if now - _CHECKED.get((key, ALL), 0.0) < max_age:
                return {}
            names = sorted(set(self.tables()) | set(state))
            _CHECKED[(key, ALL)] = now
        else:
            names = [tables] if isinstance(tables, str) else list(tables)
        out = {}
        for t in names:
            was = state.get(t)
            if was and now - _CHECKED.get((key, t), 0.0) < max_age:
                continue
            info = self.api.get_table(self._name(t))
            _CHECKED[(key, t)] = now
            if info is None:
                if was:
                    with self.turn():
                        self.copy.drop_table(t)
                        self.copy.write(lambda con, t=t: self._set_state(con, t, None), ddl=COPY_DDL)
                    self.note(t, "gone", "the table is no longer in BigQuery (it expired or was removed)")
                out[t] = "gone"
            elif self._in_step(was, info, t):
                out[t] = "same"                        # a read that finds nothing new writes nothing
            else:
                out[t] = self._fetch_if_still_behind(t)
                if out[t] == "busy":
                    _CHECKED.pop((key, t), None)
        return out

    def _in_step(self, was, info, table) -> bool:
        return bool(was) and was["identity"].removesuffix(RENUMBERED) == identity_of(info) and table in self._copied()

    def _fetch_if_still_behind(self, table: str) -> str:
        """Fetch the table into the copy, unless a load brought the copy in step meanwhile. What
        this reader saw may be a moment old: a load that had written BigQuery and not yet its copy
        looks exactly like a copy that is behind. So it waits for its turn (a load holds the turn
        from its first write to its last) and looks again; while a long load holds the turn, the
        copy is used as it is and compared again at the next read."""
        try:
            with self.turn(BUSY_WAIT_S):
                info = self.api.get_table(self._name(table))
                if info is None:
                    return "gone"                              # handled at the next comparison
                if self._in_step(self._state().get(table), info, table):
                    return "same"
                self._fetch_into_copy(table, info)
                return "fetched"
        except StorageUnavailable:
            return "busy"

    def _canonical_rows(self, table: str, info: dict) -> tuple:
        cols = [c for c, _ in info["schema"]]
        ks = [T.KIND_OF_BIGQUERY.get(t, "string") for _, t in info["schema"]]
        rows = [tuple(T.from_warehouse(v, k) for v, k in zip(rec, ks)) for rec in self.api.rows(self._name(table))]
        return cols, ks, rows

    def _fetch_into_copy(self, table: str, info: dict) -> None:
        import pandas as pd
        cols, ks, rows = self._canonical_rows(table, info)
        frame = pd.DataFrame(rows, columns=cols, dtype=object)
        defs = ", ".join(f'"{c}" {T.LOCAL[k]}' for c, k in zip(cols, ks))
        with self.turn():
            con = self.copy.connect()
            try:
                con.executescript(COPY_DDL)
                def after(c, _r):
                    self._set_state(c, table, info, renumbered=True)
                    self._used(c, "rows listed", len(rows), int(info.get("bytes") or 0))
                build_and_swap(con, table, defs, cols, frame, None, after, shared=True)
            finally:
                con.close()

    def _copied(self) -> set:
        """The tables the read copy really holds (its record of them is not taken on trust: a copy
        that lost a table is fetched again instead of answering "no such table" for ever)."""
        if not self.companion.exists():
            return set()
        return set(self.copy.read(lambda con: [r[0] for r in con.execute(
            "SELECT name FROM sqlite_master WHERE type='table'")], timeout_s=10))

    # ---------------------------------------------------------------- destination tables
    def tables(self) -> list:
        n = len(self.prefix)
        return sorted(t[n:] for t in self.api.list_tables(self.prefix) if not t.endswith(BUILD_SUFFIX))

    def info(self, table: str) -> dict | None:
        i = self.api.get_table(self._name(table))
        if i is None:
            return None
        return {"columns": i["schema"], "rows": i["rows"], "bytes": i["bytes"], "modified": i["modified_ms"],
                "expires": i["expires_ms"]}

    def identity(self, table: str) -> str:
        ident = identity_of(self.api.get_table(self._name(table)))
        was = self._state().get(table)
        return was["identity"] if was and was["identity"] == ident + RENUMBERED else ident

    def _upload_rows(self, frames, ks: list):
        for fr in frames:
            for rec in fr.itertuples(index=False, name=None):
                yield tuple(T.to_bigquery(T.cell(v), k) for v, k in zip(rec, ks))

    def _renew(self, name: str) -> None:
        """Move the table's expiry as far out as the project allows (nothing to do when tables are kept)."""
        if not self.expiry_days:
            return
        try:
            self.api.set_expiry(name, self.api.now_ms() + int((self.expiry_days * 86400 - 600) * 1000))
        except Exception:                                    # noqa: BLE001  (the expiry stays as BigQuery set it)
            pass

    def replace_table(self, table, frame, record=None, parts=None, load_time_column=None) -> int:
        with self.turn():
            return self._replace_table(table, frame, record, parts, load_time_column)

    def _replace_table(self, table, frame, record, parts, load_time_column) -> int:
        cols = [str(c) for c in frame.columns]
        check_names(table, cols)
        kinds = T.kinds(frame, load_time_column)
        ks = [k for _, k in kinds]
        schema = [[c, T.BIGQUERY[k]] for c, k in kinds]
        name = self._name(table)
        frames = [frame] if parts is None else [parts[p] for p in sorted(parts)]
        sent = self.api.load(name, schema, self._upload_rows(frames, ks), replace=True)
        self._renew(name)
        info = self.api.get_table(name)
        ident = identity_of(info)
        defs = ", ".join(f'"{c}" {T.LOCAL[k]}' for c, k in kinds)

        def after(con, ranges):
            self._set_state(con, table, info)
            self._used(con, "load job", int(info["rows"]), int((sent or {}).get("bytes") or 0))
            if record:
                record(con, ranges, ident)
        with self.turn():
            con = self.copy.connect()
            try:
                con.executescript(COPY_DDL)
                build_and_swap(con, table, defs, cols, frame, parts, after, shared=True)
            finally:
                con.close()
        return int(info["rows"])

    def replace_periods(self, table, parts, old, expect, record=None, load_time_column=None) -> int:
        with self.turn():
            return self._replace_periods(table, parts, old, expect, record, load_time_column)

    def _replace_periods(self, table, parts, old, expect, record, load_time_column) -> int:
        name = self._name(table)
        info = self.api.get_table(name)
        was = self._state().get(table)
        if identity_of(info) != expect or not was or was["identity"] != expect:
            raise Changed(f"{table} changed while the run was building; nothing was loaded (the next run "
                          "rebuilds it)")
        cols = [c for c, _ in info["schema"]]
        ks = [T.KIND_OF_BIGQUERY.get(t, "string") for _, t in info["schema"]]
        for p in sorted(parts):
            if [str(c) for c in parts[p].columns] != cols:
                raise Changed(f"period {p} has other columns than {table}")
        new = [parts[p] for p in sorted(parts)]
        gone = [tuple(old[p][:2]) for p in sorted(parts) if old.get(p) and old[p][0] is not None]
        if not gone:
            sent = self.api.load(name, info["schema"], self._upload_rows(new, ks), replace=False)
            sent_rows = sum(len(f) for f in new)
        else:
            where = " AND ".join("NOT (rowid BETWEEN ? AND ?)" for _ in gone)
            args = [v for lo_hi in gone for v in lo_hi]
            kept = self.copy.read(lambda con: con.execute(
                f'SELECT * FROM "{table}" WHERE {where} ORDER BY rowid', args).fetchall(), timeout_s=60)

            def rows():
                for rec in kept:
                    yield tuple(T.to_bigquery(v, k) for v, k in zip(rec, ks))
                yield from self._upload_rows(new, ks)
            sent = self.api.load(name, info["schema"], rows(), replace=True)
            sent_rows = len(kept) + sum(len(f) for f in new)
        self._renew(name)
        info2 = self.api.get_table(name)
        ident = identity_of(info2)

        def verify(con):
            r = con.execute("SELECT identity FROM _pa_copy_state WHERE table_name=?", (table,)).fetchone()
            if not r or r[0] != expect:
                raise Changed(f"the read copy of {table} changed while the run was loading; the next run rebuilds it")

        def after(con, ranges):
            self._set_state(con, table, info2)
            self._used(con, "load job", sent_rows, int((sent or {}).get("bytes") or 0))
            if record:
                record(con, ranges, ident)
        with self.turn():
            con = self.copy.connect()
            try:
                con.executescript(COPY_DDL)
                swap_periods(con, table, parts, old, verify, after)
            finally:
                con.close()
        return int(info2["rows"])

    def period_rows(self, table, lo, hi):
        return self.copy.period_rows(table, lo, hi)

    def fetch(self, table):
        info = self.api.get_table(self._name(table))
        if info is None:
            return None
        cols, _ks, rows = self._canonical_rows(table, info)
        return cols, rows

    def drop_table(self, table) -> None:
        self.api.delete_table(self._name(table))
        self.api.delete_table(self._name(table) + BUILD_SUFFIX)
        if self.companion.exists():
            with self.turn():
                self.copy.drop_table(table)
                self.copy.write(lambda con: self._set_state(con, table, None), ddl=COPY_DDL)

    def size_bytes(self):
        st = self._state()
        return sum(int(s["bytes"] or 0) for s in st.values()) if st else None

    def destroy(self) -> None:
        """Remove a scope of the test area: its tables in the dataset and its companion file."""
        if not self.prefix:
            raise RuntimeError("only a scope of the test area can be removed as a whole")
        for t in self.api.list_tables(self.prefix):
            self.api.delete_table(t)
        self.copy.destroy()

    # ---------------------------------------------------------------- the dataset and its limits
    def ensure_dataset(self) -> dict:
        d = self.api.dataset()
        if d is None:
            d = self.api.create_dataset("pipeline-agent workspace tables")
        return d

    def table_states(self) -> list:
        """What the read copy last knew of each table: [{table, rows, bytes, expires_ms, checked_at}]."""
        return [{"table": t, **{k: s[k] for k in ("rows", "bytes", "expires_ms", "checked_at")}}
                for t, s in sorted(self._state().items())]

    def log(self, limit: int = 50) -> list:
        if not self.companion.exists():
            return []

        def q(con):
            if not con.execute("SELECT 1 FROM sqlite_master WHERE name='_pa_storage_log'").fetchone():
                return []
            return [{"at": r[0], "table": r[1], "event": r[2], "detail": r[3]} for r in con.execute(
                "SELECT at, table_name, event, detail FROM _pa_storage_log ORDER BY rowid DESC LIMIT ?", (limit,))]
        return self.copy.read(q, timeout_s=10)

    def being_restored(self, table: str, within_s: float = 1800) -> bool:
        if not self.capabilities.tables_expire:
            return False
        for x in self.log(50):                               # newest first
            if x["table"] != table:
                continue
            if x["event"] not in ("gone", "rebuild requested"):
                return False                                  # back already, or its pipeline cannot be started
            try:
                at = dt.datetime.fromisoformat(x["at"])
            except ValueError:
                return False
            return (dt.datetime.now(dt.timezone.utc) - at).total_seconds() < within_s
        return False

    def facts(self) -> dict:
        limits = []
        if self.expiry_days:
            limits.append(f"this project has no billing: a table expires {self.expiry_days:g} days after its last "
                          "load, and row-level statements are unavailable")
        return {"kind": "bigquery", "label": self.label, "where": f"{self.project}.{self.dataset}",
                "project": self.project, "dataset": self.dataset, "location": self.location,
                "exists": self.exists(), "bytes": self.size_bytes(), "capabilities": self.capabilities.plain(),
                "limits": limits, "expiry_days": self.expiry_days,
                "run_record": f"in a companion file on this machine ({self.companion.name}), with the read copy"}
