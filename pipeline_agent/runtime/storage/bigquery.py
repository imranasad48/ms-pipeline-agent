"""The BigQuery backend: tables in a dataset, written only by load jobs and whole-table replacement.

It is built to work in a project WITHOUT BILLING, where BigQuery refuses row-level statements
(INSERT, UPDATE, DELETE, MERGE) and streaming, and removes a table 60 days after it was made:

  full load          one load job that replaces the table (WRITE_TRUNCATE). A load job is atomic:
                     readers see the old table until it succeeds, and a failed job changes nothing.
  a new period       one load job that appends its rows (WRITE_APPEND), atomic in the same way.
  a changed period   the table without that period's old rows, plus its new rows, loaded as one
                     replacement of the whole table. A period's rows are found by their content
                     (storage/rowkeys.py), never by where they sit. The rows kept are taken from
                     the read copy (below) when it is in step with BigQuery's own record of the
                     table, else listed from BigQuery itself.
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

ONE WRITER (storage/owner.py). The companion file is written by one process: the service, for a
workspace's live area while it runs. A load in the Airflow containers runs its BigQuery job itself
and then sends what it did (``land``) to the service, which brings the copy and the record up to
date in one transaction. A copy is only ever a copy: a fetch, in any order, changes nothing a load
relies on.

A table and its load state cannot change in one transaction here: the load job runs first, the
state is recorded after. What a load is about to write is therefore put on record BEFORE its job
runs, and the job carries that record's id as a label (``pa_write``). If the process dies between
the two (a killed task, a computer that fell asleep), the recorded identity no longer matches the
table and the next run rebuilds it in full; until then the warehouse checks know the change as this
system's own (storage/watch.py, THE WRITES).

THE API SEAM. Everything this backend asks of BigQuery is the few calls of ``GoogleApi``. Tests
put a stand-in with the same calls in ``API_FACTORY`` and run without a network.
"""
from __future__ import annotations

import datetime as dt
import json
import os
import threading
import tempfile
import time
import urllib.parse
from pathlib import Path

from . import ALL, Capabilities, Changed, Storage, StorageUnavailable, run_statements, steps
from . import types as T
from . import watch as W
from .local import BUILD_SUFFIX, PERIOD_DDL, LocalStorage, build_and_swap, record_periods, take_periods

class _Newer(Exception):
    """A load brought the copy up to date while rows were being listed."""


API_FACTORY = None                              # tests: callable(project, dataset, location) -> an Api
FRESH_SECONDS = 30.0
SCOPE = "https://www.googleapis.com/auth/bigquery"
FREE_QUERY_BYTES_PER_MONTH = 1024 ** 4          # 1 TiB of query processing a month at no charge
FREE_STORAGE_BYTES = 10 * 1024 ** 3             # 10 GiB of storage at no charge

WRITE_LABEL = "pa_write"                        # on a load job: the id of the write this system recorded first
CHANGE_SLACK_MS = 2_000                         # a table's last-modified time and its job's times, a moment apart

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
    if "quota exceeded" in low or "quotaexceeded" in low:           # a 403 too, but not a matter of the key
        if "free storage" in low or "free.storage" in low:
            return ("the project is over its free storage limit: BigQuery refuses to store more until it is under "
                    "the limit again (quota exceeded)")
        return "the project is over one of its limits: BigQuery refused this (quota exceeded)"
    if "not found" in low or "notfound" in type(e).__name__.lower():
        return "BigQuery does not have it (not found)"
    if "access denied" in low or "permission" in low or "forbidden" in type(e).__name__.lower():
        return "the key is not allowed to do this in the project (permission denied)"
    if "invalid_grant" in low or "invalid jwt" in low or "unauthenticated" in low:
        return "BigQuery did not accept the key"
    return text[:300]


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


FAULTS = ("quota exceeded", "quotaexceeded", "ratelimitexceeded", "rate limit", "billing", "access denied",
          "permission", "unauthenticated", "invalid_grant", "storageunavailable", "forbidden: 403")


def warehouse_fault(text: str) -> bool:
    """Is this error text about the warehouse (its quota, its access, the connection to it) and
    not about what was asked of it? A load that stopped on one of these says nothing about the
    files it was given."""
    low = str(text or "").lower()
    return any(k in low for k in FAULTS) or any(k.lower() in low for k in TRANSIENT)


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
            from ... import timeline as TL
            from . import jobs as J
            with TL.span(f"warehouse: {name}", **({"table": a[0]} if a and isinstance(a[0], str) else {})):
                out = self._again(lambda: fn(*a, **k))
            J.count(name, k, out)
            return out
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

    def load(self, name: str, schema: list, rows, replace: bool, labels: dict | None = None, widen: bool = False) -> dict:
        with Kept(rows) as kept:                              # sent again as they are
            return self._load(name, schema, kept, replace, labels, widen)

    def _load(self, name, schema, rows, replace, labels, widen) -> dict:
        before = None if replace else identity_of(self.get_table(name))

        def landed():
            if replace:
                return None
            return {"bytes": 0} if identity_of(self.get_table(name)) != before else None
        from ... import timeline as TL
        from . import jobs as J
        with TL.span("warehouse: load job", table=name, rows=len(rows)):
            out = self._again(lambda: self._inner.load(name, schema, rows, replace, labels, widen), landed)
        J.count("load", {}, out)
        return out


class Kept:
    """Rows on their way to a load job, in a file on the disk: as many as there are, to be read as often as
    the job is sent. Each row is a list of values JSON can hold."""

    def __init__(self, rows):
        self.fh = tempfile.TemporaryFile("w+", encoding="utf-8")
        self.n = 0
        for r in rows:
            self.fh.write(json.dumps(list(r), ensure_ascii=False, allow_nan=False) + "\n")
            self.n += 1

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.fh.close()

    def __len__(self):
        return self.n

    def __iter__(self):
        self.fh.seek(0)
        for line in self.fh:
            yield json.loads(line)


# ---------------------------------------------------------------------------------------- the API
HTTP_TIMEOUT = (30, 300)          # seconds to connect, and to wait for a response once the request is sent


def timed_session(credentials):
    """The HTTP session of a BigQuery client: a call that names no timeout gets HTTP_TIMEOUT. The
    client library names none for most calls, and a connection that dies without closing then
    blocks the thread for good (brief T2: a service's Airflow poller stopped for two
    days, its thread waiting on such a read, and no failed load could have raised an incident)."""
    from google.auth.transport.requests import AuthorizedSession

    class Timed(AuthorizedSession):
        def request(self, method, url, *args, **kwargs):
            if kwargs.get("timeout") is None:
                kwargs["timeout"] = HTTP_TIMEOUT
            return super().request(method, url, *args, **kwargs)
    return Timed(credentials)


CLIENT_AGE_S = 600.0              # a connection is kept this long, then made again (a replaced key is picked up)
_CLIENTS: dict = {}               # (project, location, thread) -> (made at, client)


def _client(bq, project: str, location: str | None, credentials=None):
    """The BigQuery client of this thread for a project. A run opens a storage object for every
    layer, scope and build area it touches; each used to sign in and open its own connection
    (about a second before its first call, brief T3). The connection says nothing about a dataset,
    so one serves them all. Credentials given by the caller are used as they are, unshared."""
    import threading
    from . import credentials as CR
    if credentials is not None:
        return bq.Client(project=project, credentials=credentials, location=location or None,
                         _http=timed_session(credentials))
    key = (project, location or "", threading.get_ident())
    had = _CLIENTS.get(key)
    if had and time.monotonic() - had[0] < CLIENT_AGE_S:
        return had[1]
    creds = CR.for_project(project)
    client = bq.Client(project=project, credentials=creds, location=location or None, _http=timed_session(creds))
    _CLIENTS[key] = (time.monotonic(), client)
    return client


class GoogleApi:
    """The calls this backend makes, on google-cloud-bigquery. One instance per dataset."""

    runs_sql = True                                # the warehouse itself runs a build's SQL (docs/dbt.md)

    def __init__(self, project: str, dataset: str, location: str | None, credentials=None):
        from google.cloud import bigquery as bq
        from . import credentials as CR
        self.bq = bq
        self.project, self.dataset_id, self.location = project, dataset, location
        self.client = _client(bq, project, location, credentials)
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

    def create_dataset(self, description: str = "", time_travel_hours: int | None = None) -> dict:
        d = self.bq.Dataset(self.ref)
        if self.location:
            d.location = self.location
        d.description = description or None
        if time_travel_hours:                    # how long BigQuery keeps what was deleted or replaced
            d.max_time_travel_hours = int(time_travel_hours)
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
                "modified_ms": ms(t.modified), "expires_ms": ms(t.expires), "view": t.table_type == "VIEW"}

    def load(self, name: str, schema: list, rows, replace: bool, labels: dict | None = None, widen: bool = False) -> dict:
        """One load job of newline-delimited JSON: replace the table, or append to it (``widen``: the rows bring
        columns the table does not have yet). Returns {"bytes": uploaded bytes}."""
        with tempfile.TemporaryFile() as buf:
            return self._load_from(buf, name, schema, rows, replace, labels, widen)

    def _load_from(self, buf, name, schema, rows, replace, labels, widen) -> dict:
        import gzip
        bq = self.bq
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
            create_disposition=bq.CreateDisposition.CREATE_IF_NEEDED, labels=dict(labels or {}))
        if widen and not replace:
            cfg.schema_update_options = [bq.SchemaUpdateOption.ALLOW_FIELD_ADDITION]
        size = buf.tell()
        buf.seek(0)
        self.client.load_table_from_file(buf, ref, job_config=cfg, rewind=True).result()
        return {"bytes": size}

    def last_change(self, name: str, modified_ms: int) -> dict:
        """The finished job that wrote table ``name`` at ``modified_ms``, from the list of jobs (no
        query is run): {} when none is listed (a change of the table's description has no job)."""
        from google.api_core.exceptions import Forbidden
        at = dt.datetime.fromtimestamp(modified_ms / 1000, dt.timezone.utc)
        window = {"min_creation_time": at - dt.timedelta(hours=6), "max_creation_time": at + dt.timedelta(minutes=1)}

        def listed(everyone: bool) -> list:
            return list(self.client.list_jobs(all_users=everyone, **window))
        try:
            jobs = listed(True)
        except Forbidden:                         # a key that may only list its own jobs
            jobs = listed(False)
        best = None
        for j in jobs:
            d = getattr(j, "destination", None)
            if j.state != "DONE" or j.error_result or d is None or not j.ended or not j.created \
                    or (d.dataset_id, d.table_id) != (self.dataset_id, name):
                continue
            ended = int(j.ended.timestamp() * 1000)
            if j.created.timestamp() * 1000 - CHANGE_SLACK_MS <= modified_ms <= ended + CHANGE_SLACK_MS:
                if best is None or abs(ended - modified_ms) < abs(best["ended_ms"] - modified_ms):
                    best = {"job_id": j.job_id, "kind": j.job_type, "user": j.user_email, "ended_ms": ended,
                            "write_id": (j.labels or {}).get(WRITE_LABEL),
                            "own_account": bool(j.user_email) and j.user_email == getattr(
                                getattr(self.client, "_credentials", None), "service_account_email", None)}
        return best or {}

    def rows(self, name: str):
        """Every row as a tuple of the API's values (the row-listing API: no query is run). It lists tables
        only, never a view."""
        for r in self.client.list_rows(self.ref.table(name), page_size=50_000):
            yield tuple(r.values())

    def head(self, name: str, n: int, start: int = 0) -> list:
        """The first ``n`` rows (the row-listing API, tabledata.list: no query is run, nothing billed)."""
        return [tuple(r.values()) for r in self.client.list_rows(self.ref.table(name), max_results=int(n), start_index=int(start) or None)]

    def delete_table(self, name: str) -> None:
        self.client.delete_table(self.ref.table(name), not_found_ok=True)

    def set_expiry(self, name: str, expires_ms: int | None) -> None:
        t = self.client.get_table(self.ref.table(name))
        t.expires = (dt.datetime.fromtimestamp(expires_ms / 1000, dt.timezone.utc) if expires_ms else None)
        self.client.update_table(t, ["expires"])

    def dataset_access(self) -> list:
        """Who the dataset itself grants a role ([{"role", "kind", "who"}]): one metadata call."""
        d = self.client.get_dataset(self.ref)
        return [{"role": str(e.role or ""), "kind": str(e.entity_type or ""), "who": str(e.entity_id or "")}
                for e in d.access_entries]

    def query_use(self, since: "dt.datetime") -> dict:
        """What BigQuery itself billed this system's queries in the project since ``since``:
        {"queries", "bytes_billed", "bytes_processed"}. From the list of jobs (no query is run)."""
        out = {"queries": 0, "bytes_billed": 0, "bytes_processed": 0, "by_actor": {}}
        for j in self.client.list_jobs(min_creation_time=since):
            if j.job_type == "query":
                out["queries"] += 1
                out["bytes_billed"] += int(j.total_bytes_billed or 0)
                out["bytes_processed"] += int(j.total_bytes_processed or 0)
                who = (getattr(j, "labels", None) or {}).get("pa_actor")
                if who:                                 # a dashboard's chart (brief X3): counted as such
                    a = out["by_actor"].setdefault(who, {"queries": 0, "bytes_billed": 0})
                    a["queries"] += 1
                    a["bytes_billed"] += int(j.total_bytes_billed or 0)
        return out

    def select(self, sql: str, params: list, *, dry_run: bool = False, max_bytes: int | None = None,
               row_limit: int = 1000, labels: dict | None = None, timeout_s: float = 60.0) -> dict:
        """One SELECT. A dry run returns what it would scan and runs nothing. A real run is capped
        by ``max_bytes`` (BigQuery refuses it rather than bill more) and labelled (``labels``)."""
        bq = self.bq

        def qp(name, v):
            typ = "INT64" if isinstance(v, int) and not isinstance(v, bool) else "FLOAT64" if isinstance(v, float) else "STRING"
            return bq.ScalarQueryParameter(name, typ, v)
        cfg = bq.QueryJobConfig(query_parameters=[qp(n, v) for n, v in params], dry_run=dry_run, use_query_cache=not dry_run,
                                labels=dict(labels or {}))
        if max_bytes and not dry_run:
            cfg.maximum_bytes_billed = int(max(max_bytes, 10 * 1024 ** 2))   # BigQuery bills at least 10 MB a query
        job = self.client.query(sql, job_config=cfg)
        if dry_run:
            return {"bytes_processed": int(job.total_bytes_processed or 0)}
        it = job.result(timeout=timeout_s, max_results=row_limit + 1)
        cols = [f.name for f in it.schema]
        rows = [list(r.values()) for r in it]
        return {"columns": cols, "rows": rows[:row_limit], "cut_off": len(rows) > row_limit,
                "bytes_processed": int(job.total_bytes_processed or 0), "bytes_billed": int(job.total_bytes_billed or 0)}

    def into(self, name: str, sql: str, labels: dict | None = None) -> dict:
        """Write what a query gives as the whole table ``name``, inside the warehouse: a query with a
        destination table, which a project without billing allows. The table is replaced in one step or
        left as it was. {"rows", "bytes_processed", "bytes_billed"}."""
        bq = self.bq
        cfg = bq.QueryJobConfig(destination=self.ref.table(name), write_disposition=bq.WriteDisposition.WRITE_TRUNCATE,
                                create_disposition=bq.CreateDisposition.CREATE_IF_NEEDED, labels=dict(labels or {}))
        return self._ran(self.client.query(sql, job_config=cfg))

    def run(self, sql: str) -> dict:
        """One statement of a build in its build area (a view, a small table)."""
        return self._ran(self.client.query(sql))

    def view(self, dataset: str, name: str, sql: str) -> dict:
        """A view of a build, made or changed through the API: no job is run for it (brief AC2, stage 6)."""
        from google.api_core.exceptions import Conflict
        t = self.bq.Table(self.bq.DatasetReference(self.project, dataset).table(name))
        t.view_query = sql
        try:
            self.client.create_table(t)
        except Conflict:
            self.client.update_table(t, ["view_query"])
        return {}

    @staticmethod
    def _ran(job) -> dict:
        job.result()
        return {"bytes_processed": int(job.total_bytes_processed or 0), "bytes_billed": int(job.total_bytes_billed or 0)}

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
FIRST_LOAD = "first load pending"     # storage log: the table was not loaded into this (new) project yet
SHORTEST_TIME_TRAVEL_HOURS = 48      # BigQuery accepts 48 to 168 hours; 168 is its default


class BigQueryStorage(Storage):
    label = "BigQuery"
    mapping = T.BIGQUERY

    def __init__(self, project: str, dataset: str, companion, location: str | None = None, prefix: str = "",
                 expiry_days: float | None = None, datasets: dict | None = None, brief: bool = False):
        self.project, self.dataset, self.location = project, dataset, location or None
        self.companion, self.prefix = Path(companion), prefix or ""
        # a scratch workspace's storage: nothing in it is kept, its live area included
        self.brief = bool(brief)
        self.expiry_days = float(expiry_days) if expiry_days else None
        # {layer: its dataset in this storage's area} and {"build:<layer>": where that layer is
        # built}, when the workspace's settings name them; else found from this dataset's name
        self.datasets = {str(k): str(v) for k, v in (datasets or {}).items()}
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
        if self.datasets:
            q["datasets"] = json.dumps(self.datasets, sort_keys=True)
        if self.brief:
            q["brief"] = "1"
        return f"bigquery://{self.project}/{self.dataset}?{urllib.parse.urlencode(q)}"

    @classmethod
    def from_address(cls, address: str) -> "BigQueryStorage":
        u = urllib.parse.urlsplit(address)
        q = {k: v[0] for k, v in urllib.parse.parse_qs(u.query).items()}
        if not u.netloc or not u.path.strip("/") or not q.get("companion"):
            raise ValueError("a BigQuery address is bigquery://<project>/<dataset>?companion=<file>")
        return cls(u.netloc, u.path.strip("/"), q["companion"], q.get("location"), q.get("prefix", ""),
                   q.get("expiry_days"), json.loads(q["datasets"]) if q.get("datasets") else None,
                   q.get("brief") == "1")

    # ---------------------------------------------------------------- layers and building (docs/dbt.md)
    def _dataset_of(self, layer: str, build: bool = False) -> str:
        """The dataset of a layer in this storage's area (``build``: where that layer is built: its
        test area). Named by the workspace's settings, else this dataset's name with the layer in
        it (pa_x_live -> pa_x_raw_live) and, for a build, its area as "test"."""
        named = self.datasets.get(f"build:{layer}" if build else layer)
        if named:
            return named
        mine = self.layer
        base = self.dataset
        area = next((a for a in ("live", "test") if base.endswith(f"_{a}")), None)
        if area:
            base = base[:-len(area) - 1]
        if mine != "ready" and base.endswith(f"_{mine}"):
            base = base[:-len(mine) - 1]
        name = base + ("" if layer == "ready" else f"_{layer}")
        if area or build:
            name += "_test" if build else f"_{area}"
        return name

    def sibling(self, layer: str) -> "BigQueryStorage":
        from . import layer_file
        return BigQueryStorage(self.project, self._dataset_of(layer), layer_file(self.companion, layer), self.location,
                               self.prefix, self.expiry_days, self.datasets, self.brief)

    def sql_target(self) -> dict | None:
        if not getattr(self.api, "runs_sql", False):
            return None
        from . import credentials as CR
        return {"name": f"BigQuery ({self.project})",
                "env": {"PA_DBT_TARGET": "bigquery", "PA_DBT_TOKEN": CR.current_token(self.project),
                        "PA_DBT_PROJECT": self.project, "PA_DBT_DATASET": self._dataset_of(self.layer, build=True),
                        "PA_DBT_LOCATION": self.location or ""}}

    def build_area(self, key: str, scratch) -> "BigQueryStorage":
        layer = self.layer
        return BigQueryStorage(self.project, self._dataset_of(layer, build=True),
                               Path(scratch) / f"build.{layer}.bq.db" if layer != "ready" else Path(scratch) / "build.bq.db",
                               self.location, f"{self.prefix}build__{key}__", self.expiry_days, self.datasets, self.brief)

    def place(self) -> dict:
        return {"schema": self.dataset, "prefix": self.prefix}

    def clear(self) -> None:
        if not self.prefix:
            raise RuntimeError("only a build area or a scope of the test area can be cleared")
        for t in self.api.list_tables(self.prefix):
            self.api.delete_table(t)
        self.copy.destroy()

    def kind_of_type(self, type_name: str) -> str:
        return T.KIND_OF_BIGQUERY.get(T.BIGQUERY_ALIASES.get(str(type_name), str(type_name)), "string")

    # ---------------------------------------------------------------- charts (brief X3)
    def chart_engine(self):
        from .charts import Engine
        return Engine("bigquery", self.project, self.dataset, self.prefix)

    def select(self, sql, params, tables, *, row_limit=1000, time_limit_s=60.0, max_bytes=None, label="dashboards"):
        """A dry run first: a statement that would scan more than ``max_bytes`` is refused before it
        runs. Then the statement, capped at what the dry run said (and BigQuery's minimum), with the
        job labelled as a dashboard's, so it is counted as one."""
        from . import ScanTooLarge
        allowed = {f"`{self.project}.{self.dataset}.{self.prefix}{t}`" for t in tables}
        import re as _re
        named = set(_re.findall(r"`[^`]+\.[^`]+\.[^`]+`", sql))
        if not named <= allowed:
            raise PermissionError(f"the statement reads what a chart may not: {', '.join(sorted(named - allowed))}")
        labels = {"pa_actor": _re.sub(r"[^a-z0-9_-]", "_", str(label).lower())[:63]}
        dry = self.api.select(sql=sql, params=params, dry_run=True, labels=labels)
        scanned = int(dry.get("bytes_processed") or 0)
        if max_bytes is not None and scanned > max_bytes:
            raise ScanTooLarge(scanned, max_bytes)
        out = self.api.select(sql=sql, params=params, max_bytes=max_bytes, row_limit=row_limit, labels=labels,
                              timeout_s=time_limit_s)
        out["dry_run_bytes"] = scanned
        return out

    def query_use(self, since) -> dict | None:
        """What the warehouse says its queries were billed since ``since`` (None: it cannot say)."""
        if not getattr(self.api, "runs_sql", False):
            return None
        return self.api.query_use(since)

    def count_queries(self, queries: int, bytes_billed: int) -> None:
        day = dt.datetime.now(dt.timezone.utc).date().isoformat()
        self.execute([["INSERT INTO _pa_storage_use VALUES (?,?,?,?,0) ON CONFLICT(day, kind) DO UPDATE SET "
                       "n=n+excluded.n, bytes=bytes+excluded.bytes", [day, "query", int(queries), int(bytes_billed)]]],
                     ddl=COPY_DDL)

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

    @property
    def record_file(self) -> Path:
        return self.companion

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
    def _set_state(con, table: str, info: dict | None) -> None:
        if info is None:
            con.execute("DELETE FROM _pa_copy_state WHERE table_name=?", (table,))
            return
        con.execute("INSERT OR REPLACE INTO _pa_copy_state VALUES (?,?,?,?,?,?,?)",
                    (table, identity_of(info), time.time(), info.get("rows"), info.get("bytes"),
                     info.get("expires_ms"), json.dumps(info.get("schema") or [])))

    def note(self, table: str | None, event: str, detail: str = "") -> None:
        """One line in the storage log (what the Storage page tells a person happened)."""
        at = dt.datetime.now(dt.timezone.utc).replace(microsecond=0).isoformat()
        self.execute([["INSERT INTO _pa_storage_log VALUES (?,?,?,?)", [at, table, event, detail[:500]]]],
                     ddl=COPY_DDL)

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

    USE_SQL = ("INSERT INTO _pa_storage_use VALUES (?,?,1,?,?) ON CONFLICT(day, kind) DO UPDATE SET "
               "n=n+1, bytes=bytes+excluded.bytes, rows=rows+excluded.rows")

    @classmethod
    def _use_statement(cls, kind: str, rows: int = 0, size: int = 0) -> list:
        """Count one use of BigQuery (a load job, a listing of rows, a query) on today's line."""
        day = dt.datetime.now(dt.timezone.utc).date().isoformat()
        return [cls.USE_SQL, [day, kind, int(size), int(rows)]]

    def used(self, kind: str, rows: int = 0, size: int = 0) -> None:
        self.execute([self._use_statement(kind, rows, size)], ddl=COPY_DDL)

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
        ``max_age`` seconds ago is taken as it is. Returns {table: "same"|"fetched"|"gone"}.
        Only the companion's writer does this; any other process asks it to (and reads the copy
        as it is when it cannot)."""
        if not self.writes_here():
            from . import owner
            try:
                return owner.send(self, "refresh", {"tables": tables if tables in (ALL, True) else
                                                    ([tables] if isinstance(tables, str) else list(tables)),
                                                    "max_age": max_age}) or {}
            except owner.Reported:
                return {}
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
        copied = self._copied()
        for t in names:
            was = state.get(t)
            if was and now - _CHECKED.get((key, t), 0.0) < max_age:
                continue
            info = self.api.get_table(self._name(t))
            _CHECKED[(key, t)] = now
            if info is None:
                if was:
                    self._land_or_send({"op": "drop_copy", "table": t}, None)
                    self.note(t, "gone", "the table is no longer in BigQuery (it expired or was removed)")
                out[t] = "gone"
            elif was and was["identity"] == identity_of(info) and t in copied:
                out[t] = "same"                        # a read that finds nothing new writes nothing
            else:
                out[t] = "fetched" if self._fetch_into_copy(t, info, was) else "same"
        return out

    def _canonical_rows(self, table: str, info: dict) -> tuple:
        """(columns, their kinds, the rows as they are listed)"""
        cols = [c for c, _ in info["schema"]]
        ks = [T.KIND_OF_BIGQUERY.get(t, "string") for _, t in info["schema"]]
        return cols, ks, (tuple(T.from_warehouse(v, k) for v, k in zip(rec, ks)) for rec in self.api.rows(self._name(table)))

    def each_there(self, table, fn):
        info = self.api.get_table(self._name(table))
        if info is None:
            return None
        cols, _ks, rows = self._canonical_rows(table, info)
        return fn(cols, rows)

    def _fetch_into_copy(self, table: str, info: dict, was) -> bool:
        """The table as BigQuery has it, into the copy. The copy is written only when what was
        listed is what BigQuery still records (no load landed while the rows were listed) and when
        no load brought the copy up to date meanwhile; else it is compared again at the next read."""
        from . import rowkeys as RK
        cols, ks, rows = self._canonical_rows(table, info)
        local = [T.LOCAL[k] for k in ks]
        with Kept(RK.canon_row(r, local) for r in rows) as canon:
            if identity_of(self.api.get_table(self._name(table))) != identity_of(info):
                return False
            return self._into_copy(table, info, was, cols, local, canon)

    def _into_copy(self, table, info, was, cols, local, canon) -> bool:
        defs = ", ".join(f'"{c}" {t}' for c, t in zip(cols, local))
        seen = (was or {}).get("identity")
        con = self.copy.connect()
        try:
            con.executescript(COPY_DDL)
            con.isolation_level = None
            con.execute("BEGIN IMMEDIATE")
            r = con.execute("SELECT identity FROM _pa_copy_state WHERE table_name=?", (table,)).fetchone()
            con.execute("COMMIT")
            if (r[0] if r else None) != seen:
                return False                                  # a load landed meanwhile: it is newer

            def after(c, _r):
                r2 = c.execute("SELECT identity FROM _pa_copy_state WHERE table_name=?", (table,)).fetchone()
                if (r2[0] if r2 else None) != seen:
                    raise _Newer()
                self._set_state(c, table, info)
                run_statements(c, [self._use_statement("rows listed", len(canon), int(info.get("bytes") or 0))])
            try:
                build_and_swap(con, table, defs, cols, None, [[None, canon]], after, shared=True)
            except _Newer:
                return False
            return True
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
                "expires": i["expires_ms"], "view": bool(i.get("view"))}

    def identity(self, table: str) -> str:
        return identity_of(self.api.get_table(self._name(table)))

    def look_at(self, table: str) -> tuple:
        i = self.api.get_table(self._name(table))              # one metadata call: no query, nothing billed
        if i is None:
            return None, "absent", 1
        return ({"columns": i["schema"], "rows": i["rows"], "bytes": i["bytes"], "modified": i["modified_ms"],
                 "expires": i["expires_ms"]}, identity_of(i), 1)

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

    def _announce(self, doc: dict) -> str:
        import secrets
        from . import rowkeys as RK
        table, types = doc["table"], [T.LOCAL[k] for _, k in doc["columns"]]
        if doc["op"] == "deliveries":
            n, fp = self._deliveries_ahead(doc)
            write_id = secrets.token_hex(12)
            self.execute([W.write_of(write_id, table, [[c, T.BIGQUERY[k]] for c, k in doc["columns"]], n, fp)],
                         ddl=W.WRITES_DDL)
            return write_id
        if doc["op"] == "rows":
            from . import changes as CH
            given = doc["columns"][:-1] if doc.get("stamp") is not None else doc["columns"]
            new = [RK.key(RK.canon_row(r, types)) for r in CH.rows(doc.get("added"), given, doc.get("stamp"))]
            out = [] if doc["whole"] or not doc["n_gone"] else self._keys_leaving(doc, types)
            blob = None if doc["whole"] else self._held(table)
            try:
                _b, n, fp = RK.change(blob, out, new)
            except KeyError:
                raise Changed(f"{table} does not hold the row(s) this load takes out; nothing was loaded and the next "
                              "run rebuilds it") from None
            write_id = secrets.token_hex(12)
            self.execute([W.write_of(write_id, table, [[c, T.BIGQUERY[k]] for c, k in doc["columns"]], n, fp)],
                         ddl=W.WRITES_DDL)
            return write_id
        keys = [k for _p, rows in doc["parts"] for k in RK.keys_of(rows, types)]
        if doc["op"] == "periods":
            new = {p for p, _ in doc["parts"]}
            keys += [k for p, held in self.periods(table).items() if p not in new for k in held["keys"]]
        write_id = secrets.token_hex(12)
        self.execute([W.write_statement(write_id, table, [[n, T.BIGQUERY[k]] for n, k in doc["columns"]], keys)],
                     ddl=W.WRITES_DDL)
        return write_id

    def _deliveries_ahead(self, doc: dict) -> tuple:
        """What the table will hold. A load that replaces a delivery or brings a new column reads the rows that
        stay, from the read copy: it is brought in step first, and a load it cannot be had for is not made."""
        from . import changes as CH
        if doc["whole"]:
            return CH.announced(None, doc, None)
        table = doc["table"]
        info = self.api.get_table(self._name(table))
        if info is None or identity_of(info) != doc["expect"]:
            raise Changed(f"{table} changed while the run was building; nothing was loaded (the next run rebuilds it)")
        have = [c for c, _ in info["schema"]]
        doc["widens"] = len(have) < len(doc["columns"])
        with_rows = self.parts(table)
        doc["leaves"] = [p for p, *_ in doc["parts"] if (with_rows.get(p) or [0])[0]]
        if doc["widens"] or doc["leaves"]:
            self.refresh([table], max_age=0)
            if (self._state().get(table) or {}).get("identity") != doc["expect"]:
                raise Changed(f"{table} changed while the run was building; nothing was loaded (the next run rebuilds it)")
        return self.copy.read(lambda con: CH.announced(con, doc, have), timeout_s=600)

    def _held(self, table: str):
        """The packed keys of the rows the last load of the table recorded."""
        from . import rowkeys as RK

        def q(con):
            r = con.execute("SELECT keys FROM _pa_period_rows WHERE table_name=? AND period=?", (table, RK.WHOLE)).fetchone() \
                if con.execute("SELECT 1 FROM sqlite_master WHERE name='_pa_period_rows'").fetchone() else None
            return r[0] if r else None
        return self.copy.read(q, timeout_s=60) if self.companion.exists() else None

    def _keys_leaving(self, doc: dict, types: list) -> list:
        """The keys of the rows a load takes out. They leave by their whole content here (the load time
        included), so the file says each as often as the table holds it."""
        from . import changes as CH
        from . import rowkeys as RK
        return [RK.key(RK.canon_row(r, types)) for r in CH.rows(doc["gone"], doc["columns"])]

    def last_change(self, table: str, modified_ms: int | None) -> dict | None:
        if not modified_ms:
            return None
        try:
            return self.api.last_change(self._name(table), int(modified_ms))
        except Exception:                                    # noqa: BLE001  (evidence only: "cannot say")
            return None

    def _send_table(self, table, frame, parts, kinds, write_id=None) -> dict:
        ks = [k for _, k in kinds]
        schema = [[c, T.BIGQUERY[k]] for c, k in kinds]
        name = self._name(table)
        frames = [frame] if parts is None else [parts[p] for p in sorted(parts)]
        sent = self.api.load(name, schema, self._upload_rows(frames, ks), replace=True,
                             labels={WRITE_LABEL: write_id} if write_id else None)
        self._renew(name)
        info = self.api.get_table(name)
        return {"info": info, "used": [self._use_statement("load job", int(info["rows"]),
                                                           int((sent or {}).get("bytes") or 0))]}

    def _kinds_of(self, table, parts) -> list:
        info = self.api.get_table(self._name(table))
        if info is None:
            raise Changed(f"{table} is not in BigQuery; nothing was loaded (the next run rebuilds it)")
        names = [c for c, _ in info["schema"]]
        for p, fr in parts.items():
            if [str(c) for c in fr.columns] != names:
                raise Changed(f"period {p} has other columns than {table}")
        return [(c, T.KIND_OF_BIGQUERY.get(t, "string")) for c, t in info["schema"]]

    def _current_rows(self, table: str, info: dict, local: list) -> tuple:
        """(rows, how) of the table as BigQuery holds it now: from the read copy when the copy is
        in step with BigQuery (both read in one consistent look), else listed from BigQuery."""
        want = identity_of(info)

        def q(con):
            r = con.execute("SELECT identity FROM _pa_copy_state WHERE table_name=?", (table,)).fetchone()
            if not r or r[0] != want:
                return None
            if not con.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name=?", (table,)).fetchone():
                return None
            return con.execute(f'SELECT * FROM "{table}"').fetchall()
        rows = None
        if self.companion.exists():
            try:
                rows = self.copy.read(lambda con: q(con) if con.execute(
                    "SELECT 1 FROM sqlite_master WHERE name='_pa_copy_state'").fetchone() else None, timeout_s=60)
            except Exception:                                 # noqa: BLE001  (unreadable now: ask BigQuery)
                rows = None
        from . import rowkeys as RK
        if rows is not None and len(rows) == int(info.get("rows") or 0):
            return [tuple(RK.canon_row(r, local)) for r in rows], "copy"
        _c, _k, listed = self._canonical_rows(table, info)
        return [tuple(RK.canon_row(r, local)) for r in listed], "listed"

    def _send_periods(self, table, parts, expect, kinds, write_id=None) -> dict:
        from . import rowkeys as RK
        name = self._name(table)
        info = self.api.get_table(name)
        if identity_of(info) != expect:
            raise Changed(f"{table} changed while the run was building; nothing was loaded (the next run "
                          "rebuilds it)")
        ks = [k for _, k in kinds]
        local = [T.LOCAL[k] for k in ks]
        schema = [[c, T.BIGQUERY[k]] for c, k in kinds]
        new = [parts[p] for p in sorted(parts)]
        held = self.periods(table)
        old = {p: held[p]["keys"] for p in parts if (held.get(p) or {}).get("keys")}
        used = []
        labels = {WRITE_LABEL: write_id} if write_id else None
        if not old:
            sent = self.api.load(name, schema, self._upload_rows(new, ks), replace=False, labels=labels)
            sent_rows = sum(len(f) for f in new)
        else:
            rows, how = self._current_rows(table, info, local)
            if how == "listed":
                used.append(self._use_statement("rows listed", len(rows), int(info.get("bytes") or 0)))
            have = RK.index(((i, *r) for i, r in enumerate(rows)), local)
            gone = set()
            for p in sorted(old):
                try:
                    gone.update(RK.take(have, old[p]))
                except KeyError as e:
                    raise Changed(f"{table} does not hold the {e.args[0]} row(s) period {p} was loaded with (it is "
                                  "not as the last load left it); nothing was loaded and the next run rebuilds it") from None
            kept = [r for i, r in enumerate(rows) if i not in gone]

            def upload():
                for rec in kept:
                    yield tuple(T.to_bigquery(v, k) for v, k in zip(rec, ks))
                yield from self._upload_rows(new, ks)
            sent = self.api.load(name, schema, upload(), replace=True, labels=labels)
            sent_rows = len(kept) + sum(len(f) for f in new)
        self._renew(name)
        info2 = self.api.get_table(name)
        used.append(self._use_statement("load job", sent_rows, int((sent or {}).get("bytes") or 0)))
        return {"info": info2, "used": used}

    def _send_rows(self, doc: dict, made_there: str | None = None) -> dict:
        """Rows that only come are appended by a load job (nothing is billed for one). Where rows leave, or a
        whole table is put in place, the table is written again: by the warehouse itself from
        ``made_there`` where it runs SQL (a query with a destination, billed for what it reads), else
        from the read copy and the files."""
        from . import changes as CH
        name, given = self._name(doc["table"]), doc["columns"]
        ks = [k for _, k in given]
        schema = [[c, T.BIGQUERY[k]] for c, k in given]
        labels = {WRITE_LABEL: doc["write_id"]} if doc.get("write_id") else None
        info = self.api.get_table(name)
        if not doc["whole"] and identity_of(info) != doc["expect"]:
            raise Changed(f"{doc['table']} changed while the run was building; nothing was loaded (the next run "
                          "rebuilds it)")
        if not doc["whole"] and not doc["n_gone"] and not doc["n_added"]:
            return {"info": info, "used": []}
        plain = given[:-1] if doc.get("stamp") is not None else given

        def new():
            for r in CH.rows(doc.get("added"), plain, doc.get("stamp")):
                yield tuple(T.to_bigquery(v, k) for v, k in zip(r, ks))
        used, asked = [], None
        if not doc["whole"] and not doc["n_gone"]:
            sent, n = self.api.load(name, schema, new(), replace=False, labels=labels), doc["n_added"]
        elif made_there and getattr(self.api, "runs_sql", False):
            asked = self.api.into(name, made_there, labels=labels)
            sent, n = None, None
        elif doc["whole"]:
            sent, n = self.api.load(name, schema, new(), replace=True, labels=labels), doc["n_added"]
        else:
            local = [T.LOCAL[k] for k in ks]
            now, how = self._current_rows(doc["table"], info, local)
            if how == "listed":
                used.append(self._use_statement("rows listed", len(now), int(info.get("bytes") or 0)))
            leave = {tuple(r) for r in CH.rows(doc["gone"], given)}
            stay = [r for r in now if tuple(r) not in leave]
            if len(now) - len(stay) != doc["n_gone"]:
                raise Changed(f"{doc['table']} holds {len(now) - len(stay)} of the {doc['n_gone']} row(s) this load takes "
                              "out; nothing was loaded and the next run rebuilds it")

            def both():
                for r in stay:
                    yield tuple(T.to_bigquery(v, k) for v, k in zip(r, ks))
                yield from new()
            sent, n = self.api.load(name, schema, both(), replace=True, labels=labels), len(stay) + doc["n_added"]
        self._renew(name)
        after = self.api.get_table(name)
        if asked is None:
            used.append(self._use_statement("load job", n, int((sent or {}).get("bytes") or 0)))
        else:
            used.append(self._use_statement("query", int(after["rows"]), int(asked.get("bytes_billed") or 0)))
        return {"info": after, "used": used, "bytes_billed": int((asked or {}).get("bytes_billed") or 0)}

    def _send_deliveries(self, doc: dict) -> dict:
        """Deliveries that only come are appended by a load job. Where one is replaced or leaves, the table is
        written again from the read copy and the files, as a stream (this project may not be allowed to delete
        rows, and a load job bills nothing)."""
        from . import changes as CH
        name, given = self._name(doc["table"]), doc["columns"]
        ks = [k for _, k in given]
        schema = [[c, T.BIGQUERY[k]] for c, k in given]
        labels = {WRITE_LABEL: doc["write_id"]}

        def new():
            for _p, it, _n in CH._coming(doc):
                for r in it:
                    yield tuple(T.to_bigquery(v, k) for v, k in zip(r, ks))
        n = sum(int(x) for *_, x in doc["parts"])
        if doc["whole"]:
            sent = self.api.load(name, schema, new(), replace=True, labels=labels)
        elif not doc["leaves"]:
            if not n:
                return {"info": self.api.get_table(name), "used": []}
            sent = self.api.load(name, schema, new(), replace=False, labels=labels, widen=doc["widens"])
        else:
            with tempfile.TemporaryDirectory() as tmp:
                path = Path(tmp) / "stay.jsonl"
                n += self.copy.read(lambda con: self._rows_staying(con, doc, path), timeout_s=600)

                def both():
                    with open(path) as fh:
                        for line in fh:
                            r = json.loads(line)
                            r += [None] * (len(ks) - len(r))
                            yield tuple(T.to_bigquery(v, k) for v, k in zip(r, ks))
                    yield from new()
                sent = self.api.load(name, schema, both(), replace=True, labels=labels)
        self._renew(name)
        return {"info": self.api.get_table(name),
                "used": [self._use_statement("load job", n, int((sent or {}).get("bytes") or 0))]}

    @staticmethod
    def _rows_staying(con, doc: dict, path) -> int:
        """The rows of every delivery that stays, from the copy into a file; those that leave are what was loaded."""
        from . import changes as CH
        table, held = doc["table"], CH.recorded(con, doc["table"])
        info = list(con.execute(f'PRAGMA table_info("{table}")'))
        names, types = [r[1] for r in info], [r[2] or "" for r in info]
        for p in doc["leaves"]:
            CH.as_loaded(con, table, p, held[p], names, types)
        gone, at, n = {p for p, *_ in doc["parts"]}, names.index("_period"), 0
        with open(path, "w") as fh:
            for r in con.execute(f'SELECT * FROM "{table}"'):
                if (r[at] or "") not in gone:
                    fh.write(json.dumps(r, ensure_ascii=False) + "\n")
                    n += 1
        return n

    def land(self, doc, record_fn=None) -> int:
        """What a load did, into the companion (its writer only): the read copy, the rows each
        period holds, the load state and the counters, in one transaction. The copy is brought up
        to date where it was in step before the load, left alone where something brought it up to
        date already, and otherwise marked to be fetched again: it is a copy, and nothing a load
        decides depends on where its rows sit."""
        table = doc["table"]
        con = self.copy.connect()
        try:
            from . import changes as CH
            con.executescript(COPY_DDL + PERIOD_DDL + W.EXPECT_DDL + CH.DELIVERIES_DDL)
            if doc["op"] in ("drop", "drop_copy"):
                with con:
                    con.execute(f'DROP TABLE IF EXISTS "{table}"')
                    con.execute(f'DROP TABLE IF EXISTS "{table}{BUILD_SUFFIX}"')
                    self._set_state(con, table, None)
                    if doc["op"] == "drop":
                        con.execute("DELETE FROM _pa_period_rows WHERE table_name=?", (table,))
                        con.execute("DELETE FROM _pa_table_expect WHERE table_name=?", (table,))
                        con.execute("DELETE FROM _pa_deliveries WHERE table_name=?", (table,))
                return 0
            info = (doc.get("warehouse") or {}).get("info") or {}
            ident = identity_of(info)
            cols = [c for c, _ in doc["columns"]]
            types = [T.LOCAL[k] for _, k in doc["columns"]]

            def after(c, replace_all):
                periods = {} if doc["op"] in ("rows", "deliveries") else record_periods(c, table, doc["parts"], types,
                                                                        replace_all=replace_all)
                W.record_expect(c, table, [[n, T.BIGQUERY[k]] for n, k in doc["columns"]], ident,
                                info.get("expires_ms"))
                W.write_landed(c, table, doc.get("write_id"))
                self._set_state(c, table, info)
                run_statements(c, (doc.get("warehouse") or {}).get("used") or [])
                run_statements(c, doc.get("record") or [], ident)
                if record_fn:
                    record_fn(c, periods, ident)
            if doc["op"] in ("rows", "deliveries"):
                with CH.aside(con, doc, str(self.companion.resolve())) as made:
                    self._land_rows(con, doc, ident, after, made)
            elif doc["op"] == "table":
                defs = ", ".join(f'"{c}" {t}' for c, t in zip(cols, types))
                build_and_swap(con, table, defs, cols, None, doc["parts"], lambda c, _r: after(c, True), shared=True)
            else:
                con.isolation_level = None
                con.execute("BEGIN IMMEDIATE")
                try:
                    r = con.execute("SELECT identity FROM _pa_copy_state WHERE table_name=?", (table,)).fetchone()
                    was = r[0] if r else None
                    there = con.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name=?",
                                        (table,)).fetchone()
                    in_step = False
                    if there and was == doc["expect"]:
                        con.execute("SAVEPOINT copy")
                        try:
                            take_periods(con, table, [p for p, _ in doc["parts"]], types)
                            from .local import insert_rows
                            for _p, rows in doc["parts"]:
                                insert_rows(con, table, cols, rows)
                            con.execute("RELEASE copy")
                            in_step = True
                        except Changed:
                            con.execute("ROLLBACK TO copy")
                            con.execute("RELEASE copy")
                    elif there and was == ident:
                        in_step = True                        # a fetch brought it up to date already
                    if not in_step:                           # fetched again at the next read
                        con.execute(f'DROP TABLE IF EXISTS "{table}"')
                    after(con, False)
                    if not in_step:
                        self._set_state(con, table, None)
                    con.execute("COMMIT")
                except Exception:
                    con.execute("ROLLBACK")
                    raise
            return int(info.get("rows") or 0)
        finally:
            con.close()

    def _land_rows(self, con, doc: dict, ident: str, after, made: dict) -> None:
        """The read copy after a load of some rows: changed in the same way when it was in step before the
        load; else dropped, and fetched again at the next read. The record of which rows the table holds
        is changed either way: it is worked out from the record, not from the copy."""
        from . import changes as CH
        from . import rowkeys as RK
        table = doc["table"]
        types = [T.LOCAL[k] for _, k in doc["columns"]]
        con.isolation_level = None
        con.execute("BEGIN IMMEDIATE")
        try:
            r = con.execute("SELECT identity FROM _pa_copy_state WHERE table_name=?", (table,)).fetchone()
            there = con.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name=?", (table,)).fetchone()
            in_step = False
            if doc["whole"] or (there and r and r[0] == doc["expect"]):
                con.execute("SAVEPOINT copy")
                try:
                    (CH.apply if doc["op"] == "rows" else CH.apply_deliveries)(con, doc, made)
                    con.execute("RELEASE copy")
                    in_step = True
                except Changed:
                    con.execute("ROLLBACK TO copy")
                    con.execute("RELEASE copy")
            if not in_step and doc["op"] == "deliveries":
                self._deliveries_from_files(con, doc, there and r and r[0] == ident)
                if not (there and r and r[0] == ident):
                    con.execute(f'DROP TABLE IF EXISTS "{table}"')
            elif not in_step:
                given = doc["columns"][:-1] if doc.get("stamp") is not None else doc["columns"]
                new = [RK.key(RK.canon_row(x, types)) for x in CH.rows(doc.get("added"), given, doc.get("stamp"))]
                out = self._keys_leaving(doc, types) if doc["n_gone"] else []
                got = con.execute("SELECT keys FROM _pa_period_rows WHERE table_name=? AND period=?",
                                  (table, RK.WHOLE)).fetchone()
                CH.record(con, table, RK.change(got[0] if got else None, out, new))
                if not (there and r and r[0] == ident):       # a fetch may have brought it up to date already
                    con.execute(f'DROP TABLE IF EXISTS "{table}"')
            after(con, False)
            if not in_step and not (there and r and r[0] == ident):
                self._set_state(con, table, None)
            con.execute("COMMIT")
        except Exception:
            con.execute("ROLLBACK")
            raise

    @staticmethod
    def _deliveries_from_files(con, doc: dict, fetched: bool) -> None:
        """Which rows each delivery holds when the copy could not be changed with the load: read from the copy
        where a fetch has brought it up to date already, else from the files."""
        from . import changes as CH
        types = [T.LOCAL[k] for _, k in doc["columns"]]
        names = [c for c, _ in doc["columns"]]
        if fetched:
            comes = {p for p, *_ in doc["parts"]}
            keys = {p: CH.keys_held(con, doc["table"], p, names, types)[0] for p in {*comes, *CH.recorded(con, doc["table"])}}
        elif doc.get("widens"):
            raise Changed(f"the read copy of {doc['table']} was lost while a new column was loaded; the next run loads it whole")
        else:
            import array

            from . import rowkeys as RK
            keys = {p: array.array("q", (RK.key(RK.canon_row(x, types)) for x in it)) for p, it, _n in CH._coming(doc)}
        CH.record_deliveries(con, doc, keys)

    def period_rows(self, table, period):
        import pandas as pd
        from .local import rows_of_period
        if not self.companion.exists():
            return None
        info = self.api.get_table(self._name(table))
        st = self._state().get(table)
        if info is None or not st or st["identity"] != identity_of(info):
            return None                                       # the copy is not in step: build it again
        got = self.copy.read(lambda con: rows_of_period(con, table, period), timeout_s=60)
        return None if got is None else pd.DataFrame(got[1], columns=got[0])

    def copy_rows(self, table: str, identity: str, fn):
        """``fn(columns, rows)`` with the rows of the read copy of a table, when the copy says it is in step with
        ``identity`` (the table as BigQuery has it now); None otherwise (it is fetched again at the
        next read, which is not a difference)."""
        st = self._state().get(table)
        if not st or st["identity"] != identity:
            return None

        def q(con):
            cols = [r[1] for r in con.execute(f'PRAGMA table_info("{table}")')]
            return fn(cols, con.execute(f'SELECT * FROM "{table}"')) if cols else None
        return self.copy.read(q, timeout_s=600)

    def spread(self, table, n: int = 20):
        info = self.api.get_table(self._name(table))
        if info is None:
            return None
        ks = [T.KIND_OF_BIGQUERY.get(t, "string") for _, t in info["schema"]]
        # a few rows at each of five places (tabledata.list: no query, nothing billed)
        places = steps(int(info.get("rows") or 0), 5 if int(info.get("rows") or 0) > n else 1)
        raw = []
        if places:                                         # asked for together: a person is waiting for the page
            from concurrent.futures import ThreadPoolExecutor
            with ThreadPoolExecutor(len(places)) as pool:
                raw = [r for part in pool.map(lambda at: list(self.api.head(self._name(table), max(1, n // len(places)), at)), places)
                       for r in part]
        return [c for c, _ in info["schema"]], [tuple(T.from_warehouse(v, k) for v, k in zip(rec, ks)) for rec in raw]

    def head(self, table, n: int = 20):
        info = self.api.get_table(self._name(table))
        if info is None:
            return None
        ks = [T.KIND_OF_BIGQUERY.get(t, "string") for _, t in info["schema"]]
        rows = [tuple(T.from_warehouse(v, k) for v, k in zip(rec, ks)) for rec in self.api.head(self._name(table), n)]
        return [c for c, _ in info["schema"]], rows

    def fetch(self, table):
        info = self.api.get_table(self._name(table))
        if info is None:
            return None
        cols, _ks, rows = self._canonical_rows(table, info)
        return cols, list(rows)

    def drop_table(self, table) -> None:
        self.api.delete_table(self._name(table))
        self.api.delete_table(self._name(table) + BUILD_SUFFIX)
        if self.companion.exists() or not self.writes_here():
            self._land_or_send({"op": "drop", "table": table}, None)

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
    @property
    def time_travel_hours(self) -> int | None:
        """How long a dataset this storage creates keeps what was deleted or replaced in it: the
        shortest BigQuery allows, for every dataset the system creates, live areas included. What
        was deleted or replaced is stored, and counted against the project's storage limit, for
        this long: a table rewritten at every load fills a project many times over in a week."""
        return SHORTEST_TIME_TRAVEL_HOURS

    def ensure_dataset(self) -> dict:
        d = self.api.dataset()
        if d is None:
            d = self.api.create_dataset("pipeline-agent workspace tables", self.time_travel_hours)
        return d

    def ensure(self) -> None:
        self.ensure_dataset()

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

    def awaiting_first_load(self, table: str) -> bool:
        if not self.companion.exists():
            return False

        def q(con):
            if not con.execute("SELECT 1 FROM sqlite_master WHERE name='_pa_storage_log'").fetchone():
                return None
            return con.execute("SELECT event FROM _pa_storage_log WHERE table_name=? ORDER BY rowid DESC LIMIT 1",
                               (table,)).fetchone()
        r = self.copy.read(q, timeout_s=10)
        return bool(r) and r[0] == FIRST_LOAD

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

    def writers(self, own: str = "") -> dict:
        """Who besides this system can write the tables of this dataset, as far as the dataset says
        (``own``: the system's own key, left out). {"known", "who": [plain], "note"}."""
        try:
            access = self.api.dataset_access()
        except Exception as e:                                # noqa: BLE001  (reported, not guessed)
            return {"known": False, "who": [], "note": f"the dataset's access list could not be read: {plain_error(e)}"}
        roles = ("OWNER", "WRITER", "roles/bigquery.dataOwner", "roles/bigquery.dataEditor", "roles/bigquery.admin")
        group = {"projectOwners": f"every Owner of project {self.project}",
                 "projectWriters": f"every Editor of project {self.project}"}
        who = []
        for a in access:
            if a["role"] not in roles or (own and a["who"] == own):
                continue
            if a["kind"] == "specialGroup":
                who.append(group.get(a["who"], f"the group “{a['who']}”"))
            elif a["kind"] in ("userByEmail", "groupByEmail", "domain", "iamMember"):
                who.append({"userByEmail": "", "groupByEmail": "the group ", "domain": "everyone in "}.get(a["kind"], "")
                           + a["who"])
            else:
                who.append(f"{a['kind']} {a['who']}".strip())
        return {"known": True, "who": sorted(set(who)),
                "note": "Anyone given a BigQuery data editing role on the whole project can write too; the project's "
                        "own access list is not read from here. Nothing prevents them: the warehouse checks find what "
                        "they change."}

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
