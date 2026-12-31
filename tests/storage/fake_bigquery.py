"""A stand-in for BigQuery that runs in memory: the nine calls the backend makes, nothing more.

It behaves like a project WITHOUT BILLING: there is no row-level statement and no streaming call to
make at all, a load job either replaces or appends and changes nothing when it fails, every table
expires (60 days after it was made unless moved, never further out than 60 days), and values come
back typed the way the real client returns them (TIMESTAMP as an aware datetime, DATETIME as a
naive one, DATE as a date). Every job is written to ``jobs`` so a test can say exactly what the
backend asked the warehouse to do.
"""
from __future__ import annotations

import datetime as dt
import itertools
import time

from pipeline_agent.runtime.storage.charts import pa_day

SANDBOX_DAYS = 60
DAY_MS = 86_400_000


class _PercentileCont:
    """PERCENTILE_CONT(x, share) OVER (...) as BigQuery works it out: between the two rows beside the place."""

    def __init__(self):
        self.xs, self.share = [], 0.5

    def step(self, x, share):
        self.share = share
        if x is not None:
            self.xs.append(x)

    def inverse(self, x, share):
        if x is not None:
            self.xs.remove(x)

    def value(self):
        xs = sorted(self.xs)
        if not xs:
            return None
        at = self.share * (len(xs) - 1)
        low = int(at)
        return xs[low] + (xs[min(low + 1, len(xs) - 1)] - xs[low]) * (at - low)

    finalize = value


class _AnyValue:
    def __init__(self):
        self.x = None

    def step(self, x):
        self.x = x if x is not None else self.x

    def finalize(self):
        return self.x


class JobFailed(RuntimeError):
    pass


class FakeProject:
    scan_bytes = None                             # what a dry run says a SELECT scans (None: the tables' size)

    def __init__(self, billing: bool = False):
        self.billing = billing
        self.datasets: dict = {}                 # dataset id -> {"location", "tables": {name: table}}
        self.jobs: list = []                     # (kind, dataset, table, rows)
        self.job_list: list = []                 # what the list of jobs says: who wrote which table, and when
        self.now_ms = int(time.time() * 1000)
        self.clock = itertools.count(self.now_ms + 1000, 1000)
        self.fail_next_load = None               # a message: the next load job fails with it
        self.access: list = [{"role": "OWNER", "kind": "specialGroup", "who": "projectOwners"},
                             {"role": "WRITER", "kind": "specialGroup", "who": "projectWriters"},
                             {"role": "READER", "kind": "specialGroup", "who": "projectReaders"}]
        self.drops: list = []                    # the connection drops on the next loads: "before" the job is
                                                 # accepted, or "after" (the job ran, its answer never arrived)

    def tick(self) -> int:
        self.now_ms = next(self.clock)
        return self.now_ms

    def advance_days(self, days: float) -> None:
        self.now_ms += int(days * DAY_MS)
        self.clock = itertools.count(self.now_ms + 1000, 1000)

    def api(self, project: str, dataset: str, location: str | None):
        return FakeApi(self, dataset, location)

    def ran(self, dataset, name, kind, user, labels=None) -> None:
        """A finished job, as BigQuery lists it. The table's last-modified time falls inside it."""
        self.job_list.append({"job_id": f"job{len(self.job_list) + 1}", "dataset": dataset, "table": name,
                              "kind": kind, "user": user, "labels": dict(labels or {}),
                              "created_ms": self.now_ms - 900, "ended_ms": self.now_ms + 90})

    def tamper(self, dataset: str, name: str, rows_fn=None, schema_fn=None) -> None:
        """A change made to a table from outside the system (a person, another tool): its rows
        (as the warehouse holds them, typed) and/or its schema, through ``fn(old) -> new``."""
        t = self.datasets[dataset]["tables"][name]
        if schema_fn is not None:
            t["schema"], t["rows"] = schema_fn([tuple(c) for c in t["schema"]], list(t["rows"]))
        if rows_fn is not None:
            t["rows"] = [tuple(r) for r in rows_fn(list(t["rows"]))]
        t["modified_ms"] = self.tick()
        self.ran(dataset, name, "query", "someone@example.org")

    def snapshot(self, dataset: str) -> dict:
        """Everything a dataset holds, for an exact before/after comparison."""
        d = self.datasets.get(dataset) or {"tables": {}}
        return {n: (tuple(map(tuple, t["schema"])), tuple(t["rows"]), t["created_ms"], t["modified_ms"], t["expires_ms"])
                for n, t in d["tables"].items()}


def _typed(value, typ: str, column: str):
    if value is None:
        return None
    try:
        if typ == "STRING":
            if not isinstance(value, str):
                raise ValueError
            return value
        if typ == "INT64":
            if isinstance(value, bool) or not isinstance(value, int):
                raise ValueError
            return value
        if typ == "FLOAT64":
            if isinstance(value, bool) or not isinstance(value, (int, float)):
                raise ValueError
            return float(value)
        if typ == "BOOL":
            if not isinstance(value, bool):
                raise ValueError
            return value
        if typ == "DATE":
            return dt.date.fromisoformat(value)
        if typ == "DATETIME":
            t = dt.datetime.fromisoformat(value)
            if t.tzinfo is not None:
                raise ValueError
            return t
        if typ == "TIMESTAMP":
            t = dt.datetime.fromisoformat(value)
            if t.tzinfo is None:
                raise ValueError
            return t.astimezone(dt.timezone.utc)
    except (ValueError, TypeError):
        raise JobFailed(f"could not read {value!r} as {typ} for column {column}") from None
    raise JobFailed(f"unknown type {typ}")


class FakeApi:
    def __init__(self, project: FakeProject, dataset: str, location: str | None):
        self.p, self.dataset_id, self.location = project, dataset, location

    @property
    def _d(self):
        return self.p.datasets.get(self.dataset_id)

    def _live(self, name: str):
        d = self._d
        t = d["tables"].get(name) if d else None
        if t is not None and t["expires_ms"] is not None and t["expires_ms"] <= self.p.now_ms:
            del d["tables"][name]                # BigQuery removes an expired table
            return None
        return t

    def now_ms(self) -> int:
        return self.p.now_ms

    # -- dataset
    def dataset(self):
        d = self._d
        return None if d is None else {"location": d["location"], "created_ms": d["created_ms"],
                                       "default_expiration_ms": d["default_expiration_ms"]}

    def dataset_access(self):
        return [dict(a) for a in self.p.access]

    def create_dataset(self, description: str = "", time_travel_hours=None):
        if self._d is None:
            if time_travel_hours is not None and not 48 <= time_travel_hours <= 168:
                raise ValueError("BigQuery accepts a time-travel window of 48 to 168 hours")
            self.p.datasets[self.dataset_id] = {
                "time_travel_hours": time_travel_hours or 168,
                "location": self.location or "US", "tables": {}, "created_ms": self.p.tick(),
                "default_expiration_ms": None if self.p.billing else SANDBOX_DAYS * DAY_MS}
        return self.dataset()

    def delete_dataset(self):
        self.p.datasets.pop(self.dataset_id, None)

    # -- tables
    def list_tables(self, prefix: str = ""):
        d = self._d
        if d is None:
            return []
        return sorted(n for n in list(d["tables"]) if n.startswith(prefix) and self._live(n) is not None)

    def get_table(self, name: str):
        t = self._live(name)
        if t is None:
            return None
        return {"schema": [list(c) for c in t["schema"]], "rows": len(t["rows"]),
                "bytes": sum(len(repr(r)) for r in t["rows"]), "created_ms": t["created_ms"],
                "modified_ms": t["modified_ms"], "expires_ms": t["expires_ms"]}

    def load(self, name: str, schema: list, rows, replace: bool, labels=None, widen: bool = False):
        if self._d is None:
            raise JobFailed(f"Not found: Dataset {self.dataset_id}")
        typed = [tuple(_typed(v, t, c) for v, (c, t) in zip(rec, schema)) for rec in rows]
        if self.p.fail_next_load:
            msg, self.p.fail_next_load = self.p.fail_next_load, None
            raise JobFailed(msg)
        drop = self.p.drops.pop(0) if self.p.drops else None
        if drop == "before":
            raise ConnectionError("Connection aborted: remote end closed connection without response")
        old = self._live(name)
        now = self.p.tick()
        if old is None:
            exp = None if self.p.billing else now + SANDBOX_DAYS * DAY_MS
            self._d["tables"][name] = {"schema": [tuple(c) for c in schema], "rows": typed, "created_ms": now,
                                       "modified_ms": now, "expires_ms": exp}
        elif replace:
            old.update(schema=[tuple(c) for c in schema], rows=typed, modified_ms=now)   # the expiry is kept
        else:
            had = len(old["schema"])
            if widen and [tuple(c) for c in schema[:had]] == [tuple(c) for c in old["schema"]]:
                old["rows"] = [(*r, *[None] * (len(schema) - had)) for r in old["rows"]]
                old["schema"] = [tuple(c) for c in schema]
            if [tuple(c) for c in schema] != list(old["schema"]):
                raise JobFailed("the schema of the appended rows does not match the table")
            old["rows"] = old["rows"] + typed
            old["modified_ms"] = now
        self.p.jobs.append(("replace" if replace else "append", self.dataset_id, name, len(typed)))
        self.p.ran(self.dataset_id, name, "load", "system@example.org", labels)
        if drop == "after":
            raise ConnectionError("Connection aborted: remote end closed connection without response")
        return {"bytes": sum(len(repr(r)) for r in typed)}

    def rows(self, name: str):
        t = self._live(name)
        if t is None:
            raise JobFailed(f"Not found: Table {name}")
        yield from list(t["rows"])

    def delete_table(self, name: str):
        if self._d and self._d["tables"].pop(name, None) is not None:
            self.p.jobs.append(("delete", self.dataset_id, name, 0))

    def set_expiry(self, name: str, expires_ms):
        t = self._live(name)
        if t is None:
            raise JobFailed(f"Not found: Table {name}")
        if not self.p.billing and (expires_ms is None or expires_ms > self.p.now_ms + SANDBOX_DAYS * DAY_MS):
            raise JobFailed("Billing has not been enabled for this project: a table cannot be kept longer than 60 days")
        t["expires_ms"] = expires_ms             # BigQuery does not move the last-modified time for this
                                                 # (seen on 22 Dec 2026: it stayed inside the load job)

    def last_change(self, name: str, modified_ms: int):
        for j in reversed(self.p.job_list):
            if (j["dataset"], j["table"]) == (self.dataset_id, name) and \
                    j["created_ms"] <= modified_ms <= j["ended_ms"]:
                return {"job_id": j["job_id"], "kind": j["kind"], "user": j["user"], "ended_ms": j["ended_ms"],
                        "write_id": j["labels"].get("pa_write"), "own_account": j["user"] == "system@example.org"}
        return {}

    # -- a dashboard chart's SELECT (storage/charts.py, BigQuery dialect), run on a copy in SQLite
    def select(self, sql: str, params: list, dry_run: bool = False, max_bytes=None, row_limit: int = 1000,
               labels=None, timeout_s: float = 60.0):
        import re
        import sqlite3
        names = re.findall(r"`([^`.]+)\.([^`.]+)\.([^`]+)`", sql)
        for _, ds, _n in names:
            if ds != self.dataset_id:
                raise JobFailed(f"Access Denied: dataset {ds}")
        tables = {n for _, _, n in names}
        # BigQuery's reserved keywords cannot name a column or table unquoted: SQLite takes them, so the
        # stand-in refuses them as BigQuery does (a check named its count "groups", brief X3 stage 5)
        for word in re.findall(r"\bAS\s+([A-Za-z_]\w*)", sql):
            if word.upper() in BQ_RESERVED:
                raise JobFailed(f"Syntax error: Unexpected keyword {word.upper()}")
        scanned = self.p.scan_bytes if getattr(self.p, "scan_bytes", None) is not None else \
            sum(len(repr(r)) for n in tables for r in (self._live(n) or {"rows": []})["rows"])
        self.p.jobs.append(("select-dry" if dry_run else "select", self.dataset_id, ",".join(sorted(tables)),
                            dict(labels or {})))
        if dry_run:
            return {"bytes_processed": scanned}
        if max_bytes and scanned > max(max_bytes, 10 * 1024 ** 2):
            raise JobFailed("Query exceeded limit for bytes billed")
        q = re.sub(r"`[^`.]+\.[^`.]+\.([^`]+)`", lambda m: '"' + m.group(1) + '"', sql)
        q = re.sub(r"(\w+)\.`([^`]+)`", lambda m: f'{m.group(1)}."{m.group(2)}"', q)
        q = re.sub(r"@(p\d+)", r":\1", q)
        # the day of a time in a zone: BigQuery's DATE(instant, zone), here the function that says the same
        q = re.sub(r"DATE\(SAFE_CAST\(([^()]*) AS TIMESTAMP\), IF\(REGEXP_CONTAINS\(\1, r'[^']*'\), '([^']*)', 'UTC'\)\)", r"pa_day(\1, '\2')", q)
        q = re.sub(r"\bDATE\(([^(),]*), '([^']*)'\)", r"pa_day(\1, '\2')", q)
        arg = r"((?:[^(),]|\([^()]*\))+)"
        q = re.sub(r"DATE_TRUNC\(" + arg + r", WEEK\(MONDAY\)\)", r"date(\1, 'weekday 0', '-6 days')", q)
        q = re.sub(r"CAST\(DATE_SUB\(CAST\((\(SELECT .*?<= :p\d+\)) AS DATE\), INTERVAL (\d+) DAY\) AS STRING\)", r"date(\1, '-\2 days')", q)
        q = re.sub(r"DATE_TRUNC\(" + arg + r", MONTH\)", r"strftime('%Y-%m-01', \1)", q)
        q = q.replace(" AS STRING)", " AS TEXT)")
        con = sqlite3.connect(":memory:")
        con.create_function("pa_day", 2, pa_day)
        con.create_window_function("PERCENTILE_CONT", 2, _PercentileCont)     # BigQuery's exact middle value is a window function
        con.create_aggregate("ANY_VALUE", 1, _AnyValue)
        try:
            for n in tables:
                t = self._live(n)
                if t is None:
                    raise JobFailed(f"Not found: Table {n}")
                cols = [c for c, _ in t["schema"]]
                con.execute(f'CREATE TABLE "{n}" ({", ".join(chr(34) + c + chr(34) for c in cols)})')
                con.executemany(f'INSERT INTO "{n}" VALUES ({",".join("?" * len(cols))})',
                                [tuple(v.isoformat() if hasattr(v, "isoformat") else v for v in r) for r in t["rows"]])
            cur = con.execute(q, dict(params))
            cols = [d[0] for d in cur.description]
            rows = [list(r) for r in cur.fetchmany(row_limit + 1)]
        except sqlite3.Error as e:
            raise JobFailed(f"{e}: {q}") from None
        finally:
            con.close()
        return {"columns": cols, "rows": rows[:row_limit], "cut_off": len(rows) > row_limit,
                "bytes_processed": scanned, "bytes_billed": max(scanned, 10 * 1024 ** 2)}

    def row_level_allowed(self, name: str):
        if self.p.billing:
            return True, ""
        return False, "this project has no billing: BigQuery refused a statement that needs it"


# BigQuery GoogleSQL reserved keywords (Lexical structure and syntax: Reserved keywords)
BQ_RESERVED = frozenset("""ALL AND ANY ARRAY AS ASC ASSERT_ROWS_MODIFIED AT BETWEEN BY CASE CAST COLLATE CONTAINS CREATE
CROSS CUBE CURRENT DEFAULT DEFINE DESC DISTINCT ELSE END ENUM ESCAPE EXCEPT EXCLUDE EXISTS EXTRACT FALSE FETCH FOLLOWING
FOR FROM FULL GROUP GROUPING GROUPS HASH HAVING IF IGNORE IN INNER INTERSECT INTERVAL INTO IS JOIN LATERAL LEFT LIKE
LIMIT LOOKUP MERGE NATURAL NEW NO NOT NULL NULLS OF ON OR ORDER OUTER OVER PARTITION PRECEDING PROTO QUALIFY RANGE
RECURSIVE RESPECT RIGHT ROLLUP ROWS SELECT SET SOME STRUCT TABLESAMPLE THEN TO TREAT TRUE UNBOUNDED UNION UNNEST USING
WHEN WHERE WINDOW WITH WITHIN""".split())
