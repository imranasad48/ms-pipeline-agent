"""The read-only query box: one SELECT against the warehouse, and the log of what was asked.

Safety is enforced by the database connection, never by looking at the SQL text:

  * the warehouse is opened read-only (``mode=ro``) and ``query_only`` is switched on before the
    statement is prepared;
  * an authorizer allows exactly reading: SELECT, reading a column, calling a function (not one
    that loads code) and a recursive query. Everything else is denied when SQLite compiles the
    statement: every write, ATTACH and DETACH, every PRAGMA, transactions, temporary objects;
  * the statement is run through the single-statement API, which refuses a second statement;
  * rows are fetched up to the row limit and no further (the result is marked as cut off);
  * a progress handler interrupts the statement when the time limit has passed.

Only the warehouse file is ever opened. The state database, restricted files and secrets are other
files and cannot be reached: attaching a file is denied.

Every query run from the page is recorded in ``<workspace>/state/query_log.db`` (the one thing the
dashboard writes): when, who, the SQL, duration, rows returned, the tables read (as the authorizer
saw them), and whether it was refused, failed or cut off.
"""
from __future__ import annotations

import contextlib
import csv
import datetime as dt
import io
import json
import sqlite3
import time
from dataclasses import dataclass, field
from pathlib import Path

ROW_LIMIT = 1000
CSV_ROW_LIMIT = 50_000
TIME_LIMIT_S = 5.0
MAX_SQL = 20_000
CELL_CHARS = 400

OK, REFUSED, FAILED, CUT_ROWS, CUT_TIME = "ok", "refused", "error", "row limit", "time limit"
_ALLOWED = {sqlite3.SQLITE_SELECT, sqlite3.SQLITE_READ, sqlite3.SQLITE_FUNCTION,
            getattr(sqlite3, "SQLITE_RECURSIVE", 33)}
_DENIED_FUNCTIONS = {"load_extension", "readfile", "writefile", "edit", "fts3_tokenizer"}
_ACTION_NAMES = {getattr(sqlite3, n): n[7:].replace("_", " ").lower() for n in dir(sqlite3)
                 if n.startswith("SQLITE_") and n[7:] in (
                     "ATTACH", "DETACH", "PRAGMA", "INSERT", "UPDATE", "DELETE", "CREATE_TABLE", "DROP_TABLE",
                     "ALTER_TABLE", "CREATE_INDEX", "DROP_INDEX", "CREATE_VIEW", "DROP_VIEW", "CREATE_TRIGGER",
                     "DROP_TRIGGER", "TRANSACTION", "SAVEPOINT", "REINDEX", "ANALYZE", "CREATE_TEMP_TABLE",
                     "CREATE_TEMP_VIEW", "CREATE_TEMP_INDEX", "CREATE_TEMP_TRIGGER", "CREATE_VTABLE", "DROP_VTABLE")}


@dataclass
class Result:
    status: str = OK                 # ok | refused | error | row limit | time limit
    columns: list = field(default_factory=list)
    rows: list = field(default_factory=list)
    message: str = ""                # why it was refused or failed, or what was cut off
    duration_ms: float = 0.0
    tables: list = field(default_factory=list)
    cut_off: bool = False

    @property
    def ok(self) -> bool:
        return self.status in (OK, CUT_ROWS)


def run(warehouse: Path, sql: str, *, row_limit: int | None = None, time_limit_s: float | None = None) -> Result:
    """Run one read-only statement against the warehouse and nothing else."""
    row_limit = ROW_LIMIT if row_limit is None else row_limit
    time_limit_s = TIME_LIMIT_S if time_limit_s is None else time_limit_s
    res = Result()
    sql = (sql or "").strip()
    started = time.monotonic()

    def done(status, message="") -> Result:
        nonlocal real
        res.status, res.message = status, message
        res.duration_ms = round((time.monotonic() - started) * 1000, 1)
        res.cut_off = status in (CUT_ROWS, CUT_TIME)
        res.tables = sorted(t for t in tables if real is None or t in real)     # not the names a query gives itself
        return res

    tables: set = set()
    real: set | None = None

    def set_real(names) -> None:
        nonlocal real
        real = names
    if not sql:
        return done(REFUSED, "No statement was given.")
    if len(sql) > MAX_SQL:
        return done(REFUSED, f"The statement is longer than {MAX_SQL:,} characters.")
    from ..runtime import storage as ST
    if not ST.exists(warehouse):
        return done(FAILED, "There is no warehouse yet: no pipeline has loaded a table.")
    denied: list = []

    def authorizer(action, a1, a2, _db, _trigger):
        if action == sqlite3.SQLITE_READ and a1:
            tables.add(a1)
        if action in _ALLOWED and not (action == sqlite3.SQLITE_FUNCTION and str(a2 or "").lower() in _DENIED_FUNCTIONS):
            return sqlite3.SQLITE_OK
        what = _ACTION_NAMES.get(action, "this operation")
        denied.append(f"{what}{' ' + str(a1) if a1 and action != sqlite3.SQLITE_READ else ''}".strip())
        return sqlite3.SQLITE_DENY

    deadline = started + time_limit_s
    try:
        # the storage layer gives a read-only view of the loaded tables (for a warehouse that lives
        # elsewhere: its read copy, checked against the warehouse first); the statement runs on it
        return ST.read(warehouse, lambda con: _run_on(con, sql, res, done, authorizer, denied, tables, deadline,
                                                      row_limit, time_limit_s, set_real), tables=ST.ALL, timeout_s=10)
    except (sqlite3.Error, ST.StorageUnavailable, FileNotFoundError) as ex:
        return done(FAILED, f"The warehouse could not be opened: {ex}")


def _run_on(con, sql, res, done, authorizer, denied, tables, deadline, row_limit, time_limit_s, set_real) -> Result:
    held = con.in_transaction                         # the storage layer's own read transaction
    if held:
        con.execute("COMMIT")                         # the statement runs alone, as the guard expects
    try:
        con.execute("PRAGMA query_only=ON")
        set_real({r[0] for r in con.execute("SELECT name FROM sqlite_master WHERE type IN ('table', 'view')")} | {
            "sqlite_master", "sqlite_schema"})
        con.set_authorizer(authorizer)
        con.set_progress_handler(lambda: 1 if time.monotonic() > deadline else 0, 2000)
        try:
            cur = con.execute(sql)                       # one statement only: the API refuses a second
        except (sqlite3.ProgrammingError, sqlite3.Warning) as ex:
            return done(REFUSED, _one_statement(str(ex)))
        except sqlite3.DatabaseError as ex:
            return done(*_classify(ex, denied, time_limit_s))
        if cur.description is None:
            return done(REFUSED, "Only a statement that returns rows can be run here.")
        res.columns = [d[0] for d in cur.description]
        try:
            rows = cur.fetchmany(row_limit + 1)
        except sqlite3.DatabaseError as ex:
            return done(*_classify(ex, denied, time_limit_s))
        if len(rows) > row_limit:
            res.rows = rows[:row_limit]
            return done(CUT_ROWS, f"Only the first {row_limit:,} rows are shown: the query returns more.")
        res.rows = rows
        return done(OK)
    finally:
        with contextlib.suppress(sqlite3.Error):
            con.set_progress_handler(None, 0)
            con.set_authorizer(None)                      # the storage layer ends the read itself
            if held and not con.in_transaction:
                con.execute("BEGIN")


def _one_statement(msg: str) -> str:
    if "one statement" in msg:
        return "Only one statement can be run at a time."
    return f"Refused: {msg}"


def _classify(ex: Exception, denied: list, time_limit_s: float) -> tuple:
    msg = str(ex)
    low = msg.lower()
    if "interrupt" in low:
        return CUT_TIME, f"Stopped after the time limit of {time_limit_s:g} s. Narrow the query."
    if denied or "not authorized" in low or "prohibited" in low:
        what = denied[0] if denied else "this statement"
        return REFUSED, f"Refused: only reading the warehouse is allowed here ({what} is not)."
    if "readonly" in low or "read-only" in low or "locked" in low or "busy" in low:
        return FAILED, "The warehouse is busy (a pipeline is loading it). Try again in a moment."
    return FAILED, msg


def cell_text(v, limit: int = CELL_CHARS) -> str:
    if v is None:
        return ""
    if isinstance(v, bytes):
        return f"<{len(v)} bytes>"
    s = str(v)
    return s if len(s) <= limit else s[:limit] + "…"


def to_csv(res: Result) -> str:
    buf = io.StringIO()
    w = csv.writer(buf)
    w.writerow(res.columns)
    for r in res.rows:
        w.writerow(["" if v is None else (f"<{len(v)} bytes>" if isinstance(v, bytes) else v) for v in r])
    return buf.getvalue()


# ---------------------------------------------------------------- the query log
LOG_DDL = """
CREATE TABLE IF NOT EXISTS queries (
    id INTEGER PRIMARY KEY AUTOINCREMENT, at TEXT NOT NULL, actor TEXT NOT NULL DEFAULT '',
    sql TEXT NOT NULL, status TEXT NOT NULL, duration_ms REAL NOT NULL DEFAULT 0, rows INTEGER NOT NULL DEFAULT 0,
    tables_json TEXT NOT NULL DEFAULT '[]', cut_off INTEGER NOT NULL DEFAULT 0, message TEXT NOT NULL DEFAULT '',
    output TEXT NOT NULL DEFAULT 'page');
CREATE INDEX IF NOT EXISTS ix_queries_at ON queries(at);
"""


def record(log_db: Path, sql: str, res: Result, actor: str = "", output: str = "page",
           at: dt.datetime | None = None) -> None:
    """Append one query to the log. A log that cannot be written never fails the query."""
    try:
        Path(log_db).parent.mkdir(parents=True, exist_ok=True)
        con = sqlite3.connect(log_db, timeout=5)
        try:
            con.executescript(LOG_DDL)
            with con:
                con.execute("INSERT INTO queries (at, actor, sql, status, duration_ms, rows, tables_json, cut_off, "
                            "message, output) VALUES (?,?,?,?,?,?,?,?,?,?)",
                            ((at or dt.datetime.now()).isoformat(timespec="seconds"), actor or "", sql[:MAX_SQL],
                             res.status, res.duration_ms, len(res.rows), json.dumps(res.tables), int(res.cut_off),
                             res.message[:500], output))
        finally:
            con.close()
    except (sqlite3.Error, OSError):
        pass


SYSTEM_ACTOR = "system: evaluation sweep"
DASHBOARDS_ACTOR = "system: dashboards"   # the queries behind dashboard charts (brief X3): never a person's
ASKED_BY_HEADER = "X-Asked-By"            # the system's own callers say who they are (sweep: "system")
# The system's own checks (brief X1, F11): recorded as the system's since X1; before that the
# evaluation sweep's row counts were logged under the person's name, so that exact shape (a CSV
# answer to SELECT COUNT(*) AS n FROM "<table>", which the sweep alone sends) is read as the system's.
SYSTEM_SQL = ("(actor LIKE 'system%' OR (output='csv' AND sql LIKE 'SELECT COUNT(*) AS n FROM \"%\"' "
              "AND sql NOT LIKE '% WHERE %'))")


def load_log(log_db: Path | None, since: str = "", limit: int = 200, offset: int = 0) -> dict:
    """{"rows": newest first, "totals": {...}, "slowest": [...], "tables": [(table, reads)]}: what
    PEOPLE asked. The system's own queries are left out and counted in totals["system"]."""
    empty = {"rows": [], "totals": {"queries": 0, "ok": 0, "refused": 0, "failed": 0, "cut_off": 0,
                                    "rows": 0, "median_ms": None, "max_ms": None, "system": 0, "dashboards": 0},
             "slowest": [], "tables": [], "by_day": []}
    if log_db is None or not Path(log_db).is_file():
        return empty
    try:
        con = sqlite3.connect(f"file:{Path(log_db).as_posix()}?mode=ro", uri=True, timeout=2)
    except sqlite3.Error:
        return empty
    try:
        con.row_factory = sqlite3.Row
        where, args = ("WHERE at >= ?", (since,)) if since else ("", ())
        system = con.execute(f"SELECT COUNT(*) FROM queries {where} {'AND' if where else 'WHERE'} {SYSTEM_SQL}",
                             args).fetchone()[0]
        dashboards = con.execute(f"SELECT COUNT(*) FROM queries {where} {'AND' if where else 'WHERE'} actor=?",
                                 (*args, DASHBOARDS_ACTOR)).fetchone()[0]
        where = f"{where} {'AND' if where else 'WHERE'} NOT {SYSTEM_SQL}"
        rows = [dict(r) for r in con.execute(f"SELECT * FROM queries {where} ORDER BY id DESC LIMIT ? OFFSET ?",
                                             (*args, limit, offset))]
        t = con.execute(
            "SELECT COUNT(*), SUM(status IN ('ok','row limit')), SUM(status='refused'), SUM(status='error'), "
            f"SUM(cut_off), SUM(rows), MAX(duration_ms) FROM queries {where}", args).fetchone()
        durs = [r[0] for r in con.execute(f"SELECT duration_ms FROM queries {where} ORDER BY duration_ms", args)]
        slow = [dict(r) for r in con.execute(
            f"SELECT * FROM queries {where} ORDER BY duration_ms DESC, id DESC LIMIT 5", args)]
        counts: dict = {}
        for (tj,) in con.execute(f"SELECT tables_json FROM queries {where}", args):
            for name in json.loads(tj or "[]"):
                counts[name] = counts.get(name, 0) + 1
        by_day = [(r[0], r[1], r[2]) for r in con.execute(
            f"SELECT substr(at,1,10), SUM(status IN ('ok','row limit')), SUM(status NOT IN ('ok','row limit')) "
            f"FROM queries {where} GROUP BY 1 ORDER BY 1", args)]
    except sqlite3.Error:
        return empty
    finally:
        con.close()
    for r in rows + slow:
        r["tables"] = json.loads(r.get("tables_json") or "[]")
    return {"rows": rows,
            "totals": {"queries": t[0] or 0, "ok": t[1] or 0, "refused": t[2] or 0, "failed": t[3] or 0,
                       "cut_off": t[4] or 0, "rows": t[5] or 0,
                       "median_ms": durs[len(durs) // 2] if durs else None, "max_ms": t[6], "system": system,
                       "dashboards": dashboards},
            "slowest": slow, "tables": sorted(counts.items(), key=lambda kv: (-kv[1], kv[0])), "by_day": by_day}
