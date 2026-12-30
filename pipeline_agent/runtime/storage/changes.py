"""A load that changes only some rows of a table (docs/dbt.md: "Only the new rows").

What a build found to be different is written to two files beside the run, one JSON list per row:

    added    every row the table gets
    gone     every row that leaves it, whole, as the table holds it (of a content that stays in fewer
             copies, every copy leaves and the copies that stay are among the added)

The rows are found in the table by their content, as everywhere in this system: never by where they
sit. The count is checked before anything is changed: a table that does not hold exactly the rows a
load means to take out is not the table the load was worked out from, and nothing is changed.

A whole table (a first load, other columns) goes the same way with ``whole``: its rows are read from
the file a few thousand at a time, so a table is never held in memory by anything that loads it.
"""
from __future__ import annotations

import array
import contextlib
import itertools
import json
import secrets
import shutil
import threading
from pathlib import Path

from . import Changed
from . import rowkeys as RK
from . import types as T

BATCH = 5000                                   # rows held at once while a file is read or written
SENT = "_sent"                                 # in state/runtime: files a load hands to the record's writer
GONE = "_pa_leaving"


def value(v, kind: str):
    """A value a build engine wrote as JSON, as the canonical value of its kind."""
    if v is not None and kind in ("date", "datetime"):
        v = T.from_warehouse(v, kind)
    return RK.canon(v, T.LOCAL[kind])


def rows(path, kinds: list, stamp=None):
    """The canonical rows of a file, one by one (``stamp``: the load-time value every row ends with)."""
    if not path:
        return
    ks = [k for _, k in kinds]
    with open(path) as fh:
        for line in fh:
            rec = [value(v, k) for v, k in zip(json.loads(line), ks)]
            if stamp is not None:
                rec.append(stamp)
            yield rec


def batches(it, n: int = BATCH):
    it = iter(it)
    while True:
        part = list(itertools.islice(it, n))
        if not part:
            return
        yield part


def by_period(con, table: str, cols) -> None:
    """A table that says which delivery each row is of can be asked for the rows of one delivery without
    reading the others."""
    if "_period" in cols:
        con.execute(f'CREATE INDEX IF NOT EXISTS "{table}__of_period" ON "{table}" (_period)')


def take_out(con, table: str, cols: list, path, n: int) -> list:
    """Delete the rows whose content is one of the file's; ``Changed`` unless they are exactly ``n``.
    Returns the rows deleted."""
    if not n:
        return []
    names = [f'"{c}"' for c, _ in cols]
    con.execute(f"DROP TABLE IF EXISTS temp.{GONE}")
    con.execute(f"CREATE TEMP TABLE {GONE} ({', '.join(f'{c} {T.LOCAL[k]}' for c, (_, k) in zip(names, cols))})")
    seen: set = set()                              # each content once: two equal rows would find each other twice
    for part in batches(rows(path, cols)):
        part = [r for r in map(tuple, part) if r not in seen and not seen.add(r)]
        con.executemany(f"INSERT INTO {GONE} VALUES ({','.join('?' * len(names))})", part)
    con.execute(f"CREATE INDEX temp.{GONE}_i ON {GONE} ({', '.join(names)})")
    match = f'"{table}" t CROSS JOIN {GONE} g ON ' + " AND ".join(f"t.{c} IS g.{c}" for c in names)
    out = con.execute(f"SELECT t.rowid, t.* FROM {match}").fetchall()
    if len(out) != n or len({r[0] for r in out}) != n:
        raise Changed(f"{table} holds {len(out)} of the {n} row(s) this load takes out (it is not as the last load "
                      "left it); nothing was loaded and the next run rebuilds it")
    con.executemany(f'DELETE FROM "{table}" WHERE rowid=?', [(r[0],) for r in out])
    con.execute(f"DROP TABLE temp.{GONE}")
    return [r[1:] for r in out]


def put_in(con, table: str, names: list, types: list, it, after_batch=None):
    """Insert canonical rows as they come; their keys (an array: 8 bytes a row)."""
    keys = array.array("q")
    from .local import insert_rows
    for part in batches(it):
        insert_rows(con, table, names, part)
        keys.extend(RK.key(RK.canon_row(r, types)) for r in part)
        if after_batch:
            after_batch()
    return keys


_BUILDS: dict = {}
_BUILDS_LOCK = threading.Lock()


@contextlib.contextmanager
def aside(con, doc: dict, where: str):
    """A whole table is made beside the one that is there, a batch at a time, and only then takes its place: a
    large table never keeps the record's file from its other writers (loads of other tables write there too).
    Gives {part: its keys} once every row is in; {} for a load that changes some rows only. ``where``: the
    file; one build of a table at a time, so what a stopped build left can be removed."""
    if not doc["whole"]:
        yield {}
        return
    from .local import BUILD_SUFFIX, check_names
    table, names, types = doc["table"], [c for c, _ in doc["columns"]], [T.LOCAL[k] for _, k in doc["columns"]]
    check_names(table, names)
    build = table + BUILD_SUFFIX
    with _BUILDS_LOCK:
        lock = _BUILDS.setdefault((where, table), threading.Lock())
    with lock:
        con.isolation_level = None
        con.execute(f'DROP TABLE IF EXISTS "{build}"')
        con.execute(f'CREATE TABLE "{build}" ({", ".join(f"{chr(34)}{c}{chr(34)} {t}" for c, t in zip(names, types))})')
        try:
            made = {}
            for part, it, n in _coming(doc):
                con.execute("BEGIN IMMEDIATE")
                try:
                    made[part] = put_in(con, build, names, types, it, lambda: (con.execute("COMMIT"), con.execute("BEGIN IMMEDIATE")))
                    con.execute("COMMIT")
                except Exception:
                    if con.in_transaction:
                        con.execute("ROLLBACK")
                    raise
                _all_there(table, made[part], n)
            yield made
        finally:
            if con.in_transaction:
                con.execute("ROLLBACK")
            con.execute(f'DROP TABLE IF EXISTS "{build}"')


def _coming(doc: dict):
    """(part, its canonical rows, how many) of everything a load adds."""
    if doc["op"] == "deliveries":
        for p, path, n in doc["parts"]:
            yield p, delivered(path, doc["order"], doc["columns"]), n
    else:
        given = doc["columns"][:-1] if doc.get("stamp") is not None else doc["columns"]
        yield RK.WHOLE, rows(doc.get("added"), given, doc.get("stamp")), doc["n_added"]


def _all_there(table: str, keys, n) -> None:
    if len(keys) != int(n):
        raise Changed(f"{len(keys)} of the {n} row(s) of {table} arrived; nothing was loaded")


def _swap_in(con, table: str) -> None:
    from .local import BUILD_SUFFIX
    con.execute(f'DROP TABLE IF EXISTS "{table}"')
    con.execute(f'ALTER TABLE "{table}{BUILD_SUFFIX}" RENAME TO "{table}"')


def apply(con, doc: dict, made: dict) -> None:
    """The rows of one load into (and out of) the SQLite table, with the record of which rows it holds.
    Inside the caller's transaction. ``made``: what ``aside`` built of a whole table."""
    table, cols = doc["table"], [c for c, _ in doc["columns"]]
    types = [T.LOCAL[k] for _, k in doc["columns"]]
    stamp = doc.get("stamp")
    given = doc["columns"][:-1] if stamp is not None else doc["columns"]
    if doc["whole"]:
        _swap_in(con, table)
        out, new, blob = [], made[RK.WHOLE], None
    else:
        left = take_out(con, table, doc["columns"], doc.get("gone"), int(doc.get("n_gone") or 0))
        out = [RK.key(RK.canon_row(r, types)) for r in left]
        new = put_in(con, table, cols, types, rows(doc.get("added"), given, stamp))
        _all_there(table, new, doc["n_added"])
        got = con.execute("SELECT keys FROM _pa_period_rows WHERE table_name=? AND period=?", (table, RK.WHOLE)).fetchone()
        blob = got[0] if got else None
    record(con, table, RK.change(blob, out, new))
    by_period(con, table, cols)


def record(con, table: str, held: tuple) -> None:
    blob, n, fp = held
    con.execute("DELETE FROM _pa_period_rows WHERE table_name=?", (table,))
    con.execute("INSERT INTO _pa_period_rows VALUES (?,?,?,?,?)", (table, RK.WHOLE, n, fp, blob))


# ------------------------------------------------------------------ a load of deliveries (the raw layer)
# What a landing found new or changed is written to one file of rows per delivery and put in place together. A
# delivery's rows are found by the ``_period`` each row carries, and what is found is checked against what the
# delivery was loaded with before any of it leaves. A column no earlier delivery had is added to the table as it
# stands; the rows that are there are read once, as a stream, because a row's key covers every column.
DELIVERIES_DDL = """
CREATE TABLE IF NOT EXISTS _pa_deliveries (
  table_name TEXT NOT NULL, period TEXT NOT NULL, mark TEXT NOT NULL, PRIMARY KEY (table_name, period));
"""


def delivered(path, order: list, columns: list):
    """The canonical rows of a delivery in the table's column order. ``order``: the names the values of a line
    stand for (a line may be shorter: the file had no such column)."""
    if not path:
        return
    at = {c: i for i, c in enumerate(order)}
    picks = [(at.get(c), k) for c, k in columns]
    with open(path) as fh:
        for line in fh:
            rec = json.loads(line)
            yield [value(rec[i], k) if i is not None and i < len(rec) else None for i, k in picks]


def of_period(period: str) -> tuple:
    return ("_period IS NULL", ()) if period == RK.WHOLE else ("_period = ?", (period,))


def recorded(con, table: str) -> dict:
    """{period: (rows, fingerprint)}"""
    return {r[0]: (r[1], r[2]) for r in con.execute(
        "SELECT period, rows, fingerprint FROM _pa_period_rows WHERE table_name=?", (table,))}


def keys_held(con, table: str, period: str, names: list, types: list, wide: list | None = None) -> tuple:
    """(the keys of a delivery's rows as the table holds them, the same rows' keys once the table has the columns ``wide``)"""
    how, val = of_period(period)
    now, then = array.array("q"), array.array("q")
    more = (None,) * (len(wide or []) - len(types))
    for r in con.execute(f'SELECT {", ".join(chr(34) + c + chr(34) for c in names)} FROM "{table}" WHERE {how}', val):
        now.append(RK.key(RK.canon_row(r, types)))
        if more:
            then.append(RK.key((*RK.canon_row(r, types), *more)))
    return now, then if more else now


def as_loaded(con, table: str, period: str, held: tuple, names: list, types: list, wide: list | None = None):
    """The keys of a delivery's rows under the columns ``wide``; ``Changed`` when the table does not hold what
    the delivery was loaded with."""
    now, then = keys_held(con, table, period, names, types, wide)
    if (len(now), RK.fingerprint(now)) != tuple(held):
        raise Changed(f"{table} does not hold the {held[0]} row(s) period {period or '(none)'} was loaded with (it is not "
                      "as the last load left it); nothing was loaded and the next run rebuilds it")
    return then


def staying(con, doc: dict, have: list) -> dict:
    """{period: the keys its rows will have} for every delivery that stays while the table gets new columns; {}
    when it gets none. ``have``: the columns the table has."""
    names, types = [c for c, _ in doc["columns"]], [T.LOCAL[k] for _, k in doc["columns"]]
    if names[:len(have)] != list(have):
        raise Changed(f"{doc['table']} has other columns than this load knows; nothing was loaded and the next run rebuilds it")
    if len(have) == len(names):
        return {}
    comes = {p for p, *_ in doc["parts"]}
    return {p: as_loaded(con, doc["table"], p, held, names[:len(have)], types[:len(have)], types)
            for p, held in recorded(con, doc["table"]).items() if p not in comes}


def apply_deliveries(con, doc: dict, made: dict) -> None:
    """Inside the caller's transaction: the deliveries of ``doc`` in place of what the table holds of them."""
    table = doc["table"]
    names, types = [c for c, _ in doc["columns"]], [T.LOCAL[k] for _, k in doc["columns"]]
    keys = dict(made)
    if doc["whole"]:
        _swap_in(con, table)
        for t in ("_pa_period_rows", "_pa_deliveries"):
            con.execute(f"DELETE FROM {t} WHERE table_name=?", (table,))
    else:
        have = [r[1] for r in con.execute(f'PRAGMA table_info("{table}")')]
        keys = staying(con, doc, have)
        old = recorded(con, table)
        for p, _path, _n in doc["parts"]:
            if p in old:
                as_loaded(con, table, p, old[p], have, types[:len(have)])
            how, val = of_period(p)
            con.execute(f'DELETE FROM "{table}" WHERE {how}', val)
        for c, t in list(zip(names, types))[len(have):]:
            con.execute(f'ALTER TABLE "{table}" ADD COLUMN "{c}" {t}')
        for p, it, n in _coming(doc):
            keys[p] = put_in(con, table, names, types, it)
            _all_there(table, keys[p], n)
    record_deliveries(con, doc, keys)
    by_period(con, table, names)


def record_deliveries(con, doc: dict, keys: dict) -> None:
    """Which rows each delivery holds, and what it was made from (``marks``: its files, by content)."""
    table, comes = doc["table"], {p for p, *_ in doc["parts"]}
    for p, ks in keys.items():
        con.execute("DELETE FROM _pa_period_rows WHERE table_name=? AND period=?", (table, p))
        if p in comes:
            con.execute("DELETE FROM _pa_deliveries WHERE table_name=? AND period=?", (table, p))
            if p not in doc["marks"]:                  # its files are gone: nothing is held of it
                continue
            con.execute("INSERT INTO _pa_deliveries VALUES (?,?,?)", (table, p, doc["marks"][p]))
        con.execute("INSERT INTO _pa_period_rows VALUES (?,?,?,?,?)", (table, p, len(ks), RK.fingerprint(ks), RK.pack(ks)))


def announced(con, doc: dict, have: list | None) -> tuple:
    """(rows, fingerprint) the table will have after a load of deliveries, worked out before it is made."""
    types = [T.LOCAL[k] for _, k in doc["columns"]]
    new = {p: array.array("q", (RK.key(RK.canon_row(r, types)) for r in it)) for p, it, _n in _coming(doc)}
    if doc["whole"]:
        return RK.together([], new.values())
    kept = staying(con, doc, have)
    blobs = [] if kept else [r[1] for r in con.execute("SELECT period, keys FROM _pa_period_rows WHERE table_name=?",
                                                       (doc["table"],)) if r[0] not in new]
    return RK.together(blobs, [*kept.values(), *new.values()])


# ------------------------------------------------------------------ from one process to the other
def _files(doc: dict):
    """Every file a load's document names: (its holder, the key it stands under)."""
    for k in ("added", "gone"):
        if doc.get(k):
            yield doc, k
    for part in doc.get("parts") or [] if doc["op"] == "deliveries" else []:
        if part[1]:
            yield part, 1
    for s in doc.get("record") or []:                  # rows of the record itself (state: rows set aside)
        if len(s) > 2 and s[2] == "file":
            yield s, 1


def _own(doc: dict) -> dict:
    """A copy whose file names can be changed."""
    out = dict(doc)
    if doc["op"] == "deliveries":
        out["parts"] = [list(p) for p in doc["parts"]]
    out["record"] = [list(s) for s in doc.get("record") or []]
    return out


STALE_S = 86400


def hand_over(doc: dict, folder: Path) -> dict:
    """The files of a load where the process that writes the record can read them; the document then
    names them, and says nothing of where they are."""
    import time
    folder.mkdir(parents=True, exist_ok=True)
    for f in folder.glob("*.jsonl"):                   # of a load that was killed before it could clear them
        try:
            if time.time() - f.stat().st_mtime > STALE_S:
                f.unlink()
        except OSError:
            pass
    out = _own(doc)
    for at, k in _files(out):
        name = f"{secrets.token_hex(12)}.jsonl"
        shutil.copyfile(at[k], folder / name)
        at[k] = {"sent": name}
    return out


def received(doc: dict, folder: Path) -> dict:
    """The document with its files as paths of this process (only names this module gives are looked up)."""
    import re
    out = _own(doc)
    for at, k in _files(out):
        v = at[k]
        name = str((v or {}).get("sent") if isinstance(v, dict) else "")
        if not re.fullmatch(r"[0-9a-f]{24}\.jsonl", name):
            raise ValueError("a load named a file that was not handed over")
        at[k] = str(folder / name)
    return out


def cleared(doc: dict, folder: Path) -> None:
    for at, k in _files(doc):
        v = at[k]
        if isinstance(v, dict) and v.get("sent"):
            (folder / Path(str(v["sent"])).name).unlink(missing_ok=True)
