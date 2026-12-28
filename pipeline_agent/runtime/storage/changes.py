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

import itertools
import json
import secrets
import shutil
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


def put_in(con, table: str, names: list, types: list, it) -> list:
    """Insert canonical rows as they come; their keys."""
    keys = []
    from .local import insert_rows
    for part in batches(it):
        insert_rows(con, table, names, part)
        keys.extend(RK.key(RK.canon_row(r, types)) for r in part)
    return keys


def apply(con, doc: dict) -> None:
    """The rows of one load into (and out of) the SQLite table, with the record of which rows it holds.
    Inside the caller's transaction."""
    table, cols = doc["table"], [c for c, _ in doc["columns"]]
    types = [T.LOCAL[k] for _, k in doc["columns"]]
    stamp = doc.get("stamp")
    given = doc["columns"][:-1] if stamp is not None else doc["columns"]
    it = rows(doc.get("added"), given, stamp)
    if doc["whole"]:
        from .local import check_names
        check_names(table, cols)
        con.execute(f'DROP TABLE IF EXISTS "{table}"')
        con.execute(f'CREATE TABLE "{table}" ({", ".join(chr(34) + c + chr(34) + " " + t for c, t in zip(cols, types))})')
        out, new = [], put_in(con, table, cols, types, it)
        blob = None
    else:
        left = take_out(con, table, doc["columns"], doc.get("gone"), int(doc.get("n_gone") or 0))
        out = [RK.key(RK.canon_row(r, types)) for r in left]
        new = put_in(con, table, cols, types, it)
        got = con.execute("SELECT keys FROM _pa_period_rows WHERE table_name=? AND period=?", (table, RK.WHOLE)).fetchone()
        blob = got[0] if got else None
    if len(new) != int(doc["n_added"]):
        raise Changed(f"{len(new)} of the {doc['n_added']} row(s) of {table} arrived; nothing was loaded")
    record(con, table, RK.change(blob, out, new))
    by_period(con, table, cols)


def record(con, table: str, held: tuple) -> None:
    blob, n, fp = held
    con.execute("DELETE FROM _pa_period_rows WHERE table_name=?", (table,))
    con.execute("INSERT INTO _pa_period_rows VALUES (?,?,?,?,?)", (table, RK.WHOLE, n, fp, blob))


# ------------------------------------------------------------------ from one process to the other
def hand_over(doc: dict, folder: Path) -> dict:
    """The files of a load where the process that writes the record can read them; the document then
    names them, and says nothing of where they are."""
    folder.mkdir(parents=True, exist_ok=True)
    out = dict(doc)
    for k in ("added", "gone"):
        if doc.get(k):
            name = f"{secrets.token_hex(12)}.jsonl"
            shutil.copyfile(doc[k], folder / name)
            out[k] = {"sent": name}
    return out


def received(doc: dict, folder: Path) -> dict:
    """The document with its files as paths of this process (only names this module gives are looked up)."""
    import re
    out = dict(doc)
    for k in ("added", "gone"):
        v = doc.get(k)
        if not v:
            continue
        name = str((v or {}).get("sent") if isinstance(v, dict) else "")
        if not re.fullmatch(r"[0-9a-f]{24}\.jsonl", name):
            raise ValueError("a load named a file that was not handed over")
        out[k] = str(folder / name)
    return out


def cleared(doc: dict, folder: Path) -> None:
    for k in ("added", "gone"):
        v = doc.get(k)
        if isinstance(v, dict) and v.get("sent"):
            (folder / Path(str(v["sent"])).name).unlink(missing_ok=True)
