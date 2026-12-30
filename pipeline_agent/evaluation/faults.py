"""Faults made from a workspace's OWN sources (brief X6, stage 6): which kinds of fault apply here, to which
source, and why the others do not; and the damaged file itself.

The evaluation's cases (demo.py) belong to one workspace's source names. Here nothing is named: every
fault is a rule about a file's format, its columns, its rhythm and what its contract knows of it (an
identifier, a range, a reference, an order in time, a series), so it fits any workspace or says what is
missing.

    plan(ws)              every type, in order: Case with a source and a file, or with ``why`` it does not apply
    make(ws, type, into)  the damaged file(s) of a case, written under ``into`` with their arrival times;
                          the data root itself is never written here (demo.inject delivers)

The answer key (exactly which rows and columns were changed) is written by demo.py outside the
workspace and the data root, under a name the restricted list covers; only a scorer reads it.
"""
from __future__ import annotations

import copy
import csv
import datetime as dt
import io
import json
import os
import random
import re
import shutil
import sqlite3
from dataclasses import dataclass, field
from pathlib import Path

from ..contracts import periods as PR

NUMBERS = ("int64", "float64", "int", "float", "number", "double")
TIMES = ("date", "datetime", "timestamp")
MAX_BYTES = 60_000_000                      # a larger file is not taken for a demonstration


class NotHere(Exception):
    """This fault does not fit this source (why, in plain words)."""


@dataclass
class Case:
    type: str
    says: str                               # what the fault is, in plain words
    sees: tuple                             # the checks that should see it (a prefix each)
    source_id: str = ""
    pipeline_id: str = ""
    file: str = ""                          # relative to the data root
    period: str = ""
    day: str = ""
    why: str = ""                           # why it does not apply here ("" when it does)
    key: dict = field(default_factory=dict)  # what exactly was changed (the answer key)

    @property
    def applies(self) -> bool:
        return not self.why


# ------------------------------------------------------------------ a delivered file, read to be damaged
class Doc:
    """One source's records of one file, and the file written again with them changed."""

    def __init__(self, path: Path, spec):
        self.path, self.spec, self.fmt = Path(path), spec, spec.format
        self.extra: dict = {}                       # what a fault asks of the writer: sheet, header, torn, rename
        r = spec.reader or {}
        if self.fmt == "csv":
            raw = self.path.read_bytes()
            self.enc, self.delim = r.get("encoding") or "utf-8", r.get("delimiter") or ","
            text = raw.decode(self.enc)
            self.eol = "\r\n" if "\r\n" in text else "\n"
            rows = list(csv.reader(io.StringIO(text, newline=""), delimiter=self.delim, quotechar=r.get("quotechar") or '"'))
            self.header = r.get("header", True)
            self.cols = rows[0] if self.header else list(spec.expected_schema)
            self.rows = [dict(zip(self.cols, x)) for x in (rows[1:] if self.header else rows)]
        elif self.fmt == "json":
            self.doc = json.loads(self.path.read_text())
            self.rows = self._at(self.doc, r.get("records_path"))
            self.cols = list(self.rows[0]) if self.rows else []
        elif self.fmt == "jsonl":
            self.rows = [json.loads(x) for x in self.path.read_text().splitlines() if x.strip()]
            self.cols = list(self.rows[0]) if self.rows else []
        elif self.fmt == "xlsx":
            self._read_xlsx()
        elif self.fmt == "sqlite":
            con = sqlite3.connect(f"file:{self.path}?mode=ro", uri=True)
            try:
                cur = con.execute(f'SELECT rowid AS "_rowid_", * FROM "{spec.table}"')
                names = [d[0] for d in cur.description]
                self.rows = [dict(zip(names, x)) for x in cur.fetchall()]
            finally:
                con.close()
            self.cols = names[1:]
        else:
            raise NotHere(f"files of the kind {self.fmt} are not written by this tool")
        if not self.rows:
            raise NotHere("its file holds no record")
        self.before = [dict(x) for x in self.rows]

    @staticmethod
    def _at(doc, path):
        for part in [p for p in str(path or "").split(".") if p]:
            doc = doc[part]
        if not isinstance(doc, list):
            raise NotHere("its records are not a list")
        return doc

    def _read_xlsx(self):
        import openpyxl
        self.book = openpyxl.load_workbook(self.path)
        self.sheet = self.book[self.spec.sheet] if self.spec.sheet in self.book.sheetnames else self.book.worksheets[0]
        fold = lambda x: re.sub(r"[^a-z0-9]", "", str(x or "").lower())                     # noqa: E731
        want = {fold(c): c for c in self.spec.expected_schema}
        best = max(range(1, min(31, self.sheet.max_row + 1)), key=lambda i: sum(fold(c.value) in want for c in self.sheet[i]))
        self.head = best
        self.at = {want.get(fold(c.value), str(c.value).strip()): c.column for c in self.sheet[best] if c.value is not None}
        self.cols = list(self.at)
        self.rows = []
        for i in range(best + 1, self.sheet.max_row + 1):
            rec = {c: self.sheet.cell(i, k).value for c, k in self.at.items()}
            if any(v is not None for v in rec.values()):
                self.rows.append({**rec, "_row_": i})

    # -- what a fault may ask
    def declared(self, *kinds) -> list:
        return [c for c, t in self.spec.expected_schema.items() if c in self.cols and str(t).lower() in kinds]

    def filled(self, col) -> list:
        return [r for r in self.rows if r.get(col) not in (None, "")]

    def write(self, dst: Path) -> None:
        dst.parent.mkdir(parents=True, exist_ok=True)
        if self.fmt == "csv":
            out = io.StringIO(newline="")
            w = csv.writer(out, delimiter=self.delim, lineterminator=self.eol)
            if self.header:
                w.writerow(self.cols)
            w.writerows([["" if r.get(c) is None else r.get(c) for c in self.cols] for r in self.rows])
            dst.write_bytes(out.getvalue().encode(self.enc))
        elif self.fmt == "json":
            r = self.spec.reader or {}
            rows = [{c: x[c] for c in self.cols if c in x} for x in self.rows]
            parts = [p for p in str(r.get("records_path") or "").split(".") if p]
            doc = rows
            if parts:
                doc, at = self.doc, self.doc
                for p in parts[:-1]:
                    at = at[p]
                at[parts[-1]] = rows
                if r.get("record_count_path") in doc:
                    doc[r["record_count_path"]] = len(rows)
            dst.write_text(json.dumps(doc, ensure_ascii=False, indent=2 if "\n" in self.path.read_text()[:200] else None))
        elif self.fmt == "jsonl":
            lines = [json.dumps({c: x[c] for c in self.cols if c in x}, ensure_ascii=False) for x in self.rows]
            for i in self.extra.get("torn") or []:
                lines[i] = lines[i][: len(lines[i]) // 2]
            dst.write_text("\n".join(lines) + "\n")
        elif self.fmt == "xlsx":
            self._write_xlsx(dst)
        else:
            self._write_sqlite(dst)

    def _write_xlsx(self, dst):
        ws, last = self.sheet, max([r["_row_"] for r in self.rows if "_row_" in r] or [self.head])
        for r in self.rows:
            i = r.get("_row_")
            if i is None:
                last += 1
                i = last
            for c, k in self.at.items():
                if ws.cell(i, k).value != r.get(c):
                    ws.cell(i, k).value = r.get(c)
        for old, new in (self.extra.get("rename") or {}).items():
            ws.cell(self.head, self.at[old]).value = new
        for name in self.extra.get("drop") or []:
            ws.delete_cols(self.at[name])
        if self.extra.get("new"):
            k = max(self.at.values()) + 1
            ws.cell(self.head, k).value = self.extra["new"]
            for r in self.rows:
                ws.cell(r["_row_"], k).value = r.get(self.extra["new"])
        if self.extra.get("merged_header"):
            ws.insert_rows(self.head, 2)
            k = sorted(self.at.values())
            ws.cell(self.head, k[0]).value = "Details"
            ws.merge_cells(start_row=self.head, end_row=self.head + 1, start_column=k[0], end_column=k[-1])
        if self.extra.get("sheet"):
            ws.title = self.extra["sheet"]
        self.book.save(dst)

    def _write_sqlite(self, dst):
        shutil.copyfile(self.path, dst)
        q = lambda x: '"' + str(x).replace('"', '""') + '"'                                  # noqa: E731
        t = q(self.spec.table)
        con = sqlite3.connect(dst)
        try:
            con.execute("PRAGMA foreign_keys=OFF")
            have = [d[1] for d in con.execute(f"PRAGMA table_info({t})")]
            was = {r["_rowid_"]: r for r in self.before}
            for r in self.rows:
                old = was.get(r.get("_rowid_"))
                if old is None:
                    cols = [c for c in have if c in r]
                    con.execute(f"INSERT INTO {t} ({', '.join(map(q, cols))}) VALUES ({', '.join('?' * len(cols))})", [r[c] for c in cols])
                else:
                    ch = [c for c in have if r.get(c) != old.get(c)]
                    if ch:
                        con.execute(f"UPDATE {t} SET {', '.join(q(c) + '=?' for c in ch)} WHERE rowid=?", [*(r.get(c) for c in ch), r["_rowid_"]])
            keep = {r.get("_rowid_") for r in self.rows}
            con.executemany(f"DELETE FROM {t} WHERE rowid=?", [(k,) for k in was if k not in keep])
            for old, new in (self.extra.get("rename") or {}).items():
                con.execute(f"ALTER TABLE {t} RENAME COLUMN {q(old)} TO {q(new)}")
            for name in self.extra.get("drop") or []:
                con.execute(f"ALTER TABLE {t} DROP COLUMN {q(name)}")
            if self.extra.get("new"):
                con.execute(f"ALTER TABLE {t} ADD COLUMN {q(self.extra['new'])} TEXT")
                con.executemany(f"UPDATE {t} SET {q(self.extra['new'])}=? WHERE rowid=?", [(r.get(self.extra["new"]), r["_rowid_"]) for r in self.rows])
            con.commit()
        except sqlite3.Error as ex:
            raise NotHere(f"its database refuses the change ({ex})") from None
        finally:
            con.close()


# ------------------------------------------------------------------ the faults, each a rule about a file
def _share(rows: list, part: float, rng) -> list:
    return rng.sample(rows, max(1, min(len(rows), round(len(rows) * part))))


def _first(items, why: str):
    for x in items:
        return x
    raise NotHere(why)


def _number(v):
    try:
        return float(v)
    except (TypeError, ValueError):
        return None


def _as(doc, col, x):
    """A number written the way the column writes its own."""
    whole = str(doc.spec.expected_schema.get(col) or "").lower().startswith("int")
    x = int(round(x)) if whole else round(x, 2)
    return str(x) if doc.fmt == "csv" else x


def _plain_columns(doc) -> list:
    """Columns that are neither an identifier nor needed to know a row's time or place in a series."""
    s = doc.spec
    used = {c for k in s.unique_keys for c in k} | {(s.ordering or {}).get("time_column")} | {
        (s.series or {}).get(k) for k in ("entity_column", "time_column")}
    return [c for c in doc.cols if c in s.expected_schema and c not in used]


def rename_column(doc, rng, ctx):
    col = _first([c for c in _plain_columns(doc) if len(c) > 3], "every column of it is an identifier or a time")
    new = f"{col}_new" if "_" in col else f"{col}_v2"
    if doc.fmt in ("xlsx", "sqlite"):
        doc.extra["rename"] = {col: new}
    else:
        for r in doc.rows:
            if col in r:
                r[new] = r.pop(col)
        doc.cols = [new if c == col else c for c in doc.cols]
    return {"column": col, "now": new}


def drop_column(doc, rng, ctx):
    col = _first(_plain_columns(doc), "every column of it is an identifier or a time")
    if doc.fmt in ("xlsx", "sqlite"):
        doc.extra["drop"] = [col]
    else:
        doc.cols = [c for c in doc.cols if c != col]
        for r in doc.rows:
            r.pop(col, None)
    return {"column": col}


def new_column(doc, rng, ctx):
    name = "extra_note"
    while name in doc.cols:
        name += "_2"
    for i, r in enumerate(doc.rows):
        r[name] = ("A", "B", "C")[i % 3]
    if doc.fmt in ("xlsx", "sqlite"):
        doc.extra["new"] = name
    else:
        doc.cols = [*doc.cols, name]
    return {"column": name}


def reorder_columns(doc, rng, ctx):
    if doc.fmt != "csv" or not doc.header:
        raise NotHere("only a text table (CSV) with a header has an order of columns that matters")
    if len(doc.cols) < 3:
        raise NotHere("it has fewer than three columns")
    doc.cols = [doc.cols[0], *reversed(doc.cols[1:])]
    return {"order": doc.cols}


def type_change(doc, rng, ctx):
    col = _first([c for c in doc.declared(*NUMBERS) if doc.filled(c)], "it has no column of numbers")
    if doc.fmt == "sqlite":
        raise NotHere("a database column keeps its own type")
    for r in doc.filled(col):
        r[col] = f"{r[col]} units"
    return {"column": col, "rows": len(doc.rows)}


def null_spike(doc, rng, ctx):
    col = _first([c for c in _plain_columns(doc) if c not in doc.spec.null_tolerance and len(doc.filled(c)) == len(doc.rows)],
                 "no column of it is always filled")
    hit = _share(doc.rows, 0.6, rng)
    for r in hit:
        r[col] = "" if doc.fmt == "csv" else None
    return {"column": col, "rows": len(hit)}


def duplicate_rows(doc, rng, ctx):
    if not doc.spec.unique_keys:
        raise NotHere("nothing says what identifies one of its records")
    if doc.fmt == "sqlite":
        raise NotHere("its database refuses the same key twice")
    hit = [{k: v for k, v in r.items() if k != "_row_"} for r in _share(doc.rows, 0.1, rng)]
    doc.rows.extend(hit)
    return {"rows": len(hit), "keys": [[r.get(c) for c in doc.spec.unique_keys[0]] for r in hit][:50]}


def _range(doc, want, why):
    return _first([(c, r) for c, r in doc.spec.ranges.items() if c in doc.cols and doc.filled(c) and want(r)], why)


def negative_quantity(doc, rng, ctx):
    col, _ = _range(doc, lambda r: (r.get("min", r.get("min_exclusive", -1)) or 0) >= 0 and (r.get("learn") or r.get("max") not in (0, 1))
                    and r.get("max") != 1, "no column of it is known never to go below zero")
    hit = _share([r for r in doc.filled(col) if _number(r[col])], 0.05, rng)
    for r in hit:
        r[col] = _as(doc, col, -abs(_number(r[col])))
    return {"column": col, "rows": len(hit)}


def out_of_range(doc, rng, ctx, part=0.03, times=1000):
    col, _ = _range(doc, lambda r: r.get("learn") and r.get("max") != 1, "no column of it has a range learned from its history")
    rows = [r for r in doc.filled(col) if _number(r[col])]
    if not rows:
        raise NotHere(f"its column {col} holds only zeros")
    hit = rows if part >= 1 else _share(rows, part, rng)
    for r in hit:
        r[col] = _as(doc, col, _number(r[col]) * times)
    return {"column": col, "rows": len(hit), "times": times}


def unit_change(doc, rng, ctx):
    return out_of_range(doc, rng, ctx, part=1.0)


def referential_break(doc, rng, ctx):
    col = _first([c for c in ctx["children"].get(doc.spec.source_id, []) if c in doc.cols and doc.filled(c)],
                 "no pipeline says that one of its columns points to another table")
    hit = _share(doc.filled(col), 0.05, rng)
    for i, r in enumerate(hit):
        r[col] = f"UNKNOWN-{i + 1:04d}"
    return {"column": col, "rows": len(hit)}


def out_of_order(doc, rng, ctx):
    o = doc.spec.ordering or {}
    if not o.get("sorted"):
        raise NotHere("nothing says its records come in the order of a time")
    if len(doc.rows) < 4:
        raise NotHere("its file has fewer than four records")
    if len({str(r.get(o["time_column"]) or "") for r in doc.rows}) < 3:
        raise NotHere("all records of one file have the same time")
    doc.rows.sort(key=lambda r: str(r.get(o["time_column"]) or ""), reverse=True)
    return {"column": o["time_column"], "rows": len(doc.rows)}


def _entity(doc):
    s = doc.spec.series
    if not s:
        raise NotHere("nothing says it is a series of readings")
    per: dict = {}
    for r in doc.rows:
        per.setdefault(r.get(s["entity_column"]), []).append(r)
    ent, rows = max(sorted(per.items(), key=lambda kv: str(kv[0])), key=lambda kv: len(kv[1]))
    if len(rows) < 8:
        raise NotHere("no device of it has enough readings in one file")
    return s, ent, rows


def sensor_dropout(doc, rng, ctx):
    s, ent, rows = _entity(doc)
    gone = {id(r) for r in rows[len(rows) // 4:]}
    doc.rows = [r for r in doc.rows if id(r) not in gone]
    return {"entity": ent, "rows": len(gone)}


def flatline(doc, rng, ctx):
    s, ent, rows = _entity(doc)
    col = _first([c for c in s.get("value_columns") or [] if _number(rows[0].get(c)) is not None], "its series has no value to hold still")
    for r in rows:
        r[col] = rows[0][col]
    return {"entity": ent, "column": col, "rows": len(rows)}


def battery_death(doc, rng, ctx):
    s, ent, rows = _entity(doc)
    col = _first([c for c in doc.cols if "battery" in c.lower()], "it has no column of a battery's level")
    half = rows[len(rows) // 2:]
    for i, r in enumerate(half):
        r[col] = 0
        for v in s.get("value_columns") or []:
            if v != col and v in r:
                r[v] = None
    return {"entity": ent, "column": col, "rows": len(half)}


def corrupt_line(doc, rng, ctx):
    if doc.fmt != "jsonl":
        raise NotHere("only a file of one JSON record per line can have one torn line")
    doc.extra["torn"] = sorted(rng.sample(range(len(doc.rows)), min(3, len(doc.rows))))
    return {"lines": [i + 1 for i in doc.extra["torn"]]}


def _sheet_only(doc):
    if doc.fmt != "xlsx":
        raise NotHere("only a spreadsheet can have this fault")


def excel_dates(doc, rng, ctx):
    _sheet_only(doc)
    col = _first([c for c in doc.declared(*TIMES) if doc.filled(c)], "it has no column of dates")
    ways = ("%d/%m/%Y", "%d %b %y", "%m-%d-%Y", "%Y.%m.%d")
    n = 0
    for i, r in enumerate(doc.filled(col)):
        v = r[col]
        if not isinstance(v, (dt.date, dt.datetime)):
            try:
                v = dt.datetime.fromisoformat(str(v))
            except ValueError:
                continue
        r[col] = v.strftime(ways[i % len(ways)])
        n += 1
    if not n:
        raise NotHere("its dates are not written as dates")
    return {"column": col, "rows": n}


def trailing_spaces(doc, rng, ctx):
    col = _first([c for c in doc.declared("string", "str", "text") if doc.filled(c) and not any(str(r[c]) != str(r[c]).strip() for r in doc.filled(c))],
                 "it has no column of text without spaces around it")
    hit = _share(doc.filled(col), 0.4, rng)
    for r in hit:
        r[col] = f"{r[col]}  "
    return {"column": col, "rows": len(hit)}


def typo_codes(doc, rng, ctx):
    near = list(ctx["children"].get(doc.spec.source_id, [])) + list(doc.spec.closed_sets)
    col = _first([c for c in near if c in doc.cols and any(len(str(r[c])) > 4 for r in doc.filled(c))],
                 "no column of it is compared with a known list of codes")
    hit = _share([r for r in doc.filled(col) if len(str(r[col])) > 4], 0.05, rng)
    for r in hit:
        v = str(r[col])
        i = len(v) // 2
        r[col] = v[:i] + ("O" if v[i] != "O" else "Q") + v[i + 1:]
    return {"column": col, "rows": len(hit)}


def renamed_sheet(doc, rng, ctx):
    _sheet_only(doc)
    if not doc.spec.sheet:
        raise NotHere("its contract names no worksheet")
    doc.extra["sheet"] = f"{doc.spec.sheet} (2)"[:31]
    return {"sheet": doc.spec.sheet, "now": doc.extra["sheet"]}


def merged_header(doc, rng, ctx):
    _sheet_only(doc)
    doc.extra["merged_header"] = True
    return {"rows_added_above_the_header": 2}


PREFIX = re.compile(r"^(?:max|min|avg|average|highest|lowest|mean)_")


def business_event(doc, rng, ctx):
    """Correct data about a real event one of the person's own business rules watches for."""
    for pid, rule in ctx["rules"]:
        if pid not in ctx["readers"].get(doc.spec.source_id, ()):
            continue
        col = next((c for c in (str(rule.get("column") or rule.get("time") or ""), PREFIX.sub("", str(rule.get("column") or ""))) if c in doc.cols), None)
        if not col:
            continue
        said = {"rule": rule["id"], "column": col}
        rows = doc.filled(col)
        if rule["kind"] == "past_date" and rows:
            r = rng.choice(rows)
            r[col] = (ctx["today"] - dt.timedelta(days=10)).isoformat()
            return {**said, "rows": 1, "row": {k: str(v) for k, v in r.items() if k in {c for u in doc.spec.unique_keys for c in u}}}
        if rule["kind"] == "limit":
            lim, up = rule.get("limit") or {}, rule.get("direction") == "above"
            bound = _number(lim.get("value"))
            if bound is None and lim.get("column") not in doc.cols:
                continue
            hold = doc.spec.ranges.get(col) or {}
            some = rows
            if doc.spec.series:
                some = _entity(doc)[2]
            some = some[len(some) // 3: len(some) // 3 + max(1, len(some) // 6)]
            for i, r in enumerate(some):
                b = bound if bound is not None else _number(r.get(lim["column"]))
                if b is None:
                    continue
                room = abs((_number(hold.get("max" if up else "min")) if hold.get("max" if up else "min") is not None else b + (3 if up else -3)) - b)
                r[col] = _as(doc, col, b + (1 if up else -1) * max(1.0, min(room * 0.2, 4.0) + 0.1 * (i % 3)))
            return {**said, "rows": len(some)}
        if rule["kind"] == "later_than" and (rule.get("reference") or {}).get("column") in doc.cols:
            r = _first([x for x in rows if x.get(rule["reference"]["column"])], "no record of it holds both times")
            at = dt.datetime.fromisoformat(str(r[rule["reference"]["column"]]))
            r[col] = (at + dt.timedelta(days=3)).isoformat()
            return {**said, "rows": 1}
    raise NotHere("no business rule of this workspace is about a column this source delivers")


# type -> (what it is, the checks that should see it, the fault; or "missing" / "late" / "stale": about the file)
TYPES = {
    "schema_rename_column": ("a column has another name", ("schema.columns_changed", "schema.renamed", "schema.missing_column"), rename_column),
    "schema_drop_column": ("a column is gone", ("schema.missing_column",), drop_column),
    "schema_new_column": ("a column that was never there", ("schema.new_column",), new_column),
    "schema_reorder_columns": ("the columns come in another order", ("schema.column_order",), reorder_columns),
    "schema_type_change": ("numbers written with a word after them", ("schema.type_change",), type_change),
    "dq_null_spike": ("a column that is always filled is mostly empty", ("nulls.spike",), null_spike),
    "dq_duplicate_rows": ("one record in ten is delivered twice", ("duplicates.",), duplicate_rows),
    "dq_negative_quantity": ("amounts below zero", ("value_range.out_of_bounds",), negative_quantity),
    "dq_out_of_range": ("a few values a thousand times too large", ("value_range.out_of_bounds",), out_of_range),
    "dq_referential_break": ("codes no other table knows", ("referential.",), referential_break),
    "dq_unit_change": ("a whole column in another unit (a thousand times larger)", ("value_range.out_of_bounds",), unit_change),
    "timing_late_file": ("the file arrives after its time", ("freshness.late_file",), "late"),
    "timing_missing_file": ("the file never comes", ("freshness.missing_file", "freshness.silence"), "missing"),
    "timing_stale_data": ("yesterday's records are delivered again", ("stale.",), "stale"),
    "timing_out_of_order": ("the records come in the wrong order", ("ordering.",), out_of_order),
    "iot_sensor_dropout": ("one device stops reporting for most of the period", ("series.cadence_gap",), sensor_dropout),
    "iot_flatline": ("one device repeats the same value all period", ("series.flatline",), flatline),
    "iot_battery_death": ("one device's battery runs out", ("nulls.spike", "value_range.out_of_bounds", "series.cadence_gap"), battery_death),
    "iot_corrupt_json_line": ("three lines are cut in half", ("schema.corrupt_line",), corrupt_line),
    "excel_date_formats": ("one date written in several ways", ("schema.type_change",), excel_dates),
    "excel_trailing_spaces": ("spaces after the values of a column", ("hygiene.padding",), trailing_spaces),
    "excel_typo_product_codes": ("a few codes with one wrong character", ("hygiene.near_miss", "hygiene.format_drift"), typo_codes),
    "excel_renamed_sheet": ("the worksheet has another name", ("schema.sheet_renamed",), renamed_sheet),
    "excel_merged_header": ("a merged title pushed the header down", ("schema.header_row_shift",), merged_header),
    "domain_business_event": ("a real event one of your business rules watches for (the data is correct)", (), business_event),
}
# seen by comparing with what was learned from the history: not before there is something learned
LEARNED = ("dq_null_spike", "dq_out_of_range", "dq_unit_change", "iot_sensor_dropout", "iot_flatline", "iot_battery_death",
           "excel_trailing_spaces", "excel_typo_product_codes")
# what a type's name promises: tried first, so the case is the one a person expects
PREFER = {"excel": ("xlsx",), "iot": ("jsonl", "json", "csv")}


def period_of(per) -> str:
    if per is None or (per.day is None and per.iso_week is None):
        return "-"
    if per.iso_week:
        return f"{per.iso_week[0]}-W{per.iso_week[1]:02d}"
    return per.day.isoformat() + (f"T{per.hour:02d}" if per.hour is not None else "")


def _day(per, today: dt.date) -> dt.date:
    if per is None or (per.day is None and per.iso_week is None):
        return today
    return per.day or dt.date.fromisocalendar(per.iso_week[0], per.iso_week[1], 1)


def context(ws) -> dict:
    """What the faults read of the workspace: its sources, who reads them, their references, its rules and
    the files there are."""
    from .. import business as B
    from .. import clock as CK
    from ..detection import config as C
    from ..detection.manifest import load_manifests, sources_by_id
    mans = load_manifests(ws.contracts, C.load_config(workspace=ws))
    now = CK.load(ws.root).now()
    readers, children, table_of = {}, {}, {}
    for m in mans:
        table_of[m.dest_table] = m.pipeline_id
        for s in m.sources:
            readers.setdefault(s.source_id, []).append(m.pipeline_id)
        for ref in m.references:
            children.setdefault(ref.child[0], [])
            if ref.child[1] not in children[ref.child[0]]:
                children[ref.child[0]].append(ref.child[1])
    specs = sources_by_id(mans)
    files = {}
    for sid, s in specs.items():
        have = [(rel, per) for rel, per in PR.list_matches(s.path_pattern, Path(ws.data_root), ws.restricted_files)
                if (Path(ws.data_root) / rel).stat().st_mtime <= now.timestamp()]
        files[sid] = sorted(have, key=lambda x: (_day(x[1], dt.date.min), (x[1].hour or 0) if x[1] else 0))
    try:
        rules = [(table_of.get(r.get("table"), ""), r) for r in B.load(ws.root)["rules"]]
    except Exception:                                                  # noqa: BLE001  (no rules can be read: none apply)
        rules = []
    return {"specs": specs, "readers": readers, "children": children, "files": files, "rules": rules, "now": now,
            "today": now.date(), "docs": {}}


def _timing(ws, how: str, spec, files, ctx) -> dict:
    if not spec.dated:
        raise NotHere("its file has no date in its name: nothing says when it is due")
    if spec.cadence == "irregular":
        raise NotHere("it comes at no fixed time")
    if len(files) < 2:
        raise NotHere("fewer than two of its files are there")
    if how == "stale" and spec.delivery != "incremental":
        raise NotHere("each of its files holds everything again, so an unchanged one is normal")
    return {}


def _make(ws, t: str, spec, ctx, into: Path | None) -> Case:
    """The case of one type on one source; its damaged file under ``into`` (None: only see whether it fits)."""
    says, sees, fault = TYPES[t]
    root = Path(ws.data_root)
    files = ctx["files"].get(spec.source_id) or []
    if not files:
        raise NotHere("none of its files is there")
    rel, per = files[-1]
    case = Case(t, says, sees, spec.source_id, sorted(ctx["readers"][spec.source_id])[0], rel, period_of(per), _day(per, ctx["today"]).isoformat())
    src = root / rel
    if isinstance(fault, str):
        _timing(ws, fault, spec, files, ctx)
        case.key = {"file": rel, "fault": fault}
        if into is None or fault == "missing":                       # a file that is not there is never written
            return case
        dst = into / rel
        dst.parent.mkdir(parents=True, exist_ok=True)
        st = src.stat()
        if fault == "stale":
            shutil.copyfile(root / files[-2][0], dst)
            os.utime(dst, ns=(st.st_atime_ns, st.st_mtime_ns))
            case.key["same_as"] = files[-2][0]
        else:
            hours = float(spec.lateness_tolerance_hours if spec.lateness_tolerance_hours is not None else 24) + 12
            shutil.copyfile(src, dst)
            late = min(ctx["now"].timestamp(), st.st_mtime + hours * 3600)
            os.utime(dst, (late, late))
            case.key["hours_late"] = round((late - st.st_mtime) / 3600, 1)
        return case
    if src.stat().st_size > MAX_BYTES:
        raise NotHere("its file is too large for a demonstration")
    if t in LEARNED and not list(Path(ws.learned).glob(f"{spec.source_id}.y*ml")):
        raise NotHere("the system has not learned yet what is normal for it (pa learn)")
    if rel + spec.source_id not in ctx["docs"]:
        try:
            ctx["docs"][rel + spec.source_id] = Doc(src, spec)
        except NotHere:
            raise
        except Exception as ex:                                     # noqa: BLE001
            raise NotHere(f"its file could not be read ({type(ex).__name__})") from None
    kept = ctx["docs"][rel + spec.source_id]
    doc = Doc(src, spec) if into is not None else copy.copy(kept)
    if into is None:
        doc.rows, doc.cols, doc.extra = [dict(r) for r in kept.rows], list(kept.cols), {}
    case.key = {"file": rel, **fault(doc, random.Random(f"{t}:{spec.source_id}:{rel}"), ctx)}
    if into is not None:
        doc.write(into / rel)
        st = src.stat()
        os.utime(into / rel, ns=(st.st_atime_ns, st.st_mtime_ns))
    return case


def _order(t: str, ctx) -> list:
    """The sources to try for a type: the format its name promises, then files with a period (a fault in one
    of many files), then the smaller ones."""
    want = PREFER.get(t.split("_")[0], ())

    def size(s):
        return len(ctx["files"].get(s.source_id) or ())
    return sorted(ctx["specs"].values(), key=lambda s: (s.format not in want if want else False, not s.dated, s.format == "sqlite", size(s), s.source_id))


def find(ws, t: str, ctx=None, into: Path | None = None, source: str = "") -> Case:
    """The case of one type: the first source it fits; when it fits none, a case that says why."""
    if t not in TYPES:
        raise KeyError(t)
    ctx = ctx or context(ws)
    why: dict = {}
    for spec in _order(t, ctx):
        if source and spec.source_id != source:
            continue
        try:
            return _make(ws, t, spec, ctx, into)
        except NotHere as ex:
            why.setdefault(str(ex), []).append(spec.source_id)
    said = "; ".join(f"{w} ({', '.join(s[:3])}{f' and {len(s) - 3} more' if len(s) > 3 else ''})" for w, s in
                     sorted(why.items(), key=lambda kv: -len(kv[1]))) or (f"there is no source {source!r}" if source else "this workspace has no source")
    return Case(t, TYPES[t][0], TYPES[t][1], why=said)


def plan(ws) -> list:
    ctx = context(ws)
    return [find(ws, t, ctx) for t in TYPES]


def make(ws, t: str, into: Path, source: str = "") -> Case:
    return find(ws, t, context(ws), Path(into), source)
