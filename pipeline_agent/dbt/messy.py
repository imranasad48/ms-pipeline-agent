"""A conversion proven on messy data too (brief T3, docs/dbt.md "A conversion on messy data").

A converted pipeline is compared with the Python pipeline on the files that are there. Real files
are tidy in ways the two can treat differently without anybody noticing: a value with a tab or a
non-breaking space around it, a code in another letter case, an empty cell, a repeated row, the
columns in another order, a number or a date spelled another way. So the comparison is repeated on
MESSY VARIANTS of the real deliveries, and a conversion is accepted only when, on every variant,
both pipelines load the same table or both refuse the files.

The variants are made from the workspace's own files and the contract's column types, and from
nothing else: no list of expected faults, no knowledge of any data set. Each is the last
``WINDOW_DAYS`` days of every source of the pipeline (a source without a date in its file name:
the file), copied into a folder of its own with every second row changed in one way (``KINDS``).
The same files always give the same variants.

    plan(sources, data_root, restricted)             which files a variant is made of
    write(kind, sources, data_root, out, restricted) one variant, as a data root
    write_mixed(kinds, ...)                          one data root with row i changed in way i mod n
    compare(...)                                     both pipelines on every variant -> Result

A row is changed only where the change is a way of writing the same delivery: nothing here invents
a value. Where a format cannot carry a change (a CSV file cannot omit a cell of one row), that
variant is skipped for the file and the result says so.
"""
from __future__ import annotations

from ..dashboard.ui.words import count as _count

import copy
import csv
import datetime as dt
import io
import json
import os
import re
import shutil
import sqlite3
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from pathlib import Path

WINDOW_DAYS = 14
NBSP = " "

KINDS = {
    "spaces": "a space before and after every text value",
    "tabs": "a tab before and after every text value",
    "nbsp": "a non-breaking space before and after every text value",
    "upper": "every text value in capital letters",
    "lower": "every text value in small letters",
    "empty": "one value emptied",
    "missing": "one value absent",
    "repeated": "the row delivered twice",
    "reordered": "the columns in the opposite order (the whole file)",
    "numbers": "every number spelled another way the reader accepts (+5, 05, 5.50, 5.5e0; a typed 5 as 5.0)",
    "dates": "every date and time spelled another way the reader accepts (a space for the T, a fraction of "
             "a second, no seconds, a day as its midnight)",
}
TEXT_FORMATS = ("csv",)                    # every cell is text as delivered
NUMBER_TYPES, DATE_TYPES = ("int64", "float64"), ("date", "datetime")


# ------------------------------------------------------------------ which files
def _day(per) -> dt.date | None:
    if per.day is not None:
        return per.day
    if per.iso_week:
        return dt.date.fromisocalendar(per.iso_week[0], per.iso_week[1], 1)
    return None


def plan(sources: list, data_root: Path, restricted=()) -> dict:
    """{source id: [data-root-relative files]} a variant is made of: for a source dated by its file
    name the files of the last ``WINDOW_DAYS`` days the pipeline's sources hold (its latest file
    when it has none in them), for any other source its file."""
    from ..contracts import periods as P
    from ..detection.manifest import compile_source
    from ..workspace import is_restricted
    found, last = {}, None
    for s in sources:
        pattern = s["path_pattern"]
        if P.tokens_of(pattern):
            got = [(rel, _day(per)) for rel, per in P.files(compile_source({"schedule": {"cadence": "irregular", "period": "filename"}, **s}), data_root, restricted)]
            got = [(rel, d) for rel, d in got if d is not None]
            found[s["id"]] = got
            if got:
                top = max(d for _rel, d in got)
                last = top if last is None or top > last else last
        else:
            rel = P.relative(pattern)
            ok = (Path(data_root) / rel).is_file() and not is_restricted(Path(rel).name, restricted)
            found[s["id"]] = [(rel, None)] if ok else []
    out = {}
    for sid, got in found.items():
        dated = [(rel, d) for rel, d in got if d is not None]
        if not dated:
            out[sid] = [rel for rel, _d in got]
            continue
        first = last - dt.timedelta(days=WINDOW_DAYS - 1)
        inside = [rel for rel, d in dated if d >= first]
        out[sid] = inside or [max(dated, key=lambda x: (x[1], x[0]))[0]]
    return out


# ------------------------------------------------------------------ one row, changed one way
def _text(v) -> bool:
    return isinstance(v, str) and v.strip() != ""


def _number(v, k: int, as_text: bool, kind: str = "float64"):
    """Another spelling of a number that the reader accepts for its type and that is the same
    number (None: this value is left as it is). In a file whose values are text: a sign, leading
    zeros, and for a float a trailing zero or an exponent. In a file whose values are typed: a
    whole number delivered as a float (5 as 5.0) and the other way round."""
    if isinstance(v, bool):
        return None
    if not as_text:
        if isinstance(v, int):
            return float(v) if k % 2 == 0 and abs(v) < 2 ** 53 else None
        if isinstance(v, float) and v.is_integer() and kind == "float64":
            return int(v) if k % 2 == 0 else None
        return None
    if not isinstance(v, str):
        return None
    s = v.strip()
    m = re.fullmatch(r"([+-]?)(\d+)(\.\d*)?", s)
    if not m or (kind == "int64" and m.group(3) is not None):
        return None
    sign, whole, frac = m.group(1), m.group(2), m.group(3)
    plus = sign or "+"
    if kind == "int64":
        return (f"{plus}{whole}", f"{sign}0{whole}", f"{sign}00{whole}", f"{plus}0{whole}")[k % 4]
    return (f"{plus}{whole}{frac or ''}", f"{sign}{whole}{frac + '0' if frac else '.0'}",
            f"{sign}0{whole}{frac or ''}", f"{sign}{whole}{frac or ''}e0")[k % 4]


def _date(v, k: int, kind: str = "datetime"):
    """Another spelling of a date or a time, among those every reader of the platform accepts (ISO
    text: `T` or a space, with or without seconds, a fraction, `Z` or an offset) and that is the
    same moment (None: left as it is)."""
    if not isinstance(v, str):
        return None
    s = v.strip()
    k %= 4
    if re.fullmatch(r"\d{4}-\d{2}-\d{2}", s):
        if kind != "date":
            return None                                     # a day in a column of moments: left
        return (f"{s}T00:00:00", f"{s} 00:00:00", f"{s}T00:00", f"{s} 00:00")[k]
    m = re.fullmatch(r"(\d{4}-\d{2}-\d{2})[T ](\d{2}:\d{2})(:\d{2})?", s)
    if not m or kind != "datetime":
        return None                                         # a fraction or an offset already: left
    day, hm, sec = m.group(1), m.group(2), m.group(3) or ":00"
    return (f"{day} {hm}{sec}", f"{day}T{hm}{sec}.000", f"{day} {hm}{sec}.000000",
            f"{day}T{hm}" if sec == ":00" else f"{day} {hm}{sec}.0")[k]


def change(kind: str, rec: dict, k: int, types: dict, fmt: str) -> list | None:
    """The record(s) delivered in place of ``rec`` under ``kind`` (``k`` picks among the ways a
    kind has). None: this format cannot carry the change."""
    as_text = fmt in TEXT_FORMATS
    out = dict(rec)
    if kind in ("spaces", "tabs", "nbsp"):
        w = {"spaces": " ", "tabs": "\t", "nbsp": NBSP}[kind]
        return [{c: f"{w}{v}{w}" if _text(v) else v for c, v in out.items()}]
    if kind in ("upper", "lower"):
        f = str.upper if kind == "upper" else str.lower
        return [{c: f(v) if _text(v) and types.get(c, "string") == "string" else v for c, v in out.items()}]
    if kind in ("empty", "missing"):
        cols = list(out)
        if not cols:
            return [out]
        c = cols[k % len(cols)]
        if kind == "empty":
            out[c] = ""
        elif fmt == "csv":
            return None                                     # a row of a CSV file cannot omit one cell
        elif fmt in ("json", "jsonl"):
            del out[c]
        else:
            out[c] = None
        return [out]
    if kind == "repeated":
        return [out, copy.deepcopy(out)]
    if kind == "numbers":
        for c, v in rec.items():
            if types.get(c) in NUMBER_TYPES:
                new = _number(v, k, as_text, types[c])
                if new is not None:
                    out[c] = new
        return [out]
    if kind == "dates":
        for c, v in rec.items():
            if types.get(c) in DATE_TYPES:
                new = _date(v, k, types[c])
                if new is not None:
                    out[c] = new
        return [out]
    if kind == "reordered":
        return [out]                                        # the whole file: see ``_records``
    raise ValueError(f"unknown variant {kind!r}")


def _changed(kinds: tuple, i: int, rec: dict, types: dict, fmt: str, note: dict) -> list:
    """What is delivered in place of record ``i`` of a file: with one kind every second record is
    changed (the first stays as delivered, so a changed and an unchanged spelling meet in one
    file); with several, record i is changed in way i mod n."""
    row_kinds = [k for k in kinds if k != "reordered"]
    if not row_kinds:
        return [rec]
    if len(kinds) == 1:
        got = change(row_kinds[0], rec, i // 2, types, fmt) if i % 2 else [rec]
    else:
        got = change(row_kinds[i % len(row_kinds)], rec, i // len(row_kinds), types, fmt)
    if got is None:
        note["skipped"] = "this format cannot carry the change"
        return [rec]
    if repr(got) != repr([rec]):                            # (5 and 5.0 are equal, and not the same delivery)
        note["rows_changed"] = note.get("rows_changed", 0) + 1
    return got


def _turned(kinds: tuple, cols: list, recs: list, note: dict) -> tuple:
    """``reordered`` turns the columns of the whole file."""
    if "reordered" not in kinds:
        return cols, recs
    note["rows_changed"] = max(note.get("rows_changed", 0), len(recs))
    return list(reversed(cols)), [{c: r[c] for c in reversed(list(r))} for r in recs]


def _records(kinds: tuple, cols: list, recs: list, types: dict, fmt: str, note: dict) -> tuple:
    """(columns, records) of a file under ``kinds``."""
    out = []
    for i, rec in enumerate(recs):
        out += _changed(kinds, i, rec, types, fmt, note)
    return _turned(kinds, cols, out, note)


# ------------------------------------------------------------------ the formats
def _csv(src: Path, dst: Path, s: dict, kinds: tuple, types: dict, note: dict) -> None:
    from ..detection.readers import _encoding, header_names
    rd = s.get("reader") or {}
    enc = _encoding(rd.get("encoding"))
    rows = list(csv.reader(io.StringIO(src.read_bytes().decode(enc), newline=""), delimiter=rd.get("delimiter", ","),
                           quotechar=rd.get("quotechar", '"')))
    headed = rd.get("header", True)
    if (headed and not rows) or any(len(r) != len(rows[0]) for r in rows):
        shutil.copy2(src, dst)                              # not a table as delivered: left as it is
        note["skipped"] = "the file is not a whole table as delivered"
        return
    if headed and list(rows[0]) != header_names(rows[0]):
        shutil.copy2(src, dst)
        note["skipped"] = "a column of the file has no name, or two have one name"
        return
    header, body = (rows[0], rows[1:]) if headed else (list(s.get("expected_schema") or {}), rows)
    if not headed and "reordered" in kinds:
        kinds = tuple(k for k in kinds if k != "reordered")
        note["skipped"] = "a file without a header names its columns by their order"
    cols, recs = _records(kinds, header, [dict(zip(header, r)) for r in body], types, "csv", note)
    buf = io.StringIO(newline="")
    w = csv.writer(buf, delimiter=rd.get("delimiter", ","), quotechar=rd.get("quotechar", '"'), lineterminator="\n")
    if headed:
        w.writerow(cols)
    for r in recs:
        w.writerow([r.get(c, "") for c in cols])
    dst.write_bytes(buf.getvalue().encode(enc if enc != "utf-8-sig" else "utf-8"))


def _json(src: Path, dst: Path, s: dict, kinds: tuple, types: dict, note: dict) -> None:
    from ..detection.readers import _encoding
    rd = s.get("reader") or {}
    try:
        doc = json.loads(src.read_bytes().decode(_encoding(rd.get("encoding"))))
    except (UnicodeDecodeError, ValueError):
        shutil.copy2(src, dst)
        note["skipped"] = "the file is not a JSON document as delivered"
        return
    keys = [k for k in str(rd.get("records_path") or "").split(".") if k]
    holder, recs = None, doc
    for k in keys:
        if not isinstance(recs, dict) or k not in recs:
            recs = None
            break
        holder, recs = recs, recs[k]
    if not isinstance(recs, list) or not all(isinstance(r, dict) for r in recs):
        shutil.copy2(src, dst)
        note["skipped"] = "the file holds no list of records as delivered"
        return
    cols = []
    for r in recs:
        cols += [c for c in r if c not in cols]
    _cols, new = _records(kinds, cols, recs, types, "json", note)
    if holder is None:
        doc = new
    else:
        holder[keys[-1]] = new
        count = [k for k in str(rd.get("record_count_path") or "").split(".") if k]
        at = doc
        for k in count[:-1]:
            at = at.get(k) if isinstance(at, dict) else None
        if count and isinstance(at, dict) and isinstance(at.get(count[-1]), int):
            at[count[-1]] = len(new)                        # a file states the number of records it holds
    dst.write_text(json.dumps(doc, ensure_ascii=False, indent=1) + "\n", encoding="utf-8")


def _jsonl(src: Path, dst: Path, s: dict, kinds: tuple, types: dict, note: dict) -> None:
    from ..detection.readers import _encoding
    enc = _encoding((s.get("reader") or {}).get("encoding"))
    out, i = [], 0
    for line in src.read_bytes().decode(enc, errors="replace").split("\n"):
        try:
            obj = json.loads(line) if line.strip() else None
        except ValueError:
            obj = None
        if not isinstance(obj, dict):
            out.append(line)                                # not a record as delivered: the line stays
            continue
        _cols, new = _turned(kinds, list(obj), _changed(kinds, i, obj, types, "jsonl", note), note)
        out += [json.dumps(r, ensure_ascii=False) for r in new]
        i += 1
    dst.write_bytes("\n".join(out).encode(enc if enc != "utf-8-sig" else "utf-8"))


def _xlsx(src: Path, dst: Path, s: dict, kinds: tuple, types: dict, note: dict) -> None:
    import openpyxl

    from ..detection.readers import _norm_header
    rd = s.get("reader") or {}
    try:
        wb = openpyxl.load_workbook(src)
    except Exception:                                       # noqa: BLE001  (not a workbook as delivered)
        shutil.copy2(src, dst)
        note["skipped"] = "the file is not a workbook as delivered"
        return
    ws = wb[rd["sheet"]] if rd.get("sheet") in wb.sheetnames else wb[wb.sheetnames[0]]
    rows = [list(r) for r in ws.iter_rows(values_only=True)]
    canon = {_norm_header(c): c for c in s.get("expected_schema") or {}}
    best, at = 0, None
    for i, row in enumerate(rows[:30]):
        hits = sum(_norm_header(c) in canon for c in row if c is not None)
        if hits > best:
            best, at = hits, i
    if at is None or best < min(3, len(canon)):
        wb.close()
        shutil.copy2(src, dst)
        note["skipped"] = "the sheet has no header row as delivered"
        return
    head = rows[at]
    used = [j for j, h in enumerate(head) if h is not None]
    names = {j: str(head[j]) for j in used}
    if len(set(names.values())) != len(names):
        wb.close()
        shutil.copy2(src, dst)
        note["skipped"] = "two columns have one name"
        return
    of = {names[j]: canon.get(_norm_header(head[j]), names[j]) for j in used}     # header text -> declared name
    recs = [{names[j]: (row[j] if j < len(row) else None) for j in used} for row in rows[at + 1:]
            if any((row[j] if j < len(row) else None) is not None for j in used)]
    cols, new = _records(kinds, [names[j] for j in used], recs, {h: types.get(of[h]) or "string" for h in of},
                         "xlsx", note)
    for r in range(at + 2, ws.max_row + 1):                 # the header row and what is above it stay
        for j in used:
            ws.cell(row=r, column=j + 1).value = None
    if "reordered" in kinds:
        for j, name in zip(used, cols):
            ws.cell(row=at + 1, column=j + 1).value = name
    for n, rec in enumerate(new):
        for j, name in zip(used, cols):
            v = rec.get(name)
            ws.cell(row=at + 2 + n, column=j + 1).value = None if v == "" else v
    wb.save(dst)
    wb.close()


def _sqlite(src: Path, dst: Path, s: dict, kinds: tuple, types: dict, note: dict) -> None:
    table = (s.get("reader") or {}).get("table")
    if not dst.exists():                                    # one file, a table per source: copied once
        shutil.copy2(src, dst)
    con = sqlite3.connect(dst)
    try:
        info = con.execute(f'PRAGMA table_info("{table}")').fetchall()
        if not info:
            note["skipped"] = "the file has no such table as delivered"
            return
        names = [r[1] for r in info]
        decl = {r[1]: (r[2] or "") for r in info}
        recs = [dict(zip(names, row)) for row in con.execute(f'SELECT * FROM "{table}"')]
        cols, new = _records(kinds, names, recs, types, "sqlite", note)
        con.execute(f'DROP TABLE "{table}"')
        con.execute(f'CREATE TABLE "{table}" (' + ", ".join(f'"{c}" {decl[c]}'.strip() for c in cols) + ")")
        con.executemany(f'INSERT INTO "{table}" VALUES (' + ",".join("?" * len(cols)) + ")",
                        [[r.get(c) for c in cols] for r in new])
        con.commit()
    finally:
        con.close()


WRITERS = {"csv": _csv, "json": _json, "jsonl": _jsonl, "xlsx": _xlsx, "sqlite": _sqlite}


# ------------------------------------------------------------------ a variant, as a data root
def write_mixed(kinds, sources: list, data_root: Path, out: Path, restricted=()) -> dict:
    """The variant of ``kinds`` as a data root in ``out`` (emptied first). {"files": n, "rows_changed":
    n, "skipped": {file: why}}. A written file keeps the time of the file it was made from, so it
    is as ready to be read as that one."""
    kinds = tuple(kinds)
    out = Path(out)
    shutil.rmtree(out, ignore_errors=True)
    out.mkdir(parents=True)
    info = {"files": 0, "rows_changed": 0, "skipped": {}}
    files = plan(sources, data_root, restricted)
    for s in sources:
        types = {c: (t if isinstance(t, str) else str((t or {}).get("type") or "string"))
                 for c, t in (s.get("expected_schema") or {}).items()}
        fmt = str(s.get("format"))
        for rel in files[s["id"]]:
            src, dst = Path(data_root) / rel, out / rel
            dst.parent.mkdir(parents=True, exist_ok=True)
            note = {}
            if fmt in WRITERS:
                WRITERS[fmt](src, dst, s, kinds, types, note)
            else:
                shutil.copy2(src, dst)
                note["skipped"] = f"no variant is made of a {fmt} file"
            st = src.stat()
            os.utime(dst, ns=(st.st_atime_ns, st.st_mtime_ns))
            info["files"] += 1
            info["rows_changed"] += note.get("rows_changed", 0)
            if note.get("skipped"):
                info["skipped"][f"{rel}#{s['id']}"] = note["skipped"]
    return info


def write(kind: str | None, sources: list, data_root: Path, out: Path, restricted=()) -> dict:
    """One variant (``kind`` None: the same files unchanged, the comparison's own control)."""
    return write_mixed(() if kind is None else (kind,), sources, data_root, out, restricted)


# ------------------------------------------------------------------ both pipelines on a variant
@dataclass
class Outcome:
    """What one pipeline did with one variant."""
    loaded: bool
    rows: int | None = None
    stopped_at: str | None = None
    why: str = ""
    storage: object = None

    def text(self, who: str) -> str:
        if self.loaded:
            return f"{who} loads {_count(self.rows, 'row')}"
        return f"{who} refuses the files (at {self.stopped_at}: {self.why[:300]})"


@dataclass
class Result:
    """The comparison on every variant. ``rows``: [{"kind", "what", "agree", "python", "dbt", "text",
    "differences", "rows_changed", "skipped"}]."""
    rows: list = field(default_factory=list)

    @property
    def ok(self) -> bool:
        return all(r["agree"] for r in self.rows)

    def errors(self) -> list:
        out = []
        for r in self.rows:
            if r["agree"]:
                continue
            if not r.get("compared", True):
                out.append(f"on messy data ({r['kind']}: {r['what']}) the two pipelines {r['text']}")
                continue
            out.append(f"on messy data ({r['kind']}: {r['what']}) the two pipelines disagree: {r['text']}"
                       + "".join(f"\n      {d}" for d in r["differences"][:12]))
        return out

    def lines(self) -> list:
        return [f"messy data, {r['kind']:<10} "
                f"{'agree' if r['agree'] else 'DISAGREE' if r.get('compared', True) else 'NOT COMPARED'}: {r['text']}"
                + (f" [{len(r['skipped'])} file(s) could not carry the change]" if r["skipped"] else "")
                + (" [no row changed: the files are written this way already]"
                   if not r["rows_changed"] and r["kind"] not in ("unchanged", "warehouse") else "")
                for r in self.rows]


def outcome(res: dict, storage, table: str) -> Outcome:
    from ..assumed import told
    r = res.get("results") or {}
    if r and all(v == "pass" for k, v in r.items() if k.startswith("step:")) and r.get("step:load") == "pass":
        info = storage.info(table)
        return Outcome(True, rows=int((info or {}).get("rows") or 0), storage=storage)
    errs = res.get("errors") or {}
    at = next((k[len("step:"):] for k, v in r.items() if k.startswith("step:") and v != "pass"), "start")
    why = errs.get(f"step:{at}") or errs.get("runner") or ""
    if at == "validate":
        bad = [c["check_id"] for c in res.get("checks") or [] if not c.get("passed") and not told(c)]
        why = "check(s) failed: " + ", ".join(bad[:8]) if bad else why
    return Outcome(False, stopped_at=at, why=str(why))


def judge(kind: str, what: str, old: Outcome, new: Outcome, table: str, ignore=(), info: dict | None = None) -> dict:
    """One row of a Result: the two outcomes agree when both loaded the same table or both refused."""
    from . import convert as DC
    from ..runtime.storage.bigquery import warehouse_fault
    row = {"kind": kind, "what": what, "python": old, "dbt": new, "differences": [], "compared": True,
           "rows_changed": (info or {}).get("rows_changed", 0), "skipped": (info or {}).get("skipped") or {}}
    fault = next((o for o in (old, new) if not o.loaded and o.stopped_at != "validate" and warehouse_fault(o.why)), None)
    if fault is not None:
        # the warehouse stopped the load (its quota, its access, the connection): that is not a pipeline
        # refusing the files, and it is not agreement either. Not compared is not passed.
        row.update(agree=False, compared=False,
                   text=f"could not be compared: the warehouse stopped a load at {fault.stopped_at} ({fault.why[:200]})")
    elif old.loaded != new.loaded:
        row.update(agree=False, text=f"{old.text('the Python pipeline')}; {new.text('the dbt pipeline')}")
    elif not old.loaded:
        row.update(agree=True, text=f"both refuse the files (Python at {old.stopped_at}, dbt at {new.stopped_at})")
    else:
        same = DC.same_table(new.storage, old.storage, table, ignore)
        row["differences"] = [d.replace("the existing table", "the Python pipeline's table")
                               .replace("existing", "Python") for d in same["differences"]]
        row.update(agree=same["equal"],
                   text=(f"both load the same {same['rows_new']:,} row(s)" if same["equal"] else
                         f"the Python pipeline loads {same['rows_old']:,} row(s), the dbt pipeline "
                         f"{same['rows_new']:,}, and the tables differ"))
    return row


def stage_python(previous: Path, pid: str, contracts: Path, out: Path) -> Path:
    """The Python pipeline of ``previous`` (pipeline.py, contract.yaml) as a folder a run reads."""
    from ..contracts import shared as SH
    shutil.rmtree(out, ignore_errors=True)
    (out / "pipelines" / pid).mkdir(parents=True)
    (out / "contracts").mkdir()
    shutil.copy2(Path(previous) / "pipeline.py", out / "pipelines" / pid / "pipeline.py")
    shutil.copy2(Path(previous) / "contract.yaml", out / "contracts" / f"{pid}.yaml")
    SH.copy_into(Path(contracts), out / "contracts")
    return out


def compare(staging: Path, pid: str, previous: Path, sources: list, table: str, ignore, data_root: Path,
            restricted=(), python: str | None = None, work: Path | None = None, kinds=None, trial=None,
            log=lambda *_: None) -> Result:
    """Both pipelines on every variant. ``staging`` holds the dbt pipeline (pipelines/, contracts/),
    ``previous`` the Python one. Every run loads a file of its own under ``work`` with the local
    engine; with ``trial`` (the address of a scope of the test area) the dbt pipeline is also run
    once ON THE WAREHOUSE, on one data root that mixes every variant both pipelines load."""
    from ..generation.validate import run_staged
    from ..runtime.storage import open_storage
    staging = Path(staging)
    work = Path(work) if work is not None else staging / "scratch" / "messy"
    shutil.rmtree(work, ignore_errors=True)
    work.mkdir(parents=True)
    old_files = stage_python(previous, pid, staging / "contracts", work / "python")
    res = Result()

    def one(tag: str, data: Path, who: str, files: Path, tr) -> Outcome:
        sub = f"{work.relative_to(staging)}/{tag}/{who}" if work.is_relative_to(staging) else None
        run_in = staging if sub else work
        sub = sub or f"{tag}/{who}"
        r = run_staged(run_in, pid, data, restricted, python, files=files, sub=sub, trial=tr)
        return outcome(r, open_storage(tr if tr is not None else Path(run_in) / sub / "warehouse.db"), table)

    def both(tag: str, data: Path, dbt_trial=None) -> tuple:
        """The two pipelines on one data root, side by side: neither reads what the other writes."""
        with ThreadPoolExecutor(max_workers=2) as pool:
            old = pool.submit(one, tag, data, "python", old_files, None)
            new = pool.submit(one, tag, data, "dbt", staging, dbt_trial)
            return old.result(), new.result()

    def on(kind, first) -> dict:
        tag = kind or "unchanged"
        data = work / tag / "data"
        info = write(kind, sources, data_root, data, restricted)
        if kind and first is not None and not info["rows_changed"]:
            # no row could be changed this way (the files are written so already, or cannot carry
            # it): the files are the delivered ones, and what both pipelines do with those is known
            return {**first, "kind": tag, "what": KINDS[kind], "rows_changed": 0, "skipped": info["skipped"]}
        old, new = both(tag, data)
        return judge(tag, KINDS.get(kind, "the same files as delivered"), old, new, table, ignore, info)

    loaded, first = [], None
    for kind in [None] + [k for k in (kinds or KINDS)]:     # one variant at a time: two loads are what fits beside
        row = on(kind, first)                               # a workspace's own services on a small machine
        first = first or row
        res.rows.append(row)
        log(res.lines()[-1])
        if kind and row["agree"] and row["python"].loaded and row["rows_changed"]:
            loaded.append(kind)
        if row["agree"]:
            shutil.rmtree(work / (kind or "unchanged"), ignore_errors=True)   # what the two disagree on stays, to be looked at
    if trial is not None and loaded:
        data = work / "mixed" / "data"
        info = write_mixed(loaded, sources, data_root, data, restricted)
        old, new = both("mixed", data, dbt_trial=trial)
        row = judge("warehouse", "every variant both load, mixed row by row, built on the warehouse the pipeline "
                    "runs on (" + ", ".join(loaded) + ")", old, new, table, ignore, info)
        res.rows.append(row)
        log(res.lines()[-1])
        if row["agree"]:
            shutil.rmtree(work / "mixed", ignore_errors=True)
    return res


# ------------------------------------------------------------------ a converted pipeline of a workspace
def check_pipeline(ws, pid: str, work: Path, warehouse: bool = True, kinds=None, log=lambda *_: None):
    """The comparison for a dbt pipeline of the workspace against the Python pipeline its switch
    replaced (kept in that switch's backup). Returns a Result, or the reason there is nothing to
    compare. Nothing of the workspace is changed; with ``warehouse`` one test load goes to a scope
    of the test area, removed again here."""
    from ..contracts import kinds as K
    from ..contracts import shared as SH
    from ..dashboard.jobs import GenConfig, last_switch
    from ..runtime.storage import workspace as SW
    cpath = Path(ws.contracts) / f"{pid}.yaml"
    if not cpath.is_file():
        return f"there is no pipeline {pid}"
    raw = SH.load(cpath)
    if not K.is_dbt(raw):
        return "not a dbt pipeline"
    switch = last_switch(GenConfig.from_workspace(ws, channel="cli"), pid)
    if switch is None:
        return "no switch to dbt kept the Python pipeline it replaced"
    work = Path(work)
    shutil.rmtree(work, ignore_errors=True)
    staging, previous = work / "dbt", work / "previous"
    shutil.copytree(Path(ws.pipelines) / pid, staging / "pipelines" / pid, ignore=shutil.ignore_patterns("__pycache__"))
    shutil.copytree(ws.contracts, staging / "contracts")
    previous.mkdir(parents=True)
    shutil.copy2(switch / "backup" / "pipelines" / pid / "pipeline.py", previous / "pipeline.py")
    shutil.copy2(switch / "backup" / "contracts" / f"{pid}.yaml", previous / "contract.yaml")
    dest = raw["destination"]
    scope = f"messy_{pid}"
    trial = None
    if warehouse and SW.config(ws)["backend"] != "local":
        trial = SW.test(ws, scope).address
    try:
        return compare(staging, pid, previous, list(raw["sources"]), dest["table"],
                       tuple(c for c in [dest.get("load_time_column")] if c), Path(ws.data_root),
                       tuple(ws.restricted_files or ()), work=work / "runs", kinds=kinds, trial=trial, log=log)
    finally:
        if trial is not None:
            SW.clean(ws, scope)
