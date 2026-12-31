"""Read one source file into a FileProfile: columns, row count, nulls, bad values."""
from __future__ import annotations

import csv
import datetime as dt
import hashlib
import io
import itertools
import json
import math
import re
import sqlite3
import zipfile
from dataclasses import dataclass, field, replace
from pathlib import Path

from ..contracts import periods as P
from .manifest import SourceSpec
from .schedule import ExpectedFile

_INT_RE = re.compile(r"^[+-]?\d+$")
CONTENT_FORMATS = {"csv", "json", "jsonl", "xlsx", "sqlite"}   # others get freshness checks only
# Formats whose values arrive with a native type (number, bool, string). There a string where
# the contract says number is a real type change; CSV is all text, so it is parsed instead.
NATIVE_FORMATS = {"json", "jsonl", "xlsx", "sqlite"}


# --------------------------------------------------------------------- types
def _is_iso(text: str) -> bool:
    try:
        dt.datetime.fromisoformat(text)
        return True
    except ValueError:
        return False


def value_conforms(value, dtype: str, strict: bool = False) -> bool:
    """Does a non-null value fit the declared dtype?

    Default: strings are parsed (right for CSV, where every value is text). ``strict``
    (native-typed formats: JSON/JSONL/XLSX/SQLite): a string is never a number or a bool,
    so ``"16.73"`` in a float column is a type change even though it would parse.
    """
    if strict and isinstance(value, str) and dtype in ("int64", "float64", "bool"):
        return False
    if isinstance(value, str) and dtype != "string":
        v = value.strip()
        if dtype == "int64":
            return bool(_INT_RE.match(v))
        if dtype == "float64":
            if "_" in v:
                return False
            try:
                return math.isfinite(float(v))
            except ValueError:
                return False
        if dtype in ("datetime", "date"):
            return _is_iso(v)
        if dtype == "bool":
            return v.lower() in {"true", "false", "0", "1"}
        return True
    if dtype == "int64":
        return (isinstance(value, int) and not isinstance(value, bool)) or \
               (isinstance(value, float) and value.is_integer())
    if dtype == "float64":
        return isinstance(value, (int, float)) and not isinstance(value, bool) \
            and math.isfinite(value)
    if dtype == "bool":
        return isinstance(value, bool)
    if dtype in ("datetime", "date"):
        return isinstance(value, str) and _is_iso(value)
    return isinstance(value, str)       # "string" and unknown dtypes


# ------------------------------------------------------------------ profile
@dataclass
class FileProfile:
    """What we learned by reading one expected file."""

    slot: ExpectedFile
    status: str = "ok"              # ok | missing | empty | truncated | unreadable
    detail: str = ""
    size: int = 0
    mtime: dt.datetime | None = None
    generated_at: dt.datetime | None = None    # JSON: reader.generated_at_path, if declared
    columns: list = field(default_factory=list)      # under the names the contract declares (by_declared_names)
    delivered: list = field(default_factory=list)    # the column names as the file itself writes them
    records: list = field(default_factory=list, repr=False)
    row_count: int = 0
    null_counts: dict = field(default_factory=dict)
    bad_values: dict = field(default_factory=dict)  # col -> {"bad": n, "non_null": n, "examples": []}
    window: tuple | None = None         # JSON: (start, end) from reader.window_*_path, if declared
    corrupt_lines: list = field(default_factory=list)  # JSONL: 1-based numbers of unparsable lines
    sheet: str | None = None            # XLSX: worksheet actually read
    sheet_names: list = field(default_factory=list)
    header_row: int | None = None       # XLSX: 1-based row the header was found on
    content_hash: str = ""              # sha1 of the records (envelope/bytes ignored)

    @property
    def rel(self) -> str:
        return self.slot.rel

    @property
    def readable(self) -> bool:
        return self.status == "ok"


def _is_null(v, tokens: frozenset) -> bool:
    return v is None or (isinstance(v, str) and v.strip() in tokens)


def _encoding(name: str | None) -> str:
    """utf-8 (the default) also accepts a byte-order mark."""
    import codecs
    enc = codecs.lookup(name or "utf-8").name
    return "utf-8-sig" if enc == "utf-8" else enc


def _others_end_with_a_break(path: Path | None) -> bool:
    """Whether other files beside this one, of the same kind and shape of name, do end with a line break: then
    a last line without one was most likely cut inside its last value."""
    if path is None:
        return False
    shape = re.sub(r"\d+", "#", path.name)
    try:
        beside = sorted(p for p in path.parent.iterdir() if p != path and re.sub(r"\d+", "#", p.name) == shape and p.is_file())
    except OSError:
        return False
    seen = 0
    for p in reversed(beside):
        try:
            with open(p, "rb") as fh:
                fh.seek(0, 2)
                if fh.tell() == 0:
                    continue
                fh.seek(-1, 2)
                if fh.read(1) == b"\n":
                    return True
        except OSError:
            continue
        seen += 1
        if seen == 5:
            break
    return False


def header_names(names) -> list:
    """The names of a file's columns, each one its own (pipeline_agent/columns.py): a column the file gives no
    name is "(no name)", and a name the header repeats is "name (2)" the second time. No two columns of a
    file are read as one."""
    out, seen = [], set()
    for n in names:
        base = str(n) if n is not None and str(n).strip() else "(no name)"
        name, k = base, 1
        while name in seen:
            k += 1
            name = f"{base} ({k})"
        seen.add(name)
        out.append(name)
    return out


# The library stops at a cell of 131,072 characters. The file is in memory by then, so the limit protects nothing, and a
# long text a person wrote would keep every row of its file, and every later file, out of the tables (brief AC2, stage 1).
csv.field_size_limit(2**31 - 1)
LAST_LINE = "pa: the end of the file"               # read after the file's own lines, to see that no quote was left open


def _read_csv(raw: bytes, spec: SourceSpec, path: Path | None = None) -> tuple[list, list, str, str]:
    """Return (columns, records, status, detail) for CSV bytes, per the contract's reader options
    (delimiter, quotechar, encoding, header; without a header the columns are expected_schema's,
    in order)."""
    rd = spec.reader
    enc = _encoding(rd.get("encoding"))
    try:
        text = raw.decode(enc)
    except UnicodeDecodeError as e:
        return [], [], "unreadable", f"not {enc}: {e}"
    try:
        rows = list(csv.reader(itertools.chain(io.StringIO(text, newline=""), [LAST_LINE + "\n"]),
                               delimiter=rd.get("delimiter", ","), quotechar=rd.get("quotechar", '"')))
    except csv.Error as e:                         # a finding about this file, never a check or a load that breaks
        return [], [], "unreadable", f"it cannot be read as rows and cells: {e}"
    if rows.pop() != [LAST_LINE]:                  # the line added last was read as part of a cell
        return (rows or [[]])[0], [], "unreadable" if raw.endswith(b"\n") else "truncated", (
            f"a quote opened in row {max(len(rows), 1)} is never closed: everything after it would be read as one value")
    if rd.get("header", True):
        if not rows:
            return [], [], "empty", "no header"
        header, body = header_names(rows[0]), rows[1:]
    else:
        header, body = list(spec.expected_schema), rows
    ragged = [i for i, r in enumerate(body) if len(r) != len(header)]
    if ragged:
        if ragged == [len(body) - 1] or not raw.endswith(b"\n"):
            return header, [], "truncated", "last record cut mid-row"
        return header, [], "unreadable", f"{len(ragged)} ragged rows"
    other = other_names_in(header, getattr(spec, "aliases", None))
    if not raw.endswith(b"\n") and body and any(
            not value_conforms(v, spec.expected_schema[c]) or (c in spec.formats and not re.match(spec.formats[c], v.strip()))
            for c, v in zip([other.get(h, h) for h in header], body[-1]) if v.strip() and c in spec.expected_schema):
        return header, [], "truncated", "last record cut inside a value"
    if not raw.endswith(b"\n") and _others_end_with_a_break(path):
        return header, [], "truncated", "no line break after the last row, and the other files of this source have one"
    return header, [dict(zip(header, r)) for r in body], "ok", ""


def _at(doc, path: str | None):
    """Value at a dotted key path ('meta.count'); (False, None) if any key is absent."""
    cur = doc
    for k in (path or "").split(".") if path else []:
        if not isinstance(cur, dict) or k not in cur:
            return False, None
        cur = cur[k]
    return True, cur


def _ts(value) -> dt.datetime | None:
    try:
        return dt.datetime.fromisoformat(str(value).strip()).replace(tzinfo=None)
    except (TypeError, ValueError):
        return None


def _read_json(raw: bytes, spec: SourceSpec) -> tuple[list, list, str, str, dict]:
    """A JSON document: the records are the list at reader.records_path (the document itself when
    no path is declared). Optional declared paths: a record count (fewer records than declared =
    truncated), a generation timestamp and a covered window. Returns (cols, records, status,
    detail, meta)."""
    rd = spec.reader
    try:
        doc = json.loads(raw.decode(_encoding(rd.get("encoding"))))
    except (UnicodeDecodeError, json.JSONDecodeError) as e:
        return [], [], "truncated", f"JSON parse error: {e}", {}
    found, records = _at(doc, rd.get("records_path"))
    if not found or not isinstance(records, list):
        where = f"at {rd['records_path']!r}" if rd.get("records_path") else "at the document root"
        return [], [], "unreadable", f"no records list {where}", {}
    if not all(isinstance(r, dict) for r in records):
        return [], [], "unreadable", "non-object records", {}
    meta: dict = {}
    for key in ("record_count", "generated_at", "window_start", "window_end"):
        path = rd.get(f"{key}_path")
        if path:
            ok, v = _at(doc, path)
            if ok:
                meta[key] = v
    declared = meta.get("record_count")
    # Fewer records than the document declares = cut short. MORE than declared is not a
    # truncation (e.g. rows re-delivered/appended): the file stays readable so the content
    # checks (duplicates, ordering, window, ...) can see what is actually in it.
    if isinstance(declared, int) and declared > len(records):
        return [], [], "truncated", f"declared record count {declared} != {len(records)} records", meta
    cols: list = []
    for r in records:
        for k in r:
            if k not in cols:
                cols.append(k)
    return cols, records, "ok", "", meta


def _read_jsonl(raw: bytes, spec: SourceSpec) -> tuple[list, list, str, str, list]:
    """Line-delimited JSON. Unparsable lines are *counted*, not silently skipped."""
    text = raw.decode(_encoding(spec.reader.get("encoding")), errors="replace")
    records, bad, last_bad = [], [], False
    lines = text.split("\n")
    for n, line in enumerate(lines, 1):
        if not line.strip():
            continue
        try:
            obj = json.loads(line)
            if not isinstance(obj, dict):
                raise ValueError("not an object")
            records.append(obj)
            last_bad = False
        except ValueError:
            bad.append(n)
            last_bad = True
    if not records:
        return [], [], "unreadable", f"no parsable JSON lines ({len(bad)} bad)", bad
    if last_bad and not raw.endswith(b"\n"):
        return [], [], "truncated", "last line cut mid-record", bad
    cols: list = []
    seen: set = set()
    for r in records:
        for k in r:
            if k not in seen:
                seen.add(k)
                cols.append(k)
    return cols, records, "ok", "", bad


def _norm_header(v) -> str:
    return re.sub(r"[^a-z0-9]", "", str(v).lower()) if v is not None else ""


def _xl_value(v):
    """Native cell value -> JSON-like value (dates become ISO strings, blanks None)."""
    if isinstance(v, dt.datetime):
        return v.isoformat(timespec="seconds") if v.time() != dt.time.min else v.date().isoformat()
    if isinstance(v, dt.date):
        return v.isoformat()
    if isinstance(v, str) and v == "":
        return None
    return v


def _read_xlsx(path: Path, spec: SourceSpec) -> tuple[dict, str, str]:
    """Open a workbook, pick the worksheet, find the header row *by content*.

    The worksheet is reader.sheet when present, else the first one. The header row is the row in
    the top 30 whose cells match the most expected column names after case/space/punctuation
    folding ("Item Code" == item_code), and at least min(3, number of contract columns) of
    them. Headers that fold to an expected name are renamed to it; anything else keeps its raw
    text. reader.header_row is the *expected* row: a different one is reported by the schema
    family, not refused here.
    """
    import openpyxl
    try:
        wb = openpyxl.load_workbook(path, read_only=True, data_only=True)
    except (zipfile.BadZipFile, OSError, KeyError, ValueError) as e:
        return {}, "unreadable", f"not a readable workbook: {e}"
    info: dict = {"sheet_names": list(wb.sheetnames)}
    try:
        name = spec.sheet if spec.sheet in wb.sheetnames else wb.sheetnames[0]
        info["sheet"] = name
        rows = list(wb[name].iter_rows(values_only=True))
    finally:
        wb.close()
    canon = {_norm_header(c): c for c in spec.expected_schema}
    best, best_i = 0, None
    for i, row in enumerate(rows[:30]):
        hits = sum(_norm_header(c) in canon for c in row if c is not None)
        if hits > best:
            best, best_i = hits, i
    if best_i is None or best < min(3, len(canon)):
        return info, "unreadable", f"header row not found (best match {best} columns)"
    own = [str(c).strip() if c is not None and str(c).strip() else None for c in rows[best_i]]
    known, header = {}, []
    for exact in (True, False):                    # a header that IS a declared name comes before one like it
        for i, c in enumerate(own):
            col = canon.get(_norm_header(c)) if c is not None else None
            if col is not None and col not in known.values() and i not in known and (c == col or not exact):
                known[i] = col
    filled = [any(i < len(r) and r[i] is not None for r in rows[best_i + 1:]) for i in range(len(own))]
    for i, c in enumerate(own):                    # a column without a name is one when it holds something
        header.append(known.get(i) or c or ("(no name)" if filled[i] else None))
    names = iter(header_names([h for h in header if h is not None]))
    header = [next(names) if h is not None else None for h in header]
    cols = [c for c in header if c is not None]
    records = []
    for row in rows[best_i + 1:]:
        rec = {h: _xl_value(v) for h, v in zip(header, row) if h is not None}
        if any(v is not None for v in rec.values()):
            records.append(rec)
    info.update(header_row=best_i + 1, columns=cols, records=records)
    return info, "ok", ""


def _read_sqlite(path: Path, table: str) -> tuple[list, list, str, str]:
    try:
        con = sqlite3.connect(f"file:{path}?mode=ro", uri=True)
        try:
            cur = con.execute(f'SELECT * FROM "{table}"')
            cols = [d[0] for d in cur.description]
            return cols, [dict(zip(cols, r)) for r in cur.fetchall()], "ok", ""
        finally:
            con.close()
    except sqlite3.Error as e:
        return [], [], "unreadable", f"sqlite error: {e}"


def other_names_in(columns, aliases) -> dict:
    """{name in the file: declared name} of the columns this file delivers under a declared other name
    (contract ``aliases``). The declared name wins where the file has it; of several other names, the one
    named first."""
    have, out = set(columns), {}
    for col, names in (aliases or {}).items():
        if col in have:
            continue
        got = next((n for n in ([names] if isinstance(names, str) else names) if n in have and n not in out), None)
        if got is not None:
            out[got] = col
    return out


def by_declared_names(columns: list, records: list, aliases) -> tuple[list, list]:
    """The file's columns and records with every column that came under a declared other name under its
    declared name: what the checks, the row rules and the learning ask for."""
    names = other_names_in(columns, aliases)
    if not names:
        return columns, records
    return ([names.get(c, c) for c in columns],
            [{names.get(k, k): v for k, v in r.items()} for r in records])


def _in_unit(v, times: tuple):
    """A value in the column's own unit: the number it says, times and divided by the two numbers of the contract.
    What is no number stays as it is (it then does not fit its column, which is told)."""
    if v is None or isinstance(v, bool):
        return v
    text = v.strip() if isinstance(v, str) else v
    try:
        x = float(text) * times[0] / times[1]
    except (TypeError, ValueError):
        return v
    if not math.isfinite(x):
        return v
    said = str(int(x)) if x.is_integer() and abs(x) < 1e15 else repr(x)
    return said if isinstance(v, str) else int(x) if x.is_integer() else x


def as_declared(columns: list, records: list, spec) -> tuple[list, list]:
    """A file's columns and records as the contract declares the source: under the declared names (``aliases``),
    in the column's own unit where a file gives another, and with every moment written year first
    (``written_as``, moments.py). What does not fit stays as delivered, and is then found not to fit."""
    from ..moments import read as moment
    came = {c: d for d, c in other_names_in(columns, spec.aliases).items()}
    cols, recs = by_declared_names(columns, records, spec.aliases)
    how = {}
    for c in cols:
        times, patterns = spec.units.get(came.get(c)), spec.written_as.get(c)
        whole = spec.expected_schema.get(c) == "int64"
        if times:
            def one(v, times=times, whole=whole):
                x = _in_unit(v, times)
                if whole and isinstance(x, (str, float)) and x is not v and "." in str(x):       # to the nearest whole number
                    n = float(x)
                    x = type(x)(str(int(math.floor(abs(n) + 0.5)) * (-1 if n < 0 else 1)))
                return x
            how[c] = one
        elif patterns:
            how[c] = lambda v, ps=patterns: (moment(v, ps) or v) if isinstance(v, str) else v
    if not how:
        return cols, recs
    return cols, [{k: how[k](v) if k in how else v for k, v in r.items()} for r in recs]


def as_delivered(p: FileProfile) -> tuple[list, list]:
    """The profile's columns and records under the names the file itself writes: what the raw layer keeps."""
    back = {c: d for c, d in zip(p.columns, p.delivered) if c != d}
    if not back:
        return list(p.columns), list(p.records)
    return list(p.delivered), [{back.get(k, k): v for k, v in r.items()} for r in p.records]


SHAPES_KEPT = 50             # ways of writing kept of the values that do not fit a column's type; beyond it: any text


def say_shape(shapes: set, texts: set, v) -> None:
    """What a value that does not fit its column's type is instead; a text as it is written, with every run of
    digits as one 9, so that "1,163.0" and "2,040.5" are one way of writing."""
    if isinstance(v, bool):
        shapes.add("true and false")
    elif isinstance(v, (dict, list)):
        shapes.add("nested values")
    elif isinstance(v, (int, float)):
        shapes.add("whole numbers" if float(v).is_integer() else "numbers with a fraction")
    else:
        s = str(v).strip()
        if re.fullmatch(r"[+-]?\d+", s):
            shapes.add("whole numbers")
        elif re.fullmatch(r"[+-]?(\d+\.\d*|\.\d+)([eE][+-]?\d+)?", s):
            shapes.add("numbers with a fraction")
        else:
            shapes.add("text")
            if len(texts) <= SHAPES_KEPT:
                texts.add(re.sub(r"\d+", "9", s)[:80])


def without_markers(records: list, missing: dict) -> list:
    """The records with nothing where a text stands for "no value" (contract ``missing_values``)."""
    if not missing or not records:
        return records
    marks = {c: frozenset(v) for c, v in missing.items()}
    return [{k: None if k in marks and isinstance(v, str) and v.strip() in marks[k] else v for k, v in r.items()} for r in records]


def profile_file(slot: ExpectedFile, spec: SourceSpec, null_tokens, as_delivered: bool = False) -> FileProfile:
    """Stat and (for csv/json/sqlite) parse one expected file. The columns are known by the names the contract
    declares, whichever of its declared names the file uses (``as_delivered`` gives the file's own back)."""
    tokens = frozenset(null_tokens)
    p = FileProfile(slot)
    if not slot.path.exists():
        p.status = "missing"
        return p
    st = slot.path.stat()
    p.size, p.mtime = st.st_size, dt.datetime.fromtimestamp(st.st_mtime)
    if st.st_size == 0:
        p.status, p.detail = "empty", "zero bytes"
        return p
    if spec.format not in CONTENT_FORMATS:
        return p                                   # existence/size/mtime only
    meta: dict = {}
    if spec.format == "csv":
        cols, recs, p.status, p.detail = _read_csv(slot.path.read_bytes(), spec, slot.path)
    elif spec.format == "json":
        cols, recs, p.status, p.detail, meta = _read_json(slot.path.read_bytes(), spec)
    elif spec.format == "jsonl":
        cols, recs, p.status, p.detail, p.corrupt_lines = _read_jsonl(slot.path.read_bytes(), spec)
    elif spec.format == "xlsx":
        info, p.status, p.detail = _read_xlsx(slot.path, spec)
        p.sheet, p.sheet_names = info.get("sheet"), info.get("sheet_names", [])
        p.header_row = info.get("header_row")
        cols, recs = info.get("columns", []), info.get("records", [])
    else:
        cols, recs, p.status, p.detail = _read_sqlite(slot.path, slot.table)
    p.generated_at = _ts(meta["generated_at"]) if "generated_at" in meta else None
    lo, hi = _ts(meta.get("window_start")), _ts(meta.get("window_end"))
    p.window = (lo, hi) if lo and hi else None
    if p.status != "ok":
        return p
    if spec.parts:                                 # what the path says about its rows is a column of them
        per, _ = P.place(spec, slot.rel.split("#", 1)[0])
        said = {k: v for k, v in (per.parts if per else ()) if k not in cols}
        cols, recs = [*cols, *said], [{**r, **said} for r in recs] if said else recs
    p.delivered = list(cols)
    if as_delivered:                               # for the raw layer: nothing but the names is touched
        cols, recs = by_declared_names(cols, recs, spec.aliases)
    else:
        cols, recs = as_declared(cols, recs, spec)
    p.content_hash = hashlib.sha1(
        json.dumps(recs, sort_keys=True, default=str).encode()).hexdigest() if recs else ""
    kept, recs = recs, without_markers(recs, spec.missing_values)
    if as_delivered and (spec.units or spec.written_as):         # judged as declared, kept as delivered
        recs = without_markers(as_declared(p.delivered, [dict(zip(p.delivered, (r.get(c) for c in cols))) for r in recs], spec)[1],
                               spec.missing_values)
    p.columns, p.records, p.row_count = cols, kept if as_delivered else recs, len(recs)
    strict, cells = spec.format in NATIVE_FORMATS, spec.format == "xlsx"
    every = tokens
    for col in cols:
        vals = [r.get(col) for r in recs]
        tokens = every - set(spec.read_as_values.get(col, ())) if spec.read_as_values else every
        p.null_counts[col] = sum(_is_null(v, tokens) for v in vals)
        dtype = spec.expected_schema.get(col)
        if dtype is None:
            continue
        rx = re.compile(spec.formats[col]) if col in spec.formats else None
        bad, examples, non_null, shapes, texts, nested = 0, [], 0, set(), set(), 0
        for v in vals:
            if _is_null(v, tokens):
                continue
            non_null += 1
            nested += isinstance(v, (dict, list))
            if cells and dtype == "string" and isinstance(v, (int, float)) and not isinstance(v, bool):
                v = str(int(v)) if float(v).is_integer() else repr(v)     # a number typed into a text column's cell
            ok = value_conforms(v, dtype, strict) and (rx is None or not isinstance(v, str)
                                               or rx.match(v.strip()) is not None)
            if not ok:
                bad += 1
                say_shape(shapes, texts, v)
                if len(examples) < 3 and repr(v)[:40] not in examples:
                    examples.append(repr(v)[:40])
        p.bad_values[col] = {"bad": bad, "non_null": non_null, "examples": examples, "shapes": sorted(shapes), "nested": nested,
                             "texts": sorted(texts) if len(texts) <= SHAPES_KEPT else None}
    return p


def cached_profile(slot: ExpectedFile, spec: SourceSpec, null_tokens, cache: dict,
                   keep: int = 200) -> FileProfile:
    """profile_file with a small FIFO cache keyed by path+mtime+size (stale/referential re-read
    yesterday's and last-hour's files; this avoids parsing each file several times)."""
    try:
        st = slot.path.stat()
        key = (spec.fingerprint, str(slot.path), st.st_mtime_ns, st.st_size)
    except OSError:
        return profile_file(slot, spec, null_tokens)
    if key not in cache:
        while len(cache) >= keep:
            cache.pop(next(iter(cache)))
        cache[key] = profile_file(slot, spec, null_tokens)
    p = cache[key]
    # whoever read it first may have asked with other due times or another name: the answer is about THIS slot
    return p if p.slot == slot else replace(p, slot=slot)
