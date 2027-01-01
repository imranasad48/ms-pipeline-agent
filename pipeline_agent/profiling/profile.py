"""`pa profile`: a deterministic profile of selected sources, the factual input of generation.

For each source (a catalog key: a file group like ``folder/name_*.csv`` or a SQLite table
``folder/app.db#table``, or the id of a source a contract declares) the profile states what the
files show, never a guess presented as fact:

  files      how many, first and last, how the names vary (the v2 ``path_pattern`` with date tokens)
  periods    granularity, first/last period, missing periods, gaps, the cadence they suggest;
             for weekly files the weekday they arrive on
  arrival    hours between the period's start (weekly: the arrival day's midnight) and each file's
             modification time: min / median / p95 / max
  reader     the reader options the files need (delimiter, header, records path and the scalar
             paths of a JSON envelope, worksheet and header row of a workbook, table)
  structure  a JSON document's outline
  columns    observed type (and how many values conform to it), null rate, distinct values,
             examples, min/max, share of files that have the column, ordering of time columns
  keys       single columns (and pairs) unique within each date's data (every file of one date
             together: the unit the duplicates check uses, so hourly pages of one day count as one);
             also whether unique across all sampled files
  delivery   how much of each file repeats the previous file (snapshot vs new records)
  closed sets, series   low-cardinality text columns; entity + time + value readings
  declared   contracts that already read this source (id, and its declaration: a source that
             exists is referenced as `{shared: id}`, never declared again)
  references columns whose values are contained in a key column of another profiled source or of
             a contracted source, with the containment share (a source's own single-column keys
             are never listed: they name its own records)

Files are read with the SAME readers detection and the runtime use (detection/readers.py), with
reader options inferred here. Up to ``max_files`` files per source are parsed (first, last and
evenly spaced between, always the same ones; for files with an hour in their name, every file of
``HOURLY_DAYS`` whole days instead); every file is listed and stat'ed. Restricted file
names are skipped by name and never opened.
"""
from __future__ import annotations

import csv
import datetime as dt
import io
import json
import math
import re
import statistics
from collections import Counter
from pathlib import Path

import yaml

from ..contracts import shared as SH

from .. import moments as MO
from ..contracts import periods as P
from ..workspace import is_restricted
from .catalog import _matcher, build_catalog, manifest_patterns

MAX_FILES = 24
HOURLY_DAYS = 3          # hourly sources: sample whole days, so keys are measured per date as detection does
MAX_PARENT_FILES = 400
CLOSED_SET_MAX = 30
NEAR_UNIQUE_SHARE = 0.9          # distinct / non-null within a file: the column names records, not categories
NEAR_UNIQUE_MIN_VALUES = 10      # ... judged only on files with at least this many values
FORMAT_BY_EXT = {".csv": "csv", ".tsv": "csv", ".txt": "csv", ".json": "json", ".jsonl": "jsonl",
                 ".ndjson": "jsonl", ".xlsx": "xlsx", ".db": "sqlite", ".sqlite": "sqlite",
                 ".sqlite3": "sqlite"}
DELIMS = [",", ";", "\t", "|"]
_INT = re.compile(r"^[+-]?(0|[1-9]\d*)$")
_FLOAT = re.compile(r"^[+-]?(\d+\.\d*|\.\d+|\d+)([eE][+-]?\d+)?$")
_DATE = re.compile(r"^\d{4}-\d{2}-\d{2}$")
_DATETIME = re.compile(r"^\d{4}-\d{2}-\d{2}[T ]\d{2}:\d{2}")


# ------------------------------------------------------------------ helpers
def _tokens() -> frozenset:
    from ..detection.config import load_config
    return frozenset(load_config(workspace=False)["nulls"]["null_tokens"])


def _null(v, tokens) -> bool:
    return v is None or (isinstance(v, float) and math.isnan(v)) or (isinstance(v, str) and v.strip() in tokens)


def _sample(items: list, n: int) -> list:
    if len(items) <= n:
        return list(items)
    step = (len(items) - 1) / (n - 1)
    return [items[round(i * step)] for i in range(n)]


def _sample_files(rels: list, pers: dict, n: int) -> list:
    """The files to parse. Files named by hour are sampled as whole days (every file of a date), so a
    key repeated across one day's pages is seen as detection sees it."""
    if any(p is not None and p.hour is not None for p in pers.values()):
        days = sorted({pers[r].day for r in rels if pers.get(r) is not None and pers[r].day is not None})
        pick = set(_sample(days, HOURLY_DAYS))
        return [r for r in rels if pers.get(r) is not None and pers[r].day in pick]
    return _sample(rels, n)


def _date_group(rel: str, pers: dict):
    """One date's data: the files of one calendar date share a group (otherwise each file alone)."""
    per = pers.get(rel)
    return per.day if per is not None and per.day is not None else rel


def _q(vals: list, q: float):
    if not vals:
        return None
    s = sorted(vals)
    return s[min(len(s) - 1, int(math.ceil(q * len(s))) - 1 if q > 0 else 0)]


def _num(x):
    return round(x, 3) if isinstance(x, float) else x


def _spec(fmt: str, pattern: str, schema: dict, reader: dict, parts: dict | None = None):
    from ..detection.manifest import SourceSpec
    dated = bool(P.tokens_of(P.relative(pattern)))
    return SourceSpec(source_id="probe", format=fmt, path_pattern=pattern,
                      expected_schema={**schema, **{p: "string" for p in parts or {}}}, reader=dict(reader),
                      parts={k: tuple(v) for k, v in (parts or {}).items()},
                      cadence="irregular" if dated else "static", period="filename" if dated else "none")


def _read(spec, root: Path, rel: str, tokens):
    from ..detection.readers import profile_file
    from ..detection.schedule import _slot
    return profile_file(_slot(spec, root, rel, None, None), spec, tokens)


def _stat_local(path: Path) -> dt.datetime:
    return dt.datetime.fromtimestamp(path.stat().st_mtime)


def _period_start(per) -> dt.datetime | None:
    if per is None:
        return None
    if per.day is not None:
        return dt.datetime.combine(per.day, dt.time(per.hour or 0))
    if per.iso_week:
        return dt.datetime.combine(dt.date.fromisocalendar(per.iso_week[0], per.iso_week[1], 1), dt.time.min)
    return None


def _label(per) -> str | None:
    from ..runtime.sources import period_label
    return period_label(per)


# ------------------------------------------------------------------ type inference
def infer_type(values: list, native: bool) -> tuple[str, float, str | None]:
    """(type, share of values conforming to it, a note). The most specific type every value fits;
    if none but text fits all, the best partial fit is noted."""
    vals = [v for v in values]
    if not vals:
        return "string", 1.0, "no non-null values"
    counts = {"bool": 0, "int64": 0, "float64": 0, "date": 0, "datetime": 0}
    leading_zero = False
    for v in vals:
        if native and isinstance(v, bool):
            counts["bool"] += 1
            continue
        if native and isinstance(v, int):
            counts["int64"] += 1
            counts["float64"] += 1
            continue
        if native and isinstance(v, float):
            counts["float64"] += 1
            continue
        s = str(v).strip()
        if not native or isinstance(v, str):
            if s.lower() in ("true", "false"):
                counts["bool"] += 1
            if _INT.match(s):
                counts["int64"] += not native
                counts["float64"] += not native
            elif re.match(r"^[+-]?0\d+$", s):
                leading_zero = True
            elif _FLOAT.match(s):
                counts["float64"] += not native
            if _DATE.match(s):
                try:
                    dt.date.fromisoformat(s)
                    counts["date"] += 1
                    counts["datetime"] += 1
                except ValueError:
                    pass
            elif _DATETIME.match(s):
                try:
                    dt.datetime.fromisoformat(s)
                    counts["datetime"] += 1
                except ValueError:
                    pass
    n = len(vals)
    for t in ("bool", "int64", "float64", "date", "datetime"):
        if counts[t] == n and not (leading_zero and t in ("int64", "float64")):
            return t, 1.0, None
    best = max(("int64", "float64", "date", "datetime", "bool"), key=lambda t: counts[t])
    note = None
    if leading_zero:
        note = "digits with leading zeros: keep as text"
    elif counts[best]:
        note = f"{counts[best]}/{n} values fit {best}; the rest do not"
    return "string", 1.0, note


def kind_of(values: list, native: bool) -> tuple[str, float, str | None, str | None]:
    """``infer_type``, and for a column of text that is a date written another way than year first: its type and how it
    is written. Where no value says which number is the day, it stays text and the note says so."""
    typ, share, note = infer_type(values, native)
    if typ != "string" or not values or not all(isinstance(v, str) for v in values):
        return typ, share, note, None
    got = MO.written(values)
    if not got:
        return typ, share, note, None
    if got["either"]:
        return typ, share, (f"dates written {got['pattern']} or {got['either'][0]}: no value says which number is the day, so it is "
                            "text until a person says it"), None
    return "datetime" if got["clock"] else "date", 1.0, None, got["pattern"]


# ------------------------------------------------------------------ reader options
def missing_marks(values: list, native: bool) -> list:
    """The texts that stand for "no value" in a column whose other values are all numbers, or all dates (roles.py)."""
    from .. import roles as RO
    from ..detection.config import load_config
    words = load_config(workspace=False)["nulls"]["missing_words"]
    for kinds in (("int64", "float64"), ("date", "datetime")):
        got = RO.markers(values, lambda v, kinds=kinds: infer_type([v], native)[0] in kinds, words)
        if got and infer_type([v for v in values if not (isinstance(v, str) and v.strip() in got)], native)[0] in kinds:
            return got
    return []


def _shape(v: str) -> str:
    return re.sub(r"[^\W\d_]", "a", re.sub(r"\d", "9", v))


def same_words(texts: dict, marks) -> dict:
    """{text column: [words]}: the words that stand for "no value" in the numbers and dates of a source (``marks``) stand
    for it in its columns of text as well (brief AC2, stage 2). ``texts`` is {column: its different values}. Not where
    the word is written like most of the column's other values: there it may be one of them, and the books on values
    tell the owner nothing was read into it."""
    out = {}
    for c, values in texts.items():
        have = {v.strip() for v in values if isinstance(v, str)}
        got = sorted(have & set(marks))
        others = [_shape(v) for v in have - set(got)]
        got = [w for w in got if 2 * sum(s == _shape(w) for s in others) < len(others)]
        if got:
            out[c] = got
    return out


def _csv_options(raw: bytes) -> tuple[dict, str | None]:
    note = None
    if raw.startswith(b"\xef\xbb\xbf"):
        note = "UTF-8 with a byte-order mark (the reader accepts it)"
    try:
        text = raw.decode("utf-8-sig")
        enc = None
    except UnicodeDecodeError:
        text = raw.decode("latin-1")
        enc = "latin-1"
        note = "not UTF-8: decodes as latin-1"
    first = text.split("\n", 1)[0]
    delim = max(DELIMS, key=lambda d: (first.count(d), -DELIMS.index(d)))
    if first.count(delim) == 0:
        delim = ","
    rows = list(csv.reader(io.StringIO(text[:20000]), delimiter=delim))
    opts = {} if delim == "," else {"delimiter": delim}
    if enc:
        opts["encoding"] = enc
    if rows and rows[0] and all(_INT.match(c.strip()) or _FLOAT.match(c.strip()) or _DATE.match(c.strip())
                                for c in rows[0] if c.strip()):
        opts["header"] = False
    return opts, note


def _record_lists(doc, path="", depth=0, out=None):
    out = [] if out is None else out
    if isinstance(doc, list) and doc and all(isinstance(x, dict) for x in doc):
        out.append((path, len(doc)))
    if isinstance(doc, dict) and depth < 4:
        for k, v in doc.items():
            _record_lists(v, f"{path}.{k}" if path else str(k), depth + 1, out)
    return out


def _scalars(doc, skip: str | None, path="", depth=0, out=None):
    out = {} if out is None else out
    if isinstance(doc, dict) and depth < 4:
        for k, v in doc.items():
            p = f"{path}.{k}" if path else str(k)
            if p == skip:
                continue
            if isinstance(v, (dict,)):
                _scalars(v, skip, p, depth + 1, out)
            elif not isinstance(v, list):
                out[p] = v
    return out


def _outline(doc, depth=0, max_keys=25):
    if isinstance(doc, dict):
        if depth >= 3:
            return "{...}"
        return {k: _outline(v, depth + 1) for k, v in list(doc.items())[:max_keys]}
    if isinstance(doc, list):
        if not doc:
            return "[] (empty list)"
        inner = _outline(doc[0], depth + 1)
        return [inner, f"... {len(doc)} items"] if len(doc) > 1 else [inner]
    if isinstance(doc, str):
        return "str"
    if isinstance(doc, bool):
        return "bool"
    if isinstance(doc, int):
        return "int"
    if isinstance(doc, float):
        return "float"
    return "null" if doc is None else type(doc).__name__


def _json_options(root: Path, rels: list, pers: dict) -> tuple[dict, dict]:
    """Records path and envelope paths that hold in every sampled document."""
    lists, docs = {}, []
    for rel in rels:
        try:
            doc = json.loads((root / rel).read_bytes().decode("utf-8-sig"))
        except (ValueError, OSError):
            continue
        docs.append((rel, doc))
        for path, n in _record_lists(doc):
            lists.setdefault(path, []).append(n)
    if not docs:
        return {}, {"note": "no sampled document parses as JSON"}
    best = max(lists, key=lambda p: (len(lists[p]), sum(lists[p]), -len(p))) if lists else None
    if best is None:
        # all sampled documents may hold an empty list: pick a list path present in all
        for rel, doc in docs:
            if isinstance(doc, dict):
                for k, v in doc.items():
                    if isinstance(v, list):
                        best = k
                        break
            if best:
                break
    opts = {"records_path": best} if best else {}
    info = {"outline": _outline(docs[-1][1]), "records_path": best or "(the document is the list)"}
    scal: dict = {}
    for rel, doc in docs:
        _, recs = _at(doc, best)
        for p, v in _scalars(doc, best).items():
            scal.setdefault(p, []).append((rel, v, len(recs) if isinstance(recs, list) else None))
    envelope = []
    for p, obs in sorted(scal.items()):
        if len(obs) != len(docs):
            continue
        vals = [v for _, v, _ in obs]
        kind = "text"
        rel_to_period = None
        if all(isinstance(v, int) and not isinstance(v, bool) for v in vals):
            kind = "integer"
            if all(v == n for _, v, n in obs if n is not None):
                kind = "integer equal to the number of records in every sampled document"
        elif all(isinstance(v, str) and _DATETIME.match(v) for v in vals):
            kind = "ISO timestamp"
            rel_to_period = _relation_to_period(obs, pers)
        distinct = len({json.dumps(v, default=str) for v in vals})
        envelope.append({"path": p, "kind": kind, "distinct_values": distinct,
                         "example": vals[-1] if not isinstance(vals[-1], str) else vals[-1][:60],
                         **({"relative_to_period": rel_to_period} if rel_to_period else {})})
    info["envelope"] = envelope
    return opts, info


def _relation_to_period(obs, pers: dict) -> str | None:
    """How an envelope timestamp relates to the file's period start, in hours (min..max)."""
    diffs = []
    for rel, v, _ in obs:
        start = _period_start(pers.get(rel))
        if start is None:
            return None
        try:
            t = dt.datetime.fromisoformat(v).replace(tzinfo=None)
        except ValueError:
            return None
        diffs.append((t - start).total_seconds() / 3600)
    if not diffs:
        return None
    lo, hi = min(diffs), max(diffs)
    return f"{_num(lo)}h after the period start" if lo == hi else f"{_num(lo)}..{_num(hi)}h after the period start"


def _at(doc, path):
    cur = doc
    for k in (path or "").split(".") if path else []:
        if not isinstance(cur, dict) or k not in cur:
            return False, None
        cur = cur[k]
    return True, cur


def _xlsx_options(root: Path, rels: list) -> tuple[dict, dict, dict]:
    """Worksheet and header row per sampled workbook; returns (opts, info, rel -> header names)."""
    import openpyxl
    sheets, headers, per_file = {}, {}, {}
    for rel in rels:
        try:
            wb = openpyxl.load_workbook(root / rel, read_only=True, data_only=True)
        except Exception:                              # noqa: BLE001 (an unreadable workbook is reported)
            continue
        try:
            names = list(wb.sheetnames)
            best = None
            for name in names:
                rows = list(wb[name].iter_rows(values_only=True, max_row=400))
                hdr = None
                for i, row in enumerate(rows[:30]):
                    cells = [c for c in row if c not in (None, "")]
                    nxt = [c for c in (rows[i + 1] if i + 1 < len(rows) else ()) if c not in (None, "")]
                    if len(cells) >= 2 and all(isinstance(c, str) for c in cells) and len(nxt) >= 2:
                        hdr = (i + 1, [str(c).strip() for c in row if c not in (None, "")])
                        break
                data_rows = len(rows) - (hdr[0] if hdr else 0)
                if hdr and (best is None or data_rows > best[2]):
                    best = (name, hdr, data_rows)
            if best:
                sheets[best[0]] = sheets.get(best[0], 0) + 1
                headers[best[1][0]] = headers.get(best[1][0], 0) + 1
                per_file[rel] = (best[0], best[1][0], best[1][1], names)
        finally:
            wb.close()
    if not per_file:
        return {}, {"note": "no worksheet with a header row found in the sampled workbooks"}, {}
    sheet = max(sheets, key=lambda s: (sheets[s], s))
    hrow = max(headers, key=lambda h: (headers[h], -h))
    opts = {"sheet": sheet}
    if hrow != 1:
        opts["header_row"] = hrow
    info = {"worksheet_with_data": {s: f"{n} of {len(per_file)} sampled files" for s, n in sorted(sheets.items())},
            "header_row": {str(h): f"{n} of {len(per_file)} sampled files" for h, n in sorted(headers.items())},
            "sheet_names_seen": sorted({n for v in per_file.values() for n in v[3]})}
    return opts, info, {rel: v[2] for rel, v in per_file.items()}


def _snake(name: str) -> str:
    return re.sub(r"[^a-z0-9]+", "_", str(name).lower()).strip("_")


# ------------------------------------------------------------------ one source
def _contracts(contracts_dir: Path | None) -> list:
    out = []
    for p in sorted(Path(contracts_dir).glob("*.yaml")) if contracts_dir and Path(contracts_dir).is_dir() else []:
        try:
            raw = SH.load(p)
        except (OSError, yaml.YAMLError):
            continue
        if isinstance(raw, dict) and isinstance(raw.get("sources"), list):
            out.append(raw)
    return out


def _declared_in(entry: dict, contracts: list, exclude_pipeline: str | None) -> list:
    out = []
    for raw in contracts:
        pid = raw.get("pipeline_id")
        for s in raw.get("sources") or []:
            if not isinstance(s, dict):
                continue
            pat = P.relative(str(s.get("path_pattern") or ""))
            table = (s.get("reader") or {}).get("table") if isinstance(s.get("reader"), dict) else None
            if table:
                pat = f"{pat}#{table}"
            match = _matcher(pat)
            if pat == entry["key"] or any(match(f) for f in entry["files"]) or ("#" in pat and match(entry["key"])):
                rec = {"pipeline_id": pid, "source_id": s.get("id")}
                if pid != exclude_pipeline:
                    rec["declaration"] = {k: v for k, v in s.items() if k != "observed"}
                out.append(rec)
    return out


def profile_entry(entry: dict, data_root: Path, restricted=(), max_files: int = MAX_FILES,
                  tokens=None) -> dict:
    """Profile one catalog entry (build_catalog's dict)."""
    tokens = _tokens() if tokens is None else tokens
    root = Path(data_root)
    out: dict = {"key": entry["key"], "kind": entry["kind"]}
    if entry["kind"] == "table":
        fmt, rels = "sqlite", [entry["file"]]
        pattern = "${DATA_ROOT}/" + entry["file"]
    else:
        fmt = FORMAT_BY_EXT.get(Path(entry["name"]).suffix.lower(), "other")
        rels = sorted(entry["files"])
        pattern = entry["path_pattern"]
    out["format"] = fmt
    rels = [r for r in rels if not is_restricted(r, restricted)]
    pers = {}
    if P.tokens_of(P.relative(pattern)):
        rx = P.compile_pattern(pattern)
        pers = {r: P.parse(pattern, r, rx) for r in rels}
    out["files"] = {"count": len(rels), "first": rels[0] if rels else None, "last": rels[-1] if rels else None,
                    "path_pattern": pattern + (f"  (reader.table: {entry['name']})" if fmt == "sqlite" else ""),
                    "names": ("one undated file" if len(rels) == 1 and not pers else
                              "names differ only by the period, written as " + P.relative(pattern)
                              if pers else f"{len(rels)} files with no date in their names")}
    if entry.get("parts"):                               # one folder per value: the folder's name is a column
        out["parts"] = {k: list(v) for k, v in entry["parts"].items()}
        out["files"]["names"] += "; the folders have the same columns and differ by " + ", ".join(
            f"{{{k}}} ({len(v)} values)" for k, v in entry["parts"].items())
    if pers:
        out["periods"] = _periods(rels, pers)
        out["arrival"] = _arrival(root, rels, pers, out["periods"])
    if fmt == "other":
        out["note"] = "format not readable by the readers (csv, jsonl, json, xlsx, sqlite)"
        return out
    sample = _sample_files(rels, pers, max_files)
    reader, info, xl_headers = {}, {}, {}
    if fmt == "csv":
        reader, note = _csv_options((root / sample[0]).read_bytes()[:65536])
        if note:
            info["note"] = note
    elif fmt == "json":
        reader, info = _json_options(root, sample, pers)
    elif fmt == "xlsx":
        reader, info, xl_headers = _xlsx_options(root, sample)
    elif fmt == "sqlite":
        reader = {"table": entry["name"]}
    out["reader"] = {"suggested_options": reader, **info}
    # columns: read every sampled file with the shared reader
    schema = {}
    if fmt == "csv" and reader.get("header") is False:
        first = (root / sample[0]).read_text(errors="replace").split("\n", 1)[0]
        schema = {f"column_{i + 1}": "string" for i in range(len(first.split(reader.get("delimiter", ","))))}
    elif fmt == "xlsx":
        names = []
        for hdr in xl_headers.values():
            for c in hdr:
                if c not in names:
                    names.append(c)
        schema = {c: "string" for c in names}
    probe = _spec(fmt, pattern if fmt != "sqlite" else "${DATA_ROOT}/" + entry["file"], schema, reader, entry.get("parts"))
    files, statuses = [], {}
    for rel in sample:
        p = _read(probe, root, rel, tokens)
        statuses[p.status] = statuses.get(p.status, 0) + 1
        files.append((rel, p))
    out["reader"]["sampled_files"] = len(sample)
    out["reader"]["read_status"] = statuses
    ok = [(rel, p) for rel, p in files if p.status == "ok"]
    rows = [p.row_count for _, p in ok]
    out["rows"] = {"per_file": {"min": min(rows), "median": _num(statistics.median(rows)), "max": max(rows)} if rows else None,
                   "sampled_total": sum(rows),
                   "estimated_total": round(statistics.mean(rows) * len(rels)) if rows else 0}
    if fmt == "xlsx":
        out["rows"]["note"] = "header names are the workbook's text; the reader matches them to contract names " \
                              "ignoring case, spaces and punctuation (e.g. " \
                              + ", ".join(f"'{c}' -> {_snake(c)}" for c in list(schema)[:3]) + ")"
    out["columns"], keys = _columns(ok, pers, fmt in ("json", "jsonl", "xlsx", "sqlite"), tokens)
    out["candidate_keys"] = keys
    out["closed_set_candidates"] = [c["name"] for c in out["columns"]
                                    if c["type"] == "string" and 2 <= c["distinct"] <= CLOSED_SET_MAX
                                    and c["non_null"] >= 5 * c["distinct"]]
    from ..columns import stored                             # what a dbt model calls a column whose name is no identifier
    other = {c: n for c, n in stored({"expected_schema": {(_snake(c["name"]) if fmt == "xlsx" else c["name"]): c["type"]
                                                          for c in out["columns"]}}).items() if c != n}
    if other:
        out["stored_names"] = other
    _identifiers(out)
    out["series_candidates"] = _series(ok, out["columns"])
    if pers and len(rels) > 1:
        out["delivery"] = _delivery(root, rels, pers, probe, tokens, keys)
    return out


def _identifiers(prof: dict) -> None:
    """`identifier_columns`: columns that name records or entities (a single-column key, a column
    whose values are nearly all distinct within a file, a column contained in another source's
    key). New identifiers appear all the time, so such a column is never a closed-set candidate."""
    why: dict = {}
    names = {c["name"] for c in prof.get("columns") or [] if c["type"] in ("string", "int64")}
    for k in prof.get("candidate_keys") or []:
        if len(k["columns"]) == 1 and k["columns"][0] in names:
            why.setdefault(k["columns"][0], "key: unique within each file")
    for c in prof.get("columns") or []:
        if c.get("near_unique_within_file"):
            why.setdefault(c["name"], "near-unique: " + c["near_unique_within_file"])
    for r in prof.get("references") or []:
        if r.get("parent_column_unique_within_each_file"):
            why.setdefault(r["column"], f"reference child: contained in {r['parent']}.{r['parent_column']}")
    order = [c["name"] for c in prof.get("columns") or []]
    prof["identifier_columns"] = [{"column": c, "why": why[c]} for c in order if c in why]
    from .. import roles as RO
    for rec in prof["columns"]:
        # a number inside another source's numbers is a hint and no more: small numbers fall inside each other by chance
        if rec["type"] == "int64" and rec.get("role") == RO.MEASUREMENT and not why.get(rec["name"], "reference").startswith("reference"):
            rec["role"], rec["role_why"] = RO.IDENTIFIER, "almost no value comes twice in a file"
    if "closed_set_candidates" in prof:
        prof["closed_set_candidates"] = [c for c in prof["closed_set_candidates"] if c not in why]


def _periods(rels: list, pers: dict) -> dict:
    labels = sorted({_label(p) for p in pers.values() if p is not None})
    kinds = {("hour" if p.hour is not None else p.span or "day" if p.day is not None else "week")
             for p in pers.values() if p is not None}
    gran = next((k for k in P.FINEST if k in kinds), "week")
    out: dict = {"granularity": gran, "first": labels[0] if labels else None,
                 "last": labels[-1] if labels else None, "distinct_periods": len(labels)}
    firsts = {P.first_day(p) for p in pers.values() if p is not None} - {None}
    out["most_in"] = {s: max(Counter(P.begins(d, s) for d in firsts).values(), default=0) for s in P.MONTHS}
    if gran in P.MONTHS:
        at = sorted(firsts)
        months = (at[-1].year - at[0].year) * 12 + at[-1].month - at[0].month
        span = months // P.MONTHS[gran] + 1
        out[f"{gran}s_spanned"], out[f"missing_{gran}s"] = span, span - len(at)
        cad = P.GRANULARITY_CADENCE[gran]
        out["suggests"] = (f"{cad} (one file for every {gran} of the span)" if span == len(at) else
                           f"{cad} with missing {gran}s" if span - len(at) < len(at) else f"irregular ({gran}s without a file)")
    elif gran == "day":
        days = sorted({p.day for p in pers.values() if p})
        span = (days[-1] - days[0]).days + 1
        gaps = [(b - a).days for a, b in zip(days, days[1:])]
        wd = {d.weekday() for d in days}
        out["weekdays"] = [['Monday', 'Tuesday', 'Wednesday', 'Thursday', 'Friday', 'Saturday', 'Sunday'][w] for w in sorted(wd)]
        out["calendar_days_spanned"] = span
        out["missing_days"] = span - len(days)
        out["gap_days"] = {"min": min(gaps), "median": _num(statistics.median(gaps)), "max": max(gaps)} if gaps else None
        if len(wd) == 1 and len(days) > 2 and all(g % 7 == 0 for g in gaps):
            out["suggests"] = f"weekly, named by its date, every {['Monday','Tuesday','Wednesday','Thursday','Friday','Saturday','Sunday'][wd.pop()]}"
        elif span == len(days):
            out["suggests"] = "daily (one file for every day of the span)"
        else:
            out["suggests"] = "irregular (days without a file)" if gaps else "a single day"
            if said := _long_rhythm(gaps):
                out["suggests"], out["rhythm"] = f"irregular ({said}: one file for every {P.SPAN[said]}, named by a day)", said
    elif gran == "hour":
        hours = sorted({_period_start(p) for p in pers.values() if p})
        span = int((hours[-1] - hours[0]).total_seconds() // 3600) + 1
        out["hours_spanned"] = span
        out["missing_hours"] = span - len(hours)
        out["suggests"] = "hourly (one file for every hour of the span)" if span == len(hours) else "hourly with missing hours"
    else:
        weeks = sorted({p.iso_week for p in pers.values() if p and p.iso_week})
        mondays = [dt.date.fromisocalendar(y, w, 1) for y, w in weeks]
        span = (mondays[-1] - mondays[0]).days // 7 + 1 if mondays else 0
        out["weeks_spanned"] = span
        out["missing_weeks"] = span - len(weeks)
        out["suggests"] = "weekly (one file per ISO week)" if span == len(weeks) else "weekly with missing weeks"
    return out


def _long_rhythm(gaps: list) -> str | None:
    """Files named by a day that are a month, a quarter or a year apart each time (three gaps at least)."""
    near = {"monthly": (28, 31), "quarterly": (89, 92), "yearly": (365, 366)}
    return next((c for c, (lo, hi) in near.items() if len(gaps) >= 3 and all(lo <= g <= hi for g in gaps)), None)


def _arrival(root: Path, rels: list, pers: dict, periods: dict) -> dict:
    hours, weekdays = [], {}
    for rel in rels:
        per = pers.get(rel)
        start = _period_start(per)
        if start is None:
            continue
        mt = _stat_local(root / rel)
        if per.iso_week and per.day is None or periods.get("suggests", "").startswith("weekly"):
            weekdays[mt.weekday()] = weekdays.get(mt.weekday(), 0) + 1
            ref = dt.datetime.combine(mt.date(), dt.time.min)
        else:
            ref = start
        hours.append((mt - ref).total_seconds() / 3600)
    if not hours:
        return {}
    out = {"hours_after": {"min": _num(min(hours)), "median": _num(statistics.median(hours)),
                           "p95": _num(_q(hours, 0.95)), "max": _num(max(hours))},
           "measured_from": "the midnight of the day each file arrived (weekly)" if weekdays else "the start of each file's period",
           "files": len(hours)}
    if weekdays:
        names = ['Monday', 'Tuesday', 'Wednesday', 'Thursday', 'Friday', 'Saturday', 'Sunday']
        out["arrival_weekday"] = {names[d]: n for d, n in sorted(weekdays.items())}
    return out


def _columns(ok: list, pers: dict, native: bool, tokens) -> tuple[list, list]:
    ok = [(rel, p) for rel, p in ok if p.row_count]        # a file with no records shows no columns
    order, present = [], {}
    for _, p in ok:
        for c in p.columns:
            if c not in present:
                order.append(c)
            present[c] = present.get(c, 0) + 1
    from .. import roles as RO
    from ..detection.config import load_config
    cfg = load_config(workspace=False)
    cols, n_files, words = [], len(ok), set()
    unique_within, unique_across = [], []
    for c in order:
        vals, nulls, total, by_file = [], 0, 0, []
        per_date_unique, sorted_files, files_with = True, 0, 0
        within, within_n = 0, 0
        nu_distinct, nu_values = 0, 0
        seen_by_date: dict = {}
        for rel, p in ok:
            if c not in p.columns:
                continue
            fv = [r.get(c) for r in p.records]
            total += len(fv)
            nn = [v for v in fv if not _null(v, tokens)]
            nulls += len(fv) - len(nn)
            vals += nn
            by_file.append(nn)
            if len(nn) >= NEAR_UNIQUE_MIN_VALUES:
                nu_distinct += len({json.dumps(v, default=str) for v in nn})
                nu_values += len(nn)
            seen = seen_by_date.setdefault(_date_group(rel, pers), set())
            for v in nn:
                k = json.dumps(v, default=str)
                if k in seen:
                    per_date_unique = False
                seen.add(k)
            if len(nn) != len(fv):
                per_date_unique = False
        typ, share, note, how = kind_of(vals, native)
        marks = missing_marks(vals, native) if typ == "string" else []
        if marks:                                      # numbers or dates, with a text that stands for "no value"
            kept = [v for v in vals if not (isinstance(v, str) and v.strip() in marks)]
            nulls += len(vals) - len(kept)
            vals = kept
            typ, share, note, how = kind_of(vals, native)
        distinct = len({json.dumps(v, default=str) for v in vals})
        rec = {"name": c, "type": typ, "null_rate": round(nulls / total, 4) if total else None,
               "non_null": len(vals), "distinct": distinct}
        ex = []
        for v in vals:
            if v not in ex:
                ex.append(v)
            if len(ex) == 3:
                break
        if marks:
            rec["missing_values"] = marks
            words |= set(marks)
            by_file = [[v for v in xs if not (isinstance(v, str) and v.strip() in marks)] for xs in by_file]
        rec["role"], rec["role_why"] = RO.decide(typ, by_file, cfg)
        if how:
            rec["written_as"] = [how]
        if MO.without_zone(vals, typ):
            rec["says_no_zone"] = True
        rec["examples"] = [v[:40] if isinstance(v, str) else v for v in ex]
        if nu_values and typ in ("string", "int64") and nu_distinct / nu_values >= NEAR_UNIQUE_SHARE:
            rec["near_unique_within_file"] = f"{round(100 * nu_distinct / nu_values, 1)}% of values are distinct"
        if note:
            rec["note"] = note
        if present[c] != n_files:
            rec["present_in_files"] = f"{present[c]} of {n_files} sampled files"
        if typ in ("int64", "float64") and vals:
            nums = [float(v) for v in vals]
            rec["min"], rec["max"] = _num(min(nums)), _num(max(nums))
        if typ in ("date", "datetime") and vals:
            iso = (lambda v: MO.read(v, (how,)) or str(v)) if how else str
            s = sorted(iso(v) for v in vals)
            rec["min"], rec["max"] = s[0][:25], s[-1][:25]
            for rel, p in ok:
                if c not in p.columns:
                    continue
                tv = [iso(r.get(c)) for r in p.records if not _null(r.get(c), tokens)]
                if not tv:
                    continue
                files_with += 1
                sorted_files += tv == sorted(tv)
                per = pers.get(rel)
                start = _period_start(per)
                if start is not None:
                    end = P.ends(per)
                    for v in tv:
                        try:
                            t = dt.datetime.fromisoformat(v).replace(tzinfo=None)
                        except ValueError:
                            continue
                        within_n += 1
                        within += start <= t < end
            rec["sorted_within_file"] = f"{sorted_files} of {files_with} files"
            if within_n:
                rec["within_file_period"] = f"{round(100 * within / within_n, 1)}% of values"
        rec["_"] = (vals, total) if typ == "string" else None
        cols.append(rec)
        if per_date_unique and len(vals) and present[c] == n_files:
            unique_within.append(c)
            if distinct == len(vals):
                unique_across.append(c)
    texts = {r["name"]: r.pop("_") for r in cols}
    same = same_words({c: set(map(str, got[0])) for c, got in texts.items() if got}, words) if words else {}
    for rec in cols:
        if marks := same.get(rec["name"]):
            kept = [v for v in texts[rec["name"]][0] if not (isinstance(v, str) and v.strip() in marks)]
            rec.update(missing_values=marks, null_rate=round(1 - len(kept) / texts[rec["name"]][1], 4), non_null=len(kept),
                       distinct=len({json.dumps(v, default=str) for v in kept}),
                       examples=[v[:40] if isinstance(v, str) else v for v in list(dict.fromkeys(kept))[:3]])
    keys = [{"columns": [c], "unique_within_each_date": True, "unique_across_files": c in unique_across}
            for c in unique_within]
    if not keys:
        keys = _pair_keys(ok, order, tokens, pers)
    return cols, keys


def _pair_keys(ok: list, order: list, tokens, pers: dict) -> list:
    out = []
    cand = order[:15]
    for i, a in enumerate(cand):
        for b in cand[i + 1:]:
            good, across = True, set()
            total = 0
            by_date: dict = {}
            for rel, p in ok:
                seen = by_date.setdefault(_date_group(rel, pers), set())
                for r in p.records:
                    va, vb = r.get(a), r.get(b)
                    if _null(va, tokens) or _null(vb, tokens):
                        good = False
                        break
                    k = (json.dumps(va, default=str), json.dumps(vb, default=str))
                    if k in seen:
                        good = False
                        break
                    seen.add(k)
                    across.add(k)
                    total += 1
                if not good:
                    break
            if good and total:
                out.append({"columns": [a, b], "unique_within_each_date": True,
                            "unique_across_files": len(across) == total})
            if len(out) >= 5:
                return out
    return out


def _series(ok: list, cols: list) -> list:
    times = [c["name"] for c in cols if c["type"] == "datetime"]
    nums = [c["name"] for c in cols if c["type"] in ("int64", "float64")]
    rows = sum(len(p.records) for _, p in ok)
    out = []
    for e in (c for c in cols if c["type"] == "string" and 2 <= c["distinct"] <= max(2, rows // 5)):
        for t in times:
            intervals = []
            for _, p in ok:
                by = {}
                for r in p.records:
                    try:
                        by.setdefault(r.get(e["name"]), []).append(
                            dt.datetime.fromisoformat(str(r.get(t))).replace(tzinfo=None))
                    except ValueError:
                        continue
                for ts in by.values():
                    ts.sort()
                    intervals += [(b - a).total_seconds() / 60 for a, b in zip(ts, ts[1:]) if b > a]
            if len(intervals) < 10 or rows / max(1, e["distinct"]) < 3:
                continue
            med = statistics.median(intervals)
            regular = sum(abs(i - med) <= 0.1 * med for i in intervals) / len(intervals)
            recurring = statistics.mean(
                len({r.get(e["name"]) for r in p.records} & first) / max(1, len(first))
                for first in [{r.get(e["name"]) for r in ok[0][1].records}] for _, p in ok[1:]) if len(ok) > 1 else 1.0
            if regular >= 0.8 and recurring >= 0.8:
                out.append({"entity_column": e["name"], "time_column": t,
                            "numeric_columns": nums, "median_interval_minutes": _num(med),
                            "intervals_within_10pct_of_median": f"{round(100 * regular, 1)}%",
                            "readings_sampled": rows})
    out.sort(key=lambda s: (-s["readings_sampled"] / max(1, s["median_interval_minutes"]), s["entity_column"]))
    return out[:3]


def _delivery(root, rels, pers, probe, tokens, keys) -> dict:
    """Share of each file's rows that also appear (whole row) in the previous file, over up to six
    adjacent pairs spread over the history."""
    ordered = sorted(rels, key=lambda r: (_period_start(pers.get(r)) or dt.datetime.min, r))
    idx = _sample(list(range(len(ordered) - 1)), 6)
    shares = []
    for i in idx:
        a = _read(probe, root, ordered[i], tokens)
        b = _read(probe, root, ordered[i + 1], tokens)
        if a.status != "ok" or b.status != "ok" or not b.records:
            continue
        prev = {json.dumps(r, sort_keys=True, default=str) for r in a.records}
        shares.append(sum(json.dumps(r, sort_keys=True, default=str) in prev for r in b.records) / len(b.records))
    if not shares:
        return {"note": "no adjacent pair with records"}
    med = statistics.median(shares)
    guess = ("each file repeats most of the previous file (a snapshot of the current state)" if med >= 0.8
             else "each file brings new records (incremental)" if med <= 0.2 else "partly repeated")
    return {"repeated_share_median": round(med, 3), "pairs": len(shares), "reading": guess}


# ------------------------------------------------------------------ references
def _values(spec, root: Path, tokens, restricted, column: str, max_files: int, cache: dict) -> set:
    """Distinct non-null values of one column over (up to max_files of) a source's files; the
    parsed records are cached per source so each file is read once."""
    from ..runtime.sources import list_files
    key = (spec.fingerprint, max_files)
    if key not in cache:
        recs = []
        rels = [r for r, _ in list_files(spec, root, restricted)]
        for rel in _sample(rels, max_files):
            p = _read(spec, root, rel, tokens)
            if p.status == "ok":
                recs.append(p.records)
        cache[key] = recs
    out, unique = set(), True
    for records in cache[key]:
        seen = set()
        for r in records:
            v = r.get(column)
            if _null(v, tokens):
                continue
            v = str(v).strip()
            unique = unique and v not in seen
            seen.add(v)
            out.add(v)
    return out, unique


def _references(profiles: list, specs: dict, contracts: list, root: Path, tokens, restricted,
                exclude_pipeline) -> None:
    """For each profiled source: columns whose values lie in a key column of another source."""
    from ..detection.manifest import compile_source
    parents = []                     # (label, source id or None, column, values)
    for prof in profiles:
        spec = specs.get(prof["key"])
        if spec is None:
            continue
        for c in prof.get("columns") or []:
            if c["type"] in ("string", "int64") and c["distinct"] >= 3:
                parents.append((prof["key"], None, c["name"], spec))
    seen_ids = set()
    profiled_keys = {p["key"] for p in profiles}
    for raw in contracts:
        if raw.get("pipeline_id") == exclude_pipeline:
            continue
        for s in raw.get("sources") or []:
            try:
                spec = compile_source(s)
            except (KeyError, TypeError, ValueError):
                continue
            if spec.source_id in seen_ids:
                continue
            seen_ids.add(spec.source_id)
            if any(spec.source_id == d.get("source_id") for p in profiles for d in p.get("declared_in", [])):
                continue
            for keycols in [list(u) for u in spec.unique_keys if len(u) == 1] or []:
                parents.append((spec.source_id, spec.source_id, keycols[0], spec))
            for c, t in spec.expected_schema.items():
                if t in ("string", "int64") and (c,) not in spec.unique_keys and spec.dated is False:
                    parents.append((spec.source_id, spec.source_id, c, spec))
    cache, recs = {}, {}
    for prof in profiles:
        child_spec = specs.get(prof["key"])
        if child_spec is None:
            continue
        found = []
        own_keys = {k["columns"][0] for k in prof.get("candidate_keys") or [] if len(k["columns"]) == 1}
        for col in prof.get("columns") or []:
            if col["type"] not in ("string", "int64") or col["distinct"] < 3:
                continue
            if col["name"] in own_keys:
                continue        # a source's own key names its own records, never another source's
            child = None
            for label, sid, pcol, pspec in parents:
                if label == prof["key"]:
                    continue
                if child is None:
                    child, _ = _values(child_spec, root, tokens, restricted, col["name"], MAX_FILES, recs)
                    if not child:
                        break
                ck = (label, pcol)
                if ck not in cache:
                    cache[ck] = _values(pspec, root, tokens, restricted, pcol, MAX_PARENT_FILES, recs)
                pv, parent_key = cache[ck]          # parent_key: unique within each parent file
                if not pv or len(pv) < 3:
                    continue
                if col["type"] != "string" and not parent_key:
                    continue                   # small numbers fall inside each other by chance
                inside = len(child & pv) / len(child)
                if inside >= 0.95 and (len(pv) >= len(child) or inside == 1.0):
                    if sid is None and label not in profiled_keys:
                        continue
                    declared = sorted({d["source_id"] for p in profiles if p["key"] == label
                                       for d in p.get("declared_in", []) if d.get("source_id")})
                    found.append({"column": col["name"], "parent": label if sid is None else sid,
                                  "parent_is": ("a source profiled here" + (f", declared as {', '.join(declared)}"
                                                                           if declared else ""))
                                  if sid is None else "a contracted source",
                                  "parent_column": pcol, "parent_column_unique_within_each_file": parent_key,
                                  "child_values_inside": f"{round(100 * inside, 1)}%",
                                  "child_distinct": len(child), "parent_distinct": len(pv)})
        found.sort(key=lambda f: (f["column"], not f["parent_column_unique_within_each_file"],
                                  f["child_values_inside"] != "100.0%", f["parent"]))
        prof["references"] = found[:30]
        _identifiers(prof)                 # again: a reference child is an identifier too


# ------------------------------------------------------------------ selection + entry point
def resolve(selectors: list, data_root: Path, contracts_dir: Path | None, restricted=()) -> tuple[list, list]:
    """Catalog entries for selectors (catalog keys, or source ids declared in a contract)."""
    catalog = build_catalog(Path(data_root), Path(contracts_dir) if contracts_dir else Path("/nonexistent"),
                            restricted)
    by_key = {**{m["key"]: m for c in catalog for m in c.get("members") or []}, **{c["key"]: c for c in catalog}}
    ids = {}
    for raw in _contracts(contracts_dir):
        for s in raw.get("sources") or []:
            if isinstance(s, dict) and s.get("id"):
                ids.setdefault(str(s["id"]), s)
    picked, errors = [], []
    for sel in selectors:
        sel = sel.strip()
        rel = P.relative(sel) if sel.startswith("${DATA_ROOT}") else sel
        if rel in by_key:
            picked.append(by_key[rel])
            continue
        if sel in ids:
            s = ids[sel]
            pat = P.relative(str(s.get("path_pattern") or ""))
            table = (s.get("reader") or {}).get("table") if isinstance(s.get("reader"), dict) else None
            match = _matcher(f"{pat}#{table}" if table else pat)
            hit = [c for c in catalog if (table and c["key"] == f"{pat}#{table}") or
                   (not table and c["kind"] == "files" and c["files"] and all(match(f) for f in c["files"]))]
            if hit:
                picked.append(hit[0])
                continue
        errors.append(f"unknown source {sel!r}: give a catalog key (`pa profile --list`) or a contract source id")
    uniq = []
    for p in picked:
        if p["key"] not in [u["key"] for u in uniq]:
            uniq.append(p)
    return uniq, errors


def profile_sources(selectors: list, data_root: Path, contracts_dir: Path | None = None, restricted=(),
                    exclude_pipeline: str | None = None, max_files: int = MAX_FILES) -> dict:
    """The profile document for selected sources (deterministic for the same files)."""
    entries, errors = resolve(selectors, data_root, contracts_dir, restricted)
    if errors:
        raise ValueError("; ".join(errors))
    tokens = _tokens()
    contracts = _contracts(contracts_dir)
    profiles, specs = [], {}
    for e in entries:
        prof = profile_entry(e, data_root, restricted, max_files, tokens)
        prof["declared_in"] = _declared_in(e, contracts, exclude_pipeline)
        profiles.append(prof)
        if prof.get("format") not in (None, "other") and "reader" in prof:
            schema = {c["name"]: "string" for c in prof.get("columns") or []}
            pat = (prof["files"]["path_pattern"].split("  (")[0])
            specs[e["key"]] = _spec(prof["format"], pat, schema, prof["reader"]["suggested_options"], e.get("parts"))
    _references(profiles, specs, contracts, Path(data_root), tokens, restricted, exclude_pipeline)
    return {"profile_version": 1, "sources": profiles}


# ------------------------------------------------------------------ text
def _yaml_block(obj) -> str:
    return yaml.safe_dump(obj, sort_keys=False, default_flow_style=None, width=110, allow_unicode=True)


def render_markdown(doc: dict) -> str:
    """The profile as text: what the generation agent reads (and `pa profile` prints)."""
    L = ["# Source profile", "",
         "Facts measured from the files (sampled files are read with the same readers the runtime and",
         "detection use). Nothing here is a decision: choose ids, keys, references, delivery and schedule",
         "from it.", ""]
    for s in doc["sources"]:
        L += [f"## {s['key']}", "", "```yaml", _yaml_block({k: v for k, v in s.items() if k != "key"}).rstrip(),
              "```", ""]
    return "\n".join(L)
