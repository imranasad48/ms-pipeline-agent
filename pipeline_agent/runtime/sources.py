"""Reading a pipeline's sources by id, through the SAME readers detection uses.

``read_source`` (the extract phase) lists every file of a contract source (all periods: full
refresh) and parses each one with ``detection.readers.profile_file`` and the contract's reader
options, so a pipeline and detection can never parse a file differently. Restricted file names are
skipped by name and never opened. The result per file is kept raw (the reader's records) together
with its row count and status: that is what run metadata records as "rows read per file".

``Sources.read`` (inside the pipeline's transform) turns those records into a pandas DataFrame:
  * typed by the source's ``expected_schema`` (string, int64, float64, bool, date, datetime);
    dates become ISO ``YYYY-MM-DD`` text and datetimes ISO 8601 text, the form the warehouse stores;
    the reader's null tokens become nulls;
  * a value that does not fit its declared type fails the read (no silent coercion to null), naming
    the file, column and an example: a type change is something to heal, not to hide;
  * a file without a declared column fails the read too, unless ``aliases`` names the column's other
    spelling(s): ``aliases={"amount": ["amt"]}`` reads ``amt`` as ``amount`` where ``amount`` is absent;
  * a column the contract lists under ``optional_columns`` for the source may be absent from a
    file: its values are null there;
  * undeclared columns are kept as text (detection reports them as schema drift);
  * ``with_file=True`` adds ``_source_file`` (data-root-relative path) and ``_period`` (the period the
    file name states: YYYY-MM-DD, YYYY-MM-DDTHH or YYYY-Www; null for an undated source).
Rows a contract ``quarantine`` rule set aside (runtime/quarantine.py) are not in the records: no
read can see them.
A file the reader cannot use (truncated, unreadable) fails the extract unless the pipeline reads
that source with ``skip_unreadable=True`` (then it is skipped and recorded as such).
A file that is not ready (still being written, or waiting for its completion signal:
pipeline_agent/readiness.py) is never opened: the run leaves it out and records it as ``arriving``.
"""
from __future__ import annotations

import datetime as dt
import math
import time
from dataclasses import dataclass, field
from pathlib import Path

import pandas as pd

from ..contracts import periods as P

SOURCE_FILE, PERIOD = "_source_file", "_period"
NOT_READY = ("arriving", "incomplete")         # a file left out because it is not ready to be read
REMOVED = "removed"                            # loaded earlier, gone from the data root now (incremental)
PANDAS_DTYPE = {"string": "string", "int64": "Int64", "float64": "Float64", "bool": "boolean",
                "date": "string", "datetime": "string"}


class SourceError(RuntimeError):
    """A source cannot be read as its contract declares."""


# ------------------------------------------------------------------ a source as delivered (the raw layer)
ROW, DELIVERY, UNPARSED = "_row", "_delivery", "_unparsed"
RAW_META = (SOURCE_FILE, PERIOD, ROW, DELIVERY)


def raw_text(v):
    """One delivered value as the raw layer keeps it: its text, nothing interpreted. A null stays
    null; text stays exactly as written (a null token too); a number, a truth value or a nested
    value of a typed format is written the one way every reader of the raw table can rely on."""
    if v is None:
        return None
    if isinstance(v, str):
        return v
    if isinstance(v, bool):
        return "true" if v else "false"
    if isinstance(v, float):
        if math.isnan(v):
            return None
        return str(int(v)) if v.is_integer() and abs(v) < 1e15 else repr(v)
    if isinstance(v, (dict, list)):
        import json
        return json.dumps(v, ensure_ascii=False, default=str)
    return str(v)


def raw_name(column) -> str:
    """The name a delivered column has in the raw table: itself when it is an identifier, else its
    letters and digits with every other character as an underscore."""
    import re
    name = re.sub(r"[^A-Za-z0-9_]", "_", str(column))
    if not name or name[0].isdigit():
        name = "c_" + name
    return "c" + name if name.startswith("_") else name


def raw_names(columns, files=None) -> dict:
    """{delivered column: its raw name}. Two spellings of one name (they differ only in case or punctuation)
    are one raw column when different files deliver them: a renamed column goes on under the name it had
    (brief X8, C2). SourceError when ONE file delivers both, because the raw table cannot keep both.
    ``files``: [(file, its columns)]; None: all the columns are of one file."""
    for rel, cols in files if files is not None else [("", columns)]:
        seen: dict = {}
        for c in cols:
            n = raw_name(c)
            if seen.setdefault(n.lower(), c) != c:
                raise SourceError((f"{rel}: " if rel else "")
                                  + f"columns {seen[n.lower()]!r} and {c!r} would both be the raw column {n!r}")
    first: dict = {}
    return {c: first.setdefault(raw_name(c).lower(), raw_name(c)) for c in columns}


def other_names(aliases) -> dict:
    """{raw column: [other raw names]} of a declaration's ``aliases``, without the ones that are the same raw
    column anyway (another spelling of the declared name)."""
    out = {}
    for c, names in (aliases or {}).items():
        known, more = {raw_name(c).lower()}, []
        for n in ([names] if isinstance(names, str) else names):
            r = raw_name(n)
            if r.lower() not in known:
                known.add(r.lower())
                more.append(r)
        if more:
            out[raw_name(c)] = more
    return out


@dataclass
class FileRead:
    """One file of a source as the reader saw it."""
    rel: str                       # data-root-relative path (+ '#table' for sqlite)
    period: str | None
    status: str                    # ok | empty | truncated | unreadable | missing
    detail: str = ""
    rows: int = 0
    size: int = 0
    columns: list = field(default_factory=list)
    records: list = field(default_factory=list, repr=False)
    corrupt: list = field(default_factory=list, repr=False)       # [(line number, raw text)] the reader could not parse
    quarantined: list = field(default_factory=list, repr=False)   # rows set aside (runtime/quarantine.py)
    rows_as_read: int = 0          # records and unparseable lines before any row was set aside
    digest: str = ""               # sha1 of the file's bytes (empty when it was not read)
    deferred: bool = False         # listed but not loaded: unchanged since the last load (incremental)
    ready_at: str | None = None    # UTC time from which the file was ready to be read, as far as known


def null_tokens() -> tuple:
    from ..detection.config import load_config
    return tuple(load_config(workspace=False)["nulls"]["null_tokens"])


def period_label(per) -> str | None:
    if per is None:
        return None
    if per.iso_week and per.day is None:
        return f"{per.iso_week[0]:04d}-W{per.iso_week[1]:02d}"
    if per.day is None:
        return None
    return per.day.isoformat() + (f"T{per.hour:02d}" if per.hour is not None else "")


def list_files(spec, data_root: Path, restricted=()) -> list:
    """[(rel, period label)] of every file of the source, by path (restricted names skipped)."""
    if spec.dated:
        return [(rel, period_label(per)) for rel, per in P.list_matches(spec.path_pattern, data_root,
                                                                        restricted)]
    from ..workspace import is_restricted
    rel = P.relative(spec.path_pattern)
    if is_restricted(rel, restricted):
        raise SourceError(f"{spec.source_id}: {rel} is a restricted file name")
    return [(rel, None)]


def parse_file(spec, data_root: Path, rel: str, label, tokens, cache=None, digest: str | None = None) -> FileRead:
    """One file through the shared reader, or from the parse cache (runtime/cache.py) when a file
    with the same bytes was parsed with the same reader settings before."""
    from ..detection.readers import as_delivered, profile_file
    from ..detection.schedule import _slot
    from . import cache as PC
    path = Path(data_root) / rel
    shown = rel + (f"#{spec.table}" if spec.table else "")
    skey = None
    if digest is None:
        try:
            digest = PC.file_digest(path)
        except OSError:
            digest = ""
    if cache is not None and digest:
        skey = PC.settings_key(spec, tokens)
        hit = cache.get(skey, digest)
        if hit is not None:
            return FileRead(shown, label, hit["status"], hit["detail"], hit["rows"], hit["size"],
                            hit["columns"], hit["records"], corrupt=hit["corrupt"],
                            rows_as_read=hit["rows_as_read"], digest=digest)
    prof = profile_file(_slot(spec, Path(data_root), rel, None, None), spec, tokens)
    columns, records = as_delivered(prof)
    f = FileRead(prof.rel, label, prof.status, prof.detail, prof.row_count, prof.size,
                 columns, records,
                 corrupt=_raw_lines(path, prof.corrupt_lines, spec),
                 rows_as_read=prof.row_count + len(prof.corrupt_lines), digest=digest)
    if skey is not None and prof.status != "missing":
        try:
            same = PC.file_digest(path) == digest          # not a file that changed while it was parsed
        except OSError:
            same = False
        if same:
            cache.put(skey, digest, {"status": f.status, "detail": f.detail, "rows": f.rows, "size": f.size,
                                     "columns": f.columns, "records": f.records, "corrupt": f.corrupt,
                                     "rows_as_read": f.rows_as_read})
    return f


def assess(spec, data_root: Path, restricted, gate) -> dict:
    """rel -> Readiness of the files of the source (nothing without a gate)."""
    out = {}
    if gate is not None:
        from .. import readiness as R
        for rel, per in R.source_files(spec, data_root, restricted):
            r = gate.assess(spec, rel, R.available_at(spec, rel, per, data_root))
            if r is not None:
                out[rel] = r
    return out


def not_ready(spec, data_root: Path, restricted, gate) -> dict:
    """rel -> Readiness of the files of the source that are not ready to be read."""
    return {rel: r for rel, r in assess(spec, data_root, restricted, gate).items() if not r.ready}


def _utc(ts: float) -> str:
    return dt.datetime.fromtimestamp(ts, dt.timezone.utc).replace(microsecond=0).isoformat()


def list_source(spec, data_root: Path, restricted=(), gate=None) -> list[FileRead]:
    """Every file of the source, listed and fingerprinted but not parsed: a file that is not ready
    with its state, every other one as a stub (``deferred``) carrying its content digest and the
    time it was ready (the readiness rule's, else the file's last change)."""
    from . import cache as PC
    seen = assess(spec, data_root, restricted, gate)
    out = []
    for rel, label in list_files(spec, data_root, restricted):
        r = seen.get(rel)
        if r is not None and not r.ready:
            out.append(waiting_file(spec, data_root, rel, label, r))
            continue
        path = Path(data_root) / rel
        try:
            st = path.stat()
            digest, size, at = PC.file_digest(path), st.st_size, st.st_mtime
        except OSError:
            digest, size, at = "", 0, None
        if r is not None and (r.ready_at or r.since):
            at = max(at or 0.0, r.ready_at or r.since)
        if at:
            at = min(at, time.time())                       # a stamped time later than now says nothing
        out.append(FileRead(rel + (f"#{spec.table}" if spec.table else ""), label, "ok", size=size,
                            digest=digest, deferred=True, ready_at=_utc(at) if at else None))
    return out


def waiting_file(spec, data_root: Path, rel: str, label, r) -> FileRead:
    try:
        size = (Path(data_root) / rel).stat().st_size
    except OSError:
        size = 0
    return FileRead(rel + (f"#{spec.table}" if spec.table else ""), label, r.state, r.reason, size=size)


def read_source(spec, data_root: Path, restricted=(), tokens=None, gate=None, cache=None) -> list[FileRead]:
    """Every file of one compiled source (detection.manifest.SourceSpec), parsed by the shared reader.
    With a ``gate`` (pipeline_agent/readiness.py), a file that is not ready is not opened: it is
    listed with status ``arriving`` (or ``incomplete``, past its tolerance) and no read sees it.
    With a ``cache`` (runtime/cache.py) a file whose bytes were parsed before is not parsed again."""
    tokens = null_tokens() if tokens is None else tokens
    waiting = not_ready(spec, data_root, restricted, gate)
    return [waiting_file(spec, data_root, rel, label, waiting[rel]) if rel in waiting
            else parse_file(spec, data_root, rel, label, tokens, cache)
            for rel, label in list_files(spec, data_root, restricted)]


def _raw_lines(path: Path, numbers: list, spec) -> list:
    """[(line number, raw text)] of the lines the reader reported as unparseable."""
    if not numbers:
        return []
    try:
        lines = path.read_bytes().decode((spec.reader or {}).get("encoding") or "utf-8", errors="replace").split("\n")
    except OSError:
        return [(n, "") for n in numbers]
    return [(n, lines[n - 1][:4000] if 0 < n <= len(lines) else "") for n in numbers]


# ------------------------------------------------------------------ typing
def _is_null(v, tokens) -> bool:
    if v is None:
        return True
    if isinstance(v, float) and math.isnan(v):
        return True
    return isinstance(v, str) and v.strip() in tokens


def _convert(v, dtype: str):
    """One non-null value -> its declared type; ValueError if it does not fit."""
    from ..detection.readers import value_conforms
    if dtype == "string":
        if isinstance(v, str):
            return v
        return str(int(v)) if isinstance(v, float) and v.is_integer() else str(v)
    if not value_conforms(v, dtype):
        raise ValueError(repr(v)[:60])
    if dtype == "int64":
        return int(v.strip()) if isinstance(v, str) else int(v)
    if dtype == "float64":
        return float(v.strip()) if isinstance(v, str) else float(v)
    if dtype == "bool":
        if isinstance(v, bool):
            return v
        return v.strip().lower() in ("true", "1")
    text = v.strip() if isinstance(v, str) else str(v)
    parsed = dt.datetime.fromisoformat(text)
    if dtype == "date":
        return parsed.date().isoformat()
    return parsed.isoformat()


class Sources:
    """What the transform sees: the sources of its contract, read once by the extract phase."""

    def __init__(self, specs: dict, files: dict, tokens=(), as_read: dict | None = None,
                 optional: dict | None = None, loader=None, today: str | None = None):
        self._today = today
        # loader(source_id): loads, in place, the files of a source an incremental run left alone
        # (runtime/incremental.py); only the validate phase reads a source whole
        self._loader = loader
        self._optional = {k: set(v) for k, v in (optional or {}).items()}   # source_id -> optional columns
        self._specs = specs            # source_id -> SourceSpec
        self._files = files            # source_id -> [FileRead]
        self._tokens = frozenset(tokens)
        # source_id -> the aliases / skip_unreadable the transform used; the transform phase saves it
        # with the built table and the validate phase passes it back in (phases are separate steps)
        self._as_read = dict(as_read or {})

    @property
    def as_read(self) -> dict:
        return dict(self._as_read)

    @property
    def today(self) -> str:
        """The workspace's day (ISO text): what "today" means for this run."""
        if not self._today:
            raise SourceError("this read was given no day")
        return self._today

    @property
    def ids(self) -> list:
        return list(self._specs)

    def schema(self, source_id: str) -> dict:
        return dict(self._spec(source_id).expected_schema)

    def files(self, source_id: str) -> list:
        """[(rel, period, status, rows)] of the files read for a source."""
        self._spec(source_id)
        return [(f.rel, f.period, f.status, f.rows) for f in self._files.get(source_id, [])]

    def _spec(self, source_id: str):
        if source_id not in self._specs:
            raise SourceError(f"unknown source {source_id!r}: this pipeline's contract declares "
                              f"{', '.join(self._specs) or 'none'}")
        return self._specs[source_id]

    def as_delivered(self, source_id: str) -> pd.DataFrame:
        """Every row of every ready file of the source exactly as it was delivered, for the raw
        layer: every delivered column as text (``raw_text``), declared columns first, a declared
        column no file delivered left out, nothing typed, cleaned or dropped; plus the file the row
        came from, the period its name states, the row's place in the file and the file's content
        digest (which delivery it is). A line a reader could not parse is a row too, with its text
        in ``_unparsed`` and every other column empty (formats read line by line)."""
        spec = self._spec(source_id)
        if self._loader is not None and any(f.deferred for f in self._files.get(source_id, [])):
            self._loader(source_id)
        declared = list(spec.expected_schema)
        files = []
        for f in self._files.get(source_id, []):
            if f.status in NOT_READY or f.status == REMOVED:
                continue
            if f.status not in ("ok", "empty"):
                raise SourceError(f"{source_id}: {f.rel} is {f.status}" + (f" ({f.detail})" if f.detail else "")
                                  + "; nothing of it can be landed as delivered")
            files.append(f)
        seen = []
        for f in files:
            for c in f.columns:
                if c not in seen:
                    seen.append(c)
        cols = [c for c in declared if c in seen] + [c for c in seen if c not in declared]
        names = raw_names(cols, [(f.rel, f.columns) for f in files])
        lines = spec.format == "jsonl"
        data = {names[c]: [] for c in cols}
        said: dict = {}                              # raw column -> the spellings the files deliver it under
        for c in cols:
            said.setdefault(names[c], []).append(c)
        meta = {k: [] for k in RAW_META}
        unparsed = []
        for f in files:
            for i, rec in enumerate(f.records):
                for n, spelt in said.items():
                    data[n].append(raw_text(next((rec[c] for c in spelt if c in rec), None)))
                meta[SOURCE_FILE].append(f.rel), meta[PERIOD].append(f.period), meta[ROW].append(i)
                meta[DELIVERY].append(f.digest)
                unparsed.append(None)
            for n, text in (f.corrupt if lines else []):
                for c in said:
                    data[c].append(None)
                meta[SOURCE_FILE].append(f.rel), meta[PERIOD].append(f.period), meta[ROW].append(int(n))
                meta[DELIVERY].append(f.digest)
                unparsed.append(text)
        clash = [n for n in data if n in RAW_META or n == UNPARSED]
        if clash:
            raise SourceError(f"{source_id}: delivered column(s) {clash} have a name the raw table keeps for itself")
        frame = pd.DataFrame({**{k: pd.Series(v, dtype="string") for k, v in data.items()},
                              SOURCE_FILE: pd.Series(meta[SOURCE_FILE], dtype="string"),
                              PERIOD: pd.Series(meta[PERIOD], dtype="string"),
                              ROW: pd.Series(meta[ROW], dtype="Int64"),
                              DELIVERY: pd.Series(meta[DELIVERY], dtype="string")})
        if lines:
            frame[UNPARSED] = pd.Series(unparsed, dtype="string")
        return frame

    def delivered_columns(self, source_id: str) -> list:
        """[(file, [columns it delivered])] of the ready files of a source that hold rows."""
        return [(f.rel, list(f.columns)) for f in self._files.get(source_id, [])
                if f.status == "ok" and f.records]

    def read_as_transform(self, source_id: str) -> pd.DataFrame:
        """The source as the transform last read it (same aliases and skip_unreadable), untyped:
        what built-in checks that compare the table with a source read."""
        return self.read(source_id, typed=False, _record=False, **self._as_read.get(source_id, {}))

    def read(self, source_id: str, *, aliases: dict | None = None, with_file: bool = False,
             typed: bool = True, skip_unreadable: bool = False, _record: bool = True) -> pd.DataFrame:
        spec = self._spec(source_id)
        if _record:
            self._as_read[source_id] = {"aliases": aliases, "skip_unreadable": skip_unreadable}
        schema = dict(spec.expected_schema)
        aliases = {k: [v] if isinstance(v, str) else list(v) for k, v in (aliases or {}).items()}
        for k, names in (getattr(spec, "aliases", None) or {}).items():   # the declaration's own aliases
            aliases[k] = list(dict.fromkeys([*names, *aliases.get(k, [])]))
        unknown = sorted(set(aliases) - set(schema))
        if unknown:
            raise SourceError(f"{source_id}: aliases name undeclared column(s) {unknown}")
        rows, extra = [], []
        if self._loader is not None and any(f.deferred for f in self._files.get(source_id, [])):
            self._loader(source_id)
        for f in self._files.get(source_id, []):
            if f.status in NOT_READY or f.status == REMOVED:
                continue                        # not ready, or gone: left out of every read, recorded by the run
            if f.status not in ("ok", "empty"):
                if skip_unreadable:
                    continue
                raise SourceError(f"{source_id}: {f.rel} is {f.status}"
                                  + (f" ({f.detail})" if f.detail else "")
                                  + "; read it with skip_unreadable=True to load the other files")
            if not f.records:
                continue
            cols = set(f.columns)
            rename = {}
            for col in schema:
                if col in cols:
                    continue
                alt = next((a for a in aliases.get(col, []) if a in cols), None)
                if alt is None and col in self._optional.get(source_id, ()):
                    continue                    # declared optional: absent from this file, read as null
                if alt is None:
                    raise SourceError(f"{source_id}: {f.rel} has no column {col!r} "
                                      f"(columns: {', '.join(map(str, f.columns))})")
                rename[alt] = col
            for c in f.columns:
                if c not in schema and c not in rename and c not in extra:
                    extra.append(c)
            for rec in f.records:
                r = {rename.get(k, k): v for k, v in rec.items()}
                if with_file:
                    r[SOURCE_FILE], r[PERIOD] = f.rel, f.period
                rows.append(r)
        columns = list(schema) + [c for c in extra if c not in schema] + (
            [SOURCE_FILE, PERIOD] if with_file else [])
        if not rows:
            df = pd.DataFrame({c: pd.Series([], dtype=PANDAS_DTYPE.get(schema.get(c), "object"))
                               for c in columns})
            return df
        data = {c: [r.get(c) for r in rows] for c in columns}
        if typed:
            for col, dtype in schema.items():
                vals = data[col]
                out = []
                for i, v in enumerate(vals):
                    if _is_null(v, self._tokens):
                        out.append(None)
                        continue
                    try:
                        out.append(_convert(v, dtype))
                    except ValueError:
                        where = rows[i].get(SOURCE_FILE) if with_file else None
                        raise SourceError(f"{source_id}: column {col!r} declared {dtype} holds "
                                          f"{repr(v)[:60]}" + (f" in {where}" if where else "")) from None
                data[col] = out
            for col in extra:
                data[col] = [None if _is_null(v, self._tokens) else str(v) for v in data[col]]
        df = pd.DataFrame(data, columns=columns)
        if typed:
            for col, dtype in schema.items():
                df[col] = df[col].astype(PANDAS_DTYPE[dtype])
        return df
