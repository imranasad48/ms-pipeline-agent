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
from dataclasses import dataclass, field
from pathlib import Path

import pandas as pd

from ..contracts import periods as P

SOURCE_FILE, PERIOD = "_source_file", "_period"
NOT_READY = ("arriving", "incomplete")         # a file left out because it is not ready to be read
PANDAS_DTYPE = {"string": "string", "int64": "Int64", "float64": "Float64", "bool": "boolean",
                "date": "string", "datetime": "string"}


class SourceError(RuntimeError):
    """A source cannot be read as its contract declares."""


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


def read_source(spec, data_root: Path, restricted=(), tokens=None, gate=None) -> list[FileRead]:
    """Every file of one compiled source (detection.manifest.SourceSpec), parsed by the shared reader.
    With a ``gate`` (pipeline_agent/readiness.py), a file that is not ready is not opened: it is
    listed with status ``arriving`` (or ``incomplete``, past its tolerance) and no read sees it."""
    from ..detection.readers import profile_file
    from ..detection.schedule import _slot
    tokens = null_tokens() if tokens is None else tokens
    out = []
    waiting = {}
    if gate is not None:
        from .. import readiness as R
        for rel, per in R.source_files(spec, data_root, restricted):
            r = gate.assess(spec, rel, R.available_at(spec, rel, per, data_root))
            if r is not None and not r.ready:
                waiting[rel] = r
    for rel, label in list_files(spec, data_root, restricted):
        if rel in waiting:
            try:
                size = (Path(data_root) / rel).stat().st_size
            except OSError:
                size = 0
            out.append(FileRead(rel + (f"#{spec.table}" if spec.table else ""), label, waiting[rel].state,
                                waiting[rel].reason, size=size))
            continue
        prof = profile_file(_slot(spec, Path(data_root), rel, None, None), spec, tokens)
        out.append(FileRead(prof.rel, label, prof.status, prof.detail, prof.row_count, prof.size,
                            list(prof.columns), list(prof.records),
                            corrupt=_raw_lines(Path(data_root) / rel, prof.corrupt_lines, spec),
                            rows_as_read=prof.row_count + len(prof.corrupt_lines)))
    return out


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
                 optional: dict | None = None):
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
        unknown = sorted(set(aliases) - set(schema))
        if unknown:
            raise SourceError(f"{source_id}: aliases name undeclared column(s) {unknown}")
        rows, extra = [], []
        for f in self._files.get(source_id, []):
            if f.status in NOT_READY:
                continue                        # not ready: left out of every read, recorded by the run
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
