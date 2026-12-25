"""Running a pipeline's declared validation checks: every one, every run, no short-circuit.

Each check of the contract's ``validation_checks`` produces a CheckResult (id, type, passed, rows
checked, failing rows, up to SAMPLE offending rows, message). A check that raises is a failed
check with the error as its message; it never stops the others. Types are listed in
contracts/checktypes.py; ``custom`` checks are functions the pipeline registers with
``@pipeline.check("<id>")`` that return the offending rows (an empty frame = pass).

``format_line`` is the one line per check that is printed and that healing parses:
    [validate] PASS <id> rows=<n> failing=0
    [validate] FAIL <id> rows=<n> failing=<k>: <message> sample=<json>
"""
from __future__ import annotations

from ..contracts.kinds import one_row_per_record
from ..dashboard.ui.words import count as _count

import datetime as dt
import json
import re
from dataclasses import asdict, dataclass, field

import pandas as pd

SAMPLE = 5


@dataclass
class CheckResult:
    id: str
    type: str
    passed: bool
    rows_checked: int = 0
    failing_rows: int = 0
    sample: list = field(default_factory=list)
    message: str = ""
    description: str = ""

    def to_dict(self) -> dict:
        return asdict(self)


def _sample(df: pd.DataFrame) -> list:
    out = []
    for rec in df.head(SAMPLE).to_dict("records"):
        out.append({str(k): (None if _isna(v) else (v if isinstance(v, (int, float, bool)) else str(v)[:80]))
                    for k, v in rec.items()})
    return out


def _isna(v) -> bool:
    try:
        return bool(pd.isna(v))
    except (TypeError, ValueError):
        return False


def _blank(s: pd.Series) -> pd.Series:
    isnull = s.isna()
    text = s.astype("string").str.strip() == ""
    return isnull | text.fillna(False)


def _missing(table: pd.DataFrame, cols) -> list:
    return [c for c in cols if c not in table.columns]


def _result(check: dict, table: pd.DataFrame, bad: pd.DataFrame | None, message: str = "") -> CheckResult:
    n_bad = 0 if bad is None else len(bad)
    return CheckResult(check["id"], check["type"], n_bad == 0, len(table), n_bad,
                       [] if bad is None else _sample(bad), message if n_bad else "",
                       str(check.get("description") or ""))


def _fail(check: dict, table: pd.DataFrame, message: str) -> CheckResult:
    return CheckResult(check["id"], check["type"], False, len(table), 0, [], message,
                       str(check.get("description") or ""))


def _iso_ok(v, kind: str) -> bool:
    try:
        parsed = dt.datetime.fromisoformat(str(v).strip())
    except ValueError:
        return False
    return kind == "datetime" or (len(str(v).strip()) == 10 and parsed.time() == dt.time.min)


def run_check(check: dict, table: pd.DataFrame, ctx) -> CheckResult:
    """One check against the built table. ``ctx`` gives the sources, the load-time column and the
    registered custom functions (runtime.pipeline.CheckContext)."""
    typ, p = check["type"], check.get("params") or {}
    if typ == "row_count":
        n = len(table)
        lo, hi = p.get("min", 1), p.get("max")
        problems = []
        if n < lo:
            problems.append(f"{_count(n, 'row')}, expected at least {lo}")
        if hi is not None and n > hi:
            problems.append(f"{_count(n, 'row')}, expected at most {hi}")
        if p.get("equals_rows_of"):
            want = ctx.rows_read(p["equals_rows_of"])
            if n != want:
                problems.append(f"{_count(n, 'row')}, but {p['equals_rows_of']} has {_count(want, 'row')}")
        if p.get("equals_distinct_of"):
            eq = p["equals_distinct_of"]
            frame = ctx.sources.read_as_transform(eq["source"])
            gone = _missing(frame, eq["columns"])
            if gone:
                problems.append(f"{eq['source']} has no column(s) {gone}")
            else:
                keys = frame[eq["columns"]].dropna()
                want = len(keys.drop_duplicates())
                if n != want:
                    problems.append(f"{_count(n, 'row')}, but {eq['source']} has {want} distinct "
                                    f"{', '.join(eq['columns'])}")
                spec = ctx.sources._spec(eq["source"])
                if one_row_per_record({"unique": [list(k) for k in spec.unique_keys], "delivery": spec.delivery},
                                      eq["columns"]):
                    whole = [c for c in ctx.sources.schema(eq["source"]) if c in frame.columns]
                    rows = frame.loc[keys.index, whole].drop_duplicates()       # an exact copy is one record
                    lost = len(rows) - want
                    if lost:
                        problems.append(f"{_count(lost, 'row')} of {eq['source']} would be lost: it differs from the "
                                        f"row that is kept but has the same {', '.join(eq['columns'])}" if lost == 1 else
                                        f"{_count(lost, 'row')} of {eq['source']} would be lost: they differ from the "
                                        f"rows that are kept but have the same {', '.join(eq['columns'])}")
        return CheckResult(check["id"], typ, not problems, n, 0 if not problems else n, [],
                           "; ".join(problems), str(check.get("description") or ""))
    if typ in ("unique", "not_null"):
        cols = list(p["columns"])
        gone = _missing(table, cols)
        if gone:
            return _fail(check, table, f"column(s) {gone} not in the table")
        if typ == "unique":
            bad = table[table.duplicated(subset=cols, keep=False)]
            return _result(check, table, bad, f"{_count(len(bad), 'row')} share a value of ({', '.join(cols)})")
        mask = pd.Series(False, index=table.index)
        for c in cols:
            mask |= _blank(table[c])
        bad = table[mask]
        counts = {c: int(_blank(table[c]).sum()) for c in cols if int(_blank(table[c]).sum())}
        return _result(check, table, bad, f"null or empty: {counts}")
    if typ == "columns":
        want = list(p["columns"])
        if ctx.load_time_column and ctx.load_time_column not in want:
            want.append(ctx.load_time_column)
        have = [str(c) for c in table.columns]
        missing = [c for c in want if c not in have]
        extra = [c for c in have if c not in want]
        problems = []
        if missing:
            problems.append(f"missing {missing}")
        if extra:
            problems.append(f"unexpected {extra}")
        if not problems and p.get("ordered") and [c for c in have if c in want] != want:
            problems.append(f"order {have} != {want}")
        return CheckResult(check["id"], typ, not problems, len(table), 0, [], "; ".join(problems),
                           str(check.get("description") or ""))
    col = p.get("column")
    if typ == "reconcile":
        raise ValueError("a reconcile check compares with a cleaned table: only a dbt pipeline has one")
    if typ in ("accepted_values", "range", "format", "foreign_key"):
        if col not in table.columns:
            return _fail(check, table, f"column {col!r} not in the table")
        s = table[col]
        present = ~s.isna()
    if typ == "accepted_values":
        allowed = set(map(str, p["values"])) | set(p["values"])
        bad = table[present & ~s.map(lambda v: v in allowed or str(v) in allowed)]
        return _result(check, table, bad, f"values outside {p['values']}: "
                                          f"{sorted(map(str, bad[col].unique()))[:5]}")
    if typ == "range":
        num = pd.to_numeric(s, errors="coerce")
        bad_mask = present & num.isna()
        if "min" in p:
            bad_mask |= present & (num < p["min"])
        if "max" in p:
            bad_mask |= present & (num > p["max"])
        if "min_exclusive" in p:
            bad_mask |= present & (num <= p["min_exclusive"])
        if "max_exclusive" in p:
            bad_mask |= present & (num >= p["max_exclusive"])
        bounds = {k: p[k] for k in ("min", "max", "min_exclusive", "max_exclusive") if k in p}
        return _result(check, table, table[bad_mask], f"{col} outside {bounds}")
    if typ == "format":
        kind = p["kind"]
        if kind == "regex":
            rx = re.compile(p["pattern"])
            ok = s.map(lambda v: v is None or _isna(v) or bool(rx.fullmatch(str(v))))
        else:
            ok = s.map(lambda v: v is None or _isna(v) or _iso_ok(v, kind))
        return _result(check, table, table[~ok.astype(bool)],
                       f"{col} not {kind}" + (f" {p['pattern']}" if kind == "regex" else ""))
    if typ == "foreign_key":
        parent = ctx.sources.read_as_transform(p["source"])
        if p["source_column"] not in parent.columns:
            return _fail(check, table, f"{p['source']} has no column {p['source_column']!r}")
        keys = set(parent[p["source_column"]].dropna().map(str))
        bad = table[present & ~s.map(lambda v: str(v) in keys)]
        return _result(check, table, bad, f"{col} values not in {p['source']}.{p['source_column']}")
    if typ == "custom":
        fn = ctx.custom.get(check["id"])
        if fn is None:
            return _fail(check, table, "no function registered with @pipeline.check for this id")
        bad = fn(table, ctx.sources)
        if isinstance(bad, bool):
            return CheckResult(check["id"], typ, bad, len(table), 0 if bad else len(table), [],
                               "" if bad else "the check function returned False",
                               str(check.get("description") or ""))
        if not isinstance(bad, pd.DataFrame):
            return _fail(check, table, "a custom check must return a DataFrame of offending rows "
                                       f"(or a bool), not {type(bad).__name__}")
        return _result(check, table, bad, f"{len(bad)} offending row(s)")
    return _fail(check, table, f"unknown check type {typ!r}")


def run_all(checks: list, table: pd.DataFrame, ctx, whole=None, whole_types=()) -> list:
    """Every check against ``table``. In an incremental run ``table`` holds the processed periods
    and ``whole()`` returns the table as it will be after the load: checks of ``whole_types`` run
    on that (runtime/incremental.py says which and why)."""
    out = []
    for c in checks:
        on = table
        try:
            if whole is not None and c.get("type") in whole_types:
                on = whole()
            out.append(run_check(c, on, ctx))
        except Exception as e:                       # a broken check fails; the rest still run
            out.append(_fail(c, on, f"check raised {type(e).__name__}: {e}"))
    return out


SOURCE_NAME_SHARE = 0.01     # more than this share of a column's distinct values absent from the source


def _canon(v):
    """One comparable form for a value as the table holds it and as the source delivered it."""
    if _isna(v):
        return None
    if isinstance(v, (bool, int, float)) or type(v).__module__ == "numpy":
        try:
            return format(float(v), ".9g")
        except (TypeError, ValueError):
            return str(v)
    if hasattr(v, "isoformat"):
        t = pd.Timestamp(v)
        return (t.tz_convert("UTC").tz_localize(None) if t.tzinfo is not None else t).isoformat()
    s = str(v).strip()
    try:
        return format(float(s), ".9g")
    except ValueError:
        pass
    if len(s) >= 10 and s[:4].isdigit() and s[4] == "-" and s[7] == "-":
        try:
            t = pd.Timestamp(s)
            return (t.tz_convert("UTC").tz_localize(None) if t.tzinfo is not None else t).isoformat()
        except (ValueError, TypeError):
            pass
    return s


def derived_under_source_names(table: pd.DataFrame, sources, load_time_column=None) -> list:
    """Table columns that carry a source column's name but not its values.

    A column named like a field of a source the transform read must hold that field as delivered
    (rows may be dropped or repeated; values may not be computed). [{column, sources, differing,
    distinct, examples}] for every column where more than SOURCE_NAME_SHARE of the distinct values
    appear in no source under that name."""
    out = []
    read = [sid for sid in sources.ids if sid in sources.as_read]
    frames: dict = {}
    for col in table.columns:
        if col == load_time_column:
            continue
        owners = [sid for sid in read if col in sources.schema(sid)]
        if not owners:
            continue
        have = {_canon(v) for v in table[col].unique()} - {None}
        if not have:
            continue
        known = set()
        for sid in owners:
            if sid not in frames:
                frames[sid] = sources.read_as_transform(sid)
            known |= {_canon(v) for v in frames[sid][col].unique()}
        missing = sorted(have - known)
        if missing and len(missing) / len(have) > SOURCE_NAME_SHARE:
            out.append({"column": col, "sources": owners, "differing": len(missing), "distinct": len(have),
                        "examples": missing[:3]})
    return out


def format_line(r: CheckResult) -> str:
    head = f"[validate] {'PASS' if r.passed else 'FAIL'} {r.id} rows={r.rows_checked} failing={r.failing_rows}"
    if r.passed:
        return head
    return head + f": {r.message}" + (f" sample={json.dumps(r.sample, default=str)[:600]}" if r.sample else "")
