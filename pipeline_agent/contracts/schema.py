"""Contract v2: the one strictly validated format (documented in docs/contract.md).

``validate_contract(raw)`` checks one contract document on its own and returns a list of error
strings (empty = valid). ``validate_set(contracts)`` adds the checks that need every contract of a
workspace: a source is declared once (contracts/shared.py), and every reference must
name a declared source and one of its columns. Unknown fields are errors everywhere.

Nothing here reads data; see contracts/datacheck.py for the checks against the data root.
"""
from __future__ import annotations

import re

from . import periods as P
from .shared import SharedDecl

VERSION = 2
DTYPES = ("string", "int64", "float64", "bool", "date", "datetime")
NUMERIC = ("int64", "float64")
FORMATS = ("csv", "jsonl", "json", "xlsx", "sqlite")
DELIVERY = ("incremental", "snapshot")
PERIOD_SOURCES = ("filename", "none")
ID_RE = re.compile(r"^[A-Za-z][A-Za-z0-9_]*$")

TOP_KEYS = {"contract_version", "pipeline_id", "brief", "created", "version", "sources",
            "references", "steps", "validation_checks", "destination", "build", "change_log",
            "orchestration", "quarantine", "optional_columns", "ignored_columns", "kind", "models", "landing", "zones"}
KINDS = ("python", "dbt")                      # contracts/kinds.py
MODEL_LAYERS = ("cleaned", "ready")
QUARANTINE_RULES = ("out_of_range", "null", "orphan", "frozen_run", "unparseable", "padded", "repeated", "named")
QUARANTINE_KEYS = {"id", "source", "rule", "column", "columns", "min", "max", "min_exclusive",
                   "max_exclusive", "parent", "min_run", "max_fraction", "description", "file", "rows", "same"}
TOP_REQUIRED = {"contract_version", "pipeline_id", "sources", "destination"}
SOURCE_KEYS = {"id", "format", "path_pattern", "reader", "schedule", "delivery",
               "max_unchanged_periods", "expected_schema", "formats", "unique", "critical_columns",
               "null_tolerance", "ranges", "closed_sets", "ordering", "series", "observed", "ready",
               "optional_columns", "aliases", "stored_names", "missing_values", "read_as_values", "roles", "earlier", "parts",
               "time_zone", "written_as"}
ALIAS_KEYS = {"name", "divide_by", "multiply_by"}
EARLIER_KEYS = {"until", "path_pattern", "weekday", "cadence", "available_after_hours"}
READY_KEYS = {"settle_seconds", "signal", "marker", "checksum", "change"}
READY_SIGNALS = ("marker", "checksum", "record_count")
CHANGE_KEYS = {"kind", "column"}
CHANGE_KINDS = ("file", "row_count", "last_value")
SOURCE_REQUIRED = {"id", "format", "path_pattern", "schedule", "expected_schema"}
READER_KEYS = {
    "csv": {"delimiter", "encoding", "header", "quotechar"},
    "jsonl": {"encoding"},
    "json": {"encoding", "records_path", "record_count_path", "generated_at_path",
             "window_start_path", "window_end_path"},
    "xlsx": {"sheet", "header_row"},
    "sqlite": {"table"},
}
READER_REQUIRED = {"sqlite": {"table"}}
SCHEDULE_KEYS = {"cadence", "period", "weekday", "available_after_hours",
                 "lateness_tolerance_hours", "max_silence_days", "rhythm", "said"}
RANGE_KEYS = {"learn", "min", "max", "min_exclusive", "max_exclusive"}
ORDERING_KEYS = {"time_column", "within_period", "sorted"}
SERIES_KEYS = {"entity_column", "time_column", "value_columns"}
OBSERVED_KEYS = {"files", "total_rows", "null_rates", "rows_per_file", "key_candidates", "layout"}
REF_KEYS = {"child", "parent", "description"}
REF_SIDE_KEYS = {"source", "column"}
STEP_KEYS = {"id", "file", "function", "description"}
CHECK_KEYS = {"id", "type", "description", "params", "assumed", "stated", "confirmed"}        # the last three: assumed.py
DEST_KEYS = {"table", "load_time_column", "mode"}
DEST_GONE = ("type", "path")        # where a table is kept is the workspace's storage setting, not the contract's
LOAD_MODES = ("full_refresh", "incremental")
ORCH_KEYS = {"schedule", "start_date", "retries", "retry_delay_minutes"}
SCHEDULE_PRESETS = ("@once", "@hourly", "@daily", "@weekly", "@monthly", "@yearly")
CRON_RE = re.compile(r"^\S+(\s+\S+){4}$")
DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")
BUILD_KEYS = {"test_db", "attempts_used", "status"}
JSON_PATH_RE = re.compile(r"^[^.\s]+(\.[^.\s]+)*$")


def _is_int(v) -> bool:
    return isinstance(v, int) and not isinstance(v, bool)


def _is_num(v) -> bool:
    return isinstance(v, (int, float)) and not isinstance(v, bool)


class _Errors(list):
    def at(self, where: str, msg: str) -> None:
        self.append(f"{where}: {msg}")

    def keys(self, where: str, obj, allowed: set, required: set = frozenset()) -> bool:
        if not isinstance(obj, dict):
            self.at(where, f"must be a mapping, not {type(obj).__name__}")
            return False
        for k in sorted(set(obj) - allowed, key=str):
            self.at(where, f"unknown field {k!r} (allowed: {', '.join(sorted(allowed))})")
        for k in sorted(required - set(obj)):
            self.at(where, f"missing required field {k!r}")
        return True


def _columns(e: _Errors, where: str, value, schema: dict, allow_empty=False) -> list:
    if not isinstance(value, list) or not all(isinstance(c, str) for c in value):
        e.at(where, "must be a list of column names")
        return []
    if not value and not allow_empty:
        e.at(where, "must not be empty")
    for c in value:
        if c not in schema:
            e.at(where, f"column {c!r} is not in expected_schema")
    if len(set(value)) != len(value):
        e.at(where, "lists a column twice")
    return value


def _schedule(e: _Errors, where: str, sch, fmt: str, pattern) -> None:
    if not e.keys(where, sch, SCHEDULE_KEYS, {"cadence", "period"}):
        return
    cad, per = sch.get("cadence"), sch.get("period")
    if cad not in P.CADENCES:
        e.at(f"{where}.cadence", f"must be one of {', '.join(P.CADENCES)}, not {cad!r}")
        return
    if per not in PERIOD_SOURCES:
        e.at(f"{where}.period", f"must be one of {', '.join(PERIOD_SOURCES)}, not {per!r}")
        return
    if (cad == "static") != (per == "none"):
        e.at(where, "period: none goes with cadence: static (an undated source) and only with it")
    if isinstance(pattern, str):
        try:
            P.check_pattern(pattern, cad)
        except P.PatternError as x:
            e.at(f"{where[:-len('.schedule')]}.path_pattern", str(x))
    if fmt == "sqlite" and cad != "static":
        e.at(f"{where}.cadence", "a sqlite table is read in place: cadence must be static")
    if cad == "weekly":
        wd = sch.get("weekday")
        if not _is_int(wd) or not 0 <= wd <= 6:
            e.at(f"{where}.weekday", "weekly needs weekday: 0-6 (0 = Monday), the day the file is due")
    elif "weekday" in sch:
        e.at(f"{where}.weekday", "only for cadence: weekly")
    if cad in P.SCHEDULED:
        if not _is_num(sch.get("available_after_hours")) or sch["available_after_hours"] < 0:
            e.at(f"{where}.available_after_hours",
                 "required for a scheduled cadence: hours after the period starts (weekly: after "
                 "the due day starts) by which the file must have arrived (>= 0)")
    elif cad == "irregular":
        if "available_after_hours" in sch and (not _is_num(sch["available_after_hours"])
                                               or sch["available_after_hours"] < 0):
            e.at(f"{where}.available_after_hours", "must be a number >= 0")
    elif "available_after_hours" in sch:
        e.at(f"{where}.available_after_hours", "a static source has no arrival time")
    if "lateness_tolerance_hours" in sch:
        if cad == "static":
            e.at(f"{where}.lateness_tolerance_hours", "a static source has no arrival time")
        elif not _is_num(sch["lateness_tolerance_hours"]) or sch["lateness_tolerance_hours"] < 0:
            e.at(f"{where}.lateness_tolerance_hours", "must be a number >= 0")
    if "max_silence_days" in sch:
        if cad != "irregular":
            e.at(f"{where}.max_silence_days", "only for cadence: irregular")
        elif not _is_int(sch["max_silence_days"]) or sch["max_silence_days"] < 1:
            e.at(f"{where}.max_silence_days", "must be an integer >= 1")
    if "said" in sch and (not isinstance(sch["said"], str) or not sch["said"].strip()):
        e.at(f"{where}.said", "must be the words of whoever said how often it comes")
    if "rhythm" in sch:                                   # what was said, where the names of the files do not show it
        may = {"static": ("once", "replaced"), "irregular": (*P.LONG, "once")}.get(cad, ())
        if sch["rhythm"] not in may:
            e.at(f"{where}.rhythm", f"with cadence: {cad} it may be {' or '.join(may) or 'left out only'}, not {sch['rhythm']!r}")


def _reader(e: _Errors, where: str, rd, fmt: str) -> None:
    if rd is None:
        if READER_REQUIRED.get(fmt):
            e.at(where, f"format {fmt} needs reader: {{{', '.join(sorted(READER_REQUIRED[fmt]))}}}")
        return
    if fmt not in READER_KEYS:
        return
    if not e.keys(where, rd, READER_KEYS[fmt], READER_REQUIRED.get(fmt, set())):
        return
    for k, v in rd.items():
        w = f"{where}.{k}"
        if k in ("delimiter", "quotechar"):
            if not isinstance(v, str) or len(v) != 1:
                e.at(w, "must be a single character")
        elif k == "encoding":
            import codecs
            try:
                codecs.lookup(str(v))
            except LookupError:
                e.at(w, f"unknown encoding {v!r}")
        elif k == "header":
            if not isinstance(v, bool):
                e.at(w, "must be true or false")
        elif k.endswith("_path"):
            if not isinstance(v, str) or not JSON_PATH_RE.match(v):
                e.at(w, "must be a dotted key path into the document, e.g. data.items")
        elif k == "sheet" or k == "table":
            if not isinstance(v, str) or not v:
                e.at(w, "must be a non-empty string")
        elif k == "header_row":
            if not _is_int(v) or v < 1:
                e.at(w, "must be a 1-based row number")


def _alias(e: _Errors, where: str, n, dtype):
    """The name of one entry of ``aliases``: a name, or a name whose values are in another unit."""
    if not isinstance(n, dict):
        return n
    if not e.keys(where, n, ALIAS_KEYS, {"name"}):
        return None
    by = [k for k in ("divide_by", "multiply_by") if k in n]
    for k in by:
        if not _is_num(n[k]) or n[k] <= 0:
            e.at(f"{where}.{k}", "must be a number above 0")
    if by and dtype not in NUMERIC:
        e.at(where, "only a column of numbers has a unit")
    if len(by) == 2:
        e.at(where, "give divide_by or multiply_by, not both")
    return n["name"] if isinstance(n.get("name"), str) else None


def _delivered_earlier(e: _Errors, where: str, s: dict, pat, schema: dict) -> None:
    """``parts`` (what the path says about its rows) and ``earlier`` (how the source was delivered until a day)."""
    sch = s.get("schedule") if isinstance(s.get("schedule"), dict) else {}
    earlier, parts = s.get("earlier"), s.get("parts")
    patterns = [pat] if isinstance(pat, str) else []
    if earlier is not None:
        if not isinstance(earlier, list) or not earlier:
            e.at(f"{where}.earlier", "must be a non-empty list of {until, path_pattern, weekday, cadence, available_after_hours}")
        elif sch.get("cadence") == "static":
            e.at(f"{where}.earlier", "a static source has no earlier deliveries")
        else:
            days = []
            for i, x in enumerate(earlier):
                w = f"{where}.earlier[{i}]"
                if not e.keys(w, x, EARLIER_KEYS, {"until"}):
                    continue
                if not DATE_RE.match(str(x["until"])):
                    e.at(f"{w}.until", "must be the last day it was so, as YYYY-MM-DD")
                days.append(str(x["until"]))
                if len(x) == 1:
                    e.at(w, "says nothing that was different until then")
                p = x.get("path_pattern", pat)
                if not isinstance(p, str) or not p.startswith(P.DATA_ROOT_VAR + "/"):
                    e.at(f"{w}.path_pattern", "must be a string starting with ${DATA_ROOT}/")
                    continue
                patterns.append(p)
                then = {**{k: v for k, v in sch.items() if k != "weekday" or x.get("cadence", "weekly") == "weekly"},
                        **{k: x[k] for k in ("cadence", "weekday", "available_after_hours") if k in x}}
                if then.get("cadence") == "static":
                    e.at(f"{w}.cadence", "a source that is delivered one after another was never static")
                    continue
                _schedule(e, f"{w}.schedule", {k: v for k, v in then.items() if k not in ("max_silence_days", "rhythm", "said")}, s.get("format"), p)
            if len(set(days)) != len(days):
                e.at(f"{where}.earlier", "two entries end on the same day")
    named = {n for p in patterns for n in P.parts_of(p)}
    if parts is None and named:
        e.at(f"{where}.parts", f"must list the known values of {', '.join(sorted(named))}, which the path pattern names")
    elif parts is not None:
        if not isinstance(parts, dict) or not parts:
            e.at(f"{where}.parts", "must be a mapping {part of the path: [its known values]}")
            return
        for k, v in parts.items():
            if k not in named:
                e.at(f"{where}.parts.{k}", "is named by no path pattern of the source")
            if schema.get(k) != "string":
                e.at(f"{where}.parts.{k}", "must be a string column of expected_schema: every row gets the text its path has there")
            if not isinstance(v, list) or not v or not all(isinstance(x, str) and x and "/" not in x for x in v) or len(set(v)) != len(v):
                e.at(f"{where}.parts.{k}", "must be a non-empty list of different texts")
        for k in sorted(named - set(parts)):
            e.at(f"{where}.parts", f"has no values for {k!r}, which the path pattern names")
        if sch.get("cadence") == "static":
            e.at(f"{where}.parts", "only for a source whose files name a date")


def _source(e: _Errors, where: str, s) -> None:
    if not e.keys(where, s, SOURCE_KEYS, SOURCE_REQUIRED):
        return
    sid, fmt = s.get("id"), s.get("format")
    if not isinstance(sid, str) or not ID_RE.match(sid):
        e.at(f"{where}.id", "must be an identifier (letters, digits, _; starting with a letter)")
    if fmt not in FORMATS:
        e.at(f"{where}.format", f"must be one of {', '.join(FORMATS)}, not {fmt!r}")
        fmt = None
    pat = s.get("path_pattern")
    if not isinstance(pat, str) or not pat.startswith(P.DATA_ROOT_VAR + "/"):
        e.at(f"{where}.path_pattern", "must be a string starting with ${DATA_ROOT}/")
        pat = None
    elif "#" in pat:
        e.at(f"{where}.path_pattern", "no '#': name a sqlite table with reader.table")
    schema = s.get("expected_schema")
    if not isinstance(schema, dict) or not schema:
        e.at(f"{where}.expected_schema", "must be a non-empty mapping column -> type")
        schema = {}
    for c, t in schema.items():
        if not isinstance(c, str) or not c:
            e.at(f"{where}.expected_schema", f"bad column name {c!r}")
        if t not in DTYPES:
            e.at(f"{where}.expected_schema.{c}", f"type must be one of {', '.join(DTYPES)}, not {t!r}")
    al = s.get("aliases")                    # other names a file may give a declared column
    if al is not None:
        if not isinstance(al, dict) or not al:
            e.at(f"{where}.aliases", "must be a mapping {declared column: [other name, ...]}")
        else:
            seen: dict = {}
            for c, names in al.items():
                names = [names] if isinstance(names, (str, dict)) else names
                if c not in schema:
                    e.at(f"{where}.aliases.{c}", "is not a column of the source's expected_schema")
                names = [_alias(e, f"{where}.aliases.{c}", n, schema.get(c)) for n in names] if isinstance(names, list) else names
                if not isinstance(names, list) or not names or not all(isinstance(n, str) and n for n in names):
                    e.at(f"{where}.aliases.{c}", "must be a non-empty list of column names")
                    continue
                for n in names:
                    if n in schema:
                        e.at(f"{where}.aliases.{c}", f"{n!r} is itself a declared column")
                    elif n in seen and seen[n] != c:
                        e.at(f"{where}.aliases.{c}", f"{n!r} is already an alias of {seen[n]!r}")
                    seen[n] = c
    said = s.get("stored_names")             # the name of a column in the raw and cleaned layer, where it is settled
    if said is not None:
        if not isinstance(said, dict) or not said:
            e.at(f"{where}.stored_names", "must be a mapping {declared column: its stored name}")
        else:
            taken: dict = {}
            for c, n in said.items():
                if c not in schema:
                    e.at(f"{where}.stored_names.{c}", "is not a column of the source's expected_schema")
                if not isinstance(n, str) or not re.fullmatch(r"[A-Za-z][A-Za-z0-9_]*", n):
                    e.at(f"{where}.stored_names.{c}", f"{n!r} is not a name of letters, digits and underscores")
                elif taken.setdefault(n.lower(), c) != c:
                    e.at(f"{where}.stored_names.{c}", f"{n!r} is already the stored name of {taken[n.lower()]!r}")
    # which texts stand for "no value" in a column, and which only look like it (brief AC2, stage 2)
    for key, what in (("missing_values", "that stand for no value"), ("read_as_values", "that are values")):
        marks = s.get(key)
        if marks is None:
            continue
        if not isinstance(marks, dict) or not marks:
            e.at(f"{where}.{key}", f"must be a mapping {{column: [texts {what}]}}")
            continue
        for c, v in marks.items():
            if c not in schema:
                e.at(f"{where}.{key}.{c}", "is not a column of the source's expected_schema")
            elif key == "read_as_values" and schema[c] != "string":
                e.at(f"{where}.{key}.{c}", f"is a column of {schema[c]}: a word cannot be a value in it")
            if not isinstance(v, list) or not v or not all(isinstance(x, str) and x.strip() for x in v):
                e.at(f"{where}.{key}.{c}", "must be a non-empty list of texts")
            elif both := {x.strip() for x in v} & {str(x).strip() for x in ((s.get("missing_values") or {}).get(c) or [])} \
                    if key == "read_as_values" and isinstance(s.get("missing_values"), dict) else set():
                e.at(f"{where}.{key}.{c}", f"{', '.join(sorted(both))}: said to stand for no value as well (missing_values)")
    said = s.get("roles")                    # what each column is, where a person or a build settled it (roles.py)
    if said is not None:
        from ..roles import ROLES
        if not isinstance(said, dict) or not said:
            e.at(f"{where}.roles", "must be a mapping {column: what it is}")
        else:
            for c, r in said.items():
                if c not in schema:
                    e.at(f"{where}.roles.{c}", "is not a column of the source's expected_schema")
                if r not in ROLES:
                    e.at(f"{where}.roles.{c}", f"must be one of {', '.join(ROLES)}, not {r!r}")
    ways = s.get("written_as")               # how dates that are not written year first are written (moments.py)
    if ways is not None:
        from ..moments import PatternError as BadMoment, check, for_sql
        if not isinstance(ways, dict) or not ways:
            e.at(f"{where}.written_as", "must be a mapping {column: [how its dates are written, ...]}")
        else:
            for c, ps in ways.items():
                if c not in schema:
                    e.at(f"{where}.written_as.{c}", "is not a column of the source's expected_schema")
                    continue
                if not isinstance(ps, list) or not ps or not all(isinstance(p, str) for p in ps):
                    e.at(f"{where}.written_as.{c}", "must be a non-empty list, e.g. [\"DD/MM/YYYY hh:mm\"]")
                    continue
                shapes = set()
                for p in ps:
                    try:
                        check(p, schema[c])
                    except BadMoment as x:
                        e.at(f"{where}.written_as.{c}", f"{p!r} {x}")
                        continue
                    if for_sql(p)["shape"] in shapes:
                        e.at(f"{where}.written_as.{c}", f"{p!r} looks like another entry: which one a date is written in "
                                                        "could not be told")
                    shapes.add(for_sql(p)["shape"])
    zone = s.get("time_zone")                # whose clock a moment without an offset is
    if zone is not None:
        from ..moments import UNKNOWN, known
        if zone != UNKNOWN and not known(zone):
            e.at(f"{where}.time_zone", f"must be the name of a time zone (Europe/Paris, UTC) or {UNKNOWN}, not {zone!r}")
    _delivered_earlier(e, where, s, pat, schema)
    opt = s.get("optional_columns")          # columns a file of this source may lack, for every reader
    if opt is not None:
        if not isinstance(opt, list) or not opt or not all(isinstance(c, str) for c in opt):
            e.at(f"{where}.optional_columns", "must be a non-empty list of column names")
        else:
            for c in opt:
                if c not in schema:
                    e.at(f"{where}.optional_columns", f"{c!r} is not in the source's expected_schema")
    if fmt:
        _reader(e, f"{where}.reader", s.get("reader"), fmt)
    _schedule(e, f"{where}.schedule", s.get("schedule"), fmt or "", pat)
    deliv = s.get("delivery", "incremental")
    if deliv not in DELIVERY:
        e.at(f"{where}.delivery", f"must be one of {', '.join(DELIVERY)}, not {deliv!r}")
    n = s.get("max_unchanged_periods")
    if deliv == "snapshot":
        if not (_is_int(n) and n >= 0) and n != "learned":
            e.at(f"{where}.max_unchanged_periods",
                 "delivery: snapshot needs max_unchanged_periods: a non-negative integer or 'learned'")
    elif "max_unchanged_periods" in s:
        e.at(f"{where}.max_unchanged_periods", "only for delivery: snapshot")
    if "formats" in s:
        f = s["formats"]
        if not isinstance(f, dict):
            e.at(f"{where}.formats", "must be a mapping column -> regex")
        else:
            for c, rx in f.items():
                if c not in schema:
                    e.at(f"{where}.formats", f"column {c!r} is not in expected_schema")
                elif schema[c] != "string":
                    e.at(f"{where}.formats.{c}", "a format applies to string columns only")
                try:
                    re.compile(str(rx))
                except re.error as x:
                    e.at(f"{where}.formats.{c}", f"bad regex: {x}")
    if "unique" in s:
        u = s["unique"]
        if not isinstance(u, list) or not u:
            e.at(f"{where}.unique", "must be a non-empty list of keys (each a list of columns)")
        else:
            for i, key in enumerate(u):
                _columns(e, f"{where}.unique[{i}]", key, schema)
    if "critical_columns" in s:
        _columns(e, f"{where}.critical_columns", s["critical_columns"], schema)
    if "null_tolerance" in s:
        nt = s["null_tolerance"]
        if not isinstance(nt, dict):
            e.at(f"{where}.null_tolerance", "must be a mapping column -> allowed increase (0..1)")
        else:
            for c, v in nt.items():
                if c not in schema:
                    e.at(f"{where}.null_tolerance", f"column {c!r} is not in expected_schema")
                if not _is_num(v) or not 0 <= v <= 1:
                    e.at(f"{where}.null_tolerance.{c}", "must be a number in 0..1")
    if "ranges" in s:
        rg = s["ranges"]
        if not isinstance(rg, dict) or not rg:
            e.at(f"{where}.ranges", "must be a non-empty mapping column -> {learn, min, max, ...}")
        else:
            for c, r in rg.items():
                w = f"{where}.ranges.{c}"
                if c not in schema:
                    e.at(w, "column is not in expected_schema")
                elif schema[c] not in NUMERIC:
                    e.at(w, f"range checks need a numeric column ({schema[c]})")
                if not e.keys(w, r, RANGE_KEYS):
                    continue
                if "learn" in r and not isinstance(r["learn"], bool):
                    e.at(f"{w}.learn", "must be true or false")
                for k in ("min", "max", "min_exclusive", "max_exclusive"):
                    if k in r and not _is_num(r[k]):
                        e.at(f"{w}.{k}", "must be a number")
                if "min" in r and "min_exclusive" in r or "max" in r and "max_exclusive" in r:
                    e.at(w, "give min or min_exclusive (max or max_exclusive), not both")
                if not r.get("learn") and not set(r) & {"min", "max", "min_exclusive", "max_exclusive"}:
                    e.at(w, "learn: false and no bound: nothing to check (drop the entry)")
    if "closed_sets" in s:
        _columns(e, f"{where}.closed_sets", s["closed_sets"], schema)
        keys = {u[0] for u in s.get("unique") or [] if isinstance(u, list) and len(u) == 1}
        for c in s["closed_sets"] if isinstance(s["closed_sets"], list) else []:
            if c in keys:
                e.at(f"{where}.closed_sets", f"{c!r} is this source's key: an identifier is never a closed "
                                             "set (new ones appear); drop it from closed_sets")
    if "ordering" in s:
        o = s["ordering"]
        if e.keys(f"{where}.ordering", o, ORDERING_KEYS, {"time_column"}):
            tc = o.get("time_column")
            if tc not in schema:
                e.at(f"{where}.ordering.time_column", f"column {tc!r} is not in expected_schema")
            elif schema[tc] not in ("datetime", "date", "string"):
                e.at(f"{where}.ordering.time_column", "must be a datetime/date (or ISO string) column")
            for k in ("within_period", "sorted"):
                if k in o and not isinstance(o[k], bool):
                    e.at(f"{where}.ordering.{k}", "must be true or false")
            if not o.get("within_period") and not o.get("sorted"):
                e.at(f"{where}.ordering", "set within_period and/or sorted to true")
            sch = s.get("schedule") if isinstance(s.get("schedule"), dict) else {}
            if o.get("within_period") and sch.get("cadence") == "static" and not (
                    isinstance(s.get("reader"), dict)
                    and {"window_start_path", "window_end_path"} <= set(s["reader"])):
                e.at(f"{where}.ordering.within_period",
                     "a static source has no period: declare reader window_start_path/window_end_path")
    if "series" in s:
        sr = s["series"]
        if e.keys(f"{where}.series", sr, SERIES_KEYS, SERIES_KEYS):
            for k in ("entity_column", "time_column"):
                if sr.get(k) not in schema:
                    e.at(f"{where}.series.{k}", f"column {sr.get(k)!r} is not in expected_schema")
            _columns(e, f"{where}.series.value_columns", sr.get("value_columns"), schema,
                     allow_empty=True)
            sch = s.get("schedule") if isinstance(s.get("schedule"), dict) else {}
            if sch.get("cadence") in ("static", "irregular"):
                e.at(f"{where}.series", "series checks need files with a scheduled period "
                                        "(hourly, daily, weekly, monthly, quarterly or yearly)")
    if "observed" in s:
        e.keys(f"{where}.observed", s["observed"], OBSERVED_KEYS)
    if "ready" in s:
        _ready(e, f"{where}.ready", s["ready"], s, schema if isinstance(schema, dict) else {})


def _ready(e: _Errors, where: str, r, s: dict, schema: dict) -> None:
    """When a file of the source is ready to be read (pipeline_agent/readiness.py)."""
    if not e.keys(where, r, READY_KEYS):
        return
    fmt, rd = s.get("format"), s.get("reader") if isinstance(s.get("reader"), dict) else {}
    if "settle_seconds" in r and (not _is_num(r["settle_seconds"]) or r["settle_seconds"] < 0):
        e.at(f"{where}.settle_seconds", "must be a number >= 0")
    sig = r.get("signal")
    if "signal" in r and sig not in READY_SIGNALS:
        e.at(f"{where}.signal", f"must be one of {', '.join(READY_SIGNALS)}, not {sig!r}")
    if sig is not None and "settle_seconds" in r:
        e.at(f"{where}.settle_seconds", "a completion signal decides instead of the settle time: declare one of them")
    for key in ("marker", "checksum"):
        if key not in r:
            continue
        v = r[key]
        if sig != key:
            e.at(f"{where}.{key}", f"only with signal: {key}")
        elif (not isinstance(v, str) or "/" in v or "\\" in v or ("{file}" not in v and "{stem}" not in v)
              or v in ("{file}",)):
            e.at(f"{where}.{key}", "must be a file name beside the data file that contains {file} or {stem} "
                                   "and differs from the data file's own name")
    if sig == "record_count" and (fmt != "json" or not rd.get("record_count_path")):
        e.at(f"{where}.signal", "record_count needs format: json and reader.record_count_path")
    if "change" in r:
        c = r["change"]
        if e.keys(f"{where}.change", c, CHANGE_KEYS, {"kind"}):
            kind = c.get("kind")
            if kind not in CHANGE_KINDS:
                e.at(f"{where}.change.kind", f"must be one of {', '.join(CHANGE_KINDS)}, not {kind!r}")
            elif kind != "file" and (fmt != "sqlite" or not rd.get("table")):
                e.at(f"{where}.change.kind", f"{kind} is for a table source (format: sqlite with reader.table)")
            if kind == "last_value" and c.get("column") not in schema:
                e.at(f"{where}.change.column", f"column {c.get('column')!r} is not in expected_schema")
            if kind != "last_value" and "column" in c:
                e.at(f"{where}.change.column", "only with kind: last_value")
            if sig is not None and kind in ("row_count", "last_value"):
                e.at(f"{where}.change", "a table source is watched through its change signal: no completion signal")


def _ref_side(e: _Errors, where: str, side) -> None:
    if e.keys(where, side, REF_SIDE_KEYS, REF_SIDE_KEYS):
        for k in REF_SIDE_KEYS:
            if not isinstance(side.get(k), str) or not side.get(k):
                e.at(f"{where}.{k}", "must be a non-empty string")


def validate_contract(raw) -> list:
    """Every structural error in one contract document (no cross-contract or data checks)."""
    e = _Errors()
    if not e.keys("contract", raw, TOP_KEYS, TOP_REQUIRED):
        return e
    if raw.get("contract_version") != VERSION:
        e.at("contract_version", f"must be {VERSION} (got {raw.get('contract_version')!r}); "
                                 "convert older contracts with tools/convert_contracts_v2.py")
    pid = raw.get("pipeline_id")
    if not isinstance(pid, str) or not ID_RE.match(pid):
        e.at("pipeline_id", "must be an identifier")
    if "version" in raw and not _is_int(raw["version"]):
        e.at("version", "must be an integer")
    srcs = raw.get("sources")
    if not isinstance(srcs, list) or not srcs:
        e.at("sources", "must be a non-empty list")
        srcs = []
    seen = set()
    for i, s in enumerate(srcs):
        if isinstance(s, dict) and set(s) == {"shared"}:      # a reference nothing resolved (contracts/shared.py)
            e.at(f"sources[{i}]", f"references shared source {s['shared']!r}, which shared/sources.yaml does not "
                                  "declare")
            continue
        _source(e, f"sources[{i}]", s)
        sid = s.get("id") if isinstance(s, dict) else None
        if sid in seen:
            e.at(f"sources[{i}].id", f"duplicate source id {sid!r}")
        seen.add(sid)
    for i, r in enumerate(raw.get("references") or []):
        w = f"references[{i}]"
        if not e.keys(w, r, REF_KEYS, {"child", "parent"}):
            continue
        _ref_side(e, f"{w}.child", r.get("child"))
        par = r.get("parent")
        if not isinstance(par, list) or not par:
            e.at(f"{w}.parent", "must be a non-empty list of {source, column} (keys = their union)")
        else:
            for j, p in enumerate(par):
                _ref_side(e, f"{w}.parent[{j}]", p)
    if "references" in raw and not isinstance(raw["references"], list):
        e.at("references", "must be a list")
    runtime = "orchestration" in raw
    if runtime:
        _orchestration(e, raw, seen)
    for i, st in enumerate(raw.get("steps") or []):
        e.keys(f"steps[{i}]", st, STEP_KEYS, STEP_KEYS)
    for i, c in enumerate(raw.get("validation_checks") or []) if not runtime else []:
        w = f"validation_checks[{i}]"
        if not e.keys(w, c, CHECK_KEYS, {"id", "type"}):
            continue
        if c.get("type") == "referential_integrity":
            e.at(f"{w}.type", "declare referential integrity under `references` "
                              "(child/parent as {source, column}); it is not a validation check")
        if "params" in c and not isinstance(c["params"], dict):
            e.at(f"{w}.params", "must be a mapping")
    d = raw.get("destination")
    if isinstance(d, dict):
        for k in DEST_GONE:
            if k in d:
                e.at(f"destination.{k}", "is no longer part of a contract: the workspace's storage setting decides "
                                         "where the table is kept (rewrite older contracts with `pa contracts migrate`)")
        d = {k: v for k, v in d.items() if k not in DEST_GONE}
    if e.keys("destination", d, DEST_KEYS, {"table"}):
        if not isinstance(d.get("table"), str) or not d["table"]:
            e.at("destination.table", "must be a table name")
        if "load_time_column" in d and (not isinstance(d["load_time_column"], str)
                                        or not d["load_time_column"]):
            e.at("destination.load_time_column", "must be a column name")
        if "mode" in d and d["mode"] not in LOAD_MODES:
            e.at("destination.mode", f"must be one of {', '.join(LOAD_MODES)} (the default)")
        if "mode" in d and not runtime:
            e.at("destination.mode", "only for runtime contracts (with `orchestration`)")
    _kind(e, raw, runtime)
    if "build" in raw:
        e.keys("build", raw["build"], BUILD_KEYS)
    if any(k in raw for k in ("quarantine", "optional_columns", "ignored_columns")) and not runtime:
        e.at(next(k for k in ("quarantine", "optional_columns", "ignored_columns") if k in raw),
             "only for runtime contracts (with `orchestration`)")
    elif runtime:
        _containment(e, raw)
    if "change_log" in raw and not isinstance(raw["change_log"], list):
        e.at("change_log", "must be a list (one entry per contract version)")
    return e


def _kind(e: _Errors, raw: dict, runtime: bool) -> None:
    """`kind` (which kind of pipeline builds the table) and, for a dbt pipeline, `models` (the
    tables it keeps in the cleaned and the ready layer)."""
    kind = raw.get("kind", "python")
    if "kind" in raw:
        if not runtime:
            e.at("kind", "only for runtime contracts (with `orchestration`)")
        if kind not in KINDS:
            e.at("kind", f"must be one of {', '.join(KINDS)} (python is the default)")
    if "zones" in raw and raw["zones"] != "stated":
        e.at("zones", "must be `stated` (every source of this contract says whose clock its times are), or left out")
    if "landing" in raw and (kind != "dbt" or raw["landing"] is not True):
        e.at("landing", "must be true, and only for a dbt pipeline: the pipeline only lands and watches its sources")
    if kind == "dbt":
        d = raw.get("destination")
        if isinstance(d, dict) and d.get("mode", "full_refresh") != "full_refresh":
            e.at("destination.mode", "a dbt pipeline builds whole tables: leave the load mode out (raw is loaded by "
                                     "period whatever this says)")
        if raw.get("steps"):
            e.at("steps", "a dbt pipeline has no steps: its models are the .sql files beside its contract")
    if "models" not in raw:
        return
    if kind != "dbt":
        e.at("models", "only for a dbt pipeline (`kind: dbt`)")
        return
    models = raw["models"]
    if not isinstance(models, dict):
        e.at("models", "must be a mapping {cleaned: [table, ...], ready: [table, ...]}")
        return
    for k in models:
        if k not in MODEL_LAYERS:
            e.at(f"models.{k}", f"unknown layer (allowed: {', '.join(MODEL_LAYERS)}; raw holds one table per source)")
    seen = set()
    for layer in MODEL_LAYERS:
        names = models.get(layer)
        if names is None:
            continue
        if not isinstance(names, list) or not names:
            e.at(f"models.{layer}", "must be a non-empty list of table names")
            continue
        for i, n in enumerate(names):
            if not isinstance(n, str) or not ID_RE.match(n):
                e.at(f"models.{layer}[{i}]", "must be a table name (letters, digits and underscores)")
            elif n in seen:
                e.at(f"models.{layer}[{i}]", f"{n!r} is named twice")
            else:
                seen.add(n)
    d = raw.get("destination")
    table = d.get("table") if isinstance(d, dict) else None
    ready = models.get("ready")
    if isinstance(ready, list) and ready and table not in ready:
        e.at("models.ready", f"must name the destination table ({table!r})")


def _containment(e: _Errors, raw: dict) -> None:
    """`quarantine` (row rules that contain instead of block) and `optional_columns`."""
    srcs = {s["id"]: s for s in raw.get("sources") or [] if isinstance(s, dict) and s.get("id")}
    opt = raw.get("optional_columns")
    if opt is not None:
        if not isinstance(opt, dict):
            e.at("optional_columns", "must be a mapping {source id: [column, ...]}")
        else:
            for sid, cols in opt.items():
                w = f"optional_columns.{sid}"
                if sid not in srcs:
                    e.at(w, "is not a source of this contract")
                elif not isinstance(cols, list) or not cols or not all(isinstance(c, str) for c in cols):
                    e.at(w, "must be a non-empty list of column names")
                else:
                    schema = srcs[sid].get("expected_schema") or {}
                    for c in cols:
                        if c not in schema:
                            e.at(w, f"{c!r} is not in the source's expected_schema")
    ign = raw.get("ignored_columns")
    if ign is not None:
        # columns a source delivers that a person decided this pipeline does not load: known, and
        # not raised as a new column again
        if not isinstance(ign, dict):
            e.at("ignored_columns", "must be a mapping {source id: [column, ...]}")
        else:
            for sid, cols in ign.items():
                w = f"ignored_columns.{sid}"
                if sid not in srcs:
                    e.at(w, "is not a source of this contract")
                elif not isinstance(cols, list) or not cols or not all(isinstance(c, str) and c for c in cols):
                    e.at(w, "must be a non-empty list of column names")
                else:
                    # a shared source may load a column for another table that this one goes on ignoring
                    schema = {} if isinstance(srcs[sid], SharedDecl) else srcs[sid].get("expected_schema") or {}
                    for c in cols:
                        if c in schema:
                            e.at(w, f"{c!r} is in the source's expected_schema: a column is either loaded or ignored")
    rules = raw.get("quarantine")
    if rules is None:
        return
    if not isinstance(rules, list):
        e.at("quarantine", "must be a list of rules")
        return
    seen = set()
    for i, r in enumerate(rules):
        w = f"quarantine[{i}]"
        if not e.keys(w, r, QUARANTINE_KEYS, {"id", "source", "rule", "max_fraction"}):
            continue
        if not {"id", "source", "rule", "max_fraction"} <= set(r):
            continue
        if not isinstance(r["id"], str) or not ID_RE.match(r["id"]):
            e.at(f"{w}.id", "must be an identifier")
        elif r["id"] in seen:
            e.at(f"{w}.id", f"duplicate rule id {r['id']!r}")
        seen.add(r["id"])
        mf = r["max_fraction"]
        if not _is_num(mf) or not 0 < mf < 1:
            e.at(f"{w}.max_fraction", "must be a number above 0 and below 1: the largest share of one "
                                      "file's rows this rule may set aside before the run is stopped")
        src = srcs.get(r["source"])
        if src is None:
            e.at(f"{w}.source", "is not a source of this contract")
            continue
        schema = src.get("expected_schema") or {}
        kind = r["rule"]
        if kind not in QUARANTINE_RULES:
            e.at(f"{w}.rule", f"must be one of {', '.join(QUARANTINE_RULES)}")
            continue
        allowed = {"id", "source", "rule", "max_fraction", "description"} | {
            "out_of_range": {"column", "min", "max", "min_exclusive", "max_exclusive"},
            "null": {"column"}, "padded": {"column"}, "orphan": {"column", "parent"},
            "frozen_run": {"columns", "min_run"}, "unparseable": set(), "repeated": set(), "named": {"file", "rows", "same"}}[kind]
        for k in sorted(set(r) - allowed):
            e.at(f"{w}.{k}", f"does not apply to rule {kind}")
        if kind in ("out_of_range", "null", "orphan", "padded") and r.get("column") not in schema:
            e.at(f"{w}.column", "must be a column of the source's expected_schema")
        if kind == "out_of_range":
            bounds = [k for k in ("min", "max", "min_exclusive", "max_exclusive") if k in r]
            if not bounds:
                e.at(w, "an out_of_range rule needs min, max, min_exclusive or max_exclusive")
            for k in bounds:
                if not _is_num(r[k]):
                    e.at(f"{w}.{k}", "must be a number")
        if kind == "orphan":
            par = r.get("parent")
            if not isinstance(par, list) or not par:
                e.at(f"{w}.parent", "must be a non-empty list of {source, column} (keys = their union)")
            else:
                for j, p in enumerate(par):
                    _ref_side(e, f"{w}.parent[{j}]", p)
                    if isinstance(p, dict) and p.get("source") not in srcs:
                        e.at(f"{w}.parent[{j}].source", "must be a source of this contract (the run reads "
                                                        "the parent keys from it)")
        if kind == "frozen_run":
            cols = r.get("columns")
            if not isinstance(cols, list) or not cols or any(c not in schema for c in cols):
                e.at(f"{w}.columns", "must be a non-empty list of columns of the source's expected_schema")
            if not _is_int(r.get("min_run")) or r.get("min_run", 0) < 2:
                e.at(f"{w}.min_run", "must be an integer of at least 2")
            if not isinstance(src.get("series"), dict):
                e.at(f"{w}.source", "a frozen_run rule needs the source's `series` (entity and time column)")
        if kind == "named":
            rows, same = r.get("rows"), r.get("same")
            if not isinstance(r.get("file"), str) or not r.get("file"):
                e.at(f"{w}.file", "must name the one file the rows are in, from the data folder")
            if not isinstance(rows, list) or not rows or any(not _is_int(x) or x < 1 for x in rows) or len(set(rows)) != len(rows):
                e.at(f"{w}.rows", "must be a list of different row numbers; the first row of the file is 1")
            elif not isinstance(same, list) or len(same) != len(rows) or any(not isinstance(x, str) for x in same):
                e.at(f"{w}.same", "must hold one mark of the content per row, in the order of rows")
        if kind == "unparseable" and src.get("format") != "jsonl":
            e.at(f"{w}.rule", "unparseable applies to line-based sources (format jsonl)")


def _orchestration(e: _Errors, raw: dict, source_ids: set) -> None:
    """A runtime contract (docs/runtime.md): how Airflow runs it and the typed checks it declares."""
    from .checktypes import validate_check
    o = raw.get("orchestration")
    if e.keys("orchestration", o, ORCH_KEYS, {"schedule", "start_date"}):
        sch = o.get("schedule")
        if not isinstance(sch, str) or not (sch in SCHEDULE_PRESETS or CRON_RE.match(sch)):
            e.at("orchestration.schedule", f"must be one of {', '.join(SCHEDULE_PRESETS)} or a 5-field "
                                           f"cron expression, not {sch!r}")
        sd = o.get("start_date")
        if not isinstance(sd, str) or not DATE_RE.match(sd):
            e.at("orchestration.start_date", "must be a date YYYY-MM-DD in the past (quoted)")
        for k in ("retries", "retry_delay_minutes"):
            if k in o and (not _is_num(o[k]) or o[k] < 0 or (k == "retries" and not _is_int(o[k]))):
                e.at(f"orchestration.{k}", "must be a number >= 0" + (" (integer)" if k == "retries" else ""))
    if raw.get("steps"):
        e.at("steps", "a runtime contract has no steps: the runtime runs extract, transform, "
                      "validate and load (docs/runtime.md)")
    checks = raw.get("validation_checks")
    if not isinstance(checks, list) or not checks:
        e.at("validation_checks", "a runtime contract declares at least one validation check")
        return
    ids = set()
    for i, c in enumerate(checks):
        w = f"validation_checks[{i}]"
        if not e.keys(w, c, CHECK_KEYS, {"id", "type"}):
            continue
        cid = c.get("id")
        if not isinstance(cid, str) or not ID_RE.match(cid):
            e.at(f"{w}.id", "must be an identifier")
        elif cid in ids:
            e.at(f"{w}.id", f"duplicate check id {cid!r}")
        ids.add(cid)
        if not isinstance(c.get("assumed", True), bool):
            e.at(f"{w}.assumed", "must be true or false")
        for k in ("stated", "confirmed"):
            if k in c and (not isinstance(c[k], str) or not c[k].strip()):
                e.at(f"{w}.{k}", "must be a non-empty string")
        for msg in validate_check(w, c, {x for x in source_ids if isinstance(x, str)}):
            e.append(msg)


def _comparable(s: dict) -> dict:
    return {k: v for k, v in s.items() if k != "observed"}


def shared_sources(contracts: dict) -> list:
    """Sources read by more than one contract: [{source, contracts, identical, differing_fields}].
    ``contracts`` maps a name (file) -> raw document (resolved or not: a reference counts)."""
    by: dict = {}
    for name, raw in sorted(contracts.items()):
        for s in (raw.get("sources") or []) if isinstance(raw, dict) else []:
            if isinstance(s, dict) and set(s) == {"shared"}:
                by.setdefault(s["shared"], []).append((name, {}))
            elif isinstance(s, dict) and s.get("id"):
                by.setdefault(s["id"], []).append((name, _comparable(s)))
    out = []
    for sid, decls in sorted(by.items()):
        if len(decls) < 2:
            continue
        first = decls[0][1]
        fields = sorted({k for _, d in decls[1:] for k in set(first) | set(d) if first.get(k) != d.get(k)})
        out.append({"source": sid, "contracts": [n for n, _ in decls], "identical": not fields,
                    "differing_fields": fields})
    return out


def closed_identifiers(contracts: dict) -> list:
    """[(contract name, source id, column, reference's contract)]: a closed set declared on a column
    that is the child of a reference. The reference already says which values may appear; a closed
    set on an identifier turns every new entity into an incident."""
    children: dict = {}
    for name, raw in sorted(contracts.items()):
        for r in raw.get("references") or []:
            children.setdefault((r["child"]["source"], r["child"]["column"]), name)
    out = []
    for name, raw in sorted(contracts.items()):
        for s in raw.get("sources") or []:
            for c in s.get("closed_sets") or []:
                if (s["id"], c) in children:
                    out.append((name, s["id"], c, children[(s["id"], c)]))
    return out


def stale_contracts(contracts: dict) -> set:
    """Names of contracts that no longer validate on their own under the current rules: such a
    contract has to be replaced, and nobody is asked to copy its declarations."""
    return {name for name, raw in contracts.items() if validate_contract(raw)} | {
        name for name, _, _, _ in closed_identifiers(contracts)}


def validate_set(contracts: dict, superseded=()) -> list:
    """Cross-contract errors. ``contracts`` maps a name (file) -> raw document (already valid).

    ``superseded``: contracts known to be invalid on their own (stale_contracts), given when a
    replacement is being validated next to them: their source declarations are not what a shared
    source is compared with, and their own errors are not repeated here."""
    from .shared import DIR, FILE, SharedDecl, files_key
    e = _Errors()
    defs: dict = {}
    files: dict = {}
    superseded = set(superseded)
    once = (f"a source is declared once: move it to {DIR}/{FILE} and reference it from each contract as "
            "`- {shared: <id>}` (`pa contracts share` does this)")
    for name, raw in sorted(contracts.items(), key=lambda kv: (kv[0] in superseded, kv[0])):
        for s in raw.get("sources") or []:
            mine = not isinstance(s, SharedDecl)        # declared in this contract, not a reference
            if s["id"] in defs and name not in superseded:
                first, other = defs[s["id"]]
                if mine or not isinstance(other, SharedDecl):
                    where = first if not isinstance(other, SharedDecl) else f"{DIR}/{FILE}"
                    how = "also declared" if _comparable(other) == _comparable(s) else "declared differently"
                    e.at(f"{name}: sources.{s['id']}", f"{how} in {where}: {once}")
            key = files_key(s)
            if key in files and files[key][1] != s["id"] and name not in superseded:
                e.at(f"{name}: sources.{s['id']}",
                     f"declares the same files as source {files[key][1]!r} ({files[key][0]}): two declarations "
                     "of the same files; use that source")
            if key is not None:
                files.setdefault(key, (name if mine else f"{DIR}/{FILE}", s["id"]))
            defs.setdefault(s["id"], (name, s))
    for name, sid, col, ref in closed_identifiers(contracts):
        if name not in superseded:
            e.at(f"{name}: sources.{sid}.closed_sets",
                 f"{col!r} is the child of a reference" + (f" (in {ref})" if ref != name else "")
                 + ": an identifier is never a closed set (new ones appear; the reference checks "
                   "them); drop it from closed_sets")
    for name, raw in sorted(contracts.items()):
        for i, r in enumerate(raw.get("references") or []):
            for where, side in [(f"references[{i}].child", r["child"])] + [
                    (f"references[{i}].parent[{j}]", p) for j, p in enumerate(r["parent"])]:
                d = defs.get(side["source"])
                if d is None:
                    e.at(f"{name}: {where}", f"unknown source {side['source']!r} (no contract declares it)")
                elif side["column"] not in d[1]["expected_schema"]:
                    e.at(f"{name}: {where}", f"source {side['source']!r} has no column {side['column']!r}")
    return e
