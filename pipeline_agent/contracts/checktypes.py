"""Validation check types a runtime pipeline may declare (contract `validation_checks`).

Pure data plus a validator, shared by the contract validator (contracts/schema.py) and the runtime
that executes them (runtime/checks.py). Every check is an assertion about the destination table
the run built, evaluated before the table is swapped in. docs/runtime.md documents each type.

    type             params
    row_count        min (default 1), max, equals_rows_of: <source id>,
                     equals_distinct_of: {source: <source id>, columns: [...]}
    unique           columns: [...]                       the combination is unique
    not_null         columns: [...]                       no null and no empty text
    columns          columns: [...], ordered: bool        the table has exactly these columns (the
                                                          load-time column is implied)
    accepted_values  column, values: [...]                every non-null value is listed
    range            column, min / max / min_exclusive / max_exclusive (at least one)
    format           column, kind: date | datetime | regex, pattern (regex only)
    foreign_key      column, source, source_column        every non-null value occurs in that
                                                          column of a source of this contract
    reconcile        column, source, equals, where        (dbt) the total of the column is the total of the
                                                          expression ``equals`` over the rows of the source's
                                                          cleaned table (those ``where`` selects), repeats included;
                 times: {list, separator, of, on}         ... each row counted once per entry of the list in its column
                                                          ``list`` (a|b|c), or in the row of the source ``of`` whose
                                                          columns ``on`` gives have the same values ({mine: theirs}).
                                                          The platform counts the entries itself, in the data
    custom           any params                           implemented by the pipeline with
                                                          @pipeline.check("<id>")
"""
from __future__ import annotations

import re

LIST, STR, NUM, INT, BOOL, ANY, MAP = "list", "str", "num", "int", "bool", "any", "map"

CHECK_TYPES: dict = {
    "row_count": {"params": {"min": INT, "max": INT, "equals_rows_of": STR, "equals_distinct_of": MAP},
                  "required": set()},
    "unique": {"params": {"columns": LIST}, "required": {"columns"}},
    "not_null": {"params": {"columns": LIST}, "required": {"columns"}},
    "columns": {"params": {"columns": LIST, "ordered": BOOL}, "required": {"columns"}},
    "accepted_values": {"params": {"column": STR, "values": LIST}, "required": {"column", "values"}},
    "range": {"params": {"column": STR, "min": NUM, "max": NUM, "min_exclusive": NUM,
                         "max_exclusive": NUM}, "required": {"column"}},
    "format": {"params": {"column": STR, "kind": STR, "pattern": STR}, "required": {"column", "kind"}},
    "foreign_key": {"params": {"column": STR, "source": STR, "source_column": STR},
                    "required": {"column", "source", "source_column"}},
    "reconcile": {"params": {"column": STR, "source": STR, "equals": STR, "where": STR, "times": MAP},
                  "required": {"column", "source", "equals"}},
    "custom": {"params": None, "required": set()},
}
# what an expression of a reconcile check may not hold: it is worked out for ONE delivered row, so it can
# neither look at other rows nor leave repeats out
NOT_OF_ONE_ROW = re.compile(r"\b(select|distinct|over|from|join|union|group|having|limit|sum|count|avg|min|max)\b|[;{}]|--|/\*", re.I)
FORMAT_KINDS = ("date", "datetime", "regex")


def _ok(kind: str, v) -> bool:
    if kind == LIST:
        return isinstance(v, list) and bool(v)
    if kind == STR:
        return isinstance(v, str) and bool(v)
    if kind == INT:
        return isinstance(v, int) and not isinstance(v, bool) and v >= 0
    if kind == NUM:
        return isinstance(v, (int, float)) and not isinstance(v, bool)
    if kind == BOOL:
        return isinstance(v, bool)
    if kind == MAP:
        return isinstance(v, dict)
    return True


def _times(where: str, t) -> list:
    if t is None or not isinstance(t, dict):
        return []
    out = [f"{where}: unknown key {k!r} (allowed: list, separator, of, on)" for k in sorted(set(t) - {"list", "separator", "of", "on"})]
    out += [f"{where}: needs {k!r}, a non-empty string" for k in ("list", "separator") if not _ok(STR, t.get(k))]
    if ("of" in t) != ("on" in t):
        out.append(f"{where}: 'of' (the source that holds the list) and 'on' ({{column of the rows: column there}}) go together")
    if "on" in t and not (isinstance(t["on"], dict) and t["on"] and all(_ok(STR, k) and _ok(STR, v) for k, v in t["on"].items())):
        out.append(f"{where}.on: must be {{column of the rows: column of the source that holds the list}}")
    return out


def validate_check(where: str, check: dict, source_ids: set) -> list:
    """Errors for one runtime validation check (structure of `params` by type)."""
    errors = []
    typ = check.get("type")
    spec = CHECK_TYPES.get(typ)
    if spec is None:
        return [f"{where}.type: unknown check type {typ!r} (known: {', '.join(CHECK_TYPES)})"]
    params = check.get("params") or {}
    if not isinstance(params, dict):
        return [f"{where}.params: must be a mapping"]
    if spec["params"] is not None:
        for k in sorted(set(params) - set(spec["params"])):
            errors.append(f"{where}.params: unknown parameter {k!r} for {typ} "
                          f"(allowed: {', '.join(spec['params'])})")
        for k in sorted(spec["required"] - set(params)):
            errors.append(f"{where}.params: {typ} needs {k!r}")
        for k, kind in spec["params"].items():
            if k in params and not _ok(kind, params[k]):
                errors.append(f"{where}.params.{k}: must be {dict(list='a non-empty list', str='a non-empty string', num='a number', int='an integer >= 0', bool='true or false', map='a mapping').get(kind, kind)}")
    if typ == "range" and not {"min", "max", "min_exclusive", "max_exclusive"} & set(params):
        errors.append(f"{where}.params: range needs at least one of min, max, min_exclusive, max_exclusive")
    if typ == "format":
        kind = params.get("kind")
        if kind not in FORMAT_KINDS:
            errors.append(f"{where}.params.kind: must be one of {', '.join(FORMAT_KINDS)}")
        if kind == "regex":
            try:
                re.compile(str(params.get("pattern", "")))
            except re.error as e:
                errors.append(f"{where}.params.pattern: not a regular expression ({e})")
            if not params.get("pattern"):
                errors.append(f"{where}.params: format kind regex needs 'pattern'")
        elif "pattern" in params:
            errors.append(f"{where}.params.pattern: only for kind regex")
    if typ == "reconcile":
        for k in ("equals", "where"):
            hit = NOT_OF_ONE_ROW.search(str(params.get(k) or ""))
            if hit:
                errors.append(f"{where}.params.{k}: is worked out for one delivered row, so it cannot hold {hit.group(0)!r}")
        errors += _times(f"{where}.params.times", params.get("times"))
    named = []
    if typ == "reconcile" and isinstance(params.get("times"), dict):
        named.append(params["times"].get("of"))
    if typ in ("foreign_key", "reconcile"):
        named.append(params.get("source"))
    if typ == "row_count":
        named.append(params.get("equals_rows_of"))
        eq = params.get("equals_distinct_of")
        if isinstance(eq, dict):
            extra = set(eq) - {"source", "columns"}
            if extra or not isinstance(eq.get("source"), str) or not _ok(LIST, eq.get("columns")):
                errors.append(f"{where}.params.equals_distinct_of: must be {{source, columns: [...]}}")
            named.append(eq.get("source"))
    for sid in named:
        if sid is not None and sid not in source_ids:
            errors.append(f"{where}.params: names source {sid!r}, which this contract does not declare")
    return errors
