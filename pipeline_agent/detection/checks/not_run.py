"""Checks that could not run, said as findings: a check that cannot find what it needs in a file it was to
judge never passes it over in silence (brief X9, A1).

What a check needs is what the contract names for it: the columns of a key, of a range, of a closed set, the
time of an order or of a series, both sides of a reference. Three things can be wrong:

  * the column is declared for the source and the file does not have it. The schema family reports that as a
    missing or a renamed column; that finding then lists the checks that could not run because of it
    (``checks_not_run``), and no second finding is made of the same fact;
  * the contract names a column for a check that the source does not have and does not declare:
    ``checks.not_run:<column>``;
  * the column is there and none of its values is what the check reads (a time that is no time, a number
    that is no number), and no type finding says so: ``checks.not_run:<column>`` too.

A reference whose parent file is missing or unreadable is not judged that day: ``checks.waits:<column>``, for
information (the parent's own finding is the one to act on).

A column the pipeline's contract marks optional may be absent: the finding is not made for that pipeline
(manifest.accepts), because a person already accepted that there is nothing to check in such a file."""
from __future__ import annotations

from ..manifest import SourceSpec
from .common import as_number, emit, parse_ts

NOT_RUN, WAITS = "checks.not_run", "checks.waits"
FAILED = "checks.failed"                # the check itself stopped with an error (brief AC, stage 1)

REPEATS, RANGE, LISTED = "repeated records", "values outside the usual range", "values outside the allowed list"
PERIOD, ORDER, SERIES, KNOWN = "dates outside the period", "records out of order", "gaps in a series", "references to unknown records"


def failed(ctx, spec: SourceSpec, name: str, what: str, ex: Exception, files=()):
    """A check that stopped with an error, as a finding: the other checks of the file are made all the same, and
    nobody takes a check that was never finished for one that found nothing."""
    from ..incidents import Finding
    from ..config import resolve_severity
    kind = f"{FAILED}:{name}"
    ctx.stats.fire(kind)
    why = " ".join(str(ex).split())[:300]
    return Finding(spec.source_id, kind, "checks", resolve_severity(ctx.cfg(spec), kind), {"check": what},
                   {"check": what, "error": f"{type(ex).__name__}: {why}" if why else type(ex).__name__}, sorted(files))


def needs(spec: SourceSpec) -> dict:
    """{column: [what is checked with it]} of the checks the contract names a column for."""
    out: dict = {}

    def add(col, what):
        if col and what not in out.setdefault(col, []):
            out[col].append(what)
    for key in spec.unique_keys:
        for c in key:
            add(c, REPEATS)
    for c in spec.ranges:
        add(c, RANGE)
    for c in spec.closed_sets:
        add(c, LISTED)
    if spec.ordering:
        for flag, what in (("within_period", PERIOD), ("sorted", ORDER)):
            if spec.ordering.get(flag):
                add(spec.ordering.get("time_column"), what)
    for c in ((spec.series.get("entity_column"), spec.series.get("time_column"), *(spec.series.get("value_columns") or []))
              if spec.series else ()):
        add(c, SERIES)
    return out


def _unusable(spec: SourceSpec, p, col: str, tokens) -> str | None:
    """Why no value of a delivered column can be used by the check that reads it, or None."""
    vals = [v for r in p.records if (v := r.get(col)) is not None and not (isinstance(v, str) and v.strip() in tokens)]
    if not vals or (p.bad_values.get(col) or {}).get("bad"):
        return None                                    # nothing to judge, or the type finding says it
    times = {(spec.ordering or {}).get("time_column"), (spec.series or {}).get("time_column")} - {None}
    if col in times and all(parse_ts(v) is None for v in vals):
        return "none of its values can be read as a time"
    if col in spec.ranges and all(as_number(v) is None for v in vals):
        return "none of its values is a number"
    return None


def check_not_run(spec: SourceSpec, profiles: list, ctx) -> list:
    wanted = needs(spec)
    tokens = frozenset(ctx.cfg(spec)["nulls"]["null_tokens"])
    per: dict = {}
    for p in profiles:
        if not p.readable or not p.records:
            continue                                   # an unreadable or empty file is the freshness family's to report
        for col, what in wanted.items():
            if col in p.columns:
                why = _unusable(spec, p, col, tokens)
            elif col in spec.expected_schema:
                ctx.stats.evaluate("checks.not_run_with_the_missing_column")
                continue                               # the schema finding on this file lists what could not run
            else:
                why = "the file has no such column, and the source does not declare one"
            if why:
                per.setdefault(col, {})[p.rel] = {"why": why, "checks_not_run": what}
    return [not_run(ctx, spec, col, files) for col, files in sorted(per.items())]


def not_run(ctx, spec: SourceSpec, col: str, per_file: dict, kind: str = NOT_RUN):
    return emit(ctx, spec, "checks", f"{kind}:{col}", kind, False,
                {"column_needed": col, "checks": sorted({w for d in per_file.values() for w in d["checks_not_run"]})}, per_file)
