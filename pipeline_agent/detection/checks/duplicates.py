"""Duplicates family: repeated primary-key values within one day's data for a source.

Keys come from the contract's ``unique`` declarations.
The day's data is every file the calendar expects for that date, so a row delivered twice
across two hourly pages is caught as well as one repeated inside a single file. With no
declared key the check falls back to fully identical rows. A key of several columns may have an empty
part: the records that share its filled parts and have the same ones empty share the key. Where a file does not
have a column of the key at all, the rest of the key does not tell records apart: only equal rows are repeats.
"""
from __future__ import annotations

import json
from collections import defaultdict

from ...contracts import rowrules as RR
from ..manifest import SourceSpec
from ..readers import FileProfile
from .common import emit
from .context import Context


def repeated_rows(records: list) -> int:
    """How many rows are a further copy of a row before them, equal in every column."""
    seen: set = set()
    n = 0
    for rec in records:
        ident = json.dumps(rec, sort_keys=True, default=str)
        n += ident in seen
        seen.add(ident)
    return n


def _usual_share(spec, ctx, rel: str) -> float:
    """The share of repeated rows that is usual, for a source whose rows nothing identifies: there two equal
    rows can be two things that happened. 0 without a history to say so."""
    from .. import recent as RC
    b = RC.bands(ctx, spec, "repeats", "duplicates.row", lambda f: f.get("repeats"),
                 RC.min_need(ctx, spec, "repeats")).get(rel)
    return max(b.hi, 0.0) if b is not None else 0.0


def check_duplicates(spec: SourceSpec, profiles: list[FileProfile], ctx: Context) -> list:
    cfg = ctx.cfg(spec)["duplicates"]
    tolerance = cfg["max_duplicate_keys"]
    keys = list(spec.unique_keys) or ([("*",)] if cfg["fallback_full_row"] else [])
    findings = []
    readable = [p for p in profiles if p.readable and p.records]
    for key in keys:
        ctx.stats.evaluate("duplicates.key")
        seen: dict = {}
        dup_values: dict = defaultdict(int)
        differ, pairs = 0, []
        files: dict = defaultdict(int)
        for p in readable:
            part_absent = key != ("*",) and any(c not in p.columns for c in key)
            for rec in p.records:
                if key == ("*",):
                    ident = json.dumps(rec, sort_keys=True, default=str)
                else:
                    vals = RR.key_of(key, rec)       # part of a key may be empty; a record without any part has no key
                    if vals is None:
                        continue
                    ident = vals
                if ident in seen:
                    first = seen[ident][1]
                    if part_absent and not RR.same_record(first, rec):
                        continue
                    if key != ("*",) and not RR.same_record(first, rec):
                        differ += 1                       # another record under the same key, not a copy
                        if len(pairs) < 3:
                            pairs.append({"key": dict(zip(key, vals)), "differs_in": {
                                c: [first.get(c), rec.get(c)] for c in rec if not RR.same_record(
                                    {c: first.get(c)}, {c: rec.get(c)})}})
                    dup_values[ident if key != ("*",) else "row"] += 1
                    files[p.rel] += 1
                    files[seen[ident][0]] += 0  # the first copy's file is affected too
                else:
                    seen[ident] = (p.rel, rec)
        n = len(dup_values) if key != ("*",) else sum(dup_values.values())
        ctx.stats.utilisation("duplicates.key", n, tolerance + 1)
        usual = {}
        if key == ("*",) and n > tolerance:
            rows = {p.rel: p.row_count for p in readable}
            usual = {r: _usual_share(spec, ctx, r) for r in files}
            files = {r: c for r, c in files.items() if rows.get(r) and c / rows[r] > usual[r]}
        if n > tolerance and files:
            cid = "duplicates.row" if key == ("*",) else f"duplicates.key:{'+'.join(key)}"
            counted = {p.rel: p.row_count for p in readable}
            examples = [str(k)[:60] for k in list(dup_values)[:3]]
            findings.append(emit(
                ctx, spec, "duplicates", cid, "duplicates.key",
                key != ("*",) and any(c in spec.key_columns for c in key),
                {"max_duplicate_keys": tolerance,
                 **({"usual_share_of_repeated_rows": round(max(usual.values()), 4)} if any(usual.values()) else {})},
                {r: {"duplicate_keys": n, "extra_copies": c, "rows": counted.get(r), "examples": examples,
                     **({"rows_that_differ": differ, "differing": pairs} if differ else {})}
                 for r, c in sorted(files.items())},
                rule={"rule": "repeat", "key": list(key)}))
    return findings
