"""What each column of a source IS (docs/columns.md), decided from its values and never from its name:

    identifier       names a record, or refers to one: the source's key, a column of a reference, text that is
                     almost never the same twice within a file
    running number   only ever goes up: a serial number, the reading of a meter
    moment in time   a date or a time
    measurement      a number that says how much
    category         a few values that come back
    free text        anything else that is written

The checks apply by it. A running number, an identifier and a moment have no usual range: the largest value so far
comes with every delivery and says nothing. Only a measurement can be stuck at one value. The contract may state a
role itself (``roles:`` of a source); it is then the one that counts. Otherwise it is learned with the other values
of the history (`pa learn`), with the evidence for it, and the page of the source shows both."""
from __future__ import annotations

import statistics

IDENTIFIER, RUNNING, MOMENT, MEASUREMENT, CATEGORY, TEXT = (
    "identifier", "running number", "moment in time", "measurement", "category", "free text")
ROLES = (IDENTIFIER, RUNNING, MOMENT, MEASUREMENT, CATEGORY, TEXT)
NO_RANGE = (IDENTIFIER, RUNNING, MOMENT)              # no usual range is learned for these
NUMBERS = ("int64", "float64")


def markers(values: list, numbers_or_dates, words) -> list:
    """The texts in a column that stand for "no value": they are among the known ways of writing it (``words``, or
    signs only), they come back, and everything else in the column is a number or a date (``numbers_or_dates``: does
    a value fit). [] when the column is something else."""
    odd: dict = {}
    fits = 0
    for v in values:
        if numbers_or_dates(v):
            fits += 1
        elif isinstance(v, str):
            odd[v.strip()] = odd.get(v.strip(), 0) + 1
        else:
            return []
    known = {str(w).casefold() for w in words}
    if not odd or not fits or any(t.casefold() not in known and any(ch.isalnum() for ch in t) for t in odd):
        return []
    return sorted(odd)


def of_number(per_file: list, cfg: dict, key: bool = False, refers: bool = False) -> tuple:
    """(role, why) of a column of numbers. ``per_file``: its values in every file, oldest first."""
    per_file = [xs for xs in per_file if xs]
    if key:
        return IDENTIFIER, "it is what the source's records are known by"
    if refers:
        return IDENTIFIER, "it refers to a record of another source"
    if not per_file:
        return MEASUREMENT, "it holds numbers"
    rules = cfg["roles"]
    whole = all(float(x).is_integer() for xs in per_file for x in xs)
    distinct = {x for xs in per_file for x in xs}
    size = statistics.median(len(xs) for xs in per_file)
    if whole and size >= rules["min_values"]:
        alone = statistics.median(len(set(xs)) / len(xs) for xs in per_file)
        if len(per_file) >= rules["min_files"]:
            up = sum(min(b) > max(a) for a, b in zip(per_file, per_file[1:])) / (len(per_file) - 1)
        else:
            up = 1.0 if len(per_file) == 1 and per_file[0] == sorted(per_file[0]) else 0.0
        if alone >= rules["unique_share"] and up >= rules["up_share"]:
            return RUNNING, "almost no value comes twice, and every file goes on above the one before it"
    if whole and len(distinct) <= 2 and sum(map(len, per_file)) >= rules["min_values"]:
        return CATEGORY, "it holds two values and no other"
    return MEASUREMENT, "its values are numbers that go up and down"


def of_counter(steps_up: int, steps_down: int, cfg: dict) -> tuple | None:
    """(running number, why) when the readings of the same thing only go up; None when they do not."""
    moves = steps_up + steps_down
    if moves >= cfg["running"]["moves_min"] and steps_up / moves >= cfg["running"]["agree_share"]:
        return RUNNING, "for the same thing it only goes up, like the reading of a meter"
    return None


def of_text(per_file: list, cfg: dict, key: bool = False, refers: bool = False) -> tuple:
    """(role, why) of a column of text."""
    if key:
        return IDENTIFIER, "it is what the source's records are known by"
    if refers:
        return IDENTIFIER, "it refers to a record of another source"
    per_file = [xs for xs in per_file if xs]
    if not per_file:
        return TEXT, "it holds nothing yet"
    lrn, rules = cfg["learning"], cfg["roles"]
    seen: dict = {}
    for xs in per_file:
        for v in set(xs):
            seen[v] = seen.get(v, 0) + 1
    total = sum(map(len, per_file))
    often = lrn["closed_set_min_periods"] if len(per_file) > 1 else 1
    back = {v for v, n in seen.items() if n >= often}
    covered = sum(v in back for xs in per_file for v in xs) / total
    # a value has to come back to be a category; in a single file that is: more than once in it
    few = back and len(back) <= lrn["vocabulary_max_values"] and covered >= lrn["vocabulary_min_coverage"] and len(seen) < total
    alone = statistics.median(len(set(xs)) / len(xs) for xs in per_file)
    words = statistics.mean(len(str(v).split()) for xs in per_file for v in xs[:200])
    if statistics.median(map(len, per_file)) >= rules["min_values"] and alone >= rules["unique_share"] and words < 2:
        return IDENTIFIER, "almost no value comes twice in a file"
    if few:
        return CATEGORY, f"{len(back):,} values come back again and again"
    return TEXT, "its values are written freely"


def decide(dtype: str, per_file: list, cfg: dict, key: bool = False, refers: bool = False) -> tuple:
    """(role, why) from a column's type and its values, file by file, oldest first (nothing, and what stands for
    nothing, left out)."""
    if dtype in ("date", "datetime"):
        return MOMENT, "its values are dates or times"
    if dtype == "bool":
        return CATEGORY, "it says yes or no"
    if dtype in NUMBERS:
        from .detection.checks.common import as_number
        return of_number([[x for v in xs if (x := as_number(v)) is not None] for xs in per_file], cfg, key, refers)
    return of_text([[str(v) for v in xs] for xs in per_file], cfg, key, refers)


def learned(spec, profiles: list, cfg: dict, refers=()) -> dict:
    """{column: {"role", "why"}} of a source from its files, oldest first. ``refers``: columns of a reference."""
    keys = {k[0] for k in spec.unique_keys if len(k) == 1}
    tokens = set(cfg["nulls"]["null_tokens"])
    out: dict = {}
    for col, dtype in spec.expected_schema.items():
        per = [[v for r in p.records if (v := r.get(col)) is not None and not (isinstance(v, str) and v.strip() in tokens)]
               for p in profiles]
        role, why = decide(dtype, per, cfg, col in keys, col in refers)
        out[col] = {"role": role, "why": why}
    if spec.series:
        for col, got in _counters(spec, profiles, cfg).items():
            out[col] = {"role": got[0], "why": got[1]}
    return out


def _counters(spec, profiles: list, cfg: dict) -> dict:
    from .detection.checks.common import as_number, parse_ts
    ent, at, out = spec.series["entity_column"], spec.series["time_column"], {}
    for col in spec.series.get("value_columns") or []:
        if spec.expected_schema.get(col) not in NUMBERS:
            continue
        rows: dict = {}
        for p in profiles:
            for r in p.records:
                t, v = parse_ts(r.get(at)), as_number(r.get(col))
                if t is not None and v is not None:
                    rows.setdefault(r.get(ent), []).append((t, v))
        up = down = 0
        for xs in rows.values():
            xs.sort()
            for (_, a), (_, b) in zip(xs, xs[1:]):
                up, down = up + (b > a), down + (b < a)
        if (got := of_counter(up, down, cfg)) is not None:
            out[col] = got
    return out


def role(cfg: dict, spec, col: str) -> tuple:
    """(role | None, why, where it comes from) of a column as the checks take it: the contract's word, else what was
    learned, else what the contract makes plain. None: not decided yet (the checks then treat it as before)."""
    if col in (spec.roles or {}):
        return spec.roles[col], "the contract says so", "the contract"
    doc = (((cfg.get("learned") or {}).get(spec.source_id) or {}).get("values") or {}).get("roles") or {}
    got = (doc.get("columns") or {}).get(col)
    if got:
        return got["role"], got["why"], "learned from the files"
    dtype = spec.expected_schema.get(col)
    if any(k == (col,) for k in spec.unique_keys):
        return IDENTIFIER, "it is what the source's records are known by", "the contract"
    if dtype in ("date", "datetime"):
        return MOMENT, "its values are dates or times", "the contract"
    if dtype == "bool":
        return CATEGORY, "it says yes or no", "the contract"
    return None, "not decided yet", ""


def has_range(cfg: dict, spec, col: str) -> bool:
    return role(cfg, spec, col)[0] not in NO_RANGE


def can_be_stuck(cfg: dict, spec, col: str) -> bool:
    return role(cfg, spec, col)[0] in (None, MEASUREMENT)
