"""Row rules: one deterministic definition of "which rows does this finding point at".

A row rule is a small mapping. Detection attaches one to every finding that identifies rows or a
structural deviation (``observed.row_rule``); the runtime's quarantine evaluates the same rules on
a source's records (docs/runtime.md, "Quarantine"); healing re-evaluates a finding's rule on a
destination table; triage uses it to build the counterfactual read (healing/triage.py). Because
all four use the functions below, they can never disagree about which rows are meant.

Rules that select rows (``select``):
    {rule: out_of_range, column, min?, max?, min_exclusive?, max_exclusive?}
    {rule: null, column}
    {rule: orphan, column, values: [...]}          the listed values are the orphans
    {rule: orphan, column} + parent_keys            every non-null value outside parent_keys
    {rule: frozen_run, columns, entity_column, time_column, min_run}
                                                    per entity in time order, a run of min_run or
                                                    more identical non-null values: every reading
                                                    of the run after its first (the first is the
                                                    last value that was measured; the repeats are
                                                    the frozen ones)
    {rule: repeat, key: [...]}                      every record after the first with the same key
    {rule: padded, column}                          a text value with whitespace before or after it
    {rule: variant, column, of: {value: known}}     a value (whitespace at its ends aside) that is
                                                    one of the listed ones: a differently written
                                                    or mistyped form of the known value beside it
Rules that describe a deviation without selecting rows:
    {rule: unparseable}        lines the reader could not parse (the reader reports them)
    {rule: order, column}      the records are not in time order
    {rule: misfiled, column}   records delivered in a file of another period than their time says
    {rule: extra_column, column}
    {rule: layout}             the file is laid out differently, the records read are the declared ones
    {rule: arrival}            only the arrival time deviates; the content is as declared
"""
from __future__ import annotations

import datetime as dt
import json
import math

ROW_RULES = ("out_of_range", "null", "orphan", "frozen_run", "repeat", "padded", "variant")
BOUND_KEYS = ("min", "max", "min_exclusive", "max_exclusive")
VALUES_CAP = 5000          # a finding lists at most this many distinct orphan values


def is_null(v, tokens=()) -> bool:
    if v is None:
        return True
    if isinstance(v, float) and math.isnan(v):
        return True
    return isinstance(v, str) and v.strip() in tokens


def as_number(value) -> float | None:
    if isinstance(value, bool) or value is None:
        return None
    if isinstance(value, (int, float)):
        return float(value) if value == value else None
    if isinstance(value, str):
        try:
            f = float(value.strip())
            return f if f == f else None
        except ValueError:
            return None
    return None


def outside(v: float, rule: dict) -> bool:
    return (("min" in rule and v < rule["min"]) or ("max" in rule and v > rule["max"])
            or ("min_exclusive" in rule and v <= rule["min_exclusive"])
            or ("max_exclusive" in rule and v >= rule["max_exclusive"]))


def bounds_text(rule: dict) -> str:
    return ", ".join(f"{k} {rule[k]}" for k in BOUND_KEYS if k in rule)


def _ts(value):
    if not isinstance(value, str):
        return None
    try:
        return dt.datetime.fromisoformat(value.strip()).replace(tzinfo=None)
    except ValueError:
        return None


def _key(v):
    """One comparable form of a key value (a number read as text equals the number)."""
    if isinstance(v, float) and v.is_integer():
        return str(int(v))
    return str(v).strip() if isinstance(v, str) else str(v)


def key_of(key, r: dict) -> tuple | None:
    """A record's values of a key of several columns. An empty part is a value like any other ("no such
    part"): two records with the same filled parts and the same empty ones share the key. None when every
    part is empty: such a record has no key at all."""
    vals = tuple(None if (v := r.get(c)) is None or (isinstance(v, str) and not v.strip()) else v for c in key)
    return None if all(v is None for v in vals) else vals


def _ident(rule: dict, r: dict):
    """The identity a repeat rule compares: the key's values (None if all are empty), or the whole
    record for the key ["*"]."""
    if rule["key"] == ["*"]:
        return json.dumps(r, sort_keys=True, default=str)
    vals = key_of(rule["key"], r)
    return None if vals is None else json.dumps(vals, default=str)


def period_of(ts: dt.datetime, like: str | None) -> str | None:
    """The period label a time belongs to, in the form of the label ``like`` (YYYY-MM-DD,
    YYYY-MM-DDTHH, YYYY-Www, YYYY-MM, YYYY-Qn or YYYY)."""
    if not like:
        return None
    from .periods import span_label, span_of
    if (s := span_of(like)) is not None:
        return span_label(ts.date(), s[0])
    if "W" in like:
        y, w, _ = ts.isocalendar()
        return f"{y:04d}-W{w:02d}"
    return ts.date().isoformat() + (f"T{ts.hour:02d}" if "T" in like else "")


def refile(column: str, files: list) -> bool:
    """The counterfactual of a ``misfiled`` rule, over all files of one source: every record moves
    to the file whose period its time says. ``files``: objects with ``period`` and ``records``,
    changed in place. False when a record's period has no file (no counterfactual)."""
    by_period = {f.period: f for f in files if f.period}
    moves = []
    for f in files:
        if not f.period:
            continue
        for i, r in enumerate(f.records):
            t = _ts(r.get(column))
            want = period_of(t, f.period) if t is not None else f.period
            if want != f.period:
                if want not in by_period:
                    return False
                moves.append((f, i, by_period[want]))
    gone: dict = {}
    for f, i, to in moves:
        to.records.append(f.records[i])
        gone.setdefault(id(f), (f, set()))[1].add(i)
    for f, idx in gone.values():
        f.records[:] = [r for i, r in enumerate(f.records) if i not in idx]
    return True


def select(rule: dict, records: list, tokens=(), parent_keys=None) -> dict:
    """{record index: reason} for the records the rule selects (indexes into ``records``)."""
    kind = rule.get("rule")
    out: dict = {}
    if kind == "out_of_range":
        col, lim = rule["column"], bounds_text(rule)
        for i, r in enumerate(records):
            v = as_number(r.get(col))
            if v is not None and outside(v, rule):
                out[i] = f"{col} = {r.get(col)!r} is outside {lim}"
    elif kind == "null":
        col = rule["column"]
        for i, r in enumerate(records):
            if is_null(r.get(col), tokens):
                out[i] = f"{col} is null"
    elif kind == "orphan":
        col = rule["column"]
        if rule.get("values") is not None:
            listed = {_key(v) for v in rule["values"]}
            bad = lambda v: _key(v) in listed                         # noqa: E731
        elif parent_keys is not None:
            known = {_key(v) for v in parent_keys}
            bad = lambda v: _key(v) not in known                      # noqa: E731
        else:
            raise ValueError("an orphan rule needs the orphan values or the parent keys")
        for i, r in enumerate(records):
            v = r.get(col)
            if not is_null(v, tokens) and v != "" and bad(v):
                out[i] = f"{col} = {v!r} is not a known key"
    elif kind == "padded":
        col = rule["column"]
        for i, r in enumerate(records):
            v = r.get(col)
            if isinstance(v, str) and v != v.strip() and not is_null(v, tokens):
                out[i] = f"{col} = {v!r} has whitespace around it"
    elif kind == "variant":
        col, of = rule["column"], rule.get("of") or {}
        for i, r in enumerate(records):
            v = r.get(col)
            if isinstance(v, str) and v.strip() in of:
                out[i] = f"{col} = {v!r} is a differently written form of {of[v.strip()]!r}"
    elif kind == "frozen_run":
        ent, tcol, n = rule["entity_column"], rule["time_column"], int(rule["min_run"])
        per: dict = {}
        for i, r in enumerate(records):
            t = _ts(r.get(tcol))
            if t is not None and r.get(ent) is not None:
                per.setdefault(r[ent], []).append((t, i))
        for e, rows in per.items():
            rows.sort(key=lambda x: x[0])
            for col in rule["columns"]:
                run: list = []
                prev = object()
                for _, i in rows + [(None, None)]:
                    v = records[i].get(col) if i is not None else object()
                    if i is not None and v is not None and v == prev:
                        run.append(i)
                    else:
                        if len(run) >= n:
                            for j in run[1:]:
                                out.setdefault(j, f"{col} frozen at {records[run[0]].get(col)!r} for "
                                                  f"{len(run)} readings of {e}")
                        run = [i] if i is not None else []
                    prev = v
    elif kind == "repeat":
        seen = set()
        for i, r in enumerate(records):
            ident = _ident(rule, r)
            if ident is None:
                continue
            vals = tuple(r.get(c) for c in rule["key"]) if rule["key"] != ["*"] else "row"
            if ident in seen:
                out[i] = f"({', '.join(rule['key'])}) = {vals!r} is repeated"
            seen.add(ident)
    else:
        raise ValueError(f"row rule {kind!r} does not select rows")
    return out


def stand_in(col: str, records: list, flagged: set, tokens=()):
    """The value that replaces a flagged cell in a counterfactual read: the same column's value in
    the nearest record that is not flagged (searching backwards first), None if there is none."""
    good = [i for i, r in enumerate(records) if i not in flagged and not is_null(r.get(col), tokens)]
    if not good:
        return {}
    out = {}
    for i in sorted(flagged):
        before = [g for g in good if g < i]
        out[i] = records[before[-1] if before else good[0]].get(col)
    return out


def same_record(a: dict, b: dict) -> bool:
    """Do two records hold the same value in every column (a column one of them lacks is empty)?"""
    return all(_key(a.get(c)) == _key(b.get(c)) for c in set(a) | set(b))


def differing(rule: dict, records: list, seen: dict | None = None) -> list:
    """The indexes of the records that share a ``repeat`` rule's key with an earlier record and
    differ from it in another column."""
    seen, out = {} if seen is None else seen, []
    for i, r in enumerate(records):
        ident = _ident(rule, r)
        if ident is None:
            continue
        if ident in seen:
            if not same_record(seen[ident], r):
                out.append(i)
        else:
            seen[ident] = r
    return out


def counterfactual(rule: dict, records: list, columns: list, tokens=(), seen: dict | None = None):
    """(records, columns) as they would be read without the deviation the rule describes, or None
    when no counterfactual can be built (the true values are unknown and nothing stands in).

    layout / arrival   the records are already the declared ones
    extra_column       the column is left out
    order              the records in time order (stable)
    repeat             later records with a key already seen are left out (``seen`` carries the
                       records across the files of one source period), when each is an exact copy of
                       the first. A record that shares the key and differs in another column is
                       another record, not a repeat: there is no read "without" it, so None
    padded             each value without the whitespace around it
    variant            each listed value replaced by the known value it is a form of
    null / orphan / out_of_range
                       each flagged cell takes the value of the same column in the nearest record
                       that is not flagged: if the destination is the same either way, the cell
                       does not reach it
    """
    kind = rule.get("rule")
    if kind in ("layout", "arrival"):
        return list(records), list(columns)
    if kind == "extra_column":
        c = rule["column"]
        return [{k: v for k, v in r.items() if k != c} for r in records], [x for x in columns if x != c]
    if kind == "order":
        c = rule["column"]
        keyed = [(_ts(r.get(c)), i) for i, r in enumerate(records)]
        if any(t is None for t, _ in keyed):
            return None
        return [records[i] for _, i in sorted(keyed, key=lambda x: (x[0], x[1]))], list(columns)
    if kind == "repeat":
        seen = {} if seen is None else seen
        out = []
        for r in records:
            ident = _ident(rule, r)
            if ident is not None:
                if ident in seen:
                    if not same_record(seen[ident], r):
                        return None
                    continue
                seen[ident] = r
            out.append(r)
        return out, list(columns)
    if kind == "padded":
        c = rule["column"]
        return [({**r, c: r[c].strip()} if isinstance(r.get(c), str) else r) for r in records], list(columns)
    if kind == "variant":
        c, of = rule["column"], rule.get("of") or {}
        return [({**r, c: of[r[c].strip()]} if isinstance(r.get(c), str) and r[c].strip() in of else r)
                for r in records], list(columns)
    if kind in ("null", "orphan", "out_of_range"):
        try:
            flagged = set(select(rule, records, tokens))
        except ValueError:
            return None
        if not flagged:
            return list(records), list(columns)
        subs = stand_in(rule["column"], records, flagged, tokens)
        if len(subs) != len(flagged):
            return None
        return [({**r, rule["column"]: subs[i]} if i in flagged else r) for i, r in enumerate(records)], list(columns)
    return None
