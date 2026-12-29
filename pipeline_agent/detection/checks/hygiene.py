"""Value hygiene: how the values of a text column are written, not what they mean.

Two families, for any column the contract declares as text. Both compare a value with the values
the column is known to hold, and each finding carries the row rule that selects its rows.

Padding and format drift
    ``hygiene.padding:<col>``        values with whitespace before or after them (any text column)
    ``hygiene.format_drift:<col>``   values that are not a known value of the column but differ
                                     from one only by case, spacing or separators

Near-miss values
    ``hygiene.near_miss:<col>``      values that match no known value, also not after folding case,
                                     spacing and separators, but are one edit (a character
                                     changed, added, left out, or two neighbours swapped) away from
                                     exactly one known value

"Known values" come from the contract and the history, never from a list in this package:
  * a column that is the child of a reference: the parents' keys (checks/referential.py computes
    them and calls ``value_findings``);
  * a column the contract declares a closed set: the set learned from the history;
  * any other text column: the vocabulary `pa learn` found for it, when its values recur from
    period to period (learn.py, ``text_hygiene``); a column of free text or identifiers has none,
    and only its padding is judged.
Near-miss values are judged only against a reference or a declared closed set: there a value that
is in no known set is already an error, and the question is only whether it is a slip of one known
value. In an open vocabulary a new value one edit from an old one is ordinary.

Thresholds: the share of a file's values that are padded (or drifted) is compared with the largest
share seen in the column's own history, contaminated periods set aside (learned ``padded_rate`` /
``drift_rate``, widened by ``hygiene.rate_margin``). Against a reference or a closed set every such
value is already outside the known keys, so any is reported.
"""
from __future__ import annotations

import unicodedata

from ...contracts.rowrules import VALUES_CAP
from .. import kinds as KD
from ..status import column_learned
from .common import as_number, emit
from .context import Context

SEPARATORS = set("-_/\\.,:;|'\"()[]{}#")
TEXT_TYPES = ("string", "str", "text")


def text_columns(spec) -> list:
    return [c for c, t in spec.expected_schema.items() if str(t).lower() in TEXT_TYPES]


def is_padded(v) -> bool:
    return isinstance(v, str) and v != v.strip() and bool(v.strip())


def fold(v: str) -> str:
    """The value without what format drift changes: case, whitespace, separators, width forms."""
    v = unicodedata.normalize("NFKC", v).casefold()
    return "".join(ch for ch in v if not ch.isspace() and ch not in SEPARATORS)


def one_edit(a: str, b: str) -> bool:
    """True when a and b differ by exactly one edit: one character changed, added or left out, or
    two neighbouring characters swapped."""
    if a == b:
        return False
    la, lb = len(a), len(b)
    if abs(la - lb) > 1:
        return False
    if la > lb:
        a, b, la, lb = b, a, lb, la
    i = 0
    while i < la and a[i] == b[i]:
        i += 1
    if la == lb:
        if a[i + 1:] == b[i + 1:]:
            return True                                             # one character changed
        return i + 1 < la and a[i] == b[i + 1] and a[i + 1] == b[i] and a[i + 2:] == b[i + 2:]
    return a[i:] == b[i + 1:]                                       # one character added in b


def text_values(records: list, col: str, tokens=()) -> list:
    """The column's text values as delivered (nulls and null tokens left out)."""
    return [v for r in records if isinstance(v := r.get(col), str) and v.strip() and v.strip() not in tokens]


class Known:
    """The known values of one column, indexed for the three questions the checks ask."""

    def __init__(self, values):
        self.raw = values if isinstance(values, (set, frozenset)) else set(values)
        self._values = self._folded = self._by_len = None      # built when a value is not known

    @property
    def values(self) -> set:
        if self._values is None:
            self._values = {str(v).strip() for v in self.raw if v is not None and str(v).strip()}
        return self._values

    @property
    def folded(self) -> dict:
        if self._folded is None:
            self._folded = {}
            for k in self.values:
                self._folded.setdefault(fold(k), []).append(k)
        return self._folded

    def drift_of(self, v: str) -> str | None:
        """The known value `v` (already stripped, not known) is a differently written form of."""
        hit = self.folded.get(fold(v))
        if hit and as_number(v) is not None:                    # 1.1 and 11 are two numbers, not one word written twice
            hit = [k for k in hit if as_number(k) == as_number(v)]
        return sorted(hit)[0] if hit else None

    def near_of(self, v: str, min_length: int) -> str | None:
        """The one known value a single edit away from `v`, None if there is none or several."""
        if len(v) < min_length or as_number(v) is not None:       # a number is no misspelt word
            return None
        if self._by_len is None:
            self._by_len = {}
            for k in self.values:
                self._by_len.setdefault(len(k), []).append(k)
        hits = [k for n in (len(v) - 1, len(v), len(v) + 1) for k in self._by_len.get(n, ()) if one_edit(v, k)]
        return hits[0] if len(hits) == 1 else None

    def classify(self, values: list, min_length: int) -> tuple:
        """(drift, near): {delivered value, stripped: known value} for the values that are not known."""
        drift, near = {}, {}
        unknown = {x.strip() for x in values} - self.raw
        for v in (unknown - self.values if unknown else ()):
            k = self.drift_of(v)
            if k is not None:
                drift[v] = k
            elif (k := self.near_of(v, min_length)) is not None:
                near[v] = k
        return drift, near


def _variant_rule(col: str, of: dict) -> dict | None:
    if len(of) > VALUES_CAP:
        return None
    return {"rule": "variant", "column": col, "of": dict(sorted(of.items()))}


def _limit(base: float, cfg: dict) -> float:
    return base * (1 + cfg["rate_margin"]) + cfg["rate_slack"]


def _accepted_values(ctx: Context, spec, check_id: str, col: str, tokens) -> list:
    """The column's values, per delivery of this check that somebody said is normal (normal.py)."""
    from ..readers import cached_profile
    from ..recent import accepted
    from ..schedule import due_dates, expected_files
    files, out = accepted(ctx, spec, check_id), []
    if not files or not spec.dated:
        return out
    for day in due_dates(spec, ctx.data_root, ctx.cache):
        for slot in expected_files(spec, day, ctx.data_root, cache=ctx.cache):
            if slot.rel.split("#", 1)[0] in files:
                vals = text_values(cached_profile(slot, spec, tokens, ctx.cache).records or [], col, tokens)
                if vals:
                    out.append(vals)
    return out


def _said_normal(ctx: Context, spec, check_id: str, col: str, tokens) -> float:
    """The largest share of padded values in a delivery somebody said is normal (normal.py)."""
    return max((sum(map(is_padded, vals)) / len(vals) for vals in _accepted_values(ctx, spec, check_id, col, tokens)), default=0.0)


def value_findings(ctx: Context, spec, col: str, known: Known, profiles: list, basis: str,
                   drift_base: float | None = None) -> list:
    """Format-drift and near-miss findings of one column against its known values. ``basis``: what
    the known values are (for the evidence). ``drift_base``: the learned share of drifted values
    (an open vocabulary); None against a reference or a closed set, where any is reported and
    near-miss values are judged too."""
    cfg = ctx.cfg(spec)["hygiene"]
    tokens = tuple(ctx.cfg(spec)["nulls"]["null_tokens"])
    closed = drift_base is None
    drift_files, near_files, drift_of, near_of = {}, {}, {}, {}
    for p in profiles:
        if not p.readable or not p.records:
            continue
        vals = text_values(p.records, col, tokens)
        if not vals:
            continue
        ctx.stats.evaluate("hygiene.format_drift")
        drift, near = known.classify(vals, cfg["near_miss_min_length"])
        n = sum(1 for v in vals if v.strip() in drift)
        limit = 0.0 if closed else _limit(drift_base, cfg)
        ctx.stats.utilisation("hygiene.format_drift", n / len(vals), max(limit, 1e-9))
        if n and n / len(vals) > limit:
            drift_files[p.rel] = {"variants": n, "of": len(vals),
                                  "examples": [f"{v!r} for {k!r}" for v, k in sorted(drift.items())[:3]]}
            drift_of.update(drift)
        if closed:
            ctx.stats.evaluate("hygiene.near_miss")
            n = sum(1 for v in vals if v.strip() in near)
            if n:
                near_files[p.rel] = {"near_misses": n, "of": len(vals),
                                     "examples": [f"{v!r} for {k!r}" for v, k in sorted(near.items())[:3]]}
                near_of.update(near)
    out = []
    is_key = col in spec.key_columns
    if drift_files:
        out.append(emit(ctx, spec, "hygiene", f"hygiene.format_drift:{col}", "hygiene.format_drift", is_key,
                        {"values_written_as": basis, "differing_only_by": "case, spacing or separators"},
                        drift_files, rule=_variant_rule(col, drift_of)))
    if near_files:
        out.append(emit(ctx, spec, "hygiene", f"hygiene.near_miss:{col}", "hygiene.near_miss", is_key,
                        {"values_in": basis, "one_edit_from_exactly_one_known_value": True},
                        near_files, rule=_variant_rule(col, near_of)))
    return out


def check_hygiene(spec, profiles: list, ctx: Context) -> list:
    """Padding of every text column, and format drift of the columns with a learned vocabulary."""
    cols = text_columns(spec)
    if not cols:
        return []
    cfg = ctx.cfg(spec)["hygiene"]
    tokens = tuple(ctx.cfg(spec)["nulls"]["null_tokens"])
    out = []
    for col in cols:
        entry, _ = column_learned(ctx.cfg(spec), spec, "text_hygiene", col)
        if entry is None:
            ctx.stats.evaluate("warming_up:hygiene.padding")
            continue
        limit = _limit(max(float(entry.get("padded_rate") or 0.0), _said_normal(ctx, spec, f"hygiene.padding:{col}", col, tokens)), cfg)
        per_file = {}
        for p in profiles:
            if not p.readable or not p.records:
                continue
            vals = text_values(p.records, col, tokens)
            if not vals:
                continue
            ctx.stats.evaluate("hygiene.padding")
            bad = [v for v in vals if is_padded(v)]
            ctx.stats.utilisation("hygiene.padding", len(bad) / len(vals), max(limit, 1e-9))
            if bad and len(bad) / len(vals) > limit:
                per_file[p.rel] = {"padded": len(bad), "of": len(vals), "examples": sorted(set(bad))[:3]}
        if per_file:
            out.append(emit(ctx, spec, "hygiene", f"hygiene.padding:{col}", "hygiene.padding",
                            col in spec.key_columns,
                            {"padded_share_at_most": round(limit, 6), "learned_share": entry.get("padded_rate", 0.0)},
                            per_file, rule={"rule": "padded", "column": col}))
        if entry.get("known") and col not in spec.closed_sets:
            slot = next((p.slot for p in profiles if p.slot.start is not None), None)
            more = {str(v).strip() for v in KD.values(ctx, spec, col, slot.start.date() if slot and spec.dated else None)}
            more |= {v.strip() for vals in _accepted_values(ctx, spec, f"hygiene.format_drift:{col}", col, tokens) for v in vals}
            out += value_findings(ctx, spec, col, Known([*entry["known"], *sorted(more - set(entry["known"]))]), profiles,
                                  "the values this column held in the history",
                                  drift_base=float(entry.get("drift_rate") or 0.0))
    return out


def merge(source_findings: list, cross_findings: list) -> list:
    """One source's findings: a check judged against a reference or a closed set (cross) replaces
    the same check judged against the learned vocabulary alone."""
    ids = {f.check_id for f in cross_findings}
    return [f for f in source_findings if f.check_id not in ids] + list(cross_findings)
