"""Referential family: child keys present in the parent sources, and closed value sets.

References come from the contracts' ``references`` (docs/contract.md): a child {source, column}
and one or more parent {source, column} whose values together form the allowed keys. Sources are
named by id, so a reference may cross pipelines; a reference whose parent source is not among the
loaded contracts (one contract loaded on its own) is skipped and counted, never guessed.

For business date D the child side is D's files; the parent side is every parent file up to D
(``history_days``): a child may reference a parent record delivered many days earlier, while a
genuine orphan is in no parent file at all. The check is skipped for a day when a parent's recent
files (``required_days``) are missing, unreadable or a stale re-send -- the freshness and stale
checks report those, and absence proves nothing then.

Closed value sets (contract ``closed_sets``): the column's values must belong to the set learned
from the history (`pa learn`; detection/learn.py says how rare values are kept out of it).
"""
from __future__ import annotations

import datetime as dt
from collections import defaultdict

from .. import kinds as KD
from ..manifest import sources_by_id
from ..readers import profile_file
from ..schedule import expected_files
from ..status import column_learned
from .common import emit
from .context import Context
from .hygiene import Known, value_findings
from .not_run import KNOWN, WAITS, not_run


def _file_keys(spec, slot, col: str, ctx: Context) -> tuple:
    """(readable, frozenset of the column's values, content hash) for one parent file, cached
    by path+mtime+size so each file is parsed once for the whole replay."""
    try:
        st = slot.path.stat()
        key = ("pk", spec.fingerprint, str(slot.path), st.st_mtime_ns, st.st_size, col)
    except OSError:
        return False, frozenset(), ""
    if key not in ctx.cache:
        p = profile_file(slot, spec, ctx.cfg(spec)["nulls"]["null_tokens"])
        # without the key column the file says nothing of the keys: like a file that cannot be read
        ctx.cache[key] = (p.readable and (col in p.columns or not p.records), frozenset(r.get(col) for r in p.records
                                                if r.get(col) is not None), p.content_hash)
    return ctx.cache[key]


def _parent_keys(spec, col: str, business_date: dt.date, ctx: Context, cfg: dict):
    """(keys, reliable). keys = the column's values over the parent's whole history up to the
    date. reliable = every parent file due in the last ``required_days`` is readable and none is a
    stale re-send of its predecessor -- otherwise absence proves nothing."""
    seen_rel, keys, reliable, prev_hash, started = set(), set(), True, None, False
    for back in range(cfg["history_days"], -1, -1):
        for slot in expected_files(spec, business_date - dt.timedelta(days=back),
                                   ctx.data_root, cache=ctx.cache):
            if slot.rel in seen_rel:
                continue
            seen_rel.add(slot.rel)
            ok, vals, h = _file_keys(spec, slot, col, ctx)
            keys |= vals
            started = started or ok
            # a file absent *before the parent's history began* is not a gap (cold start);
            # a repeat of the previous period is a stale re-send, except for a snapshot source,
            # which legitimately re-delivers the same state (its own stale check judges that)
            if back <= cfg["required_days"] and ((not ok and started)
                                                 or (not ok and slot.path.exists())
                                                 or (h and h == prev_hash and spec.delivery != "snapshot")):
                reliable = False
            prev_hash = h if ok else None
    return keys, reliable


def check_referential(manifests, business_date: dt.date, ctx: Context, profiles_of, only=None) -> dict:
    """Return {child source fingerprint: [Finding]}. ``profiles_of(spec)`` -> this date's profiles.
    ``only``: a set of source fingerprints; other sources are not checked."""
    specs = sources_by_id(manifests)
    out: dict = defaultdict(list)
    refs = list(dict.fromkeys(r for m in manifests for r in m.references))
    for ref in refs:
        child = specs.get(ref.child[0])
        parents = [(specs.get(sid), col) for sid, col in ref.parents]
        if child is not None and only is not None and child.fingerprint not in only:
            continue
        if child is None or any(s is None for s, _ in parents):
            ctx.stats.evaluate("referential.skipped_source_not_loaded")
            continue
        _check_pair(child, ref, parents, business_date, ctx, profiles_of, out)
    _check_closed_sets({k: s for k, s in specs.items() if only is None or s.fingerprint in only},
                       business_date, ctx, profiles_of, out)
    return out


def orphan_rule(col: str, values: set) -> dict | None:
    """The row rule of an orphan finding: the rows whose `col` holds one of the orphan values. A
    finding with more distinct orphan values than a rule may list carries no rule."""
    from ...contracts.rowrules import VALUES_CAP
    if len(values) > VALUES_CAP:
        return None
    return {"rule": "orphan", "column": col, "values": sorted(values, key=str)}


def _check_pair(child, ref, parents, business_date, ctx, profiles_of, out) -> None:
    cfg = ctx.cfg(child)["referential"]
    ccol = ref.child[1]
    profiles = [p for p in profiles_of(child) if p.readable and p.records]
    if not profiles:
        return
    parent_keys = None
    orphans = {}
    values: set = set()
    absent: dict = {}
    for p in profiles:
        if ccol not in p.columns:
            if ccol not in child.expected_schema:       # else the missing column is the schema family's finding
                absent[p.rel] = {"why": "the file has no such column, and the source does not declare one",
                                 "checks_not_run": [KNOWN]}
            continue
        ctx.stats.evaluate("referential.orphan")
        vals = [r.get(ccol) for r in p.records if r.get(ccol) not in (None, "")]
        if not vals:
            continue
        if parent_keys is None:
            parent_keys, reliable = set(), True
            for spec, pcol in parents:
                k, ok = _parent_keys(spec, pcol, business_date, ctx, cfg)
                parent_keys |= k
                reliable = reliable and ok
            if not reliable or not parent_keys:      # parent file missing/stale, or never there: cannot judge orphans
                ctx.stats.evaluate("referential.skipped_unreliable_parent")
                why = f"a recent file of {ref.label} is missing, empty, unreadable, without that column or the same as the one before"
                out[child.fingerprint].append(not_run(ctx, child, ccol, {
                    q.rel: {"why": why, "checks_not_run": [KNOWN]} for q in profiles}, WAITS))
                parent_keys = None
                break
            fine = KD.values(ctx, child, ccol, business_date if child.dated else None)
            parent_keys |= fine                                                   # values somebody said are fine
        bad = [v for v in vals if v not in parent_keys]
        ctx.stats.utilisation("referential.orphan", len(bad) / len(vals),
                              max(cfg["max_orphan_rate"], 1e-9))
        if bad and len(bad) / len(vals) > cfg["max_orphan_rate"]:
            orphans[p.rel] = {"orphans": len(bad), "of": len(vals),
                              "examples": sorted(set(map(str, bad)))[:3]}
            values |= set(bad)
    if absent:
        out[child.fingerprint].append(not_run(ctx, child, ccol, absent))
    if parent_keys:
        # which of the unknown values are a known key written differently or mistyped (hygiene.py)
        out[child.fingerprint] += value_findings(ctx, child, ccol, Known(parent_keys), profiles,
                                                 f"the keys of {ref.label}")
    if orphans:
        out[child.fingerprint].append(emit(
            ctx, child, "referential", f"referential.orphan:{ccol}->{ref.label}",
            "referential.orphan", ccol in child.key_columns,
            {"child_keys_subset_of": ref.label, "parent_required_days": cfg["required_days"]},
            orphans, rule=orphan_rule(ccol, values)))


def _check_closed_sets(specs: dict, business_date: dt.date, ctx: Context, profiles_of, out) -> None:
    for spec in specs.values():
        for col in spec.closed_sets:
            entry, _ = column_learned(ctx.cfg(spec), spec, "closed_sets", col)
            if entry is None or not entry.get("closed") or not entry.get("values"):
                ctx.stats.evaluate("warming_up:referential.unknown_value")
                continue
            domain = set(entry["values"]) | KD.values(ctx, spec, col, business_date if spec.dated else None)
            out[spec.fingerprint] += value_findings(ctx, spec, col, Known(domain), profiles_of(spec),
                                                    "the closed set learned from the history")
            orphans = {}
            values: set = set()
            for p in profiles_of(spec):
                if not p.readable or not p.records:
                    continue
                ctx.stats.evaluate("referential.orphan")
                vals = [r.get(col) for r in p.records if r.get(col) not in (None, "")]
                bad = [v for v in vals if v not in domain]
                if bad:
                    orphans[p.rel] = {"orphans": len(bad), "of": len(vals),
                                      "examples": sorted(set(map(str, bad)))[:3]}
                    values |= set(bad)
            if orphans:
                out[spec.fingerprint].append(emit(
                    ctx, spec, "referential", f"referential.unknown_value:{col}",
                    "referential.orphan", col in spec.key_columns,
                    {"values_subset_of": "the closed set learned from the history"}, orphans,
                    rule=orphan_rule(col, values)))
