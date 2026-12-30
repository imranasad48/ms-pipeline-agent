"""Per source, the state of each check family: active, warming up, or not applicable -- with the
reason. A check is never silently off: the checks consult ``learned_value`` (which says why a value
is missing) and the CLI (`pa learn`, `pa detect status`) and the pipeline page show ``source_status``.

A learned value is usable once it was learned from at least ``learning.min_periods[<kind>]``
periods (a static source has one period by nature, so one suffices).
"""
from __future__ import annotations

from ..dashboard.ui.words import count as _count

from .. import roles as ROLES
from .readers import CONTENT_FORMATS

ACTIVE, WARMING, NA = "active", "warming up", "not applicable"
FAMILIES = ("freshness", "schema", "volume", "nulls", "duplicates", "stale_data", "out_of_order",
            "value_range", "referential", "closed_sets", "series", "steps", "mix", "hygiene")


def _need(cfg: dict, kind: str, spec) -> int:
    return 1 if not spec.dated else int(cfg["learning"]["min_periods"][kind])


def learned_value(cfg: dict, spec, kind: str):
    """(value dict, None) when usable, else (None, reason)."""
    doc = (cfg.get("learned") or {}).get(spec.source_id)
    if not doc:
        return None, "nothing learned yet (run `pa learn`)"
    val = (doc.get("values") or {}).get(kind)
    if not val:
        return None, f"no {kind.replace('_', ' ')} learned (no readable history)"
    n = val.get("periods")
    if n is None:
        n = max((c.get("periods", 0) for c in (val.get("columns") or {}).values()), default=0)
    need = _need(cfg, kind, spec)
    if n < need:
        return None, f"learned from {n} of the {need} periods needed"
    return val, None


def column_learned(cfg: dict, spec, kind: str, col: str):
    """(column entry, None) or (None, reason) for per-column learned values."""
    val, why = learned_value(cfg, spec, kind)
    if val is None:
        return None, why
    entry = (val.get("columns") or {}).get(col)
    if entry is None:
        return None, f"no {kind.replace('_', ' ')} learned for {col}"
    need = _need(cfg, kind, spec)
    if entry.get("periods", 0) < need:
        return None, f"{col}: learned from {entry.get('periods', 0)} of the {need} periods needed"
    return entry, None


def _mix(states: list) -> tuple:
    """Combine per-part states: active if any part is active (listing the others)."""
    if not states:
        return NA, "nothing declared"
    act = [r for s, r in states if s == ACTIVE]
    rest = [r for s, r in states if s != ACTIVE]
    if act:
        return ACTIVE, "; ".join(act + rest)
    if any(s == WARMING for s, _ in states):
        return WARMING, "; ".join(r for _, r in states)
    return NA, "; ".join(r for _, r in states)


def source_status(cfg: dict, spec, manifests=None) -> dict:
    """family -> (state, reason) for one source."""
    out: dict = {}
    parsed = spec.format in CONTENT_FORMATS
    cad = spec.cadence
    if cad == "static":
        out["freshness"] = (ACTIVE, "presence and integrity of the single file (no arrival time)")
    elif cad == "irregular":
        silence = (f"; silence over {spec.max_silence_days} days flagged" if spec.max_silence_days
                   else "; no file is ever due (declare schedule.max_silence_days to flag silence)")
        out["freshness"] = (ACTIVE, "integrity" + (" and arrival time" if spec.available_after_hours
                                                    is not None else "") + " of files present" + silence)
    else:
        out["freshness"] = (ACTIVE, f"{cad} files due {spec.available_after_hours}h after the period starts")
    if not parsed:
        for f in FAMILIES[1:]:
            out[f] = (NA, f"format {spec.format} is not parsed")
        return out
    out["schema"] = (ACTIVE, f"{len(spec.expected_schema)} declared columns")
    v, why = learned_value(cfg, spec, "row_count")
    out["volume"] = (ACTIVE, f"rows per file learned [{v['min']}, {v['max']}]") if v else (WARMING, why)
    v, why = learned_value(cfg, spec, "null_rates")
    out["nulls"] = (ACTIVE, f"baselines for {_count(len(v['rates']), 'column')}") if v else (WARMING, why)
    out["duplicates"] = (ACTIVE, "unique keys " + ", ".join("+".join(k) for k in spec.unique_keys)
                         if spec.unique_keys else "no declared key: fully identical rows")
    if not spec.dated:
        out["stale_data"] = (NA, "static source: no previous period")
    elif spec.delivery == "snapshot" and spec.max_unchanged_periods == "learned":
        v, why = learned_value(cfg, spec, "unchanged_runs")
        out["stale_data"] = ((ACTIVE, f"snapshot: unchanged for more than {v['longest']} periods (learned)")
                             if v else (WARMING, why))
    elif spec.delivery == "snapshot":
        out["stale_data"] = (ACTIVE, f"snapshot: unchanged for more than {spec.max_unchanged_periods} periods")
    else:
        out["stale_data"] = (ACTIVE, "incremental: a period equal to the previous one")
    if spec.ordering:
        parts = [p for p, on in (("within its period", spec.ordering.get("within_period")),
                                 ("in order", spec.ordering.get("sorted"))) if on]
        out["out_of_order"] = (ACTIVE, f"{spec.ordering['time_column']} " + " and ".join(parts))
    else:
        out["out_of_order"] = (NA, "no ordering declared")
    parts = []
    for col, r in spec.ranges.items():
        declared = any(k in r for k in ("min", "max", "min_exclusive", "max_exclusive"))
        role = ROLES.role(cfg, spec, col)
        if r.get("learn") and role[0] in ROLES.NO_RANGE:
            parts.append((ACTIVE if declared else NA, f"{col}: {role[0]}, so no usual range"
                          + (", declared bounds only" if declared else "")))
        elif r.get("learn"):
            e, why = column_learned(cfg, spec, "value_ranges", col)
            if e and e["min"] != e["max"]:
                parts.append((ACTIVE, f"{col} learned"))
            elif e:
                parts.append((ACTIVE if declared else NA,
                              f"{col}: constant in the history (no learned envelope)"
                              + (", declared bounds only" if declared else "")))
            else:
                parts.append((ACTIVE if declared else WARMING,
                              (f"{col}: declared bounds; envelope {why}") if declared else f"{col}: {why}"))
        else:
            parts.append((ACTIVE, f"{col} declared bounds"))
    out["value_range"] = _mix(parts) if parts else (NA, "no range-checkable columns declared")
    refs = [r for m in manifests or () for r in m.references if r.child[0] == spec.source_id]
    if refs:
        known = {s.source_id for m in manifests for s in m.sources}
        ok = [r for r in dict.fromkeys(refs) if all(p[0] in known for p in r.parents)]
        out["referential"] = ((ACTIVE, "; ".join(f"{r.child[1]} -> {r.label}" for r in ok)) if ok
                              else (NA, "parent sources are not loaded"))
    else:
        out["referential"] = (NA, "no reference declared with this source as child")
    parts = []
    for col in spec.closed_sets:
        e, why = column_learned(cfg, spec, "closed_sets", col)
        if e is None:
            parts.append((WARMING, f"{col}: {why}"))
        elif not e.get("closed"):
            parts.append((NA, f"{col}: still growing ({e.get('new_in_last_third')} values first seen "
                              "in the last third of the history)"))
        else:
            parts.append((ACTIVE, f"{col}: {_count(len(e['values']), 'value')}"))
    out["closed_sets"] = _mix(parts) if parts else (NA, "no closed value set declared")
    if spec.series:
        v, why = learned_value(cfg, spec, "series")
        out["series"] = ((ACTIVE, f"{spec.series['entity_column']}: every {v['interval_minutes']} min, "
                                  f"{len(v['always_on_entities'])} always-on") if v else (WARMING, why))
    else:
        out["series"] = (NA, "no series declared")
    out["steps"], out["mix"] = _along(cfg, spec)
    from .checks.hygiene import text_columns
    text = text_columns(spec)
    v, why = learned_value(cfg, spec, "text_hygiene")
    if not text:
        out["hygiene"] = (NA, "no text column declared")
    elif v is None:
        out["hygiene"] = (WARMING, why)
    else:
        cols = v.get("columns") or {}
        against = sorted({r.child[1] for m in manifests or () for r in m.references if r.child[0] == spec.source_id}
                         | set(spec.closed_sets))
        vocab = [c for c in text if (cols.get(c) or {}).get("known") and c not in against]
        out["hygiene"] = (ACTIVE, f"padding of {len([c for c in text if c in cols])} text columns"
                          + (f"; format drift against the learned vocabulary of {', '.join(vocab)}" if vocab else "")
                          + (f"; format drift and near-miss values of {', '.join(against)} against their known values"
                             if against else ""))
    return out


def _along(cfg: dict, spec) -> tuple:
    """The two checks that look along the deliveries (checks/lasting.py)."""
    if not spec.dated:
        return (NA, "static source: one file"), (NA, "static source: one file")
    n = ((((cfg.get("learned") or {}).get(spec.source_id) or {}).get("provenance") or {}).get("periods_read")) or 0
    moments = [c for c, t in spec.expected_schema.items() if t in ("date", "datetime")]
    need = cfg["steps"]["min_periods"]
    steps = ((NA, "its series are looked at one by one") if spec.series else
             (NA, "no column of dates or times") if not moments else
             (WARMING, f"{n} of the {need} files needed") if n < need else
             (ACTIVE, "wherever records come at an even step of time"))
    cats = [c for c in spec.expected_schema if ROLES.role(cfg, spec, c)[0] == ROLES.CATEGORY]
    need = cfg["mix"]["min_periods"]
    mix = ((NA, "no category among its columns") if not cats else (WARMING, f"{n} of the {need} files needed") if n < need else
           (ACTIVE, f"the shares of the values of {', '.join(cats[:5])}{f' and {len(cats) - 5} more' if len(cats) > 5 else ''}"))
    return steps, mix


def status_table(cfg: dict, manifests) -> list:
    """[(source_id, family, state, reason)] for every source of the contracts."""
    rows, seen = [], set()
    for m in manifests:
        for s in m.sources:
            if s.source_id in seen:
                continue
            seen.add(s.source_id)
            for fam, (state, why) in source_status(cfg, s, manifests).items():
                rows.append((s.source_id, fam, state, why))
    return rows
