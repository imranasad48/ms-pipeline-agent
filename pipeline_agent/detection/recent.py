"""The limits of each delivery of a source, from the deliveries before it (limits.py): what is read from the
files and kept, and which rule belongs to which check. The numbers of a file are read once and kept in
``<workspace>/state/runtime/facts/<source>.json`` under the file's name, size and time; losing that file costs one
more reading, nothing else."""
from __future__ import annotations

import datetime as dt
import hashlib
import json
import os
from pathlib import Path

from ..contracts import periods as P
from .limits import Point, Rule, walk
from .readers import CONTENT_FORMATS, profile_file
from .schedule import due_dates, expected_files

VERSION = 5          # 5: the part of a file that holds the years before it too (_own); 3: the mix of the categories and the steps of the moments (checks/lasting.py); 4: the columns nobody loads


def _moment(v, years: bool) -> dt.date | None:
    """The day a value says, or the first day of the year it is (``years``: where a year is as fine as the files are)."""
    t = str(v).strip()
    try:
        if len(t) == 4 and t.isdigit():
            return dt.date(int(t), 1, 1) if years else None
        return dt.date.fromisoformat(t[:10]) if len(t) >= 10 and t[4] == t[7] == "-" else None
    except ValueError:
        return None


def _own(p, spec, tokens) -> dict | None:
    """The first file of a source often holds everything up to its day, and the files after it one day, one month or one year
    each. What can be put beside them is the part of it that belongs to its own day, month or year (brief AC2, stage 5).
    A column tells it: every value is a date (or a year), the newest lies in the file's own period, and most of the rows
    lie in the periods before. {"by": column, "rows": how many rows are its own, "nulls": {column: share empty in them}}."""
    from .readers import _is_null
    per = P.place(spec, p.rel.split("#", 1)[0])[0] if spec.dated else None
    first, end = (P.first_day(per), P.ends(per)) if per is not None and per.hour is None else (None, None)
    if first is None or end is None or not p.row_count:
        return None
    days, end, tokens = (end.date() - first).days, end.date(), frozenset(tokens)
    for c in p.columns:
        held, at = [], []
        for rec in p.records:
            v = rec.get(c)
            d = None if _is_null(v, tokens) else _moment(v, per.span == "year")
            if d is None and v is not None and not _is_null(v, tokens) or d is not None and d >= end:
                break                                # no date, or a day after the file's own: not this column
            at.append(d)
            if d is not None and d >= first:
                held.append(rec)
        else:
            earlier = {(first - d).days // max(days, 1) for d in at if d is not None and d < first}
            if held and len(earlier) >= 2 and len(held) * 2 < len(at):
                return {"by": c, "rows": len(held),
                        "nulls": {x: sum(_is_null(r.get(x), tokens) for r in held) / len(held) for x in p.columns}}
    return None


def _facts_of(p, spec, cfg: dict) -> dict:
    """The numbers of one readable file that a limit is learned from."""
    from .checks.common import as_number
    from .checks.duplicates import repeated_rows
    out: dict = {"rows": p.row_count}
    if p.row_count:
        out["nulls"] = {c: p.null_counts.get(c, 0) / p.row_count for c in p.columns if c in spec.expected_schema}
        out["beside"] = {c: p.null_counts.get(c, 0) / p.row_count for c in p.columns if c not in spec.expected_schema}
        out["ranges"] = {}
        for c, r in spec.ranges.items():
            if not r.get("learn"):
                continue
            xs = [x for rec in p.records if (x := as_number(rec.get(c))) is not None]
            if xs:
                out["ranges"][c] = [min(xs), max(xs)]
        if not spec.unique_keys:
            out["repeats"] = repeated_rows(p.records) / p.row_count
        from .checks.lasting import facts
        out.update(facts(p, spec, cfg))
        if own := _own(p, spec, cfg["nulls"]["null_tokens"]):
            out["own"] = own
    return out


def _comparable(spec, out: list) -> list:
    """The deliveries as they can be put beside each other: of a file with the whole history in it, followed by one without,
    the part that belongs to its own period. Files that all hold the whole history stay as they are."""
    got, after = [], {}
    for day, hour, rel, f in reversed(out):
        part = per.parts if spec.parts and (per := P.place(spec, rel.split("#", 1)[0])[0]) else ()
        if (own := f.get("own")) and part in after and not after[part]:
            f = {**f, "rows": own["rows"], **{k: {c: own["nulls"].get(c, x) for c, x in f[k].items()} for k in ("nulls", "beside") if k in f}}
        after[part] = bool(own)
        got.append((day, hour, rel, f))
    return got[::-1]


def _tag(spec, tokens) -> str:
    return hashlib.sha1(json.dumps([VERSION, spec.fingerprint, list(tokens)], default=str).encode()).hexdigest()[:16]


def _read(slot, spec, tokens, cache: dict):
    """A file of the history. The one the checks have open is not read twice, and reading a long history does not
    push out what the checks keep (the cache holds the newest 200 files only)."""
    st = slot.path.stat()
    kept = cache.get((spec.fingerprint, str(slot.path), st.st_mtime_ns, st.st_size))
    return kept if kept is not None else profile_file(slot, spec, tokens)


def history(spec, ctx) -> list:
    """[(day, hour | None, rel, facts)] of every readable, arrived file of the source, oldest first."""
    if not spec.dated or spec.format not in CONTENT_FORMATS:
        return []
    k = ("history", spec.fingerprint)
    if k in ctx.limits:
        return ctx.limits[k]
    tokens = ctx.cfg(spec)["nulls"]["null_tokens"]
    store = Path(ctx.facts_dir) / f"{spec.source_id}.json" if ctx.facts_dir else None
    tag, kept = _tag(spec, tokens), {}
    if store is not None:
        try:
            doc = json.loads(store.read_text())
            kept = doc["files"] if doc.get("tag") == tag else {}
        except (OSError, ValueError, KeyError, TypeError):
            kept = {}
    out, now, fresh = [], {}, False
    for day in due_dates(spec, ctx.data_root, ctx.cache):
        slots = expected_files(spec, day, ctx.data_root, cache=ctx.cache)
        for i, slot in enumerate(slots):
            rel = slot.rel.split("#", 1)[0]
            if ctx.arriving and rel in ctx.arriving:
                continue
            try:
                st = slot.path.stat()
            except OSError:
                continue
            sig = [st.st_size, st.st_mtime_ns]
            hit = kept.get(slot.rel)
            if hit is None or hit[0] != sig:
                p = _read(slot, spec, tokens, ctx.cache)
                hit, fresh = [sig, _facts_of(p, spec, ctx.cfg(spec)) if p.readable else None], True
            now[slot.rel] = hit
            if hit[1] is not None:
                hour = slot.start.hour if spec.cadence == "hourly" and slot.start else None
                out.append((day, hour, slot.rel, hit[1]))
    if store is not None and (fresh or set(now) != set(kept)):
        try:
            store.parent.mkdir(parents=True, exist_ok=True)
            tmp = store.with_name(f".{store.name}.{os.getpid()}")
            tmp.write_text(json.dumps({"tag": tag, "files": now}))
            tmp.replace(store)
        except OSError:
            pass                                     # read again next time
    ctx.limits[k] = out = _comparable(spec, out)
    return out


def before(spec, ctx, rel: str) -> list:
    """[(rel, facts, hour)] of the deliveries with rows before this one, oldest first, of the same part of the path where the
    source has parts ([]: it is the first, or has no place in the history)."""
    k = ("before", spec.fingerprint)
    if k not in ctx.limits:
        from ..contracts import periods as P
        got: dict = {}
        for _, hour, r, f in history(spec, ctx):
            per = P.place(spec, r.split("#", 1)[0])[0] if spec.parts else None
            got.setdefault(per.parts if per else (), []).append((r, f, hour))
        ctx.limits[k] = {r: (xs, i) for xs in got.values() for i, (r, _, _) in enumerate(xs)}
    xs, i = ctx.limits[k].get(rel, ((), 0))
    return [(r, f, hour) for r, f, hour in xs[:i] if f.get("rows")]


def rule_for(kind: str, spec, cfg: dict) -> Rule:
    """The rule of a check: its own margins (config.yaml), and what all limits share (``limits:``)."""
    lim, lrn = cfg["limits"], cfg["learning"]
    window = lim["window"].get(spec.cadence, lim["window"]["other"])
    level = lim["level_window"] * (24 if spec.cadence == "hourly" else 1)
    common = dict(window=window, level_window=level, fence_k=lrn["fence_k"], rhythm_min=lim["rhythm_min"],
                  rhythm_days=lim["rhythm_days"], rhythm_last=lim["rhythm_last"], growth_share=lim["growth_share"])
    if kind == "rows":
        return Rule(margin=cfg["volume"]["row_count_margin"], slack=cfg["volume"]["row_count_abs_slack"], noise=True,
                    moves=True, notable_k=lim["notable_k"], ordinary_share=lim["ordinary_share"],
                    ordinary_min=lim["ordinary_min"], fence_min_scale=lrn["fence_min_scale"], **common)
    if kind in ("low", "high"):
        return Rule(margin=cfg["value_range"]["margin"], fence_min_scale=lrn["fence_min_scale"], side=kind, **common)
    if kind == "repeats":
        return Rule(scale="share", margin=cfg["hygiene"]["rate_margin"], relative=True, fence_min_scale=lim["share_min_scale"],
                    side="high", **common)
    return Rule(scale="share", margin=cfg["nulls"]["abs_delta"], fence_min_scale=lim["share_min_scale"], side="high", **common)


def accepted(ctx, spec, check_id: str) -> frozenset:
    return frozenset(((ctx.config.get("accepted") or {}).get(spec.source_id) or {}).get(check_id) or ())


def _bad(ctx, spec) -> frozenset:
    """Files of a period a person confirmed to be faulty (left out when the values were learned)."""
    from .watch import period_key
    prov = ((ctx.config.get("learned") or {}).get(spec.source_id) or {}).get("provenance") or {}
    out = set(prov.get("excluded_confirmed_incident_periods") or ())
    return frozenset(rel for day, _, rel, _ in history(spec, ctx) if period_key(spec, day) in out) if out else frozenset()


def first_history(ctx, spec) -> dt.date | None:
    """The last day of the history the learned values were read from: those deliveries were there when the
    limits were first made, so none of them is judged against the ones before it."""
    span = (((ctx.config.get("learned") or {}).get(spec.source_id) or {}).get("provenance") or {}).get("date_span")
    try:
        return dt.date.fromisoformat(str(span[1])[:10]) if span else None
    except (ValueError, TypeError, IndexError):
        return None


def bands(ctx, spec, kind: str, check_id: str, value, min_periods: int, own_margin: float | None = None) -> dict:
    """{file: Band | None} for one number of every delivery. ``value(facts)``: the number, or None."""
    k = ("bands", spec.fingerprint, kind, check_id)
    if k in ctx.limits:
        return ctx.limits[k]
    if spec.source_id not in (ctx.config.get("learned") or {}):   # no check of this kind runs before `pa learn` has
        return ctx.limits.setdefault(k, {})                        # looked at the source once, as ever
    cfg = ctx.cfg(spec)
    span = 7 if spec.cadence == "weekly" else P.LONGEST.get(P.SPAN.get(spec.cadence) or P.named_span(spec.path_pattern), 1)
    pts = [Point(day, float(v), rel, span, hour) for day, hour, rel, f in history(spec, ctx) if (v := value(f)) is not None]
    rule = rule_for(kind, spec, cfg)
    if own_margin is not None:
        from dataclasses import replace
        rule = replace(rule, margin=own_margin)
    ok = {p.ref for p in pts if p.ref.split("#", 1)[0] in accepted(ctx, spec, check_id)}
    ctx.limits[k] = walk(pts, rule, ok, min_periods, first=first_history(ctx, spec), bad=_bad(ctx, spec))
    return ctx.limits[k]


def band(ctx, spec, kind: str, check_id: str, rel: str, value, learned_periods: int, own_margin: float | None = None):
    """The limits of one file, or None while the values learned from a longer history know more: as long as
    fewer deliveries lie before it than those were learned from (a full window is always enough)."""
    lim = ctx.cfg(spec)["limits"]
    window = lim["window"].get(spec.cadence, lim["window"]["other"])
    b = bands(ctx, spec, kind, check_id, value, min_need(ctx, spec, kind), own_margin).get(rel)
    if b is None or b.periods < min(learned_periods or 0, window):
        return None
    return b


def min_need(ctx, spec, kind: str) -> int:
    name = {"rows": "row_count", "low": "value_ranges", "high": "value_ranges"}.get(kind, "null_rates")
    return int(ctx.config["learning"]["min_periods"][name])
