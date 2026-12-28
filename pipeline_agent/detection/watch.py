"""The detection pass: evaluate what the data that arrived or changed (or the clock) made necessary.

No date is passed in. A pass

  1. lists every file of every contracted source and hashes its content;
  2. forms the *units* of evaluation, one per source period:
         undated source           one unit, period "-"
         hourly / daily / irregular   one unit per calendar day named by its files ("2026-11-20")
         weekly                   one unit per ISO week ("2026-W47")
         irregular with max_silence_days   also one "silence" unit, judged by the clock
  3. computes each unit's signature from everything its result depends on:
         files   the content hash of each expected file (absent: none)
         due     which absent files are past their due time on the workspace clock
         deps    the previous period's files (stale check), the source's own earlier files (a
                 snapshot's unchanged run), and for each reference the parent sources' files up to
                 the period (orphans)
         config  the source's contract declaration, thresholds and learned values
  4. evaluates only the units whose signature differs from the ledger's, with the same checks as
     calibration and the evaluation (detection/engine.py), and
  5. returns a plain JSON-serialisable result. The caller (the Airflow task) reports it to the
     service, which owns the ledger and the incidents (pipeline_agent/lifecycle.py).

The pass writes nothing. It runs unchanged in the Airflow container and on the host.
"""
from __future__ import annotations

import datetime as dt
import hashlib
import json
from pathlib import Path

from ..contracts import periods as P
from .checks.context import Context
from .checks.freshness import check_silence
from .checks.hygiene import merge
from .checks.referential import check_referential
from . import notable as NOTABLE
from .engine import check_source, profile_source
from .readers import CONTENT_FORMATS
from .manifest import sources_by_id
from .schedule import due_date, expected_files

UNDATED = "-"
SILENCE = "silence"
_DAY = dt.timedelta(days=1)


def period_key(spec, day: dt.date) -> str:
    """The source period a calendar day belongs to."""
    if not spec.dated:
        return UNDATED
    if spec.cadence == "weekly":
        g, w, _ = day.isocalendar()
        return f"{g}-W{w:02d}"
    return day.isoformat()


def period_day(spec, period: str) -> dt.date | None:
    """The calendar day on which a period is evaluated (None for an undated source)."""
    if period in (UNDATED, SILENCE) or not period:
        return None
    if "-W" in period:
        g, w = period.split("-W")
        return dt.date.fromisocalendar(int(g), int(w), (getattr(spec, "weekday", None) or 0) + 1)
    return dt.date.fromisoformat(period[:10])


def _sha(obj) -> str:
    return hashlib.sha1(json.dumps(obj, sort_keys=True, default=str).encode()).hexdigest()[:16]


def file_sha(path: Path) -> str:
    h = hashlib.sha1()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def scan(specs: dict, data_root: Path, restricted=()) -> tuple[dict, dict]:
    """(files, listing): files = {rel: [size, mtime_ns, sha]} of every source file present;
    listing = {source_id: [(rel, FilePeriod | None)]}. Restricted names are skipped, never opened."""
    from ..workspace import is_restricted
    files: dict = {}
    listing: dict = {}
    for sid, spec in specs.items():
        if spec.dated:
            found = P.list_matches(spec.path_pattern, data_root, restricted)
        else:
            rel = P.relative(spec.path_pattern)
            found = [(rel, None)] if (Path(data_root) / rel).is_file() and not is_restricted(rel, restricted) else []
        listing[sid] = found
        for rel, _ in found:
            if rel not in files:
                p = Path(data_root) / rel
                try:
                    st = p.stat()
                    files[rel] = [st.st_size, st.st_mtime_ns, file_sha(p)]
                except OSError:
                    continue
    return files, listing


def config_hash(cfg: dict, spec) -> str:
    """Everything but the data that a source's results depend on."""
    from .config import source_config
    own = source_config(cfg, spec.source_id)
    plain = {k: v for k, v in own.items() if k not in ("learned", "per_source", "_per_source_cache", "run_health", "accepted")}
    learned = ((cfg.get("learned") or {}).get(spec.source_id) or {}).get("values") or {}
    return _sha([spec.fingerprint, plain, learned])


class _Prefix:
    """Running hash of a source's files in period order: `upto(day)` changes exactly when a file
    of that day or earlier changes."""

    def __init__(self, spec, found: list, files: dict):
        rows = []
        for rel, per in found:
            day = due_date(spec, per) if per is not None else None
            rows.append((day or dt.date.min, rel, (files.get(rel) or [0, 0, ""])[2]))
        rows.sort()
        self.days, self.hashes = [], []
        h = hashlib.sha1()
        for day, rel, sha in rows:
            h.update(f"{rel}:{sha};".encode())
            self.days.append(day)
            self.hashes.append(h.hexdigest()[:16])

    def upto(self, day: dt.date | None) -> str:
        if day is None:
            return self.hashes[-1] if self.hashes else ""
        import bisect
        i = bisect.bisect_right(self.days, day)
        return self.hashes[i - 1] if i else ""


def _due(slot, spec, cfg: dict, as_of: dt.datetime) -> bool:
    if slot.available_at is None:
        return True
    tol = (spec.lateness_tolerance_hours if spec.lateness_tolerance_hours is not None
           else cfg["freshness"]["late_tolerance_hours"])
    return as_of >= slot.available_at + dt.timedelta(hours=tol)


def build_units(manifests, ctx: Context, files: dict, listing: dict, as_of: dt.datetime) -> dict:
    """{(source_id, period): {"spec", "day", "slots", "parts", "signature", "evidence"}}."""
    specs = sources_by_id(manifests)
    today = as_of.date()
    prefix = {sid: _Prefix(specs[sid], listing.get(sid, []), files) for sid in specs}
    parents_of: dict = {}
    for m in manifests:
        for ref in m.references:
            if ref.child[0] in specs and all(sid in specs for sid, _ in ref.parents):
                parents_of.setdefault(ref.child[0], set()).update(sid for sid, _ in ref.parents)
    units: dict = {}
    cfg_hash = {sid: config_hash(ctx.config, spec) for sid, spec in specs.items()}

    waiting = ctx.arriving or {}

    def sha_of(slot):
        rel = slot.rel.split("#", 1)[0]
        f = files.get(rel)
        if f and rel in waiting:                # not ready: its content is not evidence yet
            return waiting[rel].state
        return f[2] if f else None

    def add(spec, period, day, slots, extra=None):
        cfg = ctx.cfg(spec)
        ev = {s.rel: sha_of(s) for s in slots}
        # a file's arrival time is evidence as well as its content: lateness is judged by it, so the
        # same content delivered again at another time is another delivery
        arrived = sorted((s.rel, (files.get(s.rel.split("#", 1)[0]) or [0, 0])[1]) for s in slots)
        parts = {
            "config": cfg_hash[spec.source_id],
            "files": _sha(sorted(ev.items(), key=lambda kv: kv[0])),
            "arrival": _sha(arrived),
            "due": _sha([s.rel for s in slots if ev[s.rel] is None and _due(s, spec, cfg, as_of)]),
            # (an arriving file whose tolerance passes becomes "incomplete": that changes `files`)
        }
        deps: dict = {"extra": extra}
        if spec.dated and day is not None:
            step = dt.timedelta(days=7) if spec.cadence == "weekly" else _DAY
            if spec.delivery == "snapshot" or spec.cadence == "irregular":
                deps["own"] = prefix[spec.source_id].upto(day - _DAY)
            else:
                deps["previous"] = [sha_of(s) for s in expected_files(spec, day - step, ctx.data_root, cache=ctx.cache)]
        ref_day = day if day is not None else today
        deps["parents"] = {sid: prefix[sid].upto(ref_day if specs[sid].dated else None)
                           for sid in sorted(parents_of.get(spec.source_id, ()))}
        parts["deps"] = _sha(deps)
        if spec.dated and day is not None and spec.format in CONTENT_FORMATS:
            # its limits come from the deliveries before it and from what was said to be normal among them
            said = {c: sorted(f for f, (per, _) in fs.items() if per <= period) for c, fs in
                    ((ctx.config.get("accepted") or {}).get(spec.source_id) or {}).items()}
            parts["limits"] = _sha([prefix[spec.source_id].upto(day - _DAY), {c: f for c, f in said.items() if f}])
        units[(spec.source_id, period)] = {
            "spec": spec, "day": day, "slots": slots, "parts": parts, "evidence": ev,
            "signature": _sha(parts), "extra": extra}

    for sid, spec in specs.items():
        found = listing.get(sid, [])
        if not spec.dated:
            add(spec, UNDATED, None, expected_files(spec, today, ctx.data_root, cache=ctx.cache))
            continue
        days = sorted({d for _, per in found if (d := due_date(spec, per)) is not None})
        if not days:
            continue                                    # the source's history has not begun
        if spec.cadence == "irregular":
            for day in (d for d in days if d <= today):
                add(spec, period_key(spec, day), day, expected_files(spec, day, ctx.data_root, cache=ctx.cache))
            if spec.max_silence_days:
                last = max((d for d in days if d <= today), default=None)
                if last is not None:
                    silent = (today - last).days >= spec.max_silence_days
                    add(spec, SILENCE, None, [], extra={"last_file_date": last.isoformat(), "silent": silent})
            continue
        present = set(days)
        day = days[0]
        while day <= today:
            slots = expected_files(spec, day, ctx.data_root, cache=ctx.cache)
            if slots and (day in present or any(_due(s, spec, ctx.cfg(spec), as_of) for s in slots)):
                add(spec, period_key(spec, day), day, slots)
            day += _DAY
    return units


def cause_of(parts: dict, before: dict | None) -> str:
    """Why a unit is evaluated: 'new' (never evaluated), 'data' (its files or what they depend on
    changed), 'clock' (an absent file became due) or 'config' (contract, thresholds, learned values)."""
    if before is None:
        return "new"
    old = before.get("parts") or {}
    for key, cause in (("files", "data"), ("deps", "data"), ("arrival", "data"), ("due", "clock"),
                       ("config", "config")):
        if key == "arrival" and key not in old:
            continue                                # evaluated before arrival times were recorded
        if parts.get(key) != old.get(key):
            return cause
    return "config"


def _finding(f) -> dict:
    return {"check_id": f.check_id, "family": f.family, "severity": f.severity,
            "expected": f.expected, "observed": f.observed, "files": sorted(f.files)}


def evaluate(manifests, ctx: Context, todo: dict, as_of: dt.datetime, notes: dict | None = None) -> tuple[dict, list]:
    """{(source_id, period): [finding dict]} for the units in `todo`, and the errors of units that
    could not be evaluated (they are left out, so the next pass tries again). ``notes``: filled with what is
    worth knowing about each unit (notable.py)."""
    out: dict = {}
    errors: list = []
    by_day: dict = {}
    for key, u in todo.items():
        if key[1] == SILENCE:
            try:
                out[key] = [_finding(f) for f in check_silence(u["spec"], as_of.date(), ctx)]
            except Exception as ex:                                   # noqa: BLE001
                errors.append(f"{key[0]} {key[1]}: {type(ex).__name__}: {ex}")
            continue
        by_day.setdefault(u["day"] or as_of.date(), []).append(key)
    for day in sorted(by_day):
        keys = by_day[day]
        profiles: dict = {}

        def profiles_of(spec, day=day, profiles=profiles):
            if spec.fingerprint not in profiles:
                profiles[spec.fingerprint] = profile_source(spec, day, ctx)
            return profiles[spec.fingerprint]

        only = {todo[k]["spec"].fingerprint for k in keys}
        try:
            cross = check_referential(manifests, day, ctx, profiles_of, only=only)
        except Exception as ex:                                       # noqa: BLE001
            errors.append(f"{day} references: {type(ex).__name__}: {ex}")
            continue
        for key in keys:
            spec = todo[key]["spec"]
            try:
                found = merge(check_source(spec, day, ctx, profiles_of(spec)), cross.get(spec.fingerprint, []))
            except Exception as ex:                                   # noqa: BLE001
                errors.append(f"{key[0]} {key[1]}: {type(ex).__name__}: {ex}")
                continue
            out[key] = [_finding(f) for f in found if not (f.check_id == "freshness.silence")]
            if notes is not None:
                try:
                    notes[key] = NOTABLE.of_delivery(spec, ctx, profiles_of(spec), found)
                except Exception as ex:                               # noqa: BLE001  (a line less, never a finding less)
                    errors.append(f"{key[0]} {key[1]}: what is worth knowing: {type(ex).__name__}: {ex}")
    return out, errors


def run_pass(manifests, ctx: Context, ledger: dict | None, as_of: dt.datetime, replay: bool = False,
             restricted=(), only_units=None, log=lambda *_: None, gate=None) -> dict:
    """One detection pass (module doc). ``ledger``: {"files": {...}, "units": {...}} from the
    service, or None for "evaluate everything". ``only_units``: restrict to these (source, period)
    keys and evaluate them whatever their signature (verification after a fix)."""
    ctx.as_of, ctx.replay = as_of, replay
    specs = sources_by_id(manifests)
    files, listing = scan(specs, ctx.data_root, restricted)
    if gate is not None:
        from .. import readiness as R
        gate.clock_now, gate.cache = as_of, ctx.cache
        ctx.arriving = {rel: r for rel, (_, r) in R.assess_all(specs, gate, restricted, listing).items()}
    else:
        ctx.arriving = {}
    # an answer is about the file as it was: another file of the same name is judged afresh
    ctx.config["accepted"] = {sid: {c: {f: v for f, v in fs.items() if v[1] is None or (files.get(f) or [0, 0, v[1]])[2] == v[1]}
                                    for c, fs in checks.items()} for sid, checks in (ctx.config.get("accepted") or {}).items()}
    units = build_units(manifests, ctx, files, listing, as_of)
    known = (ledger or {}).get("units") or {}
    todo: dict = {}
    for key, u in units.items():
        before = known.get(f"{key[0]}|{key[1]}")
        if only_units is not None:
            if key in only_units:
                todo[key] = u
                u["cause"] = "verify"
        elif before is None or before.get("signature") != u["signature"]:
            todo[key] = u
            u["cause"] = cause_of(u["parts"], before)
    log(f"detection pass as of {as_of.isoformat(sep=' ')}{' (replay)' if replay else ''}: "
        f"{len(files)} files, {len(units)} source periods, {len(todo)} to evaluate"
        + (f", {len(ctx.arriving)} file(s) not ready" if ctx.arriving else ""))
    for rel, r in sorted(ctx.arriving.items()):
        log(f"  {r.state}: {rel} ({r.reason})")
    notes: dict = {}
    found, errors = evaluate(manifests, ctx, todo, as_of, notes)
    old_files = (ledger or {}).get("files") or {}
    out_units = []
    for key in sorted(found):
        u = todo[key]
        out_units.append({"source_id": key[0], "period": key[1],
                          "day": u["day"].isoformat() if u["day"] else None,
                          "signature": u["signature"], "parts": u["parts"], "cause": u["cause"],
                          "evidence": u["evidence"], "extra": u["extra"], "findings": found[key],
                          "notes": notes.get(key) or []})
    return {"as_of": as_of.isoformat(), "replay": replay, "partial": only_units is not None,
            "files": files,
            "arriving": {rel: r.to_doc() for rel, r in sorted(ctx.arriving.items())},
            "files_changed": sorted(r for r, v in files.items() if (old_files.get(r) or [None, None, None])[2] != v[2]),
            "files_removed": sorted(set(old_files) - set(files)),
            "unit_keys": sorted(f"{s}|{p}" for s, p in units),
            "units": out_units, "errors": errors,
            "stats": {"files": len(files), "units": len(units), "evaluated": len(out_units),
                      "findings": sum(len(u["findings"]) for u in out_units), "arriving": len(ctx.arriving)}}


def context_for(ws, cfg=None) -> Context:
    from . import config as C
    cfg = cfg or C.load_config(workspace=ws)
    return Context(Path(ws.data_root).resolve(), ws.warehouse, cfg, facts_dir=ws.runtime_scratch / "facts")


def run_and_report(ws, log=print, client=None, run_id: str | None = None) -> dict:
    """One pass as the Airflow task runs it: ask the service for the clock and the ledger, evaluate,
    report. Raises (the task fails and is retried) when the service cannot be reached."""
    from .. import clock as CK
    from ..internal_api import Client
    from . import config as C
    from .manifest import load_manifests
    client = client or Client.for_workspace(ws)
    from .. import readiness as R
    import urllib.parse
    plan = client.get("/internal/detect/plan" + (f"/{urllib.parse.quote(run_id, safe='')}" if run_id else ""))
    ck = CK.from_doc(plan["clock"])
    cfg = C.load_config(workspace=ws)
    manifests = load_manifests(ws.contracts, cfg)
    if not manifests:
        log("detection: no contracts in this workspace yet; nothing to evaluate")
        # reported all the same (`pa up` waits to hear that a pass was made); it says nothing of any finding
        client.post("/internal/detect/report", {"nothing_to_check": True, "run_id": run_id, "started_at": None,
                                                "as_of": ck.now().isoformat(timespec="seconds"), "units": [], "stats": {}})
        return {"units": 0}
    result = run_pass(manifests, context_for(ws, cfg), plan.get("ledger"), ck.now(), ck.replay,
                      ws.restricted_files, log=log, gate=R.Gate.for_workspace(ws, cfg))
    result["run_id"] = run_id
    for u in result["units"]:
        for f in u["findings"]:
            log(f"  [{f['severity']}] {u['source_id']} {u['period']} {f['check_id']}")
    summary = client.post("/internal/detect/report", result)
    log(f"detection: {result['stats']} -> {summary}")
    return {"stats": result["stats"], "summary": summary}
