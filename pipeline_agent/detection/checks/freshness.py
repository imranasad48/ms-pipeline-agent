"""Freshness family: expected files present, non-empty, intact and on time.

A file that is not ready yet (pipeline_agent/readiness.py) is "arriving" and raises nothing; one that
is still not ready when its lateness tolerance has passed is `freshness.incomplete_file`."""
from __future__ import annotations

import datetime as dt

from ..config import resolve_severity
from ..incidents import Finding
from ..manifest import SourceSpec
from ..readers import FileProfile
from .context import Context

_KIND = {"missing": "freshness.missing_file", "empty": "freshness.empty_file",
         "truncated": "freshness.truncated_file", "unreadable": "freshness.unreadable_file"}


def _sha_of(p: FileProfile) -> str:
    if p.status in ("missing", "empty"):
        return ""
    from ..watch import file_sha
    try:
        return file_sha(p.slot.path)
    except OSError:
        return ""


def check_freshness(spec: SourceSpec, profiles: list[FileProfile], ctx: Context) -> list[Finding]:
    """Calendar-driven: absence is detected because the *schedule* says a file is due."""
    cfg = ctx.cfg(spec)
    tol_h = (spec.lateness_tolerance_hours if spec.lateness_tolerance_hours is not None
             else cfg["freshness"]["late_tolerance_hours"])
    tol = dt.timedelta(hours=tol_h)
    groups: dict[str, dict] = {}
    late: dict = {}
    for p in profiles:
        if (p.status == "missing" and ctx.as_of is not None and p.slot.available_at is not None
                and ctx.as_of < p.slot.available_at + tol):
            continue                            # not due yet by the workspace clock
        if p.status == "arriving":
            continue                            # being written: not ready, nothing to judge yet
        ctx.stats.evaluate("freshness.file")
        if p.status == "incomplete":            # still not ready although its tolerance has passed
            groups.setdefault("freshness.incomplete_file", {})[p.rel] = {"detail": p.detail}
            continue
        if p.status != "ok":
            groups.setdefault(_KIND[p.status], {})[p.rel] = (
                {"detail": p.detail or "file absent (calendar says it is due)",
                 **({"sha": sha} if (sha := _sha_of(p)) else {})})         # which delivery it was: an answer is about it alone
            continue
        avail = p.slot.available_at
        if avail is None or p.mtime is None:
            continue
        # Use the later of file mtime and the file's own declared generation time (if any).
        arrived = max(t for t in (p.mtime, p.generated_at) if t is not None)
        if ctx.replay and ctx.as_of is not None and arrived > ctx.as_of:
            continue                            # written after the replayed time: no arrival time in it
        delay = arrived - avail
        ctx.stats.utilisation("freshness.late_file", max(delay.total_seconds(), 0.0),
                              tol.total_seconds())
        if delay > tol:
            late[p.rel] = {"expected_by": avail.isoformat(timespec="minutes"),
                           "arrived": arrived.isoformat(timespec="minutes"),
                           "hours_late": round(delay.total_seconds() / 3600, 2)}
    if late:
        groups["freshness.late_file"] = late

    findings = []
    for kind, per_file in sorted(groups.items()):
        ctx.stats.fire(kind)
        findings.append(Finding(
            spec.source_id, kind, "freshness", resolve_severity(cfg, kind),
            {"files_expected": len(profiles),
             **({"late_tolerance_hours": tol_h}
                if kind.endswith("late_file") else {})},
            {"files_affected": len(per_file), "per_file": per_file,
             **({"row_rule": {"rule": "arrival"}} if kind.endswith("late_file") else {})}, list(per_file)))
    return findings


def check_silence(spec: SourceSpec, business_date: dt.date, ctx: Context) -> list[Finding]:
    """Irregular sources declaring ``schedule.max_silence_days``: no file at all in the last N
    days (ending on the business date), while the source has delivered before."""
    if spec.cadence != "irregular" or not spec.max_silence_days:
        return []
    from ..schedule import listing
    days = [per.day for _, per in listing(spec, ctx.data_root, ctx.cache) if per.day]
    before = [d for d in days if d <= business_date]
    ctx.stats.evaluate("freshness.silence")
    if not before:
        return []                                   # history has not begun: nothing to miss
    gap = (business_date - max(before)).days
    if gap < spec.max_silence_days:
        return []
    kind = "freshness.silence"
    ctx.stats.fire(kind)
    return [Finding(spec.source_id, kind, "freshness", resolve_severity(ctx.cfg(spec), kind),
                    {"max_silence_days": spec.max_silence_days},
                    {"last_file_date": max(before).isoformat(), "days_without_a_file": gap}, [])]
