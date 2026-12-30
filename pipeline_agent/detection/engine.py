"""Run every compiled check for a business date and turn findings into incidents."""
from __future__ import annotations

import datetime as dt

from . import kinds as KD
from .checks.context import Context
from .checks.duplicates import check_duplicates
from .checks.freshness import check_freshness, check_silence
from .checks.not_run import check_not_run, failed
from .checks.lasting import check_mix, check_steps
from .checks.ordering import check_ordering
from .checks.referential import check_referential
from .checks.run_health import check_run_health
from .checks.schema import check_schema
from .checks.hygiene import check_hygiene, merge
from .checks.series import check_series
from .checks.stale import check_stale
from .checks.value_range import check_value_range
from .checks.volume_nulls import check_volume_nulls
from .incidents import Incident, to_incident
from .manifest import Manifest, SourceSpec, said_of_columns
from .readers import CONTENT_FORMATS, cached_profile
from .schedule import expected_files


def profile_source(spec: SourceSpec, business_date: dt.date, ctx: Context) -> list:
    """Profile every file the calendar expects for this source and date."""
    out = []
    for slot in expected_files(spec, business_date, ctx.data_root, cache=ctx.cache):
        waiting = ctx.arriving.get(slot.rel.split("#", 1)[0]) if ctx.arriving else None
        if waiting is not None:
            out.append(not_ready_profile(slot, waiting))
        else:
            out.append(cached_profile(slot, spec, ctx.cfg(spec)["nulls"]["null_tokens"], ctx.cache))
    return out


def not_ready_profile(slot, waiting):
    """A file that is not ready is not opened: its profile says only that, and why."""
    from .readers import FileProfile
    p = FileProfile(slot, status=waiting.state, detail=waiting.reason)
    try:
        st = slot.path.stat()
        p.size, p.mtime = st.st_size, dt.datetime.fromtimestamp(st.st_mtime)
    except OSError:
        pass
    return p


def check_source(spec: SourceSpec, business_date: dt.date, ctx: Context,
                 profiles: list | None = None) -> list:
    """All source-level findings for one date: freshness plus, for parsed formats, the
    schema, volume/null, duplicate, stale, ordering, value-range and series checks."""
    if profiles is None:
        profiles = profile_source(spec, business_date, ctx)
    checks = [("freshness", "whether the file arrived, on time and whole", lambda: check_freshness(spec, profiles, ctx)),
              ("silence", "whether the source still sends files", lambda: check_silence(spec, business_date, ctx))]
    if spec.format in CONTENT_FORMATS:
        checks += [("schema", "the columns and their types", lambda: check_schema(spec, profiles, ctx)),
                   ("volume_nulls", "the number of rows and of empty values", lambda: check_volume_nulls(spec, profiles, ctx)),
                   ("duplicates", "repeated records", lambda: check_duplicates(spec, profiles, ctx)),
                   ("stale", "whether the same data was sent again", lambda: check_stale(spec, business_date, profiles, ctx)),
                   ("ordering", "the times of the records", lambda: check_ordering(spec, profiles, ctx)),
                   ("value_range", "values outside the usual range", lambda: check_value_range(spec, profiles, ctx)),
                   ("series", "gaps in a series", lambda: check_series(spec, profiles, ctx)),
                   ("steps", "whether a step of time is missing", lambda: check_steps(spec, profiles, ctx)),
                   ("mix", "the shares of the values of a category", lambda: check_mix(spec, profiles, ctx)),
                   ("hygiene", "how the values are written", lambda: check_hygiene(spec, profiles, ctx)),
                   ("needs", "whether every check has what it needs", lambda: check_not_run(spec, profiles, ctx))]
    findings = []
    for name, what, run in checks:
        try:
            findings += run()
        except Exception as ex:                                       # noqa: BLE001  (told, and the others are made)
            findings.append(failed(ctx, spec, name, what, ex, [p.rel for p in profiles]))
    return findings


def run_date(manifests: list[Manifest], business_date: dt.date, ctx: Context) -> list[Incident]:
    """Run all checks for all manifests on one date; deterministic and sorted.

    A source shared by two manifests is checked once, then reported per pipeline.
    """
    detected_at = ctx.now.isoformat(timespec="seconds")
    ctx.config["columns_said"] = said_of_columns(manifests)
    cache: dict = {}
    profiles: dict = {}

    def profiles_of(spec: SourceSpec) -> list:
        if spec.fingerprint not in profiles:
            profiles[spec.fingerprint] = profile_source(spec, business_date, ctx)
        return profiles[spec.fingerprint]

    incidents: list[Incident] = []
    cross = check_referential(manifests, business_date, ctx, profiles_of)
    for m in manifests:
        findings = []
        for spec in m.sources:
            if spec.fingerprint not in cache:
                cache[spec.fingerprint] = KD.heed(ctx, spec, business_date if spec.dated else None, merge(
                    check_source(spec, business_date, ctx, profiles_of(spec)), cross.get(spec.fingerprint, [])))
            findings += cache[spec.fingerprint]
        findings += check_run_health(m, business_date, ctx)
        incidents += [to_incident(f, m.pipeline_id, business_date, detected_at)
                      for f in findings if not m.accepts(f.source_id, f.check_id)]
    incidents.sort(key=lambda i: (i.pipeline_id, i.source_id, i.check_family, i.check_id))
    return incidents


def date_range(start: dt.date, end: dt.date):
    """Inclusive day iterator."""
    for n in range((end - start).days + 1):
        yield start + dt.timedelta(days=n)
