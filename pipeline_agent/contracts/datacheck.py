"""`pa contracts validate`: contracts against the schema (schema.py) and against the data root.

Against the data, per source:
  * the path pattern matches at least one file (dated: every matching name parses to a valid
    period; static: the file exists), restricted file names are never looked at;
  * a sample of files (the first, the last and up to three in between) is readable with the
    declared reader options, and every declared column is present in it;
  * json: the declared paths (records, record count, generated-at, window) resolve;
  * sqlite: the table exists; xlsx: the declared sheet exists;
  * ordering/series time columns parse as ISO timestamps in the sample.
Errors make the command fail; warnings (e.g. a column missing from one sampled file) are listed.
"""
from __future__ import annotations

import datetime as dt
from pathlib import Path

from . import periods as P

NEAR_UNIQUE_SHARE = 0.9          # as in profiling/profile.py
NEAR_UNIQUE_MIN_VALUES = 10


def _sample(items: list, n: int = 5) -> list:
    if len(items) <= n:
        return items
    step = (len(items) - 1) / (n - 1)
    return [items[round(i * step)] for i in range(n)]


def check_source(spec, data_root: Path, restricted=()) -> tuple[list, list]:
    """(errors, warnings) for one compiled source (detection.manifest.SourceSpec)."""
    from ..detection.readers import profile_file
    from ..detection.schedule import _slot, due_date
    errors, warnings = [], []
    root = Path(data_root)
    sid = spec.source_id
    if spec.dated:
        matches = P.list_matches(spec.path_pattern, root, restricted)
        if not matches:
            errors.append(f"{sid}: no file under {root} matches {P.relative(spec.path_pattern)}")
            return errors, warnings
        undue = [rel for rel, per in matches if due_date(spec, per) is None]
        if undue:
            errors.append(f"{sid}: {len(undue)} file(s) name a period that is never due "
                          f"(weekday {spec.weekday}), e.g. {undue[0]}")
        rels = [rel for rel, _ in matches]
    else:
        rel = P.relative(spec.path_pattern)
        if not (root / rel).is_file():
            errors.append(f"{sid}: {rel} does not exist under {root}")
            return errors, warnings
        rels = [rel]
    from ..detection.config import load_config
    tokens = load_config(workspace=False)["nulls"]["null_tokens"]
    near = {c: [0, 0] for c in spec.closed_sets}        # column -> [distinct, values] over the sample
    for rel in _sample(rels):
        p = profile_file(_slot(spec, root, rel, None, None), spec, tokens)
        if p.status != "ok":
            errors.append(f"{sid}: {rel} is {p.status} with the declared reader options"
                          + (f" ({p.detail})" if p.detail else ""))
            continue
        for c, acc in near.items():
            vals = [str(r.get(c)) for r in p.records or [] if r.get(c) not in (None, "") and str(r.get(c)) not in tokens]
            if len(vals) >= NEAR_UNIQUE_MIN_VALUES:
                acc[0] += len(set(vals))
                acc[1] += len(vals)
        missing = [c for c in spec.expected_schema if c not in p.columns]
        if missing and p.row_count:
            (errors if len(missing) == len(spec.expected_schema) else warnings).append(
                f"{sid}: {rel} lacks declared column(s) {', '.join(missing)}")
        if spec.format == "xlsx" and spec.sheet and spec.sheet not in p.sheet_names:
            errors.append(f"{sid}: {rel} has no sheet {spec.sheet!r} (sheets: {p.sheet_names})")
        if spec.format == "json":
            for key in ("generated_at", "window_start"):
                if spec.reader.get(f"{key}_path") and (
                        (key == "generated_at" and p.generated_at is None)
                        or (key == "window_start" and p.window is None)):
                    warnings.append(f"{sid}: {rel}: reader.{key}_path does not resolve to an ISO timestamp")
        for what, col in (("ordering", (spec.ordering or {}).get("time_column")),
                          ("series", (spec.series or {}).get("time_column"))):
            if col and p.records:
                vals = [r.get(col) for r in p.records[:200] if r.get(col) not in (None, "")]
                bad = [v for v in vals if not _iso(v)]
                if vals and len(bad) == len(vals):
                    errors.append(f"{sid}: {what} time column {col} is not an ISO timestamp in {rel}")
    for c, (distinct, values) in near.items():
        if values and distinct / values >= NEAR_UNIQUE_SHARE:
            errors.append(f"{sid}: closed_sets names {c}, but {round(100 * distinct / values)}% of its values "
                          "are distinct within a file: it identifies records, and an identifier is never a "
                          "closed set; drop it from closed_sets")
    return errors, warnings


def _iso(v) -> bool:
    try:
        dt.datetime.fromisoformat(str(v).strip())
        return True
    except ValueError:
        return False


def validate_workspace(contracts_dir: Path, data_root: Path | None, only: str | None = None,
                       restricted=()) -> tuple[list, list, list]:
    """(errors, warnings, report lines). ``only`` = one pipeline id or source id."""
    from ..detection.manifest import ContractError, load_manifests
    lines: list = []
    try:
        manifests = load_manifests(contracts_dir)
    except ContractError as e:
        return e.errors, [], lines
    if only:
        manifests_sel = [m for m in manifests if m.pipeline_id == only
                         or any(s.source_id == only for s in m.sources)]
        if not manifests_sel:
            return [f"{only}: no contract or source with this id"], [], lines
    else:
        manifests_sel = manifests
    errors, warnings, seen = [], [], set()
    for m in manifests_sel:
        lines.append(f"{m.pipeline_id}: schema ok ({len(m.sources)} source(s), "
                     f"{len(m.references)} reference(s))")
        for s in m.sources:
            if s.source_id in seen or (only and only != m.pipeline_id and s.source_id != only):
                continue
            seen.add(s.source_id)
            if data_root is None:
                continue
            e, w = check_source(s, data_root, restricted)
            errors += e
            warnings += w
            lines.append(f"  {s.source_id:<32} {s.format:<6} {s.cadence:<9} "
                         + ("ok" if not e else f"{len(e)} error(s)"))
    return errors, warnings, lines
