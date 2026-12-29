"""Load v2 contracts (docs/contract.md) and compile each source into a SourceSpec for the checks.

Everything dataset-specific detection knows about a source comes from here: format and reader
options, schedule, delivery, keys, formats, ranges, closed value sets, ordering and series
behaviour, and the referential pairs. Loading validates strictly (pipeline_agent/contracts/schema.py)
and raises ContractError listing every problem; nothing is defaulted silently.
"""
from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass, field
from pathlib import Path

import yaml

from ..contracts import kinds as K
from ..contracts import schema as CS


class ContractError(ValueError):
    """One or more contracts are invalid; ``errors`` lists every problem."""

    def __init__(self, errors: list, where: str = ""):
        self.errors = list(errors)
        head = f"{where}: " if where else ""
        super().__init__(head + f"{len(self.errors)} contract error(s):\n  " + "\n  ".join(self.errors))


def _plain(o):
    """JSON form of what json cannot write. A set is written in sorted order: its own order differs
    from one process to the next, and nothing that identifies a source may depend on that."""
    if isinstance(o, (set, frozenset)):
        return sorted(o, key=str)
    return str(o)


def _freeze(v):
    return json.loads(json.dumps(v, sort_keys=True, default=_plain)) if v is not None else None


@dataclass(frozen=True)
class SourceSpec:
    """Everything the checks need to know about one contract source."""

    source_id: str
    format: str
    path_pattern: str
    expected_schema: dict = field(hash=False)          # column -> dtype, in contract order
    cadence: str = "static"                            # hourly|daily|weekly|irregular|static
    period: str = "none"                               # filename|none
    weekday: int | None = None                         # weekly: due day (0 = Monday)
    available_after_hours: float | None = None
    lateness_tolerance_hours: float | None = None      # None: the threshold default
    max_silence_days: int | None = None                # irregular only
    reader: dict = field(default_factory=dict, hash=False)
    # How each period's file relates to the previous one (contract `delivery`):
    #   incremental - every period carries new records; a file equal to the previous one is stale.
    #   snapshot    - every period re-delivers the full current state, so equality with the previous
    #                 period is normal; stale = unchanged for more than max_unchanged_periods
    #                 consecutive periods (an integer, or 'learned': the learned longest run).
    delivery: str = "incremental"
    max_unchanged_periods: int | str | None = None
    unique_keys: tuple = ()                            # tuple of column-tuples
    key_columns: frozenset = frozenset()               # critical_columns: severity "key"
    formats: dict = field(default_factory=dict, hash=False)        # column -> regex
    null_tolerance: dict = field(default_factory=dict, hash=False)  # column -> allowed increase
    ranges: dict = field(default_factory=dict, hash=False)          # column -> {learn, min, max, ...}
    closed_sets: tuple = ()
    ordering: dict | None = field(default=None, hash=False)        # {time_column, within_period, sorted}
    series: dict | None = field(default=None, hash=False)          # {entity_column, time_column, value_columns}
    observed: dict = field(default_factory=dict, hash=False)       # build-time note; not read by checks
    # when a file is ready to be read (pipeline_agent/readiness.py); not part of the checks' identity
    ready: dict = field(default_factory=dict, hash=False)
    # other names a file may give a declared column (contract `aliases`): read as that column
    aliases: dict = field(default_factory=dict, hash=False)
    # what stands for "no value" in a column of numbers, dates or yes/no (contract `missing_values`): {column: (texts)}
    missing_values: dict = field(default_factory=dict, hash=False)
    # what each column is, where the contract says it (contract `roles`; otherwise learned: roles.py)
    roles: dict = field(default_factory=dict, hash=False)

    @property
    def table(self) -> str | None:
        return self.reader.get("table") if self.format == "sqlite" else None

    @property
    def sheet(self) -> str | None:
        return self.reader.get("sheet") if self.format == "xlsx" else None

    @property
    def header_row(self) -> int | None:
        return self.reader.get("header_row") if self.format == "xlsx" else None

    @property
    def dated(self) -> bool:
        return self.cadence != "static"

    @property
    def fingerprint(self) -> str:
        """Identity of the *checks* (the same source in two contracts -> the same value)."""
        blob = json.dumps({k: _freeze(v) for k, v in self.__dict__.items() if k not in ("observed", "ready")
                           and (v or k not in ("missing_values", "roles"))},      # said only where a contract says it
                          sort_keys=True, default=_plain)
        return hashlib.sha1(blob.encode()).hexdigest()[:12]


@dataclass(frozen=True)
class Reference:
    """Child column values must appear among the parents' column values (their union)."""
    child: tuple                 # (source_id, column)
    parents: tuple               # ((source_id, column), ...)

    @property
    def label(self) -> str:
        return "|".join(f"{s}.{c}" for s, c in self.parents)


@dataclass(frozen=True)
class Manifest:
    pipeline_id: str
    sources: tuple
    dest_table: str
    dest_path: str                  # unused since the destination is storage-neutral (kept: positional callers)
    path: Path | None = None
    references: tuple = ()          # Reference, as declared in this contract
    load_time_column: str | None = None   # destination column holding each row's load time
    optional: dict = field(default_factory=dict)   # source_id -> columns this pipeline accepts as absent
    ignored: dict = field(default_factory=dict)    # source_id -> delivered columns a person decided not to load

    def accepts(self, source_id: str, check_id: str) -> bool:
        """True for a finding this pipeline's contract already allows: a column it marks optional
        (``optional_columns``) being absent from a file, or a column a person decided it does not
        load (``ignored_columns``) being present."""
        return accepts(self.optional, source_id, check_id, self.ignored)


def accepts(optional: dict, source_id: str, check_id: str, ignored: dict | None = None) -> bool:
    kind, _, col = check_id.partition(":")
    return ((kind == "schema.missing_column" and col in (optional.get(source_id) or ()))
            or (kind == "schema.new_column" and col in ((ignored or {}).get(source_id) or ())))


def compile_source(s: dict) -> SourceSpec:
    sch = s["schedule"]
    return SourceSpec(
        source_id=s["id"], format=s["format"], path_pattern=s["path_pattern"],
        expected_schema=dict(s["expected_schema"]),
        cadence=sch["cadence"], period=sch["period"], weekday=sch.get("weekday"),
        available_after_hours=(float(sch["available_after_hours"])
                               if sch.get("available_after_hours") is not None else None),
        lateness_tolerance_hours=(float(sch["lateness_tolerance_hours"])
                                  if sch.get("lateness_tolerance_hours") is not None else None),
        max_silence_days=sch.get("max_silence_days"),
        reader=dict(s.get("reader") or {}),
        delivery=s.get("delivery", "incremental"),
        max_unchanged_periods=s.get("max_unchanged_periods"),
        unique_keys=tuple(tuple(k) for k in s.get("unique") or ()),
        key_columns=frozenset(s.get("critical_columns") or ()),
        formats=dict(s.get("formats") or {}),
        null_tolerance=dict(s.get("null_tolerance") or {}),
        ranges={c: dict(r) for c, r in (s.get("ranges") or {}).items()},
        closed_sets=tuple(s.get("closed_sets") or ()),
        ordering=dict(s["ordering"]) if s.get("ordering") else None,
        series=dict(s["series"]) if s.get("series") else None,
        observed=dict(s.get("observed") or {}),
        ready=dict(s.get("ready") or {}),
        aliases={str(k): [v] if isinstance(v, str) else list(v) for k, v in (s.get("aliases") or {}).items()},
        missing_values={str(k): tuple(str(x).strip() for x in v) for k, v in (s.get("missing_values") or {}).items()},
        roles={str(k): str(v) for k, v in (s.get("roles") or {}).items()},
    )


def read_contract(path: Path) -> dict:
    """Parse and validate one contract document; ContractError on any problem."""
    from ..contracts import shared as SH
    path = Path(path)
    try:
        raw = SH.load(path)
    except yaml.YAMLError as e:
        raise ContractError([f"not valid YAML: {e}"], str(path)) from None
    except SH.SharedError as e:
        raise ContractError(e.errors, str(path)) from None
    errors = CS.validate_contract(raw)
    if errors:
        raise ContractError(errors, str(path))
    return raw


def build_manifest(raw: dict, path: Path | None = None) -> Manifest:
    dest = raw["destination"]
    refs = tuple(Reference((r["child"]["source"], r["child"]["column"]),
                           tuple((p["source"], p["column"]) for p in r["parent"]))
                 for r in raw.get("references") or [])
    return Manifest(raw["pipeline_id"], tuple(compile_source(s) for s in raw["sources"]),
                    dest["table"], "", Path(path) if path else None, refs,
                    dest.get("load_time_column"),
                    {k: tuple(v) for k, v in K.optional_columns(raw).items()},
                    {k: tuple(v) for k, v in (raw.get("ignored_columns") or {}).items()})


def load_manifest(path: Path, cfg: dict | None = None) -> Manifest:
    """One contract on its own (its references may name sources of other contracts; those are
    resolved when the whole set is loaded)."""
    return build_manifest(read_contract(path), path)


def load_manifests(directory: Path, cfg: dict | None = None) -> list[Manifest]:
    """Every ``*.yaml`` contract in a directory (sorted by name), validated as a set."""
    from ..contracts import shared as SH
    raws, errors = {}, []
    paths = sorted(Path(directory).glob("*.yaml"))
    try:
        errors += SH.validate_declarations(SH.declarations(directory))
    except SH.SharedError as e:
        raise ContractError(e.errors, str(directory)) from None
    for p in paths:
        try:
            raws[p.name] = read_contract(p)
        except ContractError as e:
            errors += [f"{p.name}: {x}" for x in e.errors]
    if not errors:
        errors = CS.validate_set(raws)
    if errors:
        raise ContractError(errors, str(directory))
    return [build_manifest(raws[p.name], p) for p in paths]


def sources_by_id(manifests) -> dict:
    """source_id -> SourceSpec over a set of manifests (a shared source has one declaration)."""
    out: dict = {}
    for m in manifests:
        for s in m.sources:
            out.setdefault(s.source_id, s)
    return out
