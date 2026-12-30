"""The treatment policy: the business decides how each kind of finding is treated.

Whether a deviation matters is a business decision. The workspace keeps one policy,
``<workspace>/policy/treatment.yaml``, set by a person (dashboard page or `pa policy`), validated,
kept in the workspace repository, and logged change by change in ``policy/treatment.log.jsonl``
(who, when, through what, what changed). A standing policy counts as that person's decision for
what it covers: what the system does under it is logged as decided by them, through the policy.

    version: 3
    kinds:                                  # kind of finding -> treatment (only what differs from the default)
      hygiene.padding: record
    overrides:                              # the most specific entry wins: source and column, then
      - kind: value_range.out_of_bounds     # source, then column, then the kind
        source: rides
        column: fare_eur
        treatment: quarantine
        max_fraction: 0.05
    quarantine_notify_rows: 100             # tell a person when one load sets aside this many rows by one rule
    changed_by: Asad   changed_at: ...      # of the latest change (the whole history is in the log)

Treatments (lifecycle.py carries them out):

    record      record only: shown in the "handled automatically" feed, nothing else happens
    notify      notify immediately: recorded like `record`, and a person is emailed at once
    ask         ask me first: the incident waits for a person; the system never decides it (when the
                condition is gone it moves to the "handled automatically" feed and says so)
    propose     work out a fix and ask me to approve it: checked first (closed by itself, into the
                feed, if the load is provably not affected), then the healing agent proposes
    quarantine  set the affected rows aside: the rule the finding points at is added to the
                pipeline's contract (validated; bounded by max_fraction, the largest share of one
                file a rule may set aside). Only for findings that select rows.
    block       block the load of the pipelines reading that source period until a person decides
    rebuild     rebuild the table from its sources at once (only for the warehouse checks, whose
                default is "ask": tell a person at once and wait, the table's loads held meanwhile)

Triage (healing/triage.py) still runs wherever it can and its result is kept as evidence; the
policy decides what happens. Findings about a load itself (a failed run, a missing table) are not
in the policy: they are always told at once.

Defaults reproduce the behaviour the system had before there was a policy, with one exception: a
new column asks.
"""
from __future__ import annotations

import datetime as dt
import json
from dataclasses import dataclass, field
from pathlib import Path

import yaml

from . import plain as P

RECORD, NOTIFY, ASK, PROPOSE, QUARANTINE, BLOCK = "record", "notify", "ask", "propose", "quarantine", "block"
REBUILD = "rebuild"
TREATMENTS = (RECORD, NOTIFY, ASK, PROPOSE, QUARANTINE, BLOCK, REBUILD)
LABEL = {RECORD: "record only", NOTIFY: "notify me immediately", ASK: "ask me first",
         PROPOSE: "work out a fix and ask me to approve it", QUARANTINE: "set the affected rows aside",
         BLOCK: "block the load", REBUILD: "rebuild the table from its sources automatically"}
MEANS = {
    RECORD: "It is written down and shown under “Handled automatically”. Nothing else happens.",
    NOTIFY: "It is written down, and you get an email at once.",
    ASK: "It waits for you. The system never decides it for you; if what was seen is no longer in the data, it "
         "moves to “Handled automatically” and says so.",
    PROPOSE: "The system first checks whether the load is affected at all. If not, it closes it and shows it under "
             "“Handled automatically”. Otherwise it works out a fix and asks you to approve it.",
    QUARANTINE: "The affected rows are kept out of the table (and kept, with the reason); the good rows load. "
                "You are told the first time and when the number of rows passes your threshold.",
    BLOCK: "The pipelines that read this data do not load it until you decide.",
    REBUILD: "The table is loaded again from its sources at once, by its pipeline's normal load; it is shown under "
             "“Handled automatically” with what was seen.",
}


def means(treatment: str, ws=None) -> str:
    """What a treatment does, as it is set up now: an email is promised only when one can be sent."""
    if treatment != NOTIFY or ws is None:
        return MEANS[treatment]
    from .setup import decisions as D
    if not ws.alerts.get("enabled", True):
        return "It is written down and shown at once. Emails are switched off."
    to = D.address(ws)
    if to and D.can_send(ws):
        return MEANS[NOTIFY]
    return ("It is written down, and a message is written at once to the outbox on this computer. "
            + ("No mail server is set up" if to else "No email address is set up") + ", so nothing is emailed.")


# the warehouse checks (runtime/storage/watch.py): a table that is not what its loads wrote. Told at
# once and waiting for a person by default, its loads held; or rebuilt from the sources at once
WAREHOUSE = "warehouse."
WAREHOUSE_TREATMENTS = (ASK, REBUILD)
# kinds whose finding points at rows a quarantine rule of a contract can select (contracts/schema.py)
QUARANTINE_KINDS = ("value_range.out_of_bounds", "nulls.spike", "hygiene.padding", "schema.corrupt_line",
                    "series.flatline", "referential.orphan")
# the default treatment per kind; everything not listed is PROPOSE
BLOCKED_BY_DEFAULT = ("freshness.missing_file", "freshness.incomplete_file", "freshness.empty_file",
                      "freshness.truncated_file", "freshness.unreadable_file", "freshness.silence",
                      "stale.identical_to_previous", "stale.unchanged_periods")
DEFAULTS = {**{k: BLOCK for k in BLOCKED_BY_DEFAULT}, "schema.new_column": ASK,
            **{k: ASK for k in P.KINDS if k.startswith(WAREHOUSE)}}
NOT_IN_POLICY = ("run_health.", "person.", "files.", "result.")  # always told at once / a person's own report / the books
MAX_FRACTION = 0.5                                   # the largest share of one file a policy rule may set aside
DEFAULT_FRACTION = 0.05
DEFAULT_NOTIFY_ROWS = 100
FILE, LOG = "treatment.yaml", "treatment.log.jsonl"


class PolicyError(ValueError):
    """The policy (or a change to it) is not valid; the message says what and why, for a person."""


NOT_A_FINDING = ("value_range.column",)              # a counter of what was evaluated; never raised (brief X1, F7)


def kinds() -> list:
    """Every kind of finding the policy covers, in the order a person reads them."""
    return [k for k in P.KINDS if not k.startswith(NOT_IN_POLICY) and k not in NOT_A_FINDING]


def default_for(kind: str) -> str:
    return DEFAULTS.get(kind, PROPOSE)


def folder(workspace_root) -> Path:
    return Path(workspace_root) / "policy"


@dataclass
class Decision:
    """What the policy says for one finding."""
    treatment: str
    origin: str                       # "default", or who set it and in which version
    max_fraction: float | None = None
    by: str = ""
    version: int = 0
    explicit: bool = False            # a person set this (not the default)

    def decided(self) -> dict:
        """The decision record of what the system does under a standing policy."""
        return {"decided_by": self.by or "the workspace's treatment policy", "decided_at": dt.datetime.now().isoformat(
            timespec="seconds"), "decided_via": f"standing treatment policy (version {self.version})"}


@dataclass
class Policy:
    version: int = 0
    kinds: dict = field(default_factory=dict)
    overrides: list = field(default_factory=list)
    quarantine_notify_rows: int = DEFAULT_NOTIFY_ROWS
    changed_by: str = ""
    changed_at: str = ""

    # ------------------------------------------------------------------ reading
    def decide(self, check_id: str, source_id: str = "", severity: str = "warn") -> Decision:
        """The treatment of one finding: the most specific override, else the kind's entry, else
        the default (an informational finding is only recorded unless a person said otherwise)."""
        kind, col = P.kind_of(check_id), P.column_of(check_id).split("->", 1)[0]
        best, rank = None, -1
        for o in self.overrides:
            if o["kind"] != kind or (o.get("source") and o["source"] != source_id) or (
                    o.get("column") and o["column"] != col):
                continue
            r = (2 if o.get("source") else 0) + (1 if o.get("column") else 0)
            if r > rank:
                best, rank = o, r
        who = f"set by {self.changed_by or 'a person'} (policy version {self.version})"
        if best is not None:
            return Decision(best["treatment"], who, best.get("max_fraction"), self.changed_by, self.version, True)
        if kind in self.kinds:
            return Decision(self.kinds[kind], who, DEFAULT_FRACTION if self.kinds[kind] == QUARANTINE else None,
                            self.changed_by, self.version, True)
        d = default_for(kind)
        if severity == "info" and d == PROPOSE:
            d = RECORD
        return Decision(d, "default", None, "", self.version, False)

    def to_doc(self) -> dict:
        return {"version": self.version, "kinds": dict(sorted(self.kinds.items())),
                "overrides": [dict(o) for o in self.overrides],
                "quarantine_notify_rows": self.quarantine_notify_rows,
                "changed_by": self.changed_by, "changed_at": self.changed_at}

    def table(self, informational=()) -> list:
        """One row per kind for a person: name, default, current treatment, the overrides.
        ``informational``: the kinds this workspace's detection raises for information only (their
        default is to record)."""
        def default(k):
            return RECORD if k in informational and default_for(k) == PROPOSE else default_for(k)
        return [{"kind": k, "name": P.KINDS[k][0], "seen": P.in_general(k),
                 "default": default(k), "treatment": self.kinds.get(k, default(k)),
                 "set": k in self.kinds, "can_quarantine": k in QUARANTINE_KINDS,
                 "choices": list(WAREHOUSE_TREATMENTS) if k.startswith(WAREHOUSE) else
                 [t for t in TREATMENTS if t != REBUILD and (t != QUARANTINE or k in QUARANTINE_KINDS)],
                 "overrides": [o for o in self.overrides if o["kind"] == k]} for k in kinds()]


# ---------------------------------------------------------------------- validation
def validate(doc: dict, sources: dict | None = None) -> Policy:
    """A policy from its document, or PolicyError saying what is wrong. ``sources``: {source id:
    [columns]} of the workspace's contracts, to check that an override names something that exists."""
    if not isinstance(doc, dict):
        raise PolicyError("the policy must be a mapping")
    unknown = set(doc) - {"version", "kinds", "overrides", "quarantine_notify_rows", "changed_by", "changed_at"}
    if unknown:
        raise PolicyError(f"unknown entry {sorted(unknown)[0]!r} in the policy")
    known = set(kinds())

    def check(kind, treatment, where, source="", column="", fraction=None):
        if kind not in known:
            raise PolicyError(f"{where}: “{kind}” is not a kind of finding (see `pa policy show`)")
        if treatment not in TREATMENTS:
            raise PolicyError(f"{where}: “{treatment}” is not a treatment (one of {', '.join(TREATMENTS)})")
        if kind.startswith(WAREHOUSE) and treatment not in WAREHOUSE_TREATMENTS:
            raise PolicyError(f"{where}: “{P.KINDS[kind][0]}” is about the table in the warehouse, so it is either told "
                              f"to you at once and waits (“{LABEL[ASK]}”) or rebuilt from the sources "
                              f"(“{LABEL[REBUILD]}”)")
        if treatment == REBUILD and not kind.startswith(WAREHOUSE):
            raise PolicyError(f"{where}: “{LABEL[REBUILD]}” is only for the findings about a table in the warehouse")
        if treatment == QUARANTINE and kind not in QUARANTINE_KINDS:
            raise PolicyError(f"{where}: “{LABEL[QUARANTINE]}” is not possible for “{P.KINDS[kind][0]}”: this kind "
                              "of finding is about a whole file or its layout, not about particular rows that "
                              "could be set aside. Choose another treatment (for example “block the load” or "
                              "“ask me first”).")
        if fraction is not None and treatment != QUARANTINE:
            raise PolicyError(f"{where}: a largest share (max_fraction) only applies to “{LABEL[QUARANTINE]}”")
        if fraction is not None and not (isinstance(fraction, (int, float)) and not isinstance(fraction, bool)
                                         and 0 < fraction <= MAX_FRACTION):
            raise PolicyError(f"{where}: the largest share of one file that may be set aside must be above 0 and at "
                              f"most {MAX_FRACTION:.0%} (given: {fraction!r}). A file with more bad rows than that "
                              "is not something to load in part.")
        if column and "{col}" not in P.KINDS[kind][1]:
            raise PolicyError(f"{where}: “{P.KINDS[kind][0]}” is not about a column, so it cannot be set per column")
        if source and kind.startswith(WAREHOUSE) != source.startswith("table."):
            raise PolicyError(f"{where}: “{P.KINDS[kind][0]}” is set per table (“table.<name>”), the others per source")
        if sources is not None and source and source not in sources:
            raise PolicyError(f"{where}: no pipeline of this workspace reads a source “{source}”")
        if sources is not None and source and column and column not in (sources.get(source) or ()):
            raise PolicyError(f"{where}: the source “{source}” has no column “{column}”")

    per_kind = doc.get("kinds") or {}
    if not isinstance(per_kind, dict):
        raise PolicyError("kinds: must map a kind of finding to a treatment")
    for k, t in per_kind.items():
        check(k, t, f"kinds.{k}")
    overrides, seen = [], set()
    for i, o in enumerate(doc.get("overrides") or []):
        where = f"overrides[{i}]"
        if not isinstance(o, dict) or not {"kind", "treatment"} <= set(o):
            raise PolicyError(f"{where}: needs a kind and a treatment")
        if set(o) - {"kind", "treatment", "source", "column", "max_fraction"}:
            raise PolicyError(f"{where}: unknown entry {sorted(set(o) - {'kind', 'treatment', 'source', 'column', 'max_fraction'})[0]!r}")
        src, col = str(o.get("source") or ""), str(o.get("column") or "")
        if not src and not col:
            raise PolicyError(f"{where}: an override is for a source, a column or both; without either, set the "
                              "treatment of the kind itself")
        check(o["kind"], o["treatment"], where, src, col, o.get("max_fraction"))
        key = (o["kind"], src, col)
        if key in seen:
            raise PolicyError(f"{where}: a second override for the same kind, source and column")
        seen.add(key)
        entry = {"kind": o["kind"], "treatment": o["treatment"]}
        if src:
            entry["source"] = src
        if col:
            entry["column"] = col
        if o["treatment"] == QUARANTINE:
            entry["max_fraction"] = float(o.get("max_fraction") or DEFAULT_FRACTION)
        overrides.append(entry)
    rows = doc.get("quarantine_notify_rows", DEFAULT_NOTIFY_ROWS)
    if not isinstance(rows, int) or isinstance(rows, bool) or rows < 1:
        raise PolicyError("quarantine_notify_rows: must be a whole number of rows, at least 1")
    try:
        version = int(doc.get("version") or 0)
    except (TypeError, ValueError):
        raise PolicyError("version: must be a number") from None
    return Policy(version, {str(k): str(t) for k, t in per_kind.items()}, overrides, rows,
                  str(doc.get("changed_by") or ""), str(doc.get("changed_at") or ""))


def workspace_sources(contracts_dir) -> dict:
    """{source id: [columns]} of every contract as written."""
    from .contracts import shared as SH
    out: dict = {}
    for p in sorted(Path(contracts_dir).glob("*.yaml")):
        try:
            raw = SH.load(p) or {}
        except (OSError, yaml.YAMLError):
            continue
        for s in raw.get("sources") or []:
            if isinstance(s, dict) and s.get("id"):
                out.setdefault(str(s["id"]), [])
                out[str(s["id"])] = sorted(set(out[str(s["id"])]) | set((s.get("expected_schema") or {})))
        table = (raw.get("destination") or {}).get("table")
        if table:                                    # the warehouse checks' source: one table
            out.setdefault(f"table.{table}", [])
    return out


# ---------------------------------------------------------------------- the file
_cache: dict = {}


def load(workspace_root) -> Policy:
    """The workspace's policy (the defaults when it has none). A file that does not validate raises
    PolicyError: a broken policy is never silently replaced by the defaults."""
    p = folder(workspace_root) / FILE
    try:
        st = p.stat()
    except OSError:
        return Policy()
    key = (str(p), st.st_mtime_ns, st.st_size)
    if _cache.get("key") != key:
        try:
            doc = yaml.safe_load(p.read_text()) or {}
        except yaml.YAMLError as ex:
            raise PolicyError(f"{p} is not readable YAML: {ex}") from None
        _cache.update(key=key, policy=validate(doc))
    return _cache["policy"]


def history(workspace_root) -> list:
    """Every change, newest first."""
    out = []
    try:
        for ln in (folder(workspace_root) / LOG).read_text().splitlines():
            if ln.strip():
                out.append(json.loads(ln))
    except (OSError, ValueError):
        pass
    return out[::-1]


def _save(workspace_root, pol: Policy, decided: dict, what: str, contracts_dir=None) -> Policy:
    d = folder(workspace_root)
    doc = pol.to_doc()
    doc.update(version=pol.version + 1, changed_by=decided.get("decided_by", "unknown"),
               changed_at=decided.get("decided_at") or dt.datetime.now().isoformat(timespec="seconds"))
    new = validate(doc, workspace_sources(contracts_dir) if contracts_dir else None)
    d.mkdir(parents=True, exist_ok=True)
    head = ("# How each kind of finding is treated in this workspace. Set by a person (the Policy page of the\n"
            "# dashboard, or `pa policy set`); every change is logged in treatment.log.jsonl.\n")
    tmp = d / (FILE + ".tmp")
    tmp.write_text(head + yaml.safe_dump(new.to_doc(), sort_keys=False, allow_unicode=True))
    tmp.replace(d / FILE)
    with open(d / LOG, "a") as f:
        f.write(json.dumps({"version": new.version, "at": new.changed_at, "by": new.changed_by,
                            "via": decided.get("decided_via", "unknown"), "change": what}, ensure_ascii=False) + "\n")
    _cache.clear()
    return new


def describe(kind: str, treatment: str, source: str = "", column: str = "", fraction=None) -> str:
    scope = "".join([f" in {source}" if source else "", f", column {column}" if column else ""])
    return (f"“{P.KINDS[kind][0]}”{scope}: {LABEL[treatment]}"
            + (f" (at most {fraction:.0%} of one file)" if treatment == QUARANTINE and fraction else ""))


def set_treatment(workspace_root, kind: str, treatment: str, decided: dict, source: str = "", column: str = "",
                  max_fraction=None, contracts_dir=None) -> Policy:
    """Set the treatment of a kind (or of a kind for one source and/or column). Validated first;
    nothing is written when it is not valid."""
    pol = load(workspace_root)
    doc = pol.to_doc()
    source, column = str(source or "").strip(), str(column or "").strip()
    if source and kind.startswith(WAREHOUSE) and not source.startswith("table."):
        source = f"table.{source}"                  # a warehouse check is set per table: its name is enough
    if source or column:
        doc["overrides"] = [o for o in doc["overrides"]
                            if (o["kind"], o.get("source", ""), o.get("column", "")) != (kind, source, column)]
        o = {"kind": kind, "treatment": treatment}
        if source:
            o["source"] = source
        if column:
            o["column"] = column
        if max_fraction is not None:
            o["max_fraction"] = max_fraction
        doc["overrides"].append(o)
    else:
        if max_fraction is not None:
            raise PolicyError("a largest share is set per source or column: name the source (and the column)")
        doc["kinds"][kind] = treatment
        if kind in doc["kinds"] and treatment == default_for(kind):
            doc["kinds"].pop(kind)                       # back to the default: nothing to keep
    validate(doc, workspace_sources(contracts_dir) if contracts_dir else None)
    return _save(workspace_root, validate(doc), decided, describe(kind, treatment, source, column, max_fraction),
                 contracts_dir)


def unset(workspace_root, kind: str, decided: dict, source: str = "", column: str = "", contracts_dir=None) -> Policy:
    """Back to the default for a kind, or remove one override."""
    pol = load(workspace_root)
    doc = pol.to_doc()
    source, column = str(source or "").strip(), str(column or "").strip()
    if source and kind.startswith(WAREHOUSE) and not source.startswith("table."):
        source = f"table.{source}"                  # a warehouse check is set per table: its name is enough
    if source or column:
        left = [o for o in doc["overrides"]
                if (o["kind"], o.get("source", ""), o.get("column", "")) != (kind, source, column)]
        if len(left) == len(doc["overrides"]):
            raise PolicyError("there is no such override")
        doc["overrides"] = left
        what = f"removed the override for “{P.KINDS.get(kind, (kind,))[0]}”" + (f" in {source}" if source else "") + (
            f", column {column}" if column else "")
    else:
        if kind not in doc["kinds"]:
            raise PolicyError(f"“{kind}” already has its default treatment")
        doc["kinds"].pop(kind)
        what = f"“{P.KINDS[kind][0]}”: back to the default ({LABEL[default_for(kind)]})"
    return _save(workspace_root, validate(doc), decided, what, contracts_dir)


def set_notify_rows(workspace_root, rows: int, decided: dict) -> Policy:
    pol = load(workspace_root)
    doc = pol.to_doc()
    doc["quarantine_notify_rows"] = rows
    return _save(workspace_root, validate(doc), decided,
                 f"tell me when one load sets aside {rows:,} or more rows by one rule")


# ---------------------------------------------------------------------- a quarantine rule from a finding
def quarantine_rule(inc: dict, max_fraction: float, contract: dict) -> dict:
    """The contract quarantine rule that selects the rows this finding points at (its row rule,
    contracts/rowrules.py). PolicyError when the finding does not carry one a contract can hold."""
    import re
    try:
        rule = (json.loads(inc.get("observed_json") or "{}") or {}).get("row_rule") or {}
    except ValueError:
        rule = {}
    kind = rule.get("rule")
    src = inc["source_id"]
    rid = re.sub(r"[^a-z0-9_]+", "_", f"policy_{P.kind_of(inc['check_id']).split('.')[-1]}_"
                                      f"{P.column_of(inc['check_id']).split('->')[0] or src}".lower()).strip("_")
    out = {"id": rid, "source": src, "rule": kind, "max_fraction": float(max_fraction),
           "description": f"set aside by the workspace's treatment policy: {P.KINDS[P.kind_of(inc['check_id'])][0].lower()}"}
    if kind in ("null", "padded"):
        out["column"] = rule["column"]
    elif kind == "out_of_range":
        out["column"] = rule["column"]
        out.update({k: rule[k] for k in ("min", "max", "min_exclusive", "max_exclusive") if k in rule})
    elif kind == "unparseable":
        pass
    elif kind == "frozen_run":
        out.update(columns=list(rule["columns"]), min_run=int(rule["min_run"]))
    elif kind == "orphan":
        m = re.match(r"^[^:]+:(?P<col>[^-]+)->(?P<psrc>[^.]+)\.(?P<pcol>.+)$", inc["check_id"])
        srcs = {s.get("id") for s in contract.get("sources") or [] if isinstance(s, dict)}
        if not m or m["psrc"] not in srcs:
            raise PolicyError("the rows cannot be set aside by a rule: the records they should refer to are not "
                              "read by this pipeline, so its contract cannot tell an unknown reference from a known one")
        out.update(column=rule["column"], parent=[{"source": m["psrc"], "column": m["pcol"]}])
    else:
        raise PolicyError("this finding does not point at particular rows, so there is nothing a rule could set aside")
    if any(isinstance(q, dict) and q.get("id") == rid for q in contract.get("quarantine") or []):
        raise PolicyError(f"the contract already has the rule “{rid}” for this; the rows it selects are set aside, "
                          "and more of them than its largest share stop the load")
    return out
