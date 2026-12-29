"""What a flagged value has to be looked at with (brief X8, C4).

  * the earlier rows: a number outside its usual range is often explained by the row before it (a balance is the
    balance before, less this withdrawal), and that row lies in an earlier file. ``write_context`` puts beside the
    case, for every flagged row, the last rows delivered before it for the same thing (the same account, device,
    customer), and the files of the source delivered just before;
  * the business events: a person may have set a rule that reports exactly this ("an account below zero"). A row
    such a rule reports is something that happened. It is told once, as that event, and never proposed for removal
    as a fault of the data (``business_events``, ``contained_events``). No agent decides this.
"""
from __future__ import annotations

import datetime as dt
import json
import shutil
from collections import Counter
from pathlib import Path

from ..contracts import rowrules as RR
from . import triage as T
from .checks import trial as _trial

ROWS, LAST, FILES_BACK, COPIES, COPY_MAX = 20, 5, 80, 2, 5_000_000


def _flagged(settings, case) -> list:
    """[(incident, rule, the file, the record's index, the record)] of the case's findings that select rows by value."""
    from pipeline_agent.detection.manifest import load_manifest
    from pipeline_agent.detection.readers import profile_file
    from pipeline_agent.detection.schedule import _slot
    cfg = settings.detection_config()
    tokens = tuple(cfg["nulls"]["null_tokens"])
    specs = {s.source_id: s for s in load_manifest(case.originals / case.contract_rel, cfg).sources}
    out = []
    for inc in case.targets or [case.incident]:
        rule, spec = T.rule_of(inc), specs.get(inc["source_id"])
        if rule is None or spec is None or rule["rule"] not in RR.ROW_RULES:
            continue
        for rel in T.files_of(inc):
            if (case.scoped_root / rel).exists():
                recs = profile_file(_slot(spec, case.scoped_root, rel, None, None), spec, tokens).records
                try:
                    out += [(inc, rule, rel, i, recs[i]) for i in sorted(RR.select(rule, recs, tokens))]
                except ValueError:
                    continue
    return out


# ------------------------------------------------------------------ business events
def business_events(settings, case) -> dict:
    """{"events": [{file, row, rule, name, entity, value}], "rows": how many rows are flagged, "all": is every
    flagged row such an event (and every finding of the case about values), "findings": the incidents of which
    every flagged row is such an event, "why"}.

    A flagged row is an event when a business rule, asked of the table the unpatched pipeline built from the
    case's files, reports a row whose value is the flagged one and whose identity (every column the rule names
    it by) is found in the flagged record."""
    from .. import business as B
    from ..contracts import shared as SH
    from ..runtime import storage as ST
    none = {"events": [], "rows": 0, "all": False, "findings": [], "why": ""}
    root = getattr(settings, "workspace_root", None)
    if not root or not case.runtime:
        return none
    try:
        rules = B.load(root).get("rules") or []
    except (B.RuleError, OSError, ValueError):
        return none
    flagged = [x for x in _flagged(settings, case) if x[1]["rule"] == "out_of_range"]
    if not rules or not flagged:
        return none
    as_of = dt.datetime.combine(case.day + dt.timedelta(days=1), dt.time.min)
    seen: dict = {}                                        # (value, the identity's values) -> the event
    for pid in [case.pipeline_id, *case.others]:
        table = str(SH.load(case.originals / f"contracts/{pid}.yaml")["destination"]["table"])
        mine = [r for r in rules if str(r.get("table")) == table]
        if not mine:
            continue
        if pid != case.pipeline_id:
            from .heal import other_baseline
            other_baseline(settings, case, pid)
        db = _trial(settings, (case if pid == case.pipeline_id else case.of(pid)).work, "baseline")
        for r in mine:
            try:
                got = ST.read(db, lambda con, r=r: B.evaluate_rule(con, r, as_of), tables=ST.ALL, timeout_s=60)
            except Exception:                              # noqa: BLE001  (the case built no such table: no event known)
                continue
            for m in got:
                value, ent = RR.as_number(m.get("worst")), [RR._key(v) for v in (m.get("entity") or {}).values()]
                if value is not None and ent:
                    seen.setdefault(round(value, 6), []).append((ent, r, m))
    events = []
    for inc, rule, rel, i, rec in flagged:
        value = RR.as_number(rec.get(rule["column"]))
        have = {RR._key(v) for v in rec.values() if v is not None}
        hit = next(((r, m) for ent, r, m in seen.get(round(value, 6), []) if all(x in have for x in ent)), None)
        if hit:
            events.append({"file": rel, "row": i, "check_id": inc["check_id"],
                           "incident_id": inc["incident_id"], "rule": hit[0]["id"], "name": hit[0]["name"],
                           "entity": hit[1]["entity"], "value": rec.get(rule["column"])})
    others = [t for t in case.targets or [case.incident] if (T.rule_of(t) or {}).get("rule") != "out_of_range"]
    names = sorted({x["name"] for x in events})
    rows, hits = Counter(x[0]["incident_id"] for x in flagged), Counter(x["incident_id"] for x in events)
    return {"events": events, "rows": len(flagged), "all": bool(events) and len(events) == len(flagged) and not others,
            "findings": [i for i in rows if hits[i] == rows[i]],
            "why": (f"{len(events)} of the {len(flagged)} flagged row(s) are reported by your business rule"
                    f"{'s' if len(names) > 1 else ''} " + ", ".join(f"“{n}”" for n in names)
                    + ": they are events, and the data is right") if events else ""}


def contained_events(settings, case) -> str:
    """Why a proposal may not set the findings' rows aside: '' or the reason (some are business events)."""
    told = case.told or business_events(settings, case)
    rows, _ = T.expected_rows(settings, case)
    if not any(e["row"] in (rows.get(e["file"]) or {}).get("rows", []) for e in told["events"]):
        return ""
    return told["why"] + ". A row a business rule reports as an event is not set aside as a fault of the data"


# ------------------------------------------------------------------ the earlier rows
def _links(settings, case, sid: str, spec) -> list:
    """The columns of a source that say what a record is about: its series' entity, the columns that point to
    another source, and the columns another source is identified by under the same name."""
    from pipeline_agent.detection.manifest import load_manifests
    out = []
    ent = (spec.series or {}).get("entity_column")
    if ent:
        out.append(ent)
    try:
        for m in load_manifests(settings.live_path(case.contract_rel).parent, settings.detection_config()):
            out += [r.child[1] for r in m.references if r.child[0] == sid]
            out += [k[0] for s in m.sources if s.source_id != sid for k in s.unique_keys if len(k) == 1]
    except Exception:                                      # noqa: BLE001  (then only the series' entity)
        pass
    return [c for c in dict.fromkeys(out) if c in spec.expected_schema and [c] not in [list(k) for k in spec.unique_keys]]


def write_context(settings, case, told: dict) -> None:
    """case/earlier_rows.json, case/earlier_files/ and case/business_events.json, for the agent. What cannot be
    read is left out; nothing here decides anything."""
    folder = case.staging / "case"
    if told["events"]:
        (folder / "business_events.json").write_text(json.dumps(told, indent=1, default=str))
    try:
        from ..columns import beside
        from ..contracts import shared as SH
        names = {str(s["id"]): beside(s) for s in (SH.load(case.staging / case.contract_rel) or {}).get("sources") or []}
        if any(names.values()):                            # what the models call the columns
            (folder / "stored_names.json").write_text(json.dumps({s: n for s, n in names.items() if n}, indent=1))
    except (OSError, KeyError, TypeError, ValueError):
        pass
    try:
        doc = _earlier(settings, case, folder)
    except Exception as ex:                                # noqa: BLE001  (context, not a gate)
        print(f"[context] the earlier rows could not be collected: {type(ex).__name__}: {str(ex)[:200]}")
        return
    if doc:
        (folder / "earlier_rows.json").write_text(json.dumps(doc, indent=1, default=str))


def _earlier(settings, case, folder: Path) -> list:
    from pipeline_agent.detection import schedule as SC
    from pipeline_agent.detection.manifest import load_manifest
    from pipeline_agent.detection.readers import profile_file

    from .case import _guard
    cfg = settings.detection_config()
    tokens = tuple(cfg["nulls"]["null_tokens"])
    specs = {s.source_id: s for s in load_manifest(case.originals / case.contract_rel, cfg).sources}
    before: dict = {}                                      # source -> its files before the finding's, newest first
    for inc in case.targets or [case.incident]:
        sid, named = inc["source_id"], T.files_of(inc)
        if sid in specs and sid not in before and named and specs[sid].format != "sqlite":
            before[sid] = sorted((r for r, _ in SC.listing(specs[sid], settings.data_root) if r < min(named)),
                                 reverse=True)[:FILES_BACK]
    for sid, rels in before.items():
        for rel in rels[:COPIES]:
            src = Path(settings.data_root) / rel
            _guard(src, settings.restricted_files)
            if src.is_file() and src.stat().st_size <= COPY_MAX:
                (folder / "earlier_files" / rel).parent.mkdir(parents=True, exist_ok=True)
                shutil.copy2(src, folder / "earlier_files" / rel)
    out, records = [], {}
    for inc, rule, rel, i, rec in _flagged(settings, case)[:ROWS]:
        sid = inc["source_id"]
        doc = {"check_id": inc["check_id"], "file": rel, "record": i, "row": rec, "earlier": {}}
        for col in _links(settings, case, sid, specs[sid])[:3]:
            key, got = RR._key(rec.get(col)), []
            same = [r for r in records.setdefault(rel, profile_file(SC._slot(specs[sid], case.scoped_root, rel, None, None),
                                                                    specs[sid], tokens).records)[:i] if RR._key(r.get(col)) == key]
            got += [{"file": rel, **r} for r in reversed(same)]
            for old in before.get(sid, []) if rec.get(col) not in (None, "") else []:
                if len(got) >= LAST:
                    break
                if old not in records:
                    _guard(Path(settings.data_root) / old, settings.restricted_files)
                    records[old] = profile_file(SC._slot(specs[sid], settings.data_root, old, None, None), specs[sid], tokens).records
                got += [{"file": old, **r} for r in reversed([r for r in records[old] if RR._key(r.get(col)) == key])]
            doc["earlier"][col] = got[:LAST]
        out.append(doc)
    return out
