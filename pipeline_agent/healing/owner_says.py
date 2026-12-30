"""What the owner of a source says about its delivery (brief AC, stage 5): the day it comes on, how its files are
named, whose clock its times are. Said on the page of the source, it goes the way every change of a contract goes:
written into the staged declaration, tried on all the files, shown with what it does to every table, approved.

No agent is involved. What makes it right is that the owner says it; the rules look that every file keeps (or gets)
its place under it, and that nothing else in the tables changes.

    asked = {"source": id, "set": {"weekday": 0-6, "path_pattern": "...", "time_zone": "..."}, "since": "YYYY-MM-DD" or "",
             "said": the change in one sentence, "by": who}"""
from __future__ import annotations

import datetime as dt
import json
from pathlib import Path

import yaml

from .. import ledger as LEDGER
from .. import moments as MO
from ..contracts import periods as P
from ..contracts import shared as SH

DAYS = LEDGER.DAYS
KEY = "owner:"                         # validation key: the contract says what the owner said, and every file keeps its place


def asked(case) -> dict | None:
    """The change the owner asked for in this case (None: the case is about something else)."""
    for t in case.targets or [case.incident]:
        if got := of(t):
            return got
    return None


def of(incident: dict) -> dict | None:
    try:
        return (json.loads(incident.get("observed_json") or "{}") or {}).get("source_change") or None
    except (TypeError, ValueError):
        return None


def declaration(contracts: Path, sid: str) -> tuple[Path, dict]:
    """(the file that declares a source, its declaration)."""
    own = SH.path(contracts)
    if sid in (decls := SH.declarations(contracts)):
        return own, dict(decls[sid])
    for p in sorted(Path(contracts).glob("*.yaml")):
        for s in (yaml.safe_load(p.read_text()) or {}).get("sources") or []:
            if isinstance(s, dict) and s.get("id") == sid:
                return p, dict(s)
    raise ValueError("this source is declared nowhere")


def chosen(contracts, sid: str, form: dict, who: str, today: dt.date) -> dict:
    """What the form of the source's page says, checked. ValueError tells in plain words what is not right with it."""
    from ..contracts.schema import validate_contract
    _, decl = declaration(Path(contracts), sid)
    sch, now, said = decl.get("schedule") or {}, {}, []
    day = str(form.get("weekday") or "")
    if day != "" and int(sch.get("weekday", -1)) != int(day):
        if sch.get("cadence") != "weekly" or "WW" in P.tokens_of(decl["path_pattern"]) and "DD" not in P.tokens_of(decl["path_pattern"]):
            raise ValueError("only a source that comes every week has a day of the week")
        now["weekday"] = int(day)
        said.append(f"its files come on {DAYS[int(day)]}s")
    pattern = str(form.get("pattern") or "").strip().lstrip("/")
    if pattern and pattern != P.relative(decl["path_pattern"]):
        try:
            P.check_pattern(pattern, sch.get("cadence") or "static")
        except P.PatternError as ex:
            raise ValueError(f"the names cannot be written like that: {ex}") from None
        now["path_pattern"] = P.DATA_ROOT_VAR + "/" + pattern
        said.append(f"its files are named “{pattern}”")
    zone = str(form.get("zone") or "").strip()
    if zone and zone != str(decl.get("time_zone") or ""):
        if zone != MO.UNKNOWN and not MO.known(zone):
            raise ValueError("choose a time zone from the list")
        now["time_zone"] = zone
        said.append("nobody knows whose clock its times are" if zone == MO.UNKNOWN else f"its times are the clock of {zone.replace('_', ' ')}")
    if not now:
        raise ValueError("nothing is different from what is expected of this source already")
    since = str(form.get("since") or "").strip()
    if since and not {"weekday", "path_pattern"} & set(now):
        since = ""
    if since:
        try:
            first = dt.date.fromisoformat(since)
        except ValueError:
            raise ValueError("write the day from which this holds as a date") from None
        if first > today + dt.timedelta(days=366):
            raise ValueError("the day from which this holds is more than a year ahead")
        last = max((e["until"] for e in decl.get("earlier") or []), key=str, default=None)
        if last is not None and str(last) >= since:
            raise ValueError(f"how this source came until {last} is written down already; the day from which this holds has to be after it")
    out = {"source": sid, "set": now, "since": since, "by": who,
           "said": "; ".join(said) + (f", from {since} on" if since else "")}
    raw = {"contract_version": 2, "pipeline_id": "x", "sources": [changed(decl, out)], "destination": {"table": "x"}}
    bad = [e for e in validate_contract(raw) if e.startswith("sources[0]")]
    if bad:
        raise ValueError("this cannot be written down: " + "; ".join(b.split(":", 1)[-1].strip() for b in bad[:2]))
    return out


def changed(decl: dict, a: dict) -> dict:
    """The declaration as the owner says it is. With ``since``, what was so before stays true for the files until then."""
    out, now = json.loads(json.dumps(decl, default=str)), dict(a["set"])
    sch = dict(out.get("schedule") or {})
    if a.get("since"):
        was = {k: v for k, v in (("path_pattern", out["path_pattern"] if "path_pattern" in now else None),
                                 ("weekday", sch.get("weekday") if "weekday" in now else None)) if v is not None}
        until = (dt.date.fromisoformat(a["since"]) - dt.timedelta(days=1)).isoformat()
        out["earlier"] = [*(out.get("earlier") or []), {"until": until, **was}]
    if "weekday" in now:
        out["schedule"] = {**sch, "weekday": now["weekday"]}
    out.update({k: now[k] for k in ("path_pattern", "time_zone") if k in now})
    return out


def files_for(settings, a: dict) -> list:
    """The files that belong nowhere now and get their place in this source by what the owner says."""
    from ..detection.manifest import compile_source, load_manifests
    specs = {s.source_id: s for m in load_manifests(settings.contracts_dir, settings.detection_config()) for s in m.sources}
    loose = [p.rel for p in LEDGER.places(specs, settings.data_root, settings.restricted_files, getattr(settings, "workspace_root", None))
             if p.kind == LEDGER.UNPLACED]
    spec = compile_source(changed(declaration(settings.contracts_dir, a["source"])[1], a))
    return [r for r in loose if P.place(spec, r)[1] == ""]


def stage(settings, case, a: dict) -> dict:
    """Stands where the agent session stands in the heal."""
    out = case.staging / "agent_out"
    out.mkdir(parents=True, exist_ok=True)
    path, decl = declaration(case.staging / Path(case.contract_rel).parent, a["source"])
    SH.redeclare(path, a["source"], changed(decl, a))
    (out / "diagnosis.md").write_text(
        f"{a['by']} says about this source: {a['said']}.\n\nThis is written into what is expected of it. No agent was involved.\n")
    (out / "decision.json").write_text(json.dumps(
        {"decision": "FIX", "root_cause": f"{a['by']} says: {a['said']}", "attempts": 1,
         "files_changed": [path.relative_to(case.staging).as_posix()]}, ensure_ascii=False))
    return {"ok": True, "error": None}


def moments_only(before_db, after_db, table: str, ignore=()) -> dict | None:
    """What a zone that is said may change in a table: the columns that hold a date or a time, and no other."""
    from . import triage as T
    a, b = T.table_rows(before_db, table, ignore), T.table_rows(after_db, table, ignore)
    if a is None or b is None:
        return None
    out = []
    for i, c in enumerate(a[0]):
        if c in b[0]:
            vals = [str(r[i]) for r in a[1] if r[i] is not None][:500]
            if vals and all(MO._iso(v) for v in vals):
                out.append(c)
    return {"columns_added": [], "columns_changed": out}
