"""What the owner of the data said about a source at setup, or what no file can show, is written into a new contract by the
platform and not asked of the agent that wrote the rest (brief AC, stage 5): whose clock the source's times are, and
the rhythm the owner stated. Read from the profile the job was given (context/profile.json); a repair or a conversion
has none, and nothing is written then."""
from __future__ import annotations

import json
from pathlib import Path

import yaml

from ..contracts import periods as P
from ..contracts import shared as SH
from .. import rhythm as R
from ..moments import UNKNOWN



def _profiled(staging: Path) -> dict:
    """{(path pattern, database table or None): the profile of the source}"""
    try:
        prof = json.loads((Path(staging) / "context" / "profile.json").read_text())["sources"]
    except (OSError, ValueError, KeyError):
        return {}
    return {(P.relative(str((p.get("files") or {}).get("path_pattern") or "").split("  (")[0]),
             p["key"].split("#", 1)[1] if "#" in p["key"] else None): p for p in prof}


def needs_a_zone(s: dict, p: dict) -> list:
    """The columns of a declared source that say a time and not whose clock it is."""
    return [c["name"] for c in p.get("columns") or [] if c.get("says_no_zone")
            and (s.get("expected_schema") or {}).get(c["name"], "string") in ("datetime", "string")]


def as_told(s: dict, p: dict) -> tuple[dict, list]:
    """(the declaration with what the owner said, what was written)."""
    told, out, said = p.get("the_owner_says") or {}, json.loads(json.dumps(s, default=str)), []
    zone = told.get("time_zone") or s.get("time_zone") or (UNKNOWN if needs_a_zone(s, p) else None)
    if zone and s.get("time_zone") != zone:
        out["time_zone"] = zone
        said.append("whose clock its times are: " + (zone if zone != UNKNOWN else "nobody has said it"))
    if told.get("cadence"):
        was = dict(out.get("schedule") or {})
        new = R.schedule(told, str(out.get("path_pattern") or ""), was)
        if was.get("cadence") in P.SCHEDULED and new["cadence"] in P.SCHEDULED and was["cadence"] not in P.LONG and new["cadence"] not in P.LONG \
                and "available_after_hours" in was:
            new["available_after_hours"] = was["available_after_hours"]      # as it was measured
        if new != was:
            out["schedule"] = new
            said.append(f"that it comes {R.arrives(told['cadence'], told.get('weekday'))}")
    elif told.get("said") == R.NOBODY and (out.get("schedule") or {}).get("said") != R.NOBODY:
        out["schedule"] = {**(out.get("schedule") or {}), "said": R.NOBODY}
        said.append("that there is one file of it, and nobody has said whether another one comes")
    sch = out.get("schedule") or {}
    if sch.get("cadence") in P.LONG:                     # due when its period is over and the files have usually come, by the platform's own count
        due = R.after(sch["cadence"], ((p.get("arrival") or {}).get("hours_after") or {}).get("p95"))
        if sch.get("available_after_hours") != due:
            out["schedule"] = {**sch, "available_after_hours": due}
            said.append(f"that a file is late {due / 24:,.0f} days after its {P.SPAN[sch['cadence']]} begins")
    return out, said


def write(staging, pid: str) -> list:
    """Write it into the staged contract (after shared.reuse: a source that exists already is a reference there, and
    keeps its declaration). Returns report lines."""
    staging = Path(staging)
    path, prof = staging / "contracts" / f"{pid}.yaml", _profiled(staging)
    if not prof or not path.is_file():
        return []
    try:
        raw = yaml.safe_load(path.read_text())
        shared = SH.declarations(path.parent)
    except (yaml.YAMLError, SH.SharedError):
        return []
    if not isinstance(raw, dict) or not isinstance(raw.get("sources"), list):
        return []
    lines, silent = [], False
    for s in raw["sources"]:
        if not isinstance(s, dict):
            return lines
        decl = shared.get(s["shared"]) or {} if SH.is_ref(s) else s
        p = prof.get((P.relative(str(decl.get("path_pattern") or "")), (decl.get("reader") or {}).get("table") if isinstance(decl.get("reader"), dict) else None))
        if p is None or not isinstance(decl.get("expected_schema"), dict):
            continue
        if SH.is_ref(s):
            silent = silent or bool(needs_a_zone(decl, p) and not decl.get("time_zone"))
            continue
        new, said = as_told(s, p)
        if said:
            SH.redeclare(path, str(s["id"]), new)
            lines.append(f"source {s['id']}: written by the platform: " + "; ".join(said))
    if raw.get("kind") == "dbt" and not silent and "zones" not in raw:      # every source of it says whose clock its times are
        text = path.read_text()
        head = [i for i, ln in enumerate(text.split("\n")) if ln.startswith("pipeline_id:")]
        rows = text.split("\n")
        rows.insert(head[0] + 1 if head else 0, "zones: stated")
        path.write_text("\n".join(rows))
    return lines
