"""The "handled automatically" feed: everything the system ended, or only recorded, without a
person. Nothing is resolved quietly: each entry says what was seen, why nothing more was done and
what it means for the loaded data, can be acknowledged, and can be sent back with an instruction
("treat this differently", lifecycle.py).

An entry is one occurrence of an incident (key ``inc:<incident id>:<occurrence>``) that
  - was closed by triage or by the agent as "nothing to change",
  - resolved because the condition disappeared,
  - was only recorded (the treatment policy, or a finding that is for information),
or one pipeline run that set rows aside under a quarantine rule of its contract (key
``run:<pipeline>:<run id>``, runtime/quarantine.py).

Read-only: pages and the digest call `entries`; acknowledging is the state store's (`acknowledge`).
"""
from __future__ import annotations

from .dashboard.ui.words import count as _count

import json
from pathlib import Path

from . import plain as P
from . import state as S

LIMIT = 300


def incident_key(inc: dict) -> str:
    return f"inc:{inc['incident_id']}:{inc['occurrence']}"


def is_quiet(inc: dict) -> bool:
    """Did the system end this incident, or only record it, with no person involved?"""
    if (inc.get("check_family") or "") in ("person", "run_health", "business"):
        return False
    if inc["status"] == S.RESOLVED:
        return (inc.get("resolution") or "") in S.QUIET
    return inc["severity"] == "info" and not int(inc.get("needs_human") or 0)


def last_loads(warehouse) -> dict:
    """{pipeline id: (status, when it ended)} of the latest load of every table."""
    from .runtime import storage as ST
    if not ST.exists(warehouse):
        return {}

    def q(con):
        if not con.execute("SELECT 1 FROM sqlite_master WHERE name='_pa_runs'").fetchone():
            return []
        return con.execute("SELECT pipeline_id, status, COALESCE(finished_at, '') FROM _pa_runs WHERE run_id NOT LIKE '%~%' "
                           "ORDER BY started_at, rowid").fetchall()
    try:
        return {p: (st, at) for p, st, at in ST.read(warehouse, q, timeout_s=10)}
    except Exception:                                                 # noqa: BLE001  (busy: not known, and said so)
        return {}


def loaded(inc: dict, loads: dict) -> bool | None:
    """Is the data of this incident in its table? True: the table's last load ended well after the incident was
    seen. False: it failed. None: not known (no load since)."""
    st, at = loads.get(inc.get("pipeline_id"), ("", ""))
    if st == "failed":
        return False
    import datetime as dt
    try:
        done, seen = (dt.datetime.fromisoformat(str(x)).astimezone() for x in (at, inc.get("detected_at")))
    except ValueError:
        return None
    return True if st == "succeeded" and done >= seen else None


def _found(inc: dict, proposals: Path | None) -> str:
    """The cause the agent named for a finding that ended with nothing to change ("" when it named none)."""
    pid = str(inc.get("proposal_id") or "")
    if not proposals or not pid or inc.get("resolution") != S.NO_CHANGE:
        return ""
    from .dashboard.ui.words import scrub
    from .healing import diagnosis as D
    d = next((x for x in (proposals / pid, proposals / "_archive" / pid) if x.is_dir()), None)
    return scrub(D.short(d)) if d else ""


def cases(items: list) -> list:
    """Entries of one case as one: what was closed with the same answer for the same delivery is the first of them,
    with ``more`` (what else was seen) and ``keys`` (every entry in it), new as long as one of them is."""
    out, at = [], {}
    for x in items:
        k = (x.get("proposal_id"), x.get("period"))
        if not k[0]:
            out.append(x)
        elif k in at:
            c = at[k]
            c["more"].append(x["seen"])
            c["keys"].append(x["key"])
            c["acknowledged"] = c["acknowledged"] and x["acknowledged"]
        else:
            at[k] = {**x, "more": [], "keys": [x["key"]]}
            out.append(at[k])
    return out


def _incident_entry(inc: dict, acks: dict, names=None, loads: dict | None = None, proposals: Path | None = None) -> dict:
    found = _found(inc, proposals)
    why, effect = P.handled(inc, loaded(inc, loads or {}), found)
    key = incident_key(inc)
    kind = {"no_change_needed": "checked, nothing to change", "condition_gone": "went away by itself",
            "recorded": "recorded only"}.get(inc.get("resolution") or "", "recorded only")
    if inc.get("resolution") == "condition_gone" and P.WAITED in str(inc.get("reason") or ""):
        kind = "was waiting for you, no longer present"
    return {"key": key, "type": "incident", "kind": kind, "at": inc.get("resolved_at") or inc.get("updated_at") or "",
            "pipeline_id": inc["pipeline_id"], "source_id": inc["source_id"], "period": inc["period"],
            "title": P.name(inc["check_id"]), "seen": P.said(inc, names=names), "why": why, "effect": effect,
            "incident_id": inc["incident_id"], "check_id": inc["check_id"], "link": f"/incident/{inc['incident_id']}",
            "acknowledged": acks.get(key), "can_treat": True, "found": found,
            "proposal_id": str(inc.get("proposal_id") or "") if inc.get("resolution") == S.NO_CHANGE else ""}


def quarantine_runs(warehouse, limit: int = LIMIT) -> list:
    """Runs that set rows aside: [{pipeline_id, run_id, at, rules: {rule id: rows}, rows}], newest first."""
    from .runtime import storage as ST
    if not ST.exists(warehouse):
        return []

    def q(con):
        have = {r[0] for r in con.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        if not {"_pa_run_quarantine", "_pa_runs"} <= have:
            return []
        rows = con.execute(
            "SELECT q.pipeline_id, q.run_id, q.rule_id, q.rows, COALESCE(r.finished_at, r.started_at) at "
            "FROM _pa_run_quarantine q JOIN _pa_runs r ON r.pipeline_id=q.pipeline_id AND r.run_id=q.run_id "
            "WHERE q.rows > 0 AND r.status='succeeded' ORDER BY at DESC LIMIT 2000").fetchall()
        return [tuple(r) for r in rows]
    try:
        rows = ST.read(warehouse, q, timeout_s=10)
    except Exception:                                                 # noqa: BLE001  (busy or absent: no entries now)
        return []
    out: dict = {}
    for pid, run, rule, n, at in rows:
        d = out.setdefault((pid, run), {"pipeline_id": pid, "run_id": run, "at": at or "", "rules": {}, "rows": 0})
        d["rules"][rule] = int(n)
        d["rows"] += int(n)
    return sorted(out.values(), key=lambda d: d["at"], reverse=True)[:limit]


def _run_entry(r: dict, acks: dict) -> dict:
    key = f"run:{r['pipeline_id']}:{r['run_id']}"
    per_rule = ", ".join(f"{n:,} by the rule “{rule}”" for rule, n in sorted(r["rules"].items()))
    return {"key": key, "type": "quarantine", "kind": "rows set aside", "at": r["at"], "pipeline_id": r["pipeline_id"],
            "source_id": "", "period": "", "title": "Rows were set aside",
            "seen": f"A load of {r['pipeline_id']} met {_count(r['rows'], 'row')} that a rule of its contract keeps out of "
                    f"the table: {per_rule}.",
            "why": "The rule was approved earlier (or your treatment policy asks for it), so the rows were set "
                   "aside without asking again.",
            "effect": f"The table was loaded without {'this row' if r['rows'] == 1 else 'these ' + _count(r['rows'], 'row')}; they are kept, with the reason, "
                      "and can be looked at.",
            "incident_id": "", "check_id": "", "rules": r["rules"], "run_id": r["run_id"],
            "link": f"/quarantine/{r['pipeline_id']}", "acknowledged": acks.get(key), "can_treat": False}


def entries(incidents_db, warehouse=None, limit: int = LIMIT, names=None) -> list:
    """Every feed entry, newest first. ``names``: the workspace's friendly names (names.py)."""
    incs = S.read_only(incidents_db, "SELECT * FROM incidents")
    acks = {r["key"]: r for r in S.read_only(incidents_db, "SELECT * FROM feed_acks")}
    loads = last_loads(warehouse) if warehouse else {}
    out = [_incident_entry(i, acks, names, loads, Path(incidents_db).parent / "proposals") for i in incs if is_quiet(i)]
    out += [_run_entry(r, acks) for r in quarantine_runs(warehouse, limit)]
    return sorted(out, key=lambda x: str(x["at"]), reverse=True)[:limit]


def unacknowledged(items: list) -> list:
    return [x for x in items if not x["acknowledged"]]


def summary_line(items: list) -> str:
    n = len(unacknowledged(items))
    return (("1 thing was" if n == 1 else f"{n:,} things were") + " handled automatically and nobody has looked at " + ("it" if n == 1 else "them") + " yet." if n else
            "Everything that was handled automatically has been looked at.")


def evidence(inc: dict) -> dict:
    out = {}
    for k in ("expected_json", "observed_json", "affected_files_json"):
        try:
            out[k[:-5]] = json.loads(inc.get(k) or "null")
        except ValueError:
            out[k[:-5]] = None
    return out
