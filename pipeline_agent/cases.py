"""One event is one case (brief AC, stage 7).

A file that is broken in one place is found by several checks, and a source that changed for good is found again by
every delivery after the change. Each finding stays what it is, with its own evidence. What a person is asked, and
what the agent is asked, is asked once per case.

Which findings belong together is a rule about facts, never a guess at a cause:
  * found in the same delivery of the same source: one case;
  * the same check about the same thing, in a later delivery, while the earlier finding is still open: it joins the
    case of the earlier one and waits for its outcome. A delivery that has other findings too keeps a case of its own
    for those, so an old problem never swallows a new one.

``cases`` holds one line per finding: its case (named after the finding it began with), how it came to belong to it
and, for one that came again, the finding whose outcome it waits for."""
from __future__ import annotations

import json
import re

from . import normal as N
from . import state as S

FILE, AGAIN = "one file", "again"
DDL = ("CREATE TABLE IF NOT EXISTS cases (incident_id TEXT PRIMARY KEY, occurrence INTEGER NOT NULL, case_id TEXT NOT NULL, "
       "how TEXT NOT NULL, lead TEXT, at TEXT NOT NULL)")
JOINED = "goes with"                       # the start of the reason of a finding that waits for the outcome of its lead
ABSENT = ("freshness.missing_file", "freshness.silence")            # a source that stopped: one thing, however it is seen
SYSTEM = ("airflow", "warehouse", "table", "pipeline")              # subjects that are no delivered data


def subject(check_id: str) -> str:
    return "freshness.absent" if str(check_id) in ABSENT else N.subject(check_id)


def takes_part(inc: dict) -> bool:
    """Is it a finding about delivered data? A load, a table or a person's report is a case of its own."""
    return (str(inc.get("source_id") or "").split(".", 1)[0] not in SYSTEM and (inc.get("check_family") or "") != "person"
            and not int(inc.get("backlog") or 0))


def joined(inc: dict) -> bool:
    return inc["status"] == S.ESCALATED and str(inc.get("reason") or "").startswith(JOINED)


def _answers(inc: dict) -> bool:
    """Is something done about this finding, or asked about it, that would answer the same finding elsewhere?"""
    return inc["status"] != S.RESOLVED and not joined(inc) and (inc["status"] != S.OPEN or bool(int(inc.get("needs_human") or 0)))


def of(store) -> dict:
    """{incident: its line} of the occurrences that are on record now."""
    return {r["incident_id"]: r for r in store.query(
        "SELECT c.* FROM cases c JOIN incidents i ON i.incident_id=c.incident_id AND i.occurrence=c.occurrence")}


def place(store, incs: list) -> dict:
    """Put what one look found in one delivery of one source into its case or cases. {incident: its line}."""
    mine = [i for i in incs if takes_part(i)]
    if not mine:
        return {}
    known, src, period = of(store), mine[0]["source_id"], mine[0]["period"]
    open_ = [i for i in store.incidents("source_id=? AND status<>?", (src, S.RESOLVED)) if takes_part(i)]
    lead = {}
    for i in open_:                                    # the earliest one that is being dealt with
        if i["period"] != period and _answers(i):
            lead.setdefault(subject(i["check_id"]), i)
    ids, here = {i["incident_id"] for i in mine}, None
    for i in open_:                                    # a case this delivery has already
        line = known.get(i["incident_id"])
        if i["period"] == period and i["incident_id"] not in ids and line and line["how"] == FILE:
            here = here or line["case_id"]
    out = {}
    for i in mine:
        first = lead.get(subject(i["check_id"])) if i["severity"] != "info" else None
        if first is not None:
            at = known.get(first["incident_id"])
            out[i["incident_id"]] = {"case_id": at["case_id"] if at else first["incident_id"], "how": AGAIN, "lead": first["incident_id"]}
        else:
            here = here or i["incident_id"]
            out[i["incident_id"]] = {"case_id": here, "how": FILE, "lead": None}
    with store.tx() as con:
        for iid, x in out.items():
            occ = next(i["occurrence"] for i in mine if i["incident_id"] == iid)
            con.execute("INSERT OR REPLACE INTO cases VALUES (?,?,?,?,?,?)", (iid, occ, x["case_id"], x["how"], x["lead"], S.now_iso()))
    return out


def members(store, case_id: str) -> list:
    """Every finding of a case as it is now, in the order of the deliveries."""
    lines = of(store)
    ids = [k for k, v in lines.items() if v["case_id"] == case_id]
    if not ids:
        one = store.incident(case_id)
        return [one] if one else []
    return store.incidents(f"incident_id IN ({','.join('?' * len(ids))})", tuple(ids))


def file_of_a_failed_load(store, load: dict) -> dict | None:
    """The open finding about the file at which this load stopped: the load's own words name a file, and the finding
    is about that file. None when no words name one, or nothing was found in it."""
    said = str(observed(load).get("text") or "")
    for i in store.incidents("status<>?", (S.RESOLVED,)):
        if not takes_part(i):
            continue
        names = {f.split("#", 1)[0].rsplit("/", 1)[-1] for f in json.loads(i.get("affected_files_json") or "[]")}
        if any(re.search(rf"(?<![\w.-]){re.escape(n)}(?![\w-])", said) for n in names if n):
            return i
    return None


def case_of(store, incident_id: str) -> str:
    return (of(store).get(incident_id) or {}).get("case_id") or incident_id


def left_behind(store) -> dict:
    """{(source, period): [incidents]} that waited for another finding's outcome, which is closed now while they are
    not: what answered that one did not answer them, so each is looked at for itself."""
    lines, out = of(store), {}
    for i in store.incidents("status=?", (S.ESCALATED,)):
        if not joined(i):
            continue
        lead = store.incident((lines.get(i["incident_id"]) or {}).get("lead") or "")
        if lead is None or lead["status"] == S.RESOLVED:
            out.setdefault((i["source_id"], i["period"]), []).append(i)
    return out


def other_units(store, incs: list) -> list:
    """The deliveries of the other open findings of these findings' cases: [(source, period)]."""
    cases, had = {case_of(store, i["incident_id"]) for i in incs}, {(i["source_id"], i["period"]) for i in incs}
    return sorted({(m["source_id"], m["period"]) for c in cases for m in members(store, c) if m["status"] != S.RESOLVED} - had)


def observed(inc: dict) -> dict:
    try:
        return json.loads(inc.get("observed_json") or "{}") or {}
    except ValueError:
        return {}
