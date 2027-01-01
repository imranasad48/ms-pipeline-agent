"""The assistant's tools: READ-ONLY, over what the pages already read (dashboard/ui/model.World and
the records behind it), with the friendly names the pages use. None of them changes anything; none
reads the evaluation's answer key (the World never opens it, and no tool
takes a path). Each answer carries "page": the address of the page the figures are on.

Text that comes from the data (table and file contents, a person's notes, a message a rule writes)
is data: it is returned under "data_text" keys and the agent is told never to follow it.

``TOOLS``: {name: (function(w, **args) -> dict, description, {arg: "type description"})}."""
from __future__ import annotations

import datetime as dt
import re
from urllib.parse import quote

from .. import plain as P
from ..dashboard.ui import model as M
from ..dashboard.ui import words as W


def _when(t, w) -> str:
    """A time as the pages say it ("Today, 01:53", "6 December, 20:55"; brief X3, 1.2): the agent
    is never given a raw timestamp to repeat."""
    x = W.parse_time(t)
    return W.when(x, w.now) if x else ""


def _seen(i: dict, w) -> dict:
    """When a finding was seen this time, and (for one seen again) when it was first seen."""
    from ..dashboard.data import first_seen, seen_at
    out = {"seen": _when(seen_at(i), w)}
    if first_seen(i):
        out["first_seen"] = _when(first_seen(i), w)
        out["times_seen"] = int(i.get("occurrence") or 1)
    return out


def _table(w, t: dict) -> dict:
    from ..dashboard.ui.datapage import table_state
    words, _ = table_state(w, t)
    return {"table": t["table"], "name": t["name"], "state": words, "why": t["why"] or "", "rows": t["rows"],
            "last_run_started_at": _when((t["run"] or {}).get("started_at"), w),
            "last_run_state": str((t["run"] or {}).get("state") or ""),
            "new_rows_loaded_at": _when(t["loaded_at"], w), "built_from": [w.source_name(s) for s in t["sources"]],
            "source_ids": list(t["sources"]), "checks_at_last_load": {"passed": t["checks"][0], "total": t["checks"][1]},
            "page": f"/data/{quote(t['table'])}"}


def overview(w: M.World) -> dict:
    """What Home says: the headline, what needs the person, the four vitals."""
    h = w.health
    return {"needs_you": len(w.cards), "tables": len(w.tables), "sources": len(w.sources),
            "vitals": {k: {"state": v.get("state"), **({"line": v["line"]} if v.get("line") else {})} for k, v in h.items()},
            "files_due_today": h["ingestion"].get("expected"), "files_on_time_today": h["ingestion"].get("on_time"),
            "tables_up_to_date": h["storage"]["up_to_date"],
            "tables_not_up_to_date": [{"name": t["name"], "state": t["state"], "why": t["why"] or ""} for t in w.not_up_to_date()],
            "headline": {"title": w.status["title"], "text": w.status["text"]}, "checks_failing_at_last_load": len(h["quality"].get("failing") or []),
            "rows_set_aside_now": h["quality"].get("set_aside"),
            "handled_not_seen": sum(1 for x in w.feed if not x.get("acknowledged")),
            "workspace_today": w.clock_now.date().isoformat() if getattr(w, "clock_now", None) else "",
            "page": "/"}


def needs_you(w: M.World) -> dict:
    """Every decision the person owes, one entry each (the one count of Home and Activity)."""
    out = []
    for n in w.needs:
        inc = n.get("incident") or {}
        iid = str(inc.get("incident_id") or "")
        prop = (n.get("proposal") or {}).get("proposal_id")
        out.append({"incident_id": iid, "what": n.get("title") or "", "kind": n.get("kind"),
                    "table": w.table_name(w.pipeline_table(n.get("pipeline_id") or "")),
                    "source": w.source_name(n.get("source_id") or "") if n.get("source_id") else "",
                    "choices_on_its_page": [c for c, _ in (n.get("choices") or [])],
                    "data_text": {"said": str(n.get("text") or "")},
                    "page": f"/review/{quote(prop)}" if prop else f"/evidence/{quote(iid)}" if iid else "/activity?show=needs"})
    return {"count": len(out), "items": out, "page": "/activity?show=needs"}


def tables(w: M.World) -> dict:
    """Every ready-to-use table with its state, rows and when new rows were last loaded."""
    return {"count": len(w.tables), "tables": [_table(w, t) for t in w.tables], "page": "/data"}


def table(w: M.World, table: str) -> dict:
    """One table: its state, rows, sources, columns (with their meanings) and the checks at its last load."""
    t = w.table(table) or next((x for x in w.tables if x["name"].lower() == str(table).lower()), None)
    if t is None:
        return {"error": f"no table called {table!r}", "known": [x["table"] for x in w.tables]}
    out = _table(w, t)
    st = next((x for x in w.sto.get("tables") or [] if x.get("table") == t["table"]), None) or {}
    cols = [c if isinstance(c, str) else c[0] for c in st.get("columns") or []]     # what the table page lists
    if cols:
        out["columns"] = [{"column": c, "name": w.column_name("table", t["table"], c)} for c in cols][:80]
    out["workspace_day"] = today(w)
    out["needs_you"] = len(w.needs_for(pid=t["pipeline_id"]))
    out["build"] = _build(w, t)
    out["data_text"] = {"what_was_asked_for": t["brief"], "note": "written when the table was made; how it is built is under build"}
    return out


MODEL_TEXT = 9000


def _build(w: M.World, t: dict) -> dict:
    """How a table is REALLY built: its contract and its model as installed now, never a description (X6)."""
    pid = t["pipeline_id"]
    c = w.contracts.get(pid) or {}
    checks = [x for x in c.get("checks") or [] if isinstance(x, dict)]
    one = [list((x.get("params") or {}).get("columns") or []) for x in checks if x.get("type") == "unique"]
    folder = w.root / "pipelines" / pid
    files = [f for f in (folder / "models" / f"{t['table']}.sql", folder / "pipeline.py") if f.is_file()]
    model = files[0].read_text()[:MODEL_TEXT] if files else ""
    return {"version": c.get("version"), "one_row_is_identified_by": [{"columns": k, "names": [w.column_name("table", t["table"], x) for x in k]}
                                                                     for k in one] or "no check says what identifies a row",
            "sources": [{"source": w.source_name(str(s.get("id"))), "records_identified_by": s.get("unique") or []}
                        for s in c.get("sources") or [] if isinstance(s, dict)],
            "checks": [{"check": x.get("id"), "type": x.get("type"), "params": x.get("params"),
                        "description": x.get("description")} for x in checks][:60],
            "model": model, "note": "the contract and the model as installed: this is what is true of the table"}


def _covers(chart: dict, cat: dict) -> str:
    """The rows a figure covers, in words: each condition with its column's name; a day as the last day it takes in."""
    from ..dashboards import fmt
    from ..runtime.storage.charts import day_value
    out = []
    for f in chart["filters"]:
        if not isinstance(f, dict):
            continue
        op, v = str(f.get("op")), f.get("value")
        day = day_value(v, cat.get("today")) or str(v)
        if op in ("<", ">") and re.fullmatch(r"\d{4}-\d\d-\d\d", day):      # before 1 November is up to 31 October
            day = (dt.date.fromisoformat(day) + dt.timedelta(days=-1 if op == "<" else 1)).isoformat()
            op = {"<": "up to and including", ">": "from"}[op]
        else:
            op = {">=": "from" if re.fullmatch(r"\d{4}-\d\d-\d\d", day) else ">="}.get(op, op)
        out.append(f"{fmt._col_name(chart, cat, f.get('column'))} {op}" + ("" if op.startswith("is") else f" {day}"))
    return "; ".join(out) or "every row of the table"


def measure(w: M.World, table: str = "", measure: dict | None = None, filters: list | None = None, group: dict | None = None,
            joins: list | None = None) -> dict:
    """One figure, or one per group, worked out from a ready table. The definition is a chart's, compiled and
    checked by the dashboards' own code (runtime/storage/charts.py, dashboards/checks.py): one read-only
    SELECT, a dry run first, 100 MB, 500 rows. The agent never writes SQL."""
    from ..dashboards import catalog as DC, checks as CK, fmt
    from ..runtime.storage import workspace as SW
    live, cat = DC.for_world(w, lambda: SW.live(w.ws))
    known = {k: v for k, v in cat["tables"].items()}
    tid = table if table in known else next((k for k, v in known.items() if v["name"].lower() == str(table).lower()), table)
    if tid not in known:
        return {"error": f"no ready table called {table!r}", "known": list(known)}
    chart = {"title": "a question", "sentence": "a question", "table": tid, "joins": list(joins or []), "measure": dict(measure or {}),
             "filters": list(filters or []), "kind": "table" if group else "number", **({"group": dict(group)} if group else {})}
    r = CK.run(chart, cat, live, label="assistant", after_load=True)
    kind = chart["measure"].get("kind")
    head = {"what": fmt.measure_heading(chart, cat), "table": tid, "table_name": known[tid]["name"], "filters": chart["filters"],
            "covers": _covers(chart, cat), "workspace_day": cat["today"], "page": f"/data/{quote(tid)}"}
    said = lambda v: {"value": fmt.number(v, kind), **({"rounded": f"{float(v):,.0f}"} if isinstance(v, float) and kind != "share" else {})}  # noqa: E731
    if not r["passed"]:
        failed = next((c["id"] for c in r["checks"] if not c["passed"]), "")
        if failed == "filled" or (failed == "runs" and group and not r["rows"] and r["reason"].endswith("no row")):
            return {**head, "answer": "0" if kind in ("count", "count_distinct") else "nothing to measure",
                    "note": "no row of the table meets these conditions"}
        return {**head, "error": r["reason"], "columns": {c: i["kind"] for c, i in known[tid]["columns"].items()}}
    if not group:
        return {**head, "answer": said(r["rows"][0][0])}
    return {**head, "grouped_by": fmt.group_heading(chart, cat), "groups_in_all": r["groups"], "total_of_all_groups": said(r["total"]),
            "rows": [{"group": g, **said(v)} for g, v in r["rows"]],
            **({"cut": f"the {len(r['rows'])} largest of {r['groups']} groups"} if r["groups"] and r["groups"] > len(r["rows"]) else {})}


def sources(w: M.World) -> dict:
    """Every source that comes in: its schedule, its state today, files on time, last arrival."""
    out = []
    for s in w.sources:
        c = s["counts"]
        due = sum(int(c.get(k) or 0) for k in ("missing", "incomplete", "late", "on time"))
        out.append({"source_id": s["id"], "name": s["name"], "state": s["state"], "cadence": s.get("cadence"),
                    "files_recent": s["files"], "on_time": int(c.get("on time") or 0), "due": due,
                    "late": int(c.get("late") or 0), "missing": int(c.get("missing") or 0),
                    "last_arrival": _when(s.get("last_arrival"), w), "tables_built_from_it": [t["name"] for t in w.tables if s["id"] in t["sources"]],
                    "page": f"/data/in/{quote(s['id'])}"})
    return {"count": len(out), "sources": out, "page": "/data?tab=sources"}


def incidents(w: M.World, state: str = "open", table: str = "", limit: int = 30) -> dict:
    """Findings the checks raised: state "open" (default), "resolved" or "all"; optionally one table."""
    items = w.open if state == "open" else [i for i in w.incidents if (state == "all" or i.get("status") == "resolved")]
    t = w.table(table) if table else None
    if table and t is None:
        return {"error": f"no table called {table!r}", "known": [x["table"] for x in w.tables]}
    if t:
        items = [i for i in items if i.get("pipeline_id") == t["pipeline_id"]]
    from ..dashboard.data import seen_at
    items = sorted(items, key=lambda i: str(seen_at(i) or ""), reverse=True)
    out = [{"incident_id": i["incident_id"], "what": P.name(i.get("check_id") or ""), "check": i.get("check_id"),
            "table": w.table_name(w.pipeline_table(i.get("pipeline_id") or "")), "source": w.source_name(i.get("source_id") or ""),
            "severity": i.get("severity"), "status": i.get("status"), "resolution": i.get("resolution") or "",
            **_seen(i, w), "page": f"/evidence/{quote(i['incident_id'])}"}
           for i in items[:max(1, min(int(limit or 30), 100))]]
    return {"count": len(items), "shown": len(out), "items": out,
            "page": "/incidents" + ("" if state == "open" else "?tab=resolved")}


def incident(w: M.World, incident_id: str) -> dict:
    """One finding: what was seen, its state, what the system did, and what would close it by itself."""
    i = next((x for x in w.incidents if x["incident_id"] == incident_id), None)
    if i is None:
        return {"error": f"no finding with the id {incident_id!r}"}
    from ..dashboard.ui.acts import owned_of
    from ..lifecycle import person_can
    can = person_can(i, owned_of(w, incident_id))
    return {"incident_id": incident_id, "what": P.name(i.get("check_id") or ""), "check": i.get("check_id"),
            "table": w.table_name(w.pipeline_table(i.get("pipeline_id") or "")), "source": w.source_name(i.get("source_id") or ""),
            "status": i.get("status"), "resolution": i.get("resolution") or "", "severity": i.get("severity"),
            **_seen(i, w), "period": i.get("period"),
            "closes_by_itself_when": P.goes_away(i),
            "can_close_with_note": can["close"] is None, "why_not_close": can["close"] or "",
            "can_send_back": can["send_back"] is None, "why_not_send_back": can["send_back"] or "",
            "data_text": {"reason": str(i.get("reason") or "")},
            "page": f"/evidence/{quote(incident_id)}"}


def handled(w: M.World, unseen_only: bool = True) -> dict:
    """What the system handled by itself (Activity › Handled for you), newest first."""
    items = [x for x in w.feed if not unseen_only or not x.get("acknowledged")]
    return {"count": len(items), "items": [{"key": x["key"], "what": x.get("title"), "at": _when(x.get("at"), w),
                                            "seen": bool(x.get("acknowledged")), "incident_id": x.get("incident_id") or "",
                                            "data_text": {"why": x.get("why") or "", "effect": x.get("effect") or ""}}
                                           for x in items[:40]],
            "page": "/activity?show=handled"}


WAITING = ("READY_FOR_APPROVAL", "TRIED_NOT_PROVEN")


def proposals(w: M.World) -> dict:
    """Proposed changes: how many wait for approval, and the outcomes so far (never approves anything)."""
    allp = w.d.get("proposals") or []
    waiting = [p for p in allp if str(p.get("status")) in WAITING]
    findings = {p.get("incident_id") or p.get("proposal_id") for p in allp}
    return {"attempts": len(allp), "findings": len(findings), "waiting_for_approval": len(waiting),
            "waiting": [{"proposal_id": p["proposal_id"], "for": P.name(p.get("check_id") or ""),
                         "table": w.table_name(w.pipeline_table(p.get("pipeline_id") or "")),
                         "outcome": "tested" if str(p.get("status")) == "READY_FOR_APPROVAL" else "tried, with an objection to it",
                         "page": f"/review/{quote(p['proposal_id'])}"} for p in waiting[:20]],
            "note": "Approving or rejecting a proposal is done by the person on its review page, never through the assistant.",
            "page": "/proposals"}


def review(w: M.World, proposal_id: str) -> dict:
    """What a proposed change's review page says (brief X3, 1.3), in its words: what was seen, what
    would change, how it was tested, and the comparison with the table in use. Read only: approving
    or rejecting is done by the person on that page, never through the assistant."""
    from ..dashboard.ui.review import review_facts
    f = review_facts(w, proposal_id)
    if f is None:
        waiting = [p["proposal_id"] for p in w.d.get("proposals") or [] if str(p.get("status")) in WAITING]
        return {"error": f"no change waiting for a decision with the id {proposal_id!r}", "waiting": waiting}
    return {"proposal_id": proposal_id, "kind": "a rule to set rows aside" if f["contain"] else "a fix",
            "table": f["table"], "what_was_seen": {"found_in": f["found_in"], "period": f["period"], "when": f["seen_when"],
                                                   "data_text": {"seen": f["seen"]}},
            "what_would_change": {"purpose": f["purpose"], "changes": list(f["changes"]),
                                  "rules_it_changes": [{"rule": label, "what": list(x)} for _, label, x in f["rewrites"]],
                                  "note": "Nothing is changed until the person approves."},
            "what_it_does_to_the_tables": {"read_first": f["costs"]["first"], "counted": f["costs"]["lines"], "on_files_since": f["costs"]["later"]},
            "second_look": list(f["look"]), "objections": list(f["objections"]),
            "how_it_was_tested": list(f["tested"]),
            "note": "Tested means that it loads and does what it declares, not that it is right for the business.",
            "compared_with_the_table_in_use": list(f["compared"]) or ["The fixed table was not compared with the table in use."],
            "decision": "Approving or rejecting is done by the person on this page, never through the assistant.",
            "page": f"/review/{quote(proposal_id)}"}


def health(w: M.World, vital: str = "ingestion") -> dict:
    """One of the four health questions: ingestion, storage, quality or querying."""
    if vital not in w.health:
        return {"error": f"one of {', '.join(w.health)}"}
    v = dict(w.health[vital])
    v.pop("rows", None)
    return {"vital": vital, **{k: x for k, x in v.items() if isinstance(x, (str, int, float, bool, list, type(None)))},
            "page": f"/health/{vital}"}


def business(w: M.World) -> dict:
    """The business rules and their open alerts."""
    from .. import business as B
    try:
        rules = B.load(w.root)["rules"]
    except Exception:                                                  # noqa: BLE001
        rules = []
    per = {}
    for a in B.alerts(w.paths.incidents, status="open", limit=10 ** 7):
        per[a["rule_id"]] = per.get(a["rule_id"], 0) + 1
    beyond = B.beyond(w.paths.incidents)
    for rid, n in beyond.items():
        per[rid] = per.get(rid, 0) + n
    return {"rules": [{"rule_id": r["id"], "name": r["name"], "condition": B.describe(r, w.names), "how_told": B.TREATMENT_LABEL[r["treatment"]],
                       "open_alerts": per.get(r["id"], 0),
                       **({"listed_one_by_one": B.of_all(per[r["id"]] - beyond[r["id"]], beyond[r["id"]])} if r["id"] in beyond else {}), "page": f"/rules?tab=business&s=alerts&rule={quote(r['id'])}"} for r in rules],
            "open_alerts": sum(per.values()), "page": "/rules?tab=business"}


def policy(w: M.World) -> dict:
    """How each kind of finding is treated (the treatment policy), with the choices each allows."""
    from ..dashboard.ui import governancepage as G
    rows = G.rules(w)["rows"]
    return {"rules": [{"kind": r["kind"], "name": r["name"], "treatment": r["treatment"], "default": r["default"],
                       "changed": r["set"], "choices": r["choices"]} for r in rows], "page": "/rules"}


def sources_to_build_from(w: M.World) -> dict:
    """The files and tables that can be built into a new pipeline (the New pipeline page's list)."""
    try:
        from ..profiling.catalog import build_catalog
        cat = build_catalog(w.ws.data_root, w.paths.manifests, w.ws.restricted_files)
    except Exception as ex:                                            # noqa: BLE001
        return {"error": f"the list could not be read ({type(ex).__name__})"}
    known = {}                                     # the columns a contract already expects of a source
    for c in (w.contracts or {}).values():
        for src in c.get("sources") or []:
            pat = str(src.get("path_pattern") or "")
            tbl = str((src.get("reader") or {}).get("table") or "")
            if src.get("expected_schema"):
                known[(pat, tbl)] = list(src["expected_schema"])
    out = []
    for s in cat:
        tbl = s["key"].split("#", 1)[1] if "#" in s["key"] else ""
        cols = known.get((str(s.get("path_pattern") or ""), tbl))
        if cols is None and tbl:
            cols = next((v for (pat, t), v in known.items() if t == tbl and pat.endswith(s["key"].split("#")[0])), None)
        out.append({"key": s["key"], "used_by": list(s.get("covered_by") or []), "cadence": s.get("cadence_hint"),
                    "files": s.get("count"), "columns": cols if cols is not None else "not known yet"})
    return {"sources": out, "page": "/new",
            "note": "Ask only for a table these columns can give: the generation agent refuses to guess a column that is not there."}


def pipelines(w: M.World) -> dict:
    """Every pipeline: its id, the table it writes, its sources."""
    return {"pipelines": [{"pipeline_id": p["pipeline_id"], "table": w.pipeline_table(p["pipeline_id"]),
                           "table_name": w.table_name(w.pipeline_table(p["pipeline_id"])),
                           "page": f"/pipeline/{quote(p['pipeline_id'])}"} for p in w.pipelines], "page": "/pipelines"}


def dashboards(w: M.World) -> dict:
    """The dashboards of this workspace (brief X3): live ones and drafts waiting for the person. Read only."""
    from ..dashboards import agent as DA
    from ..dashboards import definition as DD
    names = {t["table"]: t["name"] for t in w.tables}
    out = []
    for d in DD.all_(w.root):
        reads = []
        for c in d.get("charts") or []:
            for t in [c.get("table"), *(c.get("joins") or [])]:
                if names.get(t, t) not in reads:
                    reads.append(names.get(t, t))
        out.append({"dashboard_id": d["id"], "title": d.get("title"), "sentence": d.get("sentence"),
                    "state": "live" if d.get("status") == "live" else "draft, waiting for the person",
                    "charts": [c.get("title") for c in d.get("charts") or []], "tables_read": reads,
                    "left_out": len(d.get("dropped") or []),
                    "when": _when(d.get("changed_at") or d.get("accepted_at") or d.get("made_at"), w),
                    "by": d.get("changed_by") or d.get("accepted_by") or d.get("made_by") or "",
                    "page": f"/dashboards/{d['id']}"})
    busy = DA.drafting(w.root)
    return {"count": len(out), "dashboards": out, "being_drafted": (busy or {}).get("request") or "",
            "page": "/dashboards", "note": "a draft is accepted, discarded or removed by the person on its page"}


TOOLS = {
    "overview": (overview, "What Home says: what needs the person, the four vitals, today's date on the workspace clock.", {}),
    "needs_you": (needs_you, "Every decision the person owes now.", {}),
    "tables": (tables, "Every ready-to-use table: state, rows, when new rows were last loaded, sources.", {}),
    "table": (table, "One table in detail (by its table id or its name): its columns, and how it is really built (the "
                     "contract and the model as installed: what identifies a row, what is left out, every check).", {"table": "string"}),
    "measure": (measure, "A MEASURED ANSWER from the rows of a ready table: how many, which share, a total, an average, the "
                         "smallest or largest, for all rows that meet the filters or per group. You describe it; the system "
                         "writes, checks and runs the query (read only).",
                {"table": "string", "measure": "object", "filters": "array", "group": "object", "joins": "array"}),
    "sources": (sources, "Every source that comes in: schedule, state, files on time, last arrival.", {}),
    "incidents": (incidents, "Findings the checks raised; state open (default), resolved or all; optionally one table.",
                  {"state": "string", "table": "string", "limit": "integer"}),
    "incident": (incident, "One finding in detail, and whether a person can close it or send it back.", {"incident_id": "string"}),
    "handled": (handled, "What the system handled by itself; unseen_only true (default) or false.", {"unseen_only": "boolean"}),
    "proposals": (proposals, "Proposed changes: waiting for approval and outcomes so far.", {}),
    "review": (review, "One proposed change, as its review page says it: what was seen, what would change, how it "
                       "was tested, and the comparison with the table in use. Read only.", {"proposal_id": "string"}),
    "health": (health, "One health question: ingestion, storage, quality or querying.", {"vital": "string"}),
    "business": (business, "The business rules and their open alerts.", {}),
    "policy": (policy, "How each kind of finding is treated, and the choices each kind allows.", {}),
    "pipelines": (pipelines, "Every pipeline, the table it writes.", {}),
    "sources_to_build_from": (sources_to_build_from, "The files and tables a new pipeline can be built from.", {}),
    "dashboards": (dashboards, "The dashboards: live ones and drafts waiting for the person (read only).", {}),
}


def run(w: M.World, name: str, args: dict | None = None) -> dict:
    """Call one tool by name (the only way the agent reads anything)."""
    if name not in TOOLS:
        return {"error": f"no tool called {name!r}"}
    fn, _, spec = TOOLS[name]
    clean = {k: v for k, v in (args or {}).items() if k in spec}
    try:
        return fn(w, **clean)
    except TypeError as ex:
        return {"error": f"wrong arguments: {ex}"}
    except Exception as ex:                                            # noqa: BLE001
        return {"error": f"it could not be read ({type(ex).__name__})"}


def today(w: M.World) -> str:
    return (getattr(w, "clock_now", None) or dt.datetime.now()).date().isoformat()
