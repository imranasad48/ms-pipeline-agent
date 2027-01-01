"""The engineer view (D10, D12-D16, D18-D21): Overview, Pipelines, Incidents, Proposals, Rules and
System, in the one layout and parts of kit.py, dark. Every figure comes from the records the
technical pages read (model.World, the job queue, the service's own status); a button sends the
form the server already has, so it does exactly what it did before.

Rules (Business, Governance audit) and System (Jobs) carry the older technical page's own body
inside their tab where that page still does the job: its forms and tables are the same code.
"""
from __future__ import annotations

import datetime as dt
import json
import re
from html import escape as e
from urllib.parse import quote

from ... import plain as P
from ..data import first_seen, seen_at
from . import kit as K
from . import model as M
from . import words as W

STATE = {"open": ("Open", "warn"), "escalated": ("Escalated", "warn"), "heal_failed": ("Trial failed", "bad"),
         "healing": ("Being healed", "acc"), "queued": ("Waiting to be healed", "acc"),
         "ready_for_approval": ("Awaiting approval", "acc"), "applied": ("Applied, being verified", "acc"),
         "resolved": ("Resolved", "ok"), "contained": ("Rows set aside", "ok")}
RESOLUTION = {"condition_gone": "went away by itself", "resolved_by_person": "closed by a person",
              "fixed": "fixed by an approved change", "no_change": "checked, nothing to change"}
OUTCOME = {"APPLIED": ("Applied", "ok"), "REJECTED": ("Rejected by you, after passing its trial", "mut"),
           "SUPERSEDED": ("Replaced by a newer attempt", "mut"), "FAILED_VALIDATION": ("Trial failed", "warn"),
           "ESCALATED": ("Escalated to a person", "warn"), "NO_CHANGE": ("No change needed", "mut"),
           "TRIED_NOT_PROVEN": ("Tried, with an objection", "warn"), "READY_FOR_APPROVAL": ("Awaiting approval", "acc"), "HEAL_FAILED": ("Trial failed", "warn")}
JOB_KIND = {"heal": "Heal", "generate": "Generate", "replace": "Replace", "remove": "Remove", "learn": "Learn",
            "orchestrate": "Set up", "convert": "Convert"}


def clean(rows: list) -> list:
    """Incident records as pandas gives them: an empty field is NaN; here it is None."""
    out = []
    for r in rows:
        out.append({k: (None if isinstance(v, float) and v != v else v) for k, v in r.items()})
    return out


def day_time(t) -> str:
    """'16 Dec 16:36': the engineer tables give the moment, not a relative day."""
    x = W.parse_time(t) if not isinstance(t, dt.datetime) else t
    return f"{x.day} {x:%b %H:%M}" if x else ""


def _q(query, k, d=""):
    return (query.get(k) or [d])[0]


def sev_chip(sev: str) -> str:
    return K.chip(sev or "-", {"critical": "bad", "warn": "warn"}.get(str(sev), ""), dot=True)


def state_of(inc: dict) -> tuple:
    st = str(inc.get("status") or "")
    if st == "resolved" and inc.get("resolution"):
        return f"Resolved: {RESOLUTION.get(inc['resolution'], str(inc['resolution']).replace('_', ' '))}", "ok"
    return STATE.get(st, (st.replace("_", " ").capitalize() or "-", "mut"))


def seen(inc: dict) -> K.Raw:
    cid = str(inc.get("check_id") or "")
    return K.Raw(f'<div style="font-weight:600">{e(P.name(cid))}</div><div class="mono faint">{e(cid)}</div>')


def seen_when(inc: dict, now) -> str:
    """When a finding was seen THIS time (brief X3, 1.2); a finding seen again keeps its first time
    as history underneath ("first seen 6 Dec")."""
    first = first_seen(inc)
    return (e(K.short_day(seen_at(inc), now))
            + (f'<div class="sub faint">first seen {e(K.short_day(first, now))}</div>' if first else ""))


def where(inc: dict) -> K.Raw:
    return K.Raw(f'<div class="mono">{e(inc.get("pipeline_id") or "-")}</div>'
                 f'<div class="mono faint">{e(inc.get("source_id") or "")}</div>')


def _shell(w, title, body, active, here, runtime, crumb=None, flash="", err=False, refresh=False):
    return K.shell(title, active, body, True, K.Ctx.of(w, here, runtime), crumb=crumb, flash=flash, flash_error=err,
                   refresh=refresh)


def _part_rows(list_id: str, rows: list, total: int, off: int, path: str, query: dict, heads: list, empty: str,
               right=(), sort=False, sort_links=None) -> str:
    """A table with "Load more" that fetches only its rows (?part=<list_id>)."""
    tbl = K.table(heads, rows, empty, right=right, sort=sort, sort_links=sort_links)
    nxt = K.more(K.url(path, query, offset=off + len(rows), part=list_id), list_id, off + len(rows), total)
    if off:
        m = re.search(r"<tbody>(.*)</tbody>", tbl, flags=re.S)
        return f'<table><tbody>{m.group(1) if m else ""}</tbody></table>' + nxt
    return f'<div id="{list_id}" data-list>{tbl}{nxt}</div>'


def _sort_link(query: dict, key, col: str, desc: bool):
    """(address, "asc"|"desc"|"") of a sortable column header; None for a column that is not sorted."""
    if key is None:
        return None
    if key != col:
        first = "-" if key in ("checks", "last", "rows") else ""       # biggest and newest first, names A to Z
        return K.url("/pipelines", query, sort=first + key, offset=None, part=None), ""
    return K.url("/pipelines", query, sort=("" if desc else "-") + key, offset=None, part=None), "desc" if desc else "asc"


# ------------------------------------------------------------------ Overview (D12)
def overview(w: M.World, query: dict, runtime: dict | None, jobs=None, airflow=None) -> str:
    from .. import health_data as HD
    open_ = clean(w.open)
    crit = sum(1 for i in open_ if i.get("severity") == "critical")
    unseen = sum(1 for x in w.feed if not x.get("acknowledged"))
    biz = sum(g["open"] for g in w.business_groups())
    held = len([1 for v in (w.holds or {}).values() if v])
    today = dt.date.today()
    runs = [r for r in M._safe(lambda: HD.runs(w.paths, w.scope)["rows"], []) if (W.parse_time(r.get("started_at")) or dt.datetime.min).date() == today]
    ok = sum(1 for r in runs if r.get("status") == "succeeded")
    kinds = {str((w.contracts.get(p["pipeline_id"]) or {}).get("engine") or "dbt") for p in w.pipelines}
    tiles = ('<div class="tiles" style="grid-template-columns:repeat(auto-fit,minmax(160px,1fr))">'
             + K.tile("Open incidents", len(open_), f"{crit} critical · {len(open_) - crit} warn" if open_ else "", "bad" if crit else "", "/incidents")
             + K.tile("Awaiting approval", len(w.ready), "proposals", "acc" if w.ready else "", "/proposals")
             + K.tile("Handled, not looked at", unseen, f"of {len(w.feed)}", "", "/incidents?tab=handled")
             + K.tile("Business alerts", f"{biz:,}", "open", "biz" if biz else "", "/rules?tab=business")
             + K.tile("Pipelines", len(w.pipelines), " · ".join(x for x in ("all " + next(iter(kinds)) if len(kinds) == 1 else "",
                                                                         f"{held} held" if held else "") if x), "", "/pipelines")
             + K.tile(f"Runs on {today:%-d %b}" if isinstance(w.now, W.RealTime) else "Runs today", len(runs), " · ".join(
                 [f"{ok} succeeded"] + [f"{n} {word}" for st, word in (("failed", "failed"), ("held", "held back on purpose"), ("running", "running"))
                                        if (n := sum(1 for r in runs if r.get("status") == st))]), "", "/health/storage")
             + "</div>")
    rows = [{"cells": [K.Raw(seen_when(i, w.now)), K.Raw(sev_chip(i.get("severity"))), seen(i), where(i),
                       K.Raw(K.status(*state_of(i)))], "href": f"/incidents?id={quote(i['incident_id'])}"}
            for i in sorted(open_, key=lambda i: str(seen_at(i) or ""), reverse=True)[:K.PAGE_ROWS]]
    needs = K.card("Needs a decision", K.table(["When", "Severity", "What was seen", "Pipeline · source", "State"], rows,
                                               "Nothing is open."),
                   right='<a href="/incidents">All incidents</a>')
    ready = [K.row(f"{P.name(r.get('check_id') or '')} · {r.get('pipeline_id')}", f"{r['proposal_id']} · ready since "
                   f"{K.when(r.get('created_at'), w.now)}", K.status("Awaiting approval", "acc"),
                   href=f"/review/{quote(r['proposal_id'])}") for r in w.ready]
    props = K.card("Proposals awaiting approval", K.rows(ready, "Nothing is waiting",
                                                         "Proposals appear here once a fix has passed its trial in the test area."),
                   right='<a href="/proposals?tab=history">History</a>')
    body = (K.head("Overview", "What needs a decision now. Everything else lives on its own page.") + tiles
            + f'<div class="cols" style="align-items:start"><div class="vstack" style="gap:16px">{needs}{props}</div>'
              f'{system_card(w, runtime)}</div>')
    return _shell(w, "Overview", body, "overview", "/overview", runtime, flash=W.scrub(_q(query, "msg")), err="err" in query,
                  refresh=True)                                           # like Home: it keeps itself current


def system_parts(w: M.World, runtime: dict | None) -> list:
    """[(name, detail, state word, tone)] of the service and what it depends on, from its own status."""
    rt = runtime or {}
    out = []
    if rt:
        out.append(("Service", f"pid {rt.get('pid')} · localhost:{rt.get('port')}", "Answering", "ok"))
        ap = (rt.get("parts") or {}).get("airflow_poller") or {}
        out.append(("Scheduler", "Airflow · " + (f"last answered {K.ago(W.parse_time(ap.get('last_ok_at')))}" if ap.get("last_ok_at") else "not answered yet"),
                    "Healthy" if ap.get("last_ok_at") and not ap.get("error") else "Not answering", "ok" if not ap.get("error") else "bad"))
    else:
        out.append(("Service", "this page is not served by the running service", "Not running", "mut"))
    try:
        st = "BigQuery · " + str((w.ws.cfg.get("storage") or {}).get("bigquery", {}).get("project")) if \
            w.ws.storage.label.lower().startswith("bigquery") else "On this computer"
    except Exception:                                                  # noqa: BLE001
        st = "not known"
    out.append(("Storage", st, "In use", "ok"))
    stopped = w.not_watching(runtime) if runtime else ""
    last = W.parse_time(((rt.get("detection") or {}).get("last_pass_at")))
    out.append(("Checks", f"last pass {K.when(last, w.now)}" if last else "no pass recorded yet",
                "Stopped" if stopped else ("Running" if last else "Not recorded yet"), "bad" if stopped else "ok" if last else "mut"))
    running = ((rt.get("parts") or {}).get("worker") or {}).get("running") or {}
    out.append(("Healing agent", "Claude subscription", "Working" if running else "Idle", "acc" if running else "mut"))
    try:
        from ...dashboards import grafana as GF
        g = GF.state_cached(w.ws)
        if g["enabled"]:
            out.append(("Grafana", f"dashboards · localhost:{w.ws.grafana['port']} · no sign-in · "
                                   f"{W.count(g['dashboards'], 'dashboard')}",
                        "Answering" if g["up"] else "Not running", "ok" if g["up"] else "mut"))
    except Exception:                                                  # noqa: BLE001
        pass
    return out


def system_card(w: M.World, runtime: dict | None) -> str:
    rows = [K.row(n, d, K.status(s, t)) for n, d, s, t in system_parts(w, runtime)]
    return K.card("System", K.rows(rows), right='<a href="/system?tab=service">Details</a>')


# ------------------------------------------------------------------ Pipelines (D14)
_ORDER = ["hourly", "daily", "weekly", "monthly", "quarterly", "yearly", "static"]


def scheduler_cell(pid: str, status: dict | None) -> str:
    """The pipeline's DAG as Airflow last said (the cached status: never a call to Airflow from a page)."""
    if status is None:
        return '<span class="faint">not known here</span>'
    dags = status.get("dags")
    if dags is None:
        return (f'<span class="faint" title="{e(status.get("error") or "")}">'
                + ("unavailable" if status.get("error") else "checking&hellip;") + "</span>")
    i = dags.get(pid)
    if i is None:
        return '<span class="faint">not in Airflow</span>'
    out = K.chip("paused", "") if i.get("paused") else K.chip("on", "ok")
    if i.get("last_run_state"):
        st = str(i["last_run_state"])
        out += (f' <span class="faint">last run</span> '
                + K.status(st, {"success": "ok", "failed": "bad", "running": "acc"}.get(st, "mut")))
    return out


def pipeline_cadence(w: M.World, source_ids: list) -> str:
    """A pipeline runs when a source brings something new: as often as its most frequent source."""
    cads = [str((w.source(sid) or {}).get("cadence") or "static") for sid in source_ids]
    return min(cads, key=lambda c: _ORDER.index(c) if c in _ORDER else 8) if cads else "static"

def pipelines(w: M.World, query: dict, runtime: dict | None, jobs=None, airflow=None) -> str:
    q = _q(query, "q").strip().lower()
    sched = _q(query, "schedule")
    has_open = _q(query, "open") == "1"
    sort = _q(query, "sort", "")
    by_pid_open = {}
    for i in clean(w.open):
        by_pid_open[i.get("pipeline_id")] = by_pid_open.get(i.get("pipeline_id"), 0) + 1
    rows = []
    for p in w.pipelines:
        pid = p["pipeline_id"]
        c = w.contracts.get(pid) or {}
        srcs = [x if isinstance(x, str) else (x.get("source_id") or x.get("id") or "") for x in (p.get("sources") or [])]
        cad = pipeline_cadence(w, srcs)
        name = w.table_name(p.get("destination") or pid)
        checks = len(c.get("checks") or [])
        n_open = by_pid_open.get(pid, 0)
        held = bool((w.holds or {}).get(pid))
        if q and q not in " ".join([pid, name, *srcs]).lower():
            continue
        if sched and str(cad) != sched:
            continue
        if has_open and not n_open:
            continue
        state = (("Held · " if held else "") + (W.count(n_open, "incident") if n_open else "")).strip(" ·") or "Healthy"
        tone = "bad" if held else "warn" if n_open else "ok"
        rows.append({"pid": pid, "name": name, "srcs": srcs, "cad": str(cad), "checks": checks,
                     "last": p.get("last_loaded_at"), "rows": p.get("rows"), "state": state, "tone": tone,
                     "rank": 0 if held else 1 if n_open else 2})
    # D14: pressing a column's header sorts by it; pressing it again turns the order round
    # (sort=<column> ascending, sort=-<column> descending; no sort: problems first)
    keys = {"pipeline": lambda r: r["pid"], "sources": lambda r: ", ".join(r["srcs"]),
            "schedule": lambda r: (_ORDER.index(r["cad"]) if r["cad"] in _ORDER else 9, r["cad"]),
            "checks": lambda r: r["checks"], "last": lambda r: str(r["last"] or ""), "rows": lambda r: r["rows"] or 0,
            "state": lambda r: (r["rank"], r["pid"])}
    col, desc = sort.lstrip("-"), sort.startswith("-")
    if col in keys:
        rows.sort(key=lambda r: r["pid"])
        rows.sort(key=keys[col], reverse=desc)
    else:
        col, desc = "", False
        rows.sort(key=lambda r: (r["rank"], r["pid"]))
    off, lim = K.page_of(query)
    cells = [{"cells": [K.Raw(f'<div class="mono" style="white-space:nowrap">{e(r["pid"])}</div><div class="faint" style="font-size:12.5px">{e(r["name"])}</div>'),
                        K.Raw(f'<span class="mono faint">{e(", ".join(r["srcs"]))}</span>'), W.cadence(r["cad"]) if r["cad"] != "static" else "static",
                        str(r["checks"]), (day_time(r["last"]) or "never", "nw"), f"{r['rows']:,}" if r["rows"] is not None else "-",
                        (K.Raw(scheduler_cell(r["pid"], airflow)), "nw"),
                        (K.Raw(K.status(r["state"], r["tone"])), "nw")], "href": f"/pipeline/{quote(r['pid'])}"}
             for r in rows[off:off + lim]]
    lst = _part_rows("pipe-list", cells, len(rows), off, "/pipelines", query,
                     ["Pipeline", "Sources", "Schedule", "Checks", "Last new data", "Rows", "In Airflow", "State"],
                     "No pipeline matches." if (q or sched or has_open) else "No pipeline yet.", right=(3, 5),
                     sort_links=[_sort_link(query, k, col, desc) for k in
                                 ("pipeline", "sources", "schedule", "checks", "last", "rows", None, "state")])
    if _q(query, "part") == "pipe-list":
        return lst
    cads = sorted({r["cad"] for r in rows} | ({sched} if sched else set()), key=lambda c: (_ORDER.index(c) if c in _ORDER else 9))
    n_open = sum(1 for p in w.pipelines if by_pid_open.get(p["pipeline_id"]))
    filt = K.filters("/pipelines", "pipe-list", K.search("q", q, "Find a pipeline, source or table")
                     + K.select("schedule", "Schedule", [("", "Any")] + [(c, c) for c in cads], sched)
                     + K.select("open", "Has open incidents", [("", f"Any"), ("1", f"Yes · {n_open}")], "1" if has_open else "")
                     + K.hidden({"sort": sort} if col else {}))
    body = (K.head("Pipelines", "One pipeline per table, with its checks.",
                   K.btn("New pipeline", "/new", primary=True))
            + f'<section class="card"><div class="bd">{filt}</div>{lst}</section>')
    return _shell(w, "Pipelines", body, "pipelines", K.url("/pipelines", query, offset=None), runtime)


# ------------------------------------------------------------------ Incidents (D13, D15)
def _incident_detail(w: M.World, i: dict) -> str:
    iid = i["incident_id"]
    pid = i.get("proposal_id")
    prop = next((p for p in (w.d.get("proposals") or []) if p.get("proposal_id") == pid), None) if pid else None
    pairs = [("Why it is open" if i.get("status") != "resolved" else "How it ended", i.get("reason") or state_of(i)[0]),
             ("Seen", K.when(seen_at(i), w.now) + (f" · first seen {K.when(first_seen(i), w.now)}" if first_seen(i) else "")),
             ("Period", i.get("period") or "-"),
             ("Id", K.Raw(f'<span class="mono">{e(iid)}</span> <button class="btn sm ghost copybtn" type="button" '
                          f'data-copy="{e(iid)}" aria-label="Copy the id">{K.icon("copy")}Copy</button>'))]
    if pid:
        pairs.append(("Latest proposal", K.Raw(f'<a class="mono" href="/review/{quote(pid)}">{e(pid)}</a>'
                                               + (f' · {e(OUTCOME.get(str(prop.get("status")), (str(prop.get("status")), ""))[0])}' if prop else ""))))
    need = next((n for n in w.needs if (n.get("incident") or {}).get("incident_id") == iid), None)
    from .acts import person_actions
    from .home import need_actions
    back = f"/incidents?id={quote(iid)}" + ("&tab=resolved" if i.get("status") == "resolved" else "")
    acts = need_actions(need, back) if need else ""
    inner = re.sub(r'^<div class="acts">|</div>$', "", acts) if acts else ""
    if "evidence" not in inner:
        inner = f'<a class="btn sm" href="/evidence/{quote(iid)}">See the evidence</a>' + inner
    inner += person_actions(w, i, back, need)
    return K.kv(pairs) + f'<div class="acts">{inner}</div>'


def incidents(w: M.World, query: dict, runtime: dict | None, jobs=None, airflow=None) -> str:
    tab = _q(query, "tab", "open")
    tab = tab if tab in ("open", "resolved", "handled") else "open"
    unseen = sum(1 for x in w.feed if not x.get("acknowledged"))
    allinc = clean(w.incidents)
    resolved = [i for i in allinc if i.get("status") == "resolved"]
    tabs = K.tabs([("Open", "/incidents", tab == "open", len(w.open), "warn"),
                   ("Resolved", "/incidents?tab=resolved", tab == "resolved", len(resolved), ""),
                   ("Handled", "/incidents?tab=handled", tab == "handled", f"{unseen} new" if unseen else "", "")])
    if tab == "handled":
        inner = _handled(w, query)
    else:
        inner = _incident_list(w, query, clean(w.open) if tab == "open" else resolved, tab)
    if _q(query, "part") in ("inc-list", "handled-list"):
        return inner
    report = _report_form(w)
    body = (K.head("Incidents", f"Every finding a check raised. {len(w.open)} open of {len(w.incidents)} recorded.", report)
            + f'<section class="card">{tabs}{inner}</section>')
    return _shell(w, "Incidents", body, "incidents", K.url("/incidents", query, offset=None, id=None), runtime,
                  flash=W.scrub(_q(query, "msg")), err="err" in query)


def _report_form(w: M.World) -> str:
    opts = "".join(f'<option value="{e(p["pipeline_id"])}">{e(p["pipeline_id"])}</option>' for p in w.pipelines)
    return ('<details class="ask"><summary class="btn">' + K.icon("plus") + "Report an incident no check raised</summary>"
            '<div class="askbox" style="right:0"><p>What looks wrong, in your words. The healing agent diagnoses it; '
            'only a person closes it.</p><form method="post" action="/report-incident">'
            f'<label class="sel"><span class="k">Pipeline</span><select name="pipeline_id" required>{opts}</select></label>'
            '<input type="text" name="source_id" required placeholder="A source of that pipeline" aria-label="Source id">'
            '<input type="text" name="period" required placeholder="Period, e.g. 2026-08-14" aria-label="Period">'
            '<textarea class="ta" name="text" required rows="3" placeholder="What you saw"></textarea>'
            '<button class="btn primary" type="submit">Report it</button></form></div></details>')


def _incident_list(w: M.World, query: dict, base: list, tab: str) -> str:
    q = _q(query, "q").strip().lower()
    sev, pid, fam, st = _q(query, "severity"), _q(query, "pipeline"), _q(query, "family"), _q(query, "state")
    src, since = _q(query, "source"), _q(query, "since")
    one = _q(query, "id")
    cut = None
    if since.isdigit():
        cut = w.now - dt.timedelta(days=int(since))
    items = [i for i in base if (not q or q in " ".join(str(i.get(k) or "") for k in ("incident_id", "check_id", "source_id",
                                                                                     "pipeline_id")).lower())
             and (not sev or i.get("severity") == sev) and (not pid or i.get("pipeline_id") == pid)
             and (not fam or i.get("check_family") == fam) and (not st or i.get("status") == st)
             and (not src or i.get("source_id") == src)
             and (cut is None or ((W.parse_time(seen_at(i)) or cut) >= cut))]
    items.sort(key=lambda i: str(seen_at(i) or ""), reverse=True)
    if one:
        items.sort(key=lambda i: i["incident_id"] != one)
    off, lim = K.page_of(query)
    rows = []
    for i in items[off:off + lim]:
        # D15: one row per incident under column headers; it opens in place with its detail and buttons
        cells = [(K.Raw(seen_when(i, w.now)), "When", "num"),
                 (K.Raw(sev_chip(i.get("severity"))), "Severity", ""),
                 (K.Raw(f'<div class="ttl">{e(P.name(i.get("check_id") or ""))}</div><div class="code">{e(i.get("check_id") or "")}</div>'),
                  "What was seen", ""),
                 (K.Raw(f'<span class="mono">{e(i.get("pipeline_id") or "-")}</span><div class="sub mono">{e(i.get("source_id") or "")}</div>'),
                  "Pipeline · source", ""),
                 (K.Raw(K.status(*state_of(i))), "State", "")]
        rows.append(K.gridrow(cells, _incident_detail(w, i),
                              attrs=f'id="i-{e(i["incident_id"])}"' + (" open" if i["incident_id"] == one else "")))
    lst = K.listing("inc-list", rows, len(items), off, "/incidents", query, "Nothing open." if tab == "open" else "Nothing resolved yet.",
                    "Change the search or the filters." if (q or sev or pid or fam or st or src or since) else "",
                    head=K.gridhead(["When", "Severity", "What was seen", "Pipeline · source", "State"]))
    if _q(query, "part") == "inc-list":
        return lst
    sevs, fams = {}, {}
    for i in base:
        sevs[i.get("severity")] = sevs.get(i.get("severity"), 0) + 1
        fams[i.get("check_family")] = fams.get(i.get("check_family"), 0) + 1
    chips = "".join(K.chip(f"{k} · {n}", {"critical": "bad", "warn": "warn"}.get(str(k), ""), dot=k in ("critical", "warn"),
                           href=K.url("/incidents", query, severity=None if sev == k else k, offset=None))
                    for k, n in sorted(sevs.items(), key=lambda x: str(x[0])) if k)
    chips += "".join(K.chip(f"{k} · {n}", "", href=K.url("/incidents", query, family=None if fam == k else k, offset=None))
                     for k, n in sorted(fams.items(), key=lambda x: -x[1]) if k)
    states = sorted({str(i.get("status")) for i in base})
    srcs = sorted({str(i.get("source_id")) for i in base if i.get("source_id")})
    more_on = bool(fam or src or since)
    more = (f'<details class="morefilt"{" open" if more_on else ""}><summary class="btn ghost sm">More filters'
            + (f' · {sum(1 for x in (fam, src, since) if x)}' if more_on else "") + '</summary><div class="filters">'
            + K.select("family", "Kind of check", [("", "Any")] + [(k, k) for k in sorted(fams) if k], fam)
            + K.select("source", "Source", [("", "Any")] + [(x, x) for x in srcs], src)
            + K.select("since", "Seen", [("", "Any time"), ("1", "In the last day"), ("7", "In the last 7 days"),
                                         ("30", "In the last 30 days")], since)
            + "</div></details>")
    filt = K.filters("/incidents", "inc-list", K.hidden({"tab": tab if tab != "open" else None})
                     + K.search("q", q, "Find by check, source or id")
                     + K.select("severity", "Severity", [("", "Any"), ("critical", "critical"), ("warn", "warn")], sev)
                     + K.select("pipeline", "Pipeline", [("", "Any")] + [(p["pipeline_id"], p["pipeline_id"]) for p in w.pipelines], pid)
                     + K.select("state", "State", [("", "Any")] + [(s, STATE.get(s, (s, ""))[0]) for s in states], st)
                     + more)
    return f'<div class="bd vstack" style="gap:10px">{filt}<div class="chips" style="display:flex;gap:6px;flex-wrap:wrap">{chips}</div></div>{lst}'


def _handled(w: M.World, query: dict) -> str:
    from .home import feed_actions, feed_text, feed_title
    show = _q(query, "show", "unseen" if any(not x.get("acknowledged") for x in w.feed) else "all")
    items = [x for x in w.feed if show == "all" or not x.get("acknowledged")]
    off, lim = K.page_of(query)
    rows = []
    for x in items[off:off + lim]:
        at = W.parse_time(x.get("at"))
        end = K.chip("New", "acc") if not x.get("acknowledged") else K.chip("Seen", "")
        rows.append(K.openrow(feed_title(w, x), str(x.get("check_id") or ""), end,
                              f'<p class="muted">{e(feed_text(x))}</p>' + feed_actions(x, "/incidents?tab=handled"),
                              lead=f'<span class="tm">{e(K.short_day(at, w.now))}</span>'))
    lst = K.listing("handled-list", rows, len(items), off, "/incidents", query, "Nothing here.",
                    "Everything the system handled has been looked at." if show != "all" else "")
    if _q(query, "part") == "handled-list":
        return lst
    seg = K.seg([("Not looked at yet", K.url("/incidents", query, show="unseen", offset=None), show != "all"),
                 ("Everything", K.url("/incidents", query, show="all", offset=None), show == "all")])
    keys = [x["key"] for x in w.feed if not x.get("acknowledged")]
    all_seen = (f'<form method="post" action="/feed/ack" class="inl">{"".join(K.hidden({"key": k}) for k in keys)}'
                f'{K.hidden({"back": "/incidents?tab=handled"})}'
                f'<button class="btn sm" type="submit">I have seen all {len(keys)}</button></form>') if keys else ""
    return f'<div class="bd" style="display:flex;gap:10px;align-items:center;flex-wrap:wrap">{seg}<span class="sp" style="flex:1"></span>{all_seen}</div>{lst}'


# ------------------------------------------------------------------ Proposals (D16)
def _outcome(p: dict) -> tuple:
    st = str(p.get("status") or "")
    return OUTCOME.get(st, (st.replace("_", " ").capitalize() or "-", "mut"))


def proposals(w: M.World, query: dict, runtime: dict | None, jobs=None, airflow=None) -> str:
    allp = list(w.d.get("audit") or [])
    tab = _q(query, "tab", "awaiting")
    tab = tab if tab in ("awaiting", "history") else "awaiting"
    counts = {}
    for p in allp:
        counts[_outcome(p)[0]] = counts.get(_outcome(p)[0], 0) + 1
    applied = counts.get("Applied", 0)
    cur = _q(query, "outcome") if tab == "history" else None

    def box(label, word, n, d="", tone=""):
        """A count box of the history: it shows that outcome's attempts (Total: every attempt)."""
        href = "/proposals?tab=history" + (f"&outcome={quote(word)}" if word else "")
        return K.tile(label, n, d, tone, href, tab == "history" and (cur or "") == (word or ""))
    tiles = ('<div class="tiles" style="grid-template-columns:repeat(auto-fit,minmax(150px,1fr))">'
             + box("Total", "", len(allp), "attempts")
             + box("Applied", "Applied", applied, "never approved on this workspace" if not applied else "", "ok" if applied else "")
             + box("Rejected by you", "Rejected by you, after passing its trial", counts.get("Rejected by you, after passing its trial", 0))
             + box("Trial failed", "Trial failed", counts.get("Trial failed", 0), "", "warn" if counts.get("Trial failed") else "")
             + box("Escalated to a person", "Escalated to a person", counts.get("Escalated to a person", 0))
             + box("No change needed", "No change needed", counts.get("No change needed", 0)) + "</div>")
    findings = len({p.get("incident_id") or p["proposal_id"] for p in allp})
    # attempts on one finding fold into one row (D16): say both numbers, each for what it counts (brief X2)
    tabs = K.tabs([("Awaiting approval", "/proposals", tab == "awaiting", len(w.ready) + len(w.tried), "acc"),
                   ("History", "/proposals?tab=history", tab == "history",
                    f"{W.count(findings, 'finding')} · {W.count(len(allp), 'attempt')}" if allp else "", "")])
    if tab == "awaiting":
        rows = [K.row(f"{P.name(r.get('check_id') or '')} · {r.get('pipeline_id')}", f"{r['proposal_id']} · passed its trial "
                      f"{K.when(r.get('created_at'), w.now)}", K.btn("Review", f"/review/{quote(r['proposal_id'])}", primary=True, sm=True))
                for r in w.ready]
        rows += [K.row(f"{P.name(r.get('check_id') or '')} · {r.get('pipeline_id')}", f"{r['proposal_id']} · tried "
                       f"{K.when(r.get('created_at'), w.now)}, with an objection", K.btn("Review", f"/review/{quote(r['proposal_id'])}", sm=True))
                 for r in w.tried]
        inner = K.rows(rows, "Nothing is awaiting approval.", "A proposal waits here once it has passed its trial in the test area.")
    else:
        inner = _history(w, allp, query)
        if _q(query, "part") == "prop-list":
            return inner
    body = (K.head("Proposals", "Every change the healing agent has proposed. Nothing is applied without an approval.")
            + tiles + f'<section class="card">{tabs}{inner}</section>')
    return _shell(w, "Proposals", body, "proposals", K.url("/proposals", query, offset=None), runtime,
                  flash=W.scrub(_q(query, "msg")), err="err" in query)


GROUP_FIRST = 3


def _history(w: M.World, allp: list, query: dict) -> str:
    q, out, pid, kind, days = (_q(query, "q").lower(), _q(query, "outcome"), _q(query, "pipeline"), _q(query, "kind"),
                               _q(query, "days"))
    since = (dt.datetime.now() - dt.timedelta(days=int(days))) if days.isdigit() else None
    items = [p for p in allp if (not q or q in json.dumps(p, default=str).lower()) and (not out or _outcome(p)[0] == out)
             and (not pid or p.get("pipeline_id") == pid) and (not kind or str(p.get("check_id") or "").split(".")[0] == kind)
             and (since is None or (W.parse_time(p.get("created_at")) or dt.datetime.min) >= since)]
    groups = {}
    for p in items:                                   # attempts on the same incident fold into one row (D16)
        g = groups.setdefault((p.get("incident_id") or p["proposal_id"]), [])
        g.append(p)
    order = sorted(groups.values(), key=lambda g: max(str(x.get("created_at") or "") for x in g), reverse=True)
    off, lim = K.page_of(query)
    rows = []
    for g in order[off:off + lim]:
        g.sort(key=lambda x: str(x.get("created_at") or ""), reverse=True)
        latest = g[0]
        word, tone = _outcome(latest)
        def attempts(xs):
            return K.table(["Proposal", "Created", "Agent chose", "Outcome", "Decided by"],
                           [{"cells": [K.Raw(f'<span class="mono">{e(x["proposal_id"])}</span>'), day_time(x.get("created_at")),
                                       str(x.get("decision") or "-"),
                                       K.Raw(K.status(*_outcome(x)) + f'<div class="mono faint">{e(x.get("status") or "")}'
                                             + (f' · {e(x["verdict"])}' if x.get("verdict") and x.get("verdict") != x.get("status") else "")
                                             + "</div>"), x.get("decided_by") or "—"],
                             "href": f"/review/{quote(x['proposal_id'])}"} for x in xs])
        # D16: the group opens inside the list: its newest attempts, the earlier ones a press away
        tbl = attempts(g[:GROUP_FIRST])
        if len(g) > GROUP_FIRST:
            tbl += (f'<details class="earlier"><summary class="btn ghost sm">Show {W.count(len(g) - GROUP_FIRST, "earlier attempt")}'
                    f'</summary>{attempts(g[GROUP_FIRST:])}</details>')
        first = not rows and not off
        rows.append(K.openrow(P.name(latest.get("check_id") or ""),
                              f'{latest.get("pipeline_id")} · {W.count(len(g), "attempt")}', '<span class="faint">latest</span> ' + K.status(word, tone),
                              tbl, cls="pgroup", attrs="open" if first else ""))
    lst = K.listing("prop-list", rows, len(order), off, "/proposals", query, "No proposal matches.",
                    "Change the search or the filters." if (q or out or pid or kind or days) else "")
    if not off:
        line = (f'<div class="listline" id="prop-count">{e(W.count(len(order), "finding"))} · '
                f'{e(W.count(len(items), "attempt"))}' + (" match" if (q or out or pid or kind or days) else "")
                + '<span class="faint"> · attempts on the same finding are one row</span></div>')
        lst = lst.replace('data-list>', 'data-list>' + line, 1) if 'data-list>' in lst else line + lst
    if off or _q(query, "part") == "prop-list":
        return lst
    outs = sorted({_outcome(p)[0] for p in allp})
    kinds = sorted({str(p.get("check_id") or "").split(".")[0] for p in allp if p.get("check_id")})
    filt = K.filters("/proposals", "prop-list", K.hidden({"tab": "history"}) + K.search("q", q, "Find a proposal")
                     + K.select("outcome", "Outcome", [("", "Any")] + [(o, o) for o in outs], out)
                     + K.select("pipeline", "Pipeline", [("", "Any")] + [(p["pipeline_id"], p["pipeline_id"]) for p in w.pipelines], pid)
                     + K.select("kind", "Kind of check", [("", "Any")] + [(k, k) for k in kinds], kind)
                     + K.select("days", "Date", [("", "Any time"), ("7", "Last 7 days"), ("30", "Last 30 days"), ("90", "Last 90 days")], days))
    return f'<div class="bd">{filt}</div>{lst}'


# ------------------------------------------------------------------ Rules (D10, D18-D20)
def _technical_body(w: M.World, path: str, query: dict) -> str:
    """The main part of a technical page (pages.route), to sit inside a tab: the same code and forms."""
    from ..pages import route
    _, html = route(w.paths, path, query, live=True)
    m = re.search(r'<main class="page">(.*)</main>', html, flags=re.S)
    inner = m.group(1) if m else ""
    inner = re.sub(r'^\s*<div class="tech">\s*<div class="head">.*?</div>', '<div class="tech">', inner, count=1, flags=re.S)
    return inner


def rules(w: M.World, query: dict, runtime: dict | None, jobs=None, airflow=None) -> str:
    from . import governancepage as G
    tab = _q(query, "tab", "policy")
    tab = tab if tab in ("policy", "business", "audit") else "policy"
    from ... import business as B
    try:
        n_biz = len(B.load(w.root)["rules"])
    except Exception:                                                  # noqa: BLE001
        n_biz = 0
    tabs = K.tabs([("Policy", "/rules", tab == "policy", len(G.rules(w)["rows"]), ""),
                   ("Business rules", "/rules?tab=business", tab == "business", n_biz, ""),
                   ("Governance audit", "/rules?tab=audit", tab == "audit", "", "")])
    if tab == "policy":
        if _q(query, "part") == "rules-list":
            return G.rules_tab(w, query, True, on_rules=True)
        inner = G.rules_tab(w, query, True, on_rules=True).replace('action="/governance"', 'action="/rules"').replace(
            'value="/governance"', 'value="/rules"')
        pol = G.rules(w)["policy"]
        hist = G.rules(w).get("history") or []
        inner += K.section("Policy changes", '<div class="bd">' + (K.table(
            ["When", "Change", "By"], [[K.when(h.get("at"), w.now), W.scrub(str(h.get("change") or "")), h.get("by") or "-"]
                                     for h in hist[:K.PAGE_ROWS]]) if hist else K.empty("Never changed.")) + "</div>",
            sub=f"Version {pol.version}")
    elif tab == "business":
        from . import businesspage as BP
        inner = BP.render(w, query)                                    # D18: Rules / Alerts / Rule changes
        if _q(query, "part") == "biz-alerts":
            return inner
    else:
        from . import auditpage as AP
        inner = AP.render(w, query)                                    # D20: four parts
        if _q(query, "part") == "audit-list":
            return inner
    body = (K.head("Rules", "How each kind of finding is treated, the business rules, and the audit record.")
            + f'<section class="card">{tabs}{inner}</section>')
    return _shell(w, "Rules", body, "rules", K.url("/rules", query, offset=None), runtime,
                  flash=W.scrub(_q(query, "msg")), err="err" in query)


# ------------------------------------------------------------------ System (D10, D21: jobs; F8: evaluation)
def system(w: M.World, query: dict, runtime: dict | None, jobs=None, airflow=None) -> str:
    tab = _q(query, "tab", "jobs")
    tab = tab if tab in ("jobs", "service", "evaluation", "storage") else "jobs"
    all_jobs = _all_jobs(w, jobs)
    ev_root = (w.d.get("evaluation_root"))
    from ...evaluation import latest as L
    from .. import health_data as HD

    def newest():
        ats = [x["at"] for x in (L.detection(ev_root), L.healing(ev_root)) if x and x.get("at")]
        return max(ats) if ats else None
    try:
        at = HD.cached(("eval-newest", str(ev_root)), newest, ttl=60.0) if ev_root else None
    except Exception:                                                  # noqa: BLE001
        at = None
    ev_day = at.strftime("%-d %b") if at else ""
    tabs = K.tabs([("Jobs", "/system", tab == "jobs", len(all_jobs), ""), ("Service", "/system?tab=service", tab == "service", "", ""),
                   ("Evaluation", "/system?tab=evaluation", tab == "evaluation", ev_day, ""),
                   ("Storage", "/system?tab=storage", tab == "storage", "", "")])
    if tab == "jobs":
        inner = _jobs(w, all_jobs, query)
        if _q(query, "part") == "job-list":
            return inner
    elif tab == "service":
        rows = [K.row(n, d, K.status(s, t)) for n, d, s, t in system_parts(w, runtime)]
        rt = runtime or {}
        q_ = (rt.get("queue") or {}).get("counts") or {}
        inner = K.rows(rows) + '<div class="bd">' + K.kv([
            ("Started", K.when(rt.get("started_at"), w.now) or "not running"),
            ("Job queue", ", ".join(f"{k}: {v}" for k, v in q_.items()) or "empty"),
            ("Restarted itself", (rt.get("restarted_itself") or {}).get("at") if isinstance(rt.get("restarted_itself"), dict) else (rt.get("restarted_itself") or "never")),
            ("Workspace", K.Raw(f'<span class="mono">{e(str(w.root))}</span>'))]) + "</div>"
    elif tab == "evaluation":
        try:
            card = L.card_html(ev_root) if ev_root else ""
        except Exception:                                              # noqa: BLE001
            card = ""
        inner = f'<div class="bd tech">{card}</div>' if card else K.empty("No evaluation result is on disk yet.",
                                                                           "Run pa evaluation to make one.")
    else:
        from . import settingspage as SP
        inner = f'<div class="bd vstack">{SP.storage_section(w, True)}</div>'
    body = (K.head("System", "Jobs the agents ran, the service itself, and the latest evaluation.")
            + f'<section class="card">{tabs}{inner}</section>')
    return _shell(w, "System", body, "system", K.url("/system", query, offset=None), runtime)


def dashboards_tab(w: M.World) -> str:
    """Dashboards › Service in the engineer view (brief X4; System › Dashboards in X3): Grafana's state,
    the data source, the link; every chart definition, its compiled query, its check results, the cache, the bytes
    scanned on BigQuery, and the dashboard agent's runs."""
    from ...dashboards import definition as DD
    from ...dashboards import grafana as GF
    from ...dashboards import serve as DS
    g = GF.state_cached(w.ws)
    cache = {(c["dashboard"], c["chart"]): c for c in DS.cache_state(w.root)}
    parts = [K.kv([("Grafana", f"{g['url']} · {'answering' if g['up'] else 'not answering'}" + (f" · {g['version']}" if g["version"] else "")),
                   ("Image", f"{GF.IMAGE}@{GF.IMAGE_DIGEST}"), ("Plugin", f"{GF.PLUGIN} {GF.PLUGIN_VERSION}"),
                   ("Provisioned files", K.Raw(f'<span class="mono">{e(str(GF.dashboards_dir(w.root)))}</span>')),
                   ("Published", ", ".join(GF.published(w.root)) or "none")])]
    docs = DD.all_(w.root)
    for d in docs:
        rows = []
        for c in d.get("charts") or []:
            ck = c.get("checks") or {}
            spec = {k: v for k, v in c.items() if k != "checks"}
            hit = cache.get((d["id"], c.get("id")))
            ticks = " ".join(("✓ " if r["passed"] else "✗ ") + r["id"] for r in ck.get("results") or [])
            rows.append(f'<details class="opn"><summary class="row"><div class="grow"><div class="ttl">{e(c.get("id") or "")} · '
                        f'{e(c.get("title") or "")}</div><div class="sub mono">{e(ticks)}</div></div><div class="end">'
                        f'{e(f"{(ck.get("bytes_scanned") or 0) / 1e6:,.2f} MB scanned")} · '
                        f'{e("cached " + K.when(hit["at"], w.now) if hit else "not cached")}</div>{K.icon("chev", "chev")}</summary>'
                        f'<div class="more"><pre class="code">{e(json.dumps(spec, indent=1, ensure_ascii=False))}</pre>'
                        f'<pre class="code">{e(ck.get("sql") or "")}</pre>'
                        f'<p class="faint mono" style="font-size:12px">{e(json.dumps(ck.get("params") or []))}</p>'
                        f'<pre class="code">{e(json.dumps(ck.get("results") or [], indent=1, ensure_ascii=False))}</pre></div></details>')
        for x in d.get("dropped") or []:
            rows.append(K.row(f"dropped · {x['chart'].get('title') or ''}", str(x.get("reason") or ""), K.status("Dropped", "mut")))
        parts.append(f'<h3 class="sm-h" style="margin:16px 16px 4px">{e(d.get("title") or "")} '
                     f'<span class="faint mono" style="font-size:12px">{e(d["id"])} · {e(d.get("status") or "")}</span></h3>'
                     + K.rows(rows, "No chart."))
    runs = [r for r in DD.read_record(w.root, 200) if r.get("kind") in ("agent_run", "draft_failed")]
    run_rows = [[K.when(r.get("at"), w.now), r.get("by") or "", (r.get("request") or "")[:120],
                 f"{r.get('seconds', '')}\u00a0s" if r.get("seconds") is not None else "",
                 f"{r.get('passed', '')}/{r.get('proposed', '')}" if r.get("proposed") is not None else "",
                 str(r.get("tries", "")), r.get("error") or r.get("why") or "ok"] for r in runs]
    parts.append('<h3 class="sm-h" style="margin:16px 16px 4px">The dashboard agent\'s runs</h3>'
                 + K.table(["When", "By", "Asked", "Took", "Charts passed", "Tries", "Outcome"], run_rows, "No run yet."))
    return '<div class="bd vstack" id="dash-eng">' + "".join(parts) + "</div>"


def _all_jobs(w: M.World, jobs) -> list:
    """Every job of the service's queue and every generation job, newest first: [{id, kind, what, start, end, by, status, note}]."""
    from ...state import read_only
    out = []
    for r in M._safe(lambda: read_only(w.paths.incidents, "SELECT * FROM jobs ORDER BY created_at DESC LIMIT 2000"), []):
        r = dict(r)
        try:
            pay = json.loads(r.get("payload_json") or "{}")
            res = json.loads(r.get("result_json") or "{}") if r.get("result_json") else {}
        except ValueError:
            pay, res = {}, {}
        verdict = res.get("verdict") if isinstance(res, dict) else None
        out.append({"id": r["job_id"], "kind": r.get("kind"), "what": pay.get("pipeline_id") or "", "start": r.get("started_at") or r.get("created_at"),
                    "end": r.get("finished_at"), "by": pay.get("actor") or ("the system" if r.get("kind") in ("heal", "learn") else ""),
                    "status": r.get("status"), "note": verdict or (r.get("error") or "")[:120],
                    "href": f"/review/{quote(res['proposal_id'])}" if isinstance(res, dict) and res.get("proposal_id") else None})
    seen_ids = {x["id"] for x in out}
    for j in (M._safe(lambda: jobs.list(200), []) if jobs is not None else []):
        if j["job_id"] in seen_ids:
            continue
        out.append({"id": j["job_id"], "kind": "generate", "what": j.get("pipeline_id") or "", "start": j.get("started_at") or j.get("created_at"),
                    "end": j.get("finished_at"), "by": j.get("actor") or "", "status": j.get("status"), "note": "",
                    "href": f"/jobs/{quote(j['job_id'])}"})
    out.sort(key=lambda x: str(x["start"] or ""), reverse=True)
    return out


def _took(a, b) -> str:
    x, y = W.parse_time(a), W.parse_time(b)
    if not x or not y:
        return "-"
    s = int((y - x).total_seconds())
    return f"{s // 60} min {s % 60:02d} s" if s >= 60 else f"{s} s"


VERDICT = {"FAILED_VALIDATION": ("Trial failed", "warn"), "READY_FOR_APPROVAL": ("Passed its trial", "ok"),
           "NO_CHANGE_NEEDED": ("No change needed", "mut"), "ESCALATED_BY_POLICY": ("Escalated to a person", "warn"),
           "ESCALATED": ("Escalated to a person", "warn"), "TRIED_NOT_PROVEN": ("Tried, with an objection", "warn")}


def _job_outcome(j: dict, tone: dict) -> str:
    """A finished heal says what came of it (its verdict), not only that the job itself ended."""
    note = str(j.get("note") or "")
    if j.get("status") == "succeeded" and note in VERDICT:
        return K.status(*VERDICT[note]) + f'<div class="mono faint">{e(note)}</div>'
    return (K.status(str(j["status"]).capitalize(), tone.get(j["status"], "mut"))
            + (f'<div class="mono faint">{e(note)}</div>' if note else ""))


def _jobs(w: M.World, all_jobs: list, query: dict) -> str:
    q, kind, st = _q(query, "q").lower(), _q(query, "kind"), _q(query, "status")
    items = [j for j in all_jobs if (not q or q in (j["id"] + " " + j["what"]).lower()) and (not kind or j["kind"] == kind)
             and (not st or j["status"] == st)]
    off, lim = K.page_of(query)
    tone = {"succeeded": "ok", "failed": "bad", "running": "acc", "queued": "mut", "cancelled": "mut", "interrupted": "warn"}
    rows = [{"cells": [K.Raw(f'<span class="mono">{e(j["id"])}</span>'), JOB_KIND.get(j["kind"], str(j["kind"]).capitalize()),
                       K.Raw(f'<span class="mono">{e(j["what"])}</span>'), day_time(j["start"]), _took(j["start"], j["end"]),
                       j["by"] or "-", K.Raw(_job_outcome(j, tone))],
             "href": j.get("href")} for j in items[off:off + lim]]
    lst = _part_rows("job-list", rows, len(items), off, "/system", query, ["Job", "Kind", "Pipeline", "Started", "Took", "By", "Outcome"],
                     "No job matches." if (q or kind or st) else "No job has run yet.", right=(4,))
    if off or _q(query, "part") == "job-list":
        return lst
    kinds = sorted({j["kind"] for j in all_jobs if j["kind"]})
    sts = sorted({j["status"] for j in all_jobs if j["status"]})
    filt = K.filters("/system", "job-list", K.hidden({"tab": "jobs"}) + K.search("q", q, "Find a job")
                     + K.select("kind", "Kind", [("", "Any")] + [(k, JOB_KIND.get(k, k)) for k in kinds], kind)
                     + K.select("status", "Outcome", [("", "Any")] + [(s, s.capitalize()) for s in sts], st))
    return f'<div class="bd">{filt}</div>{lst}'


PAGES = {"/overview": overview, "/pipelines": pipelines, "/incidents": incidents, "/proposals": proposals,
         "/rules": rules, "/system": system}


# ------------------------------------------------------------------ New pipeline (D21): three steps, one form
def _src_sub(s: dict) -> str:
    if s["kind"] == "table":
        return f'SQLite table · {W.count(s["columns"], "column")}'
    rng = s.get("date_range") or []
    days = ""
    if rng:
        a, b = (W.parse_time(str(x)[:10]) for x in rng[:2])
        days = f" · {a.day} {a:%b} → {b.day} {b:%b}" if a and b else f" · {rng[0]} → {rng[1]}"
    return f'files · {s["count"]:,} file{"s" if s["count"] != 1 else ""}{days}'


def _src_row(s: dict, picked: set) -> str:
    used = (f'<span class="faint">used by</span> <span class="mono">'
            + ", ".join(f'<a href="/pipeline/{quote(x)}">{e(x)}</a>' for x in s["covered_by"]) + "</span>"
            if s["covered_by"] else K.chip("no pipeline yet", "ok"))
    return (f'<label class="row src" data-key="{e(s["key"].lower())}"><input type="checkbox" name="source" value="{e(s["key"])}"'
            f' data-suggest="{e(s["suggest"])}"{" checked" if s["key"] in picked else ""}>'
            f'<div class="grow"><div class="ttl mono">{e(s["key"])}</div><div class="sub">{e(_src_sub(s))}</div></div>'
            f'<div class="end">{used}</div></label>')


def new_pipeline(paths, jobs, form: dict | None = None, errors: list | None = None) -> str:
    """D21: choose sources, describe the table, review and generate. Posts the form /generate has
    always taken (source, pipeline_id, prompt); the generation job itself is unchanged."""
    from ..catalog import build_catalog
    w = M.world(paths)
    cfg = jobs.cfg
    catalog = build_catalog(cfg.data_root, paths.manifests, cfg.restricted_files)
    form = form or {}
    picked = set(form.get("source") or [])
    pid, prompt = (form.get("pipeline_id") or [""])[0], (form.get("prompt") or [""])[0]
    name = (form.get("name") or [""])[0]
    active = jobs.active()
    unc = [x for x in catalog if not x["covered_by"]]
    cov = [x for x in catalog if x["covered_by"]]
    first = 3

    def group(title, items, open_):
        if not items:
            return ""
        shown = "".join(_src_row(s, picked) for s in items[:first])
        rest = "".join(_src_row(s, picked) for s in items[first:])
        more = (f'<details class="grp-more"><summary class="loadmore">Show {len(items) - first} more</summary>{rest}</details>'
                if rest else "")
        return (f'<details class="grp"{" open" if open_ else ""}><summary><span class="t">{e(title)}</span> '
                f'<span class="faint">{len(items)}</span></summary><div class="rows">{shown}</div>{more}</details>')

    note = ("Every source in this workspace already has a pipeline. A new pipeline may read a source that is already "
            "in use; the existing pipeline is left untouched." if not unc else
            "A new pipeline may also read a source that is already in use; the existing pipeline is left untouched.")
    store = w.ws.storage.label if hasattr(w.ws, "storage") else "the warehouse"
    warn = ""
    if active:
        warn = K.note(K.Raw(f'A generation job is running for <b>{e(active["pipeline_id"])}</b>: '
                            f'<a href="/jobs/{e(active["job_id"])}">watch it</a>. Only one runs at a time.'), "warn")
    if (form.get("from") or [""])[0] == "assistant":
        warn += K.note("Filled in through the assistant. Check it, then press Generate pipeline: nothing is built until you do.", "acc")
    if errors:
        warn += K.note(K.Raw("<b>Not started:</b> " + " ".join(e(str(x)) for x in errors)), "bad")
    steps = ('<div class="steps" data-steps style="margin-bottom:16px"><span class="step on" data-step="1"><span class="no">1</span>Choose sources</span>'
             '<span class="ln"></span><span class="step" data-step="2"><span class="no">2</span>Describe it</span>'
             '<span class="ln"></span><span class="step" data-step="3"><span class="no">3</span>Review and generate</span></div>')
    body = (K.head("New pipeline", "Pick the sources, say what the table should contain, and the generation agent builds and tries it.")
            + warn + steps
            + '<form method="post" action="/generate" data-newpipe class="vstack" style="gap:16px">'
            + K.card("1 · Sources", '<div class="bd vstack" style="gap:10px">'
                     + K.search("srcq", "", "Find a source").replace("<input", '<input data-srcfind form="none"', 1)
                     + K.note(note) + "</div>"
                     + (group("Not used yet", unc, True) + group("Sources already in use", cov, not unc)
                        if catalog else K.empty("No source found", f"Nothing under {cfg.data_root}. Set data_root in workspace.yaml.")),
                     right='<span class="chip acc" data-picked>0 selected</span>')
            + K.card("2 · Describe it", '<div class="bd vstack" style="gap:14px;max-width:720px">'
                     f'<label class="lbl">Name<input class="in" type="text" name="name" value="{e(name)}" data-name '
                     'placeholder="e.g. Sales by product" autocomplete="off"></label>'
                     '<div class="faint" style="font-size:12.5px;margin-top:-8px">Id <input class="in mono" type="text" '
                     f'name="pipeline_id" required pattern="[a-z][a-z0-9_]{{1,47}}" maxlength="48" value="{e(pid)}" data-pid '
                     'style="width:240px;display:inline-block;padding:4px 8px" aria-label="Pipeline id"> becomes the folder, the DAG and the contract. '
                     'Existing pipelines are never overwritten.</div>'
                     f'<label class="lbl">What should the table contain?<textarea class="ta" name="prompt" required maxlength="4000" rows="4" '
                     'placeholder="e.g. One row per product per day: units ordered and order value, with the product name." '
                     f'data-prompt>{e(prompt)}</textarea></label></div>')
            + K.card("3 · Review and generate", '<div class="bd">' + K.kv([
                ("Reads", K.Raw('<span class="mono" data-rv="src">choose at least one source</span>')),
                ("Builds", K.Raw('dbt models: raw → cleaned → <span class="mono" data-rv="pid">the new table</span>, with their tests')),
                ("Storage", f"{store} · tried in the test area first; the live table is created only if every model builds and every test passes"),
                ("Schedule", "Runs when its sources bring something new")]) + "</div>"
                + '<div class="ft" style="display:flex;align-items:center;gap:10px;flex-wrap:wrap">'
                  '<span style="flex:1 1 260px">Runs the generation agent on your Claude subscription. Usually 5 to 15 minutes.</span>'
                  '<a class="btn ghost" href="/pipelines">Cancel</a>'
                  f'<button class="btn primary" type="submit"{" disabled" if active else ""}>{K.icon("arrow")}Generate pipeline</button></div>')
            + "</form>")
    eng = True
    return K.shell("New pipeline", "pipelines", body, eng, K.Ctx.of(w, "/new", None),
                   crumb=[("Pipelines", "/pipelines")])
