"""Dashboards (brief X3, stage 3): the everyday view's list, "Ask for a dashboard", and the draft
review page. Charts are DRAWN in Grafana only: this page shows what each chart is, how it was
checked and its first rows as a small table, never a chart of business data.

    /dashboards                 the list (or what a dashboard is, and "Ask for a dashboard")
    /dashboards/ask[?change=id] one text box, with questions drawn from this workspace's tables
    /dashboards/<id>            a draft to review (Accept, Discard) or a live dashboard (Open in
                                Grafana, Change, Remove)
"""
from __future__ import annotations

import json
from html import escape as e
from pathlib import Path
from urllib.parse import quote

from ...dashboards import agent as AG
from ...dashboards import checks as CK
from ...dashboards import definition as D
from ...dashboards import grafana as GF
from . import kit as K
from . import model as M
from . import words as W

KIND_WORDS = {"number": "A single number", "line": "A line over time", "bars": "Bars", "table": "A table"}
MEASURE_WORDS = {"count": "how many rows", "count_distinct": "how many different values", "sum": "the total",
                 "avg": "the average", "median": "the middle value", "min": "the smallest", "max": "the largest", "share": "the share of rows"}


def _who(x: str) -> str:
    return str(x or "").strip() or "someone"


def _tables_of(doc: dict, names: dict) -> list:
    seen = []
    for c in doc.get("charts") or []:
        for t in [c.get("table"), *(c.get("joins") or [])]:
            n = names.get(t) or t
            if n and n not in seen:
                seen.append(n)
    return seen


def _names(w: M.World) -> dict:
    return {t["table"]: t["name"] for t in w.tables}


def grafana_link(w: M.World, did: str) -> str:
    return f"{GF.url(w.ws)}/d/{quote(did[:40])}"


def state_chip(doc: dict) -> str:
    if doc.get("status") == "live":
        return K.status("Live", "ok")
    return K.status("Draft · waiting for you", "acc")


def waiting(root) -> list:
    """Drafts waiting for a person (low priority: never amber)."""
    return [d for d in D.all_(root) if d.get("status") == "draft"]


def low_row(doc: dict) -> str:
    """A waiting draft on Home's "Needs you" card: low priority."""
    return (f'<div class="need low" data-low="{e(doc["id"])}"><span class="bar"></span><div class="grow">'
            f'<div class="ttl" style="font-weight:600">A dashboard is ready for you to review</div>'
            f'<div class="muted" style="font-size:13.5px">{e(doc.get("title") or "")}: '
            f'{W.count(len(doc.get("charts") or []), "chart")}. Nothing appears in Grafana until you accept it.</div></div>'
            f'<div class="acts">{K.status("Low priority", "mut")}'
            f'<a class="btn sm ghost" href="/dashboards/{quote(doc["id"])}">Review it</a></div></div>')


def drafting_row(w: M.World) -> str:
    """A dashboard being drafted, on Home (not waiting for the person)."""
    busy = AG.drafting(w.root)
    if not busy:
        return ""
    first = busy.get("origin") == "setup"
    if busy.get("revises"):
        return (f'<div class="need working" data-drafting><span class="bar"></span><div class="grow">'
                f'<div class="ttl" style="font-weight:600">A dashboard draft is being changed</div>'
                f'<div class="muted" style="font-size:13.5px">As asked: “{e(busy.get("request") or "")}”. The new version is '
                f'shown on its page when it is ready.</div></div><div class="acts">{K.status("Being revised", "mut")}'
                f'<a class="btn sm ghost" href="/dashboards/{quote(busy["revises"])}">Open it</a></div></div>')
    return (f'<div class="need working" data-drafting><span class="bar"></span><div class="grow">'
            f'<div class="ttl" style="font-weight:600">{"Your first dashboard is being drafted" if first else "A dashboard is being drafted"}</div>'
            f'<div class="muted" style="font-size:13.5px">From what {"you said you want to see" if first else "was asked"}: '
            f'“{e(busy.get("request") or "")}”. It is shown to you here when it is ready; nothing appears in Grafana '
            f'until you accept it.</div></div><div class="acts">{K.status("Being drafted", "mut")}'
            f'<a class="btn sm ghost" href="/dashboards">Dashboards</a></div></div>')


def skipped_in_setup(root) -> bool:
    """Did the person choose "Skip for now" for what they want to see, in the setup conversation?"""
    try:
        from ...setup import session as SS
        said = [h for h in SS.history(root) if h.get("what") == "What you want to see from this data"]
    except Exception:                                                  # noqa: BLE001
        return False
    return bool(said) and str(said[0].get("value") or "").startswith("Skipped for now")     # newest first


# ------------------------------------------------------------------ the list
def render(w: M.World, eng: bool, flash: str = "", err: bool = False, runtime=None, query: dict | None = None) -> str:
    query = query or {}
    tab = (query.get("tab") or ["list"])[0] if eng else "list"
    if eng and tab == "service":
        from . import engineer as E
        g = GF.state_cached(w.ws)
        body = (K.head("Dashboards", "Grafana, its data source and what each chart runs.")
                + f'<section class="card">{_eng_tabs("service")}'
                + K.kv([("Grafana", K.Raw(f'<a href="{e(g["url"])}" target="_blank" rel="noopener">{e(g["url"])}</a> · '
                                          + ("answering" if g["up"] else "not answering"))),
                        ("Data source", f"{GF.PLUGIN} {GF.PLUGIN_VERSION} · uid {GF.DATASOURCE_UID} · reads "
                                        f"http://host.docker.internal:{w.ws.dashboard_port}/reporting/…"),
                        ("Folder", GF.FOLDER)]).replace('<dl class="kv">', '<dl class="kv" style="padding:12px 16px">', 1)
                + E.dashboards_tab(w) + "</section>")
        return K.shell("Dashboards", "dashboards", body, eng, K.Ctx.of(w, "/dashboards?tab=service", runtime), flash=flash,
                       flash_error=err)
    docs = D.all_(w.root)
    names = _names(w)
    busy = AG.drafting(w.root)
    g = GF.state_cached(w.ws)
    rows = []
    if busy:
        rows.append(f'<div class="row dash busy" data-drafting><div class="grow"><div class="ttl">{"Being revised" if busy.get("revises") else "Being drafted"}</div>'
                    f'<div class="sub">“{e(busy.get("request") or "")}” · asked {e(K.when(busy.get("started_at"), w.now))} by '
                    f'{e(_who(busy.get("who")))}. This takes a few minutes; this page shows it when it is ready.</div></div>'
                    f'<div class="end">{K.status("Working", "acc")}</div></div>')
    for d in docs:
        live = d.get("status") == "live"
        reads = _tables_of(d, names)
        when = d.get("changed_at") or d.get("accepted_at") if live else d.get("made_at")
        by = (d.get("changed_by") or d.get("accepted_by")) if live else d.get("made_by")
        what = ("changed" if d.get("changed_at") else "accepted") if live else "drafted"
        acts = []
        if live:
            acts.append(f'<a class="btn sm" href="{e(grafana_link(w, d["id"]))}" target="_blank" rel="noopener">Open in Grafana</a>')
            acts.append(f'<a class="btn sm ghost" href="/dashboards/ask?change={quote(d["id"])}">Change</a>')
            acts.append(f'<form method="post" action="/dashboards/{quote(d["id"])}/remove" class="inl">'
                        f'<button class="btn sm ghost" type="submit" data-confirm="Remove {e(d.get("title") or "")}? '
                        f'It leaves Grafana; copies you saved there yourself stay.">Remove</button></form>')
        else:
            acts.append(f'<a class="btn sm primary" href="/dashboards/{quote(d["id"])}">Review</a>')
            if d.get("replaces"):
                acts.append('<span class="faint" style="font-size:13px">a change of a live dashboard</span>')
        rows.append(f'<div class="row dash" data-dashboard="{e(d["id"])}"><div class="grow">'
                    f'<div class="ttl"><a href="/dashboards/{quote(d["id"])}">{e(d.get("title") or "")}</a></div>'
                    f'<div class="sub">{e(d.get("sentence") or "")}</div>'
                    f'<div class="sub faint">{W.count(len(d.get("charts") or []), "chart")} · reads {e(", ".join(reads) or "no table")} · '
                    f'{what} {e(K.when(when, w.now))} by {e(_who(by))}</div></div>'
                    f'<div class="end">{state_chip(d)}<div class="acts">{"".join(acts)}</div></div></div>')
    ask = '<a class="btn primary" href="/dashboards/ask">Ask for a dashboard</a>'
    if not docs and not busy:
        body_list = K.card("Dashboards", '<div class="bd prose" data-empty>'
                           '<p><b>A dashboard is a page of charts about your data</b>, kept up to date as new data '
                           'arrives. You say in your own words what you want to see; the system picks the charts from '
                           'your tables, checks every number, and shows you a draft. Nothing is shown in Grafana until '
                           'you accept it.</p>'
                           + ("<p>When you set up this workspace you chose to skip this. Ask for a dashboard whenever "
                              "you like: say what you want to see, and the system drafts it for you.</p>"
                              if skipped_in_setup(w.root) else "")
                           + f'<p>{ask}</p></div>', hid="dashboards")
    else:
        body_list = K.card("Dashboards", f'<div class="rows">{"".join(rows)}</div>', right=ask, hid="dashboards")
    where = K.card("Where you see them", '<div class="bd prose">'
                   + (f'<p>Accepted dashboards are in Grafana, in the folder “{e(GF.FOLDER)}”: '
                      f'<a href="{e(g["url"])}" target="_blank" rel="noopener">Open Grafana</a>. '
                      if g["up"] else
                      f'<p>Grafana is not running now; it starts with the rest of the system. ')
                   + "Grafana has no sign-in: anyone who can use this computer can open it.</p>"
                   "<p>If you change a dashboard inside Grafana, keep your version with “Save as”: the system never "
                   "touches your copy. The system's own dashboards change only when you accept a change here.</p></div>",
                   hid="where")
    last = next((r for r in D.read_record(w.root, 50) if r.get("kind") in ("draft_failed", "agent_run")), None)
    failed = ""
    if last and last.get("kind") == "draft_failed" and not busy:
        failed = K.note(f"The last request (“{last.get('request')}”) did not give a dashboard: {last.get('why')}", "warn")
    body = (K.head("Dashboards", "Pages of charts about your data, in Grafana. You ask; the system drafts; you decide.")
            + (_eng_tabs("list") if eng else "") + failed + body_list + where)
    return K.shell("Dashboards", "dashboards", body, eng, K.Ctx.of(w, "/dashboards", runtime), flash=flash,
                   flash_error=err, refresh=True)


def _eng_tabs(on: str) -> str:
    """The engineer view's two tabs of Dashboards: the list (the same as the everyday one) and Service."""
    return K.tabs([("Dashboards", "/dashboards", on == "list", "", ""), ("Service", "/dashboards?tab=service", on == "service", "", "")])


# ------------------------------------------------------------------ ask
def _own_questions(w: M.World, cat: dict) -> list:
    """The questions the setup drew from what the person said they want to know, each one checked against
    tables and columns then: those whose table and columns are there now."""
    try:
        plan = json.loads((Path(w.root) / "state" / "setup" / "session.json").read_text()).get("plan") or {}
    except (OSError, ValueError):
        return []
    have = {k: set(v.get("columns") or {}) for k, v in (cat.get("tables") or {}).items()}
    return [str(q["question"]) for q in plan.get("questions") or [] if isinstance(q, dict) and q.get("question")
            and q.get("table") in have and set(q.get("columns") or []) <= have[q["table"]]][:6]


def render_ask(w: M.World, eng: bool, query: dict, flash: str = "", err: bool = False, runtime=None) -> str:
    from ...dashboards import catalog as DC
    from ...runtime.storage import workspace as SW
    change = (query.get("change") or [""])[0]
    base = D.load(w.root, change) if change else None
    if change and (base is None or base.get("status") != "live"):
        return K.shell("Ask for a dashboard", "dashboards", K.head("Ask for a dashboard") +
                       K.note("There is no live dashboard to change at this address.", "warn"), eng,
                       K.Ctx.of(w, "/dashboards/ask", runtime), crumb=[("Dashboards", "/dashboards")])
    filled = (query.get("q") or [""])[0][:600]
    try:
        cat = DC.for_world(w, lambda: SW.live(w.ws))[1]                     # kept until the records change
        own = _own_questions(w, cat)                                       # what the person said they want to know
        sugg = [*own, *(AG.suggestions(cat) if len(own) < 3 else [])]
    except Exception:                                                  # noqa: BLE001
        sugg = []
    busy = AG.drafting(w.root)
    form = ('<form method="post" action="/dashboards/ask" class="vstack" style="gap:12px" id="ask">'
            + K.hidden({"change": change} if change else {})
            + '<label class="lbl" for="dash-q">' + ("What should change?" if base else "What do you want to see?") + "</label>"
            f'<textarea class="ta" id="dash-q" name="q" rows="3" maxlength="600" required '
            f'placeholder="{"e.g. add the late deliveries by region" if base else "e.g. how are sales going, week by week?"}">'
            f'{e(filled)}</textarea>'
            '<div style="display:flex;gap:8px;flex-wrap:wrap"><button class="btn primary" type="submit"'
            + (" disabled" if busy else "") + ">" + ("Draft the change" if base else "Draft a dashboard") + "</button>"
            '<a class="btn ghost" href="/dashboards">Cancel</a></div></form>')
    sug = ""
    if sugg and not base:
        sug = ('<div class="sugg" id="suggested"><div class="faint" style="font-size:13px;margin-bottom:6px">'
               'Questions drawn from your tables:</div><div class="qs">'
               + "".join(f'<a href="/dashboards/ask?q={quote(s)}">{e(s)}</a>' for s in sugg)
               + "</div></div>")
    intro = ("Say in your own words what you want to see. The system picks charts from your tables, checks every "
             "number, and shows you a draft in a few minutes. Nothing appears in Grafana until you accept it.")
    if base:
        intro = (f"You are changing “{base.get('title')}”. Say what should be different. The change is drafted and "
                 "shown to you; the live dashboard stays as it is until you accept the change.")
    note = K.note("A dashboard is being drafted now. You can ask again when it is ready.", "") if busy else ""
    body = (K.head("Ask for a dashboard" if not base else "Change a dashboard", intro)
            + note + K.card("", f'<div class="bd vstack" style="gap:14px;max-width:720px">{form}{sug}</div>', hid="ask-card"))
    return K.shell("Ask for a dashboard", "dashboards", body, eng, K.Ctx.of(w, "/dashboards/ask", runtime),
                   crumb=[("Dashboards", "/dashboards")], flash=flash, flash_error=err)


# ------------------------------------------------------------------ one dashboard
# what each check means when a chart fails it, in plain words (the engineer's detail goes in the fold)
FAILED_WORDS = {
    "valid": "it asks for a table or column that is not there, or uses one in a way that does not fit",
    "scan": "it would read too much data",
    "runs": f"its question did not give between 1 and {CK.ROW_LIMIT} rows",
    "filled": "the column it measures is empty",
    "reconciles": "its numbers did not add up",
}


def _failed_check(ch: dict) -> str:
    """The id of the first check a chart failed ("" when not recorded)."""
    for r in (ch.get("checks") or {}).get("results") or []:
        if not r.get("passed"):
            return r.get("id") or ""
    return ""


def checks_card(doc: dict) -> str:
    """The five checks, ONCE for the whole dashboard: each with how many charts passed it, and the
    charts that were left out with the check they failed."""
    kept = [c for c in doc.get("charts") or []]
    dropped = [d for d in doc.get("dropped") or [] if isinstance(d, dict)]
    lines = []
    for cid, said in CK.CHECKS:
        put = passed = 0
        for ch in kept + [d.get("chart") or {} for d in dropped]:
            res = {r.get("id"): r for r in (ch.get("checks") or {}).get("results") or []}
            if cid in res:
                put += 1
                passed += 1 if res[cid].get("passed") else 0
            elif ch in kept:                            # an older draft without its results: it passed them all
                put += 1
                passed += 1
        ok = put == passed
        lines.append(f'<li class="{"ok" if ok else "bad"}" data-check="{cid}">{K.icon("ok" if ok else "x")}<span>{e(said)}</span> '
                     f'<span class="faint">· {passed:,} of {W.count(put, "chart")} passed</span></li>')
    out = f'<ul class="ticks">{"".join(lines)}</ul>'
    if dropped:
        left = []
        for d in dropped:
            ch = d.get("chart") or {}
            fc = _failed_check(ch)
            why = FAILED_WORDS.get(fc) or "it did not pass one of the checks"
            said = dict(CK.CHECKS).get(fc, "")
            left.append(f'<div class="row"><div class="grow"><div class="ttl">{e(ch.get("title") or "A chart")}</div>'
                        f'<div class="sub">Left out: {e(why)}.</div>'
                        f'<details class="eng-q"><summary>For engineers</summary><p class="faint" style="font-size:13px">'
                        + (f"Failed: {e(said)}. " if said else "") + f'{e(str(d.get("reason") or ""))}</p></details></div>'
                        f'<div class="end">{K.status("Did not pass", "mut")}</div></div>')
        out += ('<p class="faint" style="font-size:13px;margin-top:10px">Left out of this dashboard:</p>'
                f'<div class="rows" id="dropped">{"".join(left)}</div>')
    return (f'<section class="card chartdef checks-all" id="checks"><div class="hd"><h2>Checks</h2><span class="sp"></span>'
            f'{K.chip(W.count(len(kept), "chart") + " shown")}</div><div class="bd vstack" style="gap:10px">'
            f'<p class="faint" style="font-size:13px">Every chart is put to the same {len(CK.CHECKS)} fixed checks before you '
            'see it. A chart that fails one is left out, never drawn.</p>' + out + "</div></section>")


def _chart_card(w: M.World, doc: dict, ch: dict, names: dict, eng: bool, catalog: dict | None = None) -> str:
    from ...dashboards import fmt as F
    ck = ch.get("checks") or {}
    m = ch.get("measure") or {}
    reads = [names.get(t) or t for t in [ch.get("table"), *(ch.get("joins") or [])]]
    results = ck.get("results") or []
    n_ok = sum(1 for r in results if r.get("passed")) if results else len(CK.CHECKS)
    ticks = "".join(f'<li class="{"ok" if r["passed"] else "bad"}">{K.icon("ok" if r["passed"] else "x")}'
                    f'<span>{e(r["said"])}</span>' + (f' <span class="faint">({e(r["detail"])})</span>' if r.get("detail") else "")
                    + "</li>" for r in results)
    cols = ck.get("columns") or []
    g_head, m_head = F.headings(ch, catalog or _catalog_of(w))
    labels = {"group": g_head or "Group", "value": m_head}
    rows = [[F.number(v, m.get("kind")) if c == "value" else _cell(F.category(v)) for c, v in zip(cols, r)]
            for r in (ck.get("first_rows") or [])]
    right = tuple(i for i, c in enumerate(cols) if c == "value")
    first = K.table([labels.get(c, c) for c in cols], rows, "No rows.", right=right) if rows else K.empty("No rows.")
    total_rows = int(ck.get("rows") or 0)
    more = f'<p class="faint" style="font-size:13px">The first {len(rows):,} of {W.count(total_rows, "row")}.</p>' if \
        total_rows > len(rows) else ""
    eng_rows = ""
    if eng:
        from ...dashboards import serve as DS
        cached = next((c for c in DS.cache_state(w.root) if c["dashboard"] == doc.get("id") and c["chart"] == ch.get("id")), None)
        eng_rows = K.kv([("Rows returned", f"{total_rows:,}"),
                         ("Bytes from the dry run", f"{int(ck.get('bytes_scanned') or 0):,}" if ck.get("bytes_scanned") else
                          "0 (a local file: nothing is billed)"),
                         ("Cache", (f"rows kept since {K.when(cached['at'], w.now)} ({W.count(cached['rows'], 'row')}), until "
                                    "the next load of its tables") if cached else "nothing kept yet"),
                         ("Reporting endpoint", f"/reporting/dashboards/{doc.get('id')}/charts/{ch.get('id')}"),
                         ("Grafana uid", str(doc.get("id") or "")[:40] + (f" · panel “{ch.get('title')}”" if doc.get("status") == "live"
                                                                          else " (not in Grafana until accepted)"))])
    fold = (f'<details class="eng-q"{" open" if eng else ""}><summary>For engineers: the query and its checks</summary>'
            f'<ul class="ticks" style="margin-top:8px">{ticks}</ul>'
            f'<pre class="code" data-readonly>{e(ck.get("sql") or "")}</pre>'
            + (f'<p class="faint" style="font-size:13px">Values: {e(", ".join(f"{n} = {v!r}" for n, v in ck.get("params") or []))}</p>'
               if ck.get("params") else "")
            + eng_rows + "</details>")
    wrong = ((AG.state(w.root).get(doc.get("id")) or {}).get(ch.get("id")) if doc.get("status") == "live" else None)
    if wrong:
        return (f'<section class="card chartdef" data-chart="{e(ch.get("id") or "")}" data-not-right><div class="hd"><h2>{e(ch.get("title") or "")}</h2>'
                f'<span class="sp"></span>{K.chip("Not shown", "warn")}</div><div class="bd vstack" style="gap:10px"><p>{e(ch.get("sentence") or "")}</p>'
                + K.note(f"Not shown since {K.when(wrong.get('since'), w.now)}: its figures are not right with the data of now. {wrong.get('why') or ''}", "warn")
                + f'<p><a class="btn" href="/dashboards/ask?change={quote(str(doc.get("id")))}&q={quote("Draw “" + str(ch.get("title") or "") + "” so that it is right")}">'
                f'Ask for a change</a></p>{fold}</div></section>')
    tag = K.chip(f"Passed {n_ok} of {len(CK.CHECKS)}", "ok" if n_ok == len(CK.CHECKS) else "warn")
    return (f'<section class="card chartdef" data-chart="{e(ch.get("id") or "")}"><div class="hd"><h2>{e(ch.get("title") or "")}</h2>'
            f'<span class="sp"></span>{K.chip(KIND_WORDS.get(ch.get("kind"), ""))}{tag}</div><div class="bd vstack" style="gap:10px">'
            f'<p>{e(ch.get("sentence") or "")}</p>'
            + (f'<p data-cut>It shows only {e(F.cut(ch))}.</p>' if F.cut(ch) else "") +
            f'<p class="faint" style="font-size:13px">Shows {e(MEASURE_WORDS.get(m.get("kind"), ""))} · reads {e(", ".join(reads))}</p>'
            f'{first}{more}'
            + (f'<p class="faint" style="font-size:13px" data-left-out>{e(ck["left_out"])}</p>' if ck.get("left_out") else "")
            + f'{fold}</div></section>')


def chart_lines(doc: dict) -> str:
    """One line per chart: its title, what it is, whether it is cut at its limit, and its check status."""
    from ...dashboards import fmt as F
    rows = []
    for ch in doc.get("charts") or []:
        res = (ch.get("checks") or {}).get("results") or []
        ok = sum(1 for r in res if r.get("passed")) if res else len(CK.CHECKS)
        cut = F.cut(ch)
        rows.append(f'<div class="row" data-line="{e(ch.get("id") or "")}"><div class="grow"><span class="ttl">{e(ch.get("title") or "")}</span> '
                    f'<span class="sub">{e(KIND_WORDS.get(ch.get("kind"), ""))}'
                    + (f' · shows only {e(cut)}' if cut else "") + "</span></div>"
                    f'<div class="end">{K.status("All checks passed" if ok == len(CK.CHECKS) else f"Passed {ok} of {len(CK.CHECKS)} checks", "ok" if ok == len(CK.CHECKS) else "warn")}</div></div>')
    return K.card("Charts", f'<div class="rows">{"".join(rows)}</div>', right=K.chip(W.count(len(rows), "chart")), hid="lines")


def versions_card(w: M.World, doc: dict) -> str:
    """Every version of a dashboard, the newest first: what was asked, by whom, when."""
    said = [{"at": doc.get("made_at"), "by": doc.get("made_by"), "request": doc.get("request")}]
    said += [r for r in list(doc.get("revisions") or []) + list(doc.get("history") or []) if isinstance(r, dict)]
    said = [said[0]] + sorted(said[1:], key=lambda r: str(r.get("at") or ""))
    rows = "".join(f'<div class="row" data-v="{n}"><div class="grow"><div class="ttl">Version {n}{" · in use" if n == len(said) else ""}</div>'
                   f'<div class="sub">{"Asked" if n == 1 else "Changed because"}: “{e(r.get("request") or "")}”</div></div>'
                   f'<div class="end faint" style="font-size:13px">{e(_who(r.get("by")))}, {e(K.when(r.get("at"), w.now))}</div></div>'
                   for n, r in reversed(list(enumerate(said, 1))))
    return K.card("Versions", f'<div class="rows">{rows}</div>', hid="versions")


def _catalog_of(w: M.World) -> dict:
    """The friendly names of tables and columns (for headings), from the pages' own records."""
    try:
        from ...dashboards import catalog as DC
        from ...runtime.storage import workspace as SW
        return DC.for_world(w, lambda: SW.live(w.ws))[1]
    except Exception:                                                  # noqa: BLE001
        return {"tables": {}}


def _cell(v) -> str:
    from ...dashboards import fmt as F
    if isinstance(v, (int, float)) and not isinstance(v, bool):
        return F.number(v)
    return "" if v is None else str(v)


def _last_failed_change(w: M.World, doc: dict) -> dict | None:
    """The newest change asked of this dashboard that gave no new version (shown until the next one)."""
    since = str(doc.get("revised_at") or doc.get("made_at") or "")
    for r in D.read_record(w.root, 100):
        if r.get("dashboard") == doc.get("id") and r.get("kind") in ("draft_failed", "change_asked"):
            if r.get("kind") == "draft_failed" and str(r.get("at") or "") >= since:
                return r
            return None
    return None


def render_one(w: M.World, did: str, eng: bool, flash: str = "", err: bool = False, runtime=None,
               query: dict | None = None) -> str | None:
    try:
        doc = D.load(w.root, did)
    except D.DefinitionError:
        doc = None
    if doc is None or doc.get("status") not in D.STATES:
        return None
    query = query or {}
    names = _names(w)
    live = doc.get("status") == "live"
    cat = _catalog_of(w)
    charts = "".join(_chart_card(w, doc, c, names, eng, cat) for c in doc.get("charts") or [])
    base = D.load(w.root, doc["replaces"]) if doc.get("replaces") else None
    busy = AG.revising(w.root, did) if not live else None
    other = AG.drafting(w.root)
    asking = (query.get("change") or [""])[0] == "1" and not busy
    off = " disabled" if busy else ""
    change_btn = (f'<a class="btn ghost" href="/dashboards/{quote(did)}?change=1#change">Change</a>' if not busy else
                  '<button class="btn ghost" type="button" disabled>Change</button>')
    if live:
        acts = (f'<a class="btn primary" href="{e(grafana_link(w, did))}" target="_blank" rel="noopener">Open in Grafana</a>'
                f'<a class="btn ghost" href="/dashboards/ask?change={quote(did)}">Change</a>' +
                f'<form method="post" action="/dashboards/{quote(did)}/remove" class="inl"><button class="btn ghost" '
                f'type="submit" data-confirm="Remove {e(doc.get("title") or "")}? It leaves Grafana; copies you saved there '
                f'yourself stay.">Remove</button></form>')
        intro = (f"Live in Grafana since {K.when(doc.get('changed_at') or doc.get('accepted_at'), w.now)}, accepted by "
                 f"{_who(doc.get('changed_by') or doc.get('accepted_by'))}.")
    else:
        acts = (f'<form method="post" action="/dashboards/{quote(did)}/accept" class="inl"><button class="btn primary" '
                f'type="submit"{off}>Accept</button></form>' + change_btn +
                f'<form method="post" action="/dashboards/{quote(did)}/discard" class="inl"><button class="btn ghost" '
                f'type="submit" data-confirm="Discard this draft?"{off}>Discard</button></form>')
        intro = (f"Drafted {K.when(doc.get('made_at'), w.now)} from what {_who(doc.get('made_by'))} asked: "
                 f"“{doc.get('request') or ''}”. " + (f"It changes “{base.get('title')}”: the live dashboard stays as it is until "
                                                         "you accept. " if base else "")
                 + "Nothing appears in Grafana until you accept it.")
    version = ""
    revs = doc.get("revisions") or []
    if int(doc.get("version") or 1) > 1 and revs:
        last = revs[-1]
        version = (f'<p data-version="{int(doc["version"])}"><b>Version {int(doc["version"])}</b> · changed because: '
                   f'“{e(last.get("request") or "")}” ({e(_who(last.get("by")))}, {e(K.when(last.get("at"), w.now))})</p>')
    notes = ""
    if busy:
        notes += (f'<div class="note" data-revising>Being revised: “{e(busy.get("request") or "")}”, asked '
                  f'{e(K.when(busy.get("started_at"), w.now))} by {e(_who(busy.get("who")))}. The version below stays as it '
                  'is until the new one is ready; every chart goes through the checks again.</div>')
    failed = _last_failed_change(w, doc) if not busy else None
    if failed:
        notes += K.note(f"The change you asked for (“{failed.get('request') or ''}”) did not give a new version: "
                        f"{W.scrub(failed.get('why') or '')} The version below is unchanged.", "warn")
    box = ""
    if asking:
        busy_other = other and other.get("revises") != did
        box = K.card("What should be different?",
                     f'<form method="post" action="/dashboards/{quote(did)}/change" class="vstack" style="gap:12px;max-width:720px">'
                     f'<textarea class="ta" id="dash-change" name="q" rows="3" maxlength="600" required '
                     f'aria-label="What should be different?" placeholder="e.g. show it per month, and add the average order value">'
                     f'{e((query.get("q") or [""])[0][:600])}</textarea>'
                     + (K.note("Another dashboard is being drafted now. You can send this when it is ready.") if busy_other else "")
                     + '<div style="display:flex;gap:8px;flex-wrap:wrap"><button class="btn primary" type="submit"'
                     + (" disabled" if busy_other else "") + '>Send</button>'
                     f'<a class="btn ghost" href="/dashboards/{quote(did)}">Cancel</a></div>'
                     + ('<p class="faint" style="font-size:13px">The same draft is changed: you see the new version here, '
                        'and its charts go through every check again.</p>' if not live else
                        '<p class="faint" style="font-size:13px">The change is drafted and shown to you; the live '
                        'dashboard stays as it is until you accept it.</p>')
                     + "</form>", pad=True, hid="change")
    waits = next((d for d in waiting(w.root) if d.get("replaces") == did), None) if live else None
    if waits:                                      # a new draft of this one: that is where its rows are judged
        notes += K.note(K.Raw(f'A change of this dashboard is drafted and waits for you: <a href="/dashboards/{quote(waits["id"])}">'
                              'Review it</a>.'), "acc")
    summary = K.card("", f'<div class="bd vstack" style="gap:10px"><p>{e(doc.get("sentence") or "")}</p>{"" if live else version}'
                     f'<p class="faint" style="font-size:13px">{e(intro)}</p>'
                     + ("" if live else "<p class=\"faint\" style=\"font-size:13px\">The charts are drawn in Grafana; here you see what each "
                     "one shows and its first rows.</p>") +
                     f'<div class="acts" style="display:flex;gap:8px;flex-wrap:wrap">{acts}</div></div>', hid="decide")
    chip = K.status("Being revised", "acc") if busy else state_chip(doc)
    eng_rec = engineer_record(w, doc) if eng else ""
    detail = checks_card(doc) + f'<div class="vstack" style="gap:16px" id="charts">{charts}</div>'
    if live:                                       # short: Grafana is where it is read; the rows wait in a fold
        detail = (chart_lines(doc) + versions_card(w, doc)
                  + K.section("The first rows and the checks of each chart", f'<div class="bd vstack" style="gap:16px">{detail}</div>',
                              hid="previews"))
    body = K.head(doc.get("title") or "Dashboard", "", chip) + notes + box + summary + detail + eng_rec
    return K.shell(doc.get("title") or "Dashboard", "dashboards", body, eng, K.Ctx.of(w, f"/dashboards/{quote(did)}", runtime),
                   crumb=[("Dashboards", "/dashboards")], flash=flash, flash_error=err, refresh=True)


def engineer_record(w: M.World, doc: dict) -> str:
    """The dashboard agent's record for this dashboard (the engineer view)."""
    mine = [r for r in D.read_record(w.root, 400)
            if r.get("dashboard") == doc.get("id") or r.get("revises") == doc.get("id")]
    if not mine:
        return ""
    rows = []
    for r in mine[:30]:
        what = {"agent_run": "agent run", "change_asked": "change asked", "draft_failed": "draft failed"}.get(
            r.get("kind"), str(r.get("kind") or "").replace("_", " "))
        bits = []
        if r.get("kind") == "agent_run":
            bits = [f"{r.get('seconds')} s", W.count(int(r.get("tries") or 0), "try", "tries"),
                    W.count(int(r.get("turns") or 0), "turn"), f"{r.get('proposed', 0)} proposed, {r.get('passed', 0)} passed",
                    f"{int(r.get('bytes_scanned') or 0):,} bytes"]
        if r.get("request"):
            bits.append(f"“{r.get('request')}”")
        if r.get("why") or r.get("error"):
            bits.append(str(r.get("why") or r.get("error")))
        rows.append([K.when(r.get("at"), w.now), what, _who(r.get("by")), " · ".join(bits)])
    return K.card("The dashboard agent's record", K.table(["When", "What", "Who", "Detail"], rows), hid="dash-eng")
