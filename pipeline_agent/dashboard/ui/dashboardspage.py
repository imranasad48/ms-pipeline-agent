"""Dashboards (brief X3, stage 3): the everyday view's list, "Ask for a dashboard", and the draft
review page. Charts are DRAWN in Grafana only: this page shows what each chart is, how it was
checked and its first rows as a small table, never a chart of business data.

    /dashboards                 the list (or what a dashboard is, and "Ask for a dashboard")
    /dashboards/ask[?change=id] one text box, with questions drawn from this workspace's tables
    /dashboards/<id>            a draft to review (Accept, Discard) or a live dashboard (Open in
                                Grafana, Change, Remove)
"""
from __future__ import annotations

from html import escape as e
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
                 "avg": "the average", "min": "the smallest", "max": "the largest", "share": "the share of rows"}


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
            f'<div class="ttl" style="font-weight:600">A dashboard is ready for you to look at</div>'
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
    return bool(said) and said[0].get("value") == "Skipped for now"          # newest first


# ------------------------------------------------------------------ the list
def render(w: M.World, eng: bool, flash: str = "", err: bool = False, runtime=None) -> str:
    docs = D.all_(w.root)
    names = _names(w)
    busy = AG.drafting(w.root)
    g = GF.state_cached(w.ws)
    rows = []
    if busy:
        rows.append(f'<div class="row dash busy" data-drafting><div class="grow"><div class="ttl">Being drafted</div>'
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
            + failed + body_list + where)
    return K.shell("Dashboards", "dashboards", body, eng, K.Ctx.of(w, "/dashboards", runtime), flash=flash,
                   flash_error=err, refresh=bool(busy))


# ------------------------------------------------------------------ ask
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
        sugg = AG.suggestions(DC.build(w, SW.live(w.ws)))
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
               'Questions drawn from your tables:</div><div style="display:flex;flex-wrap:wrap;gap:6px">'
               + "".join(f'<a class="chip btnlike" href="/dashboards/ask?q={quote(s)}">{e(s)}</a>' for s in sugg)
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
def _chart_card(w: M.World, ch: dict, names: dict, eng: bool) -> str:
    ck = ch.get("checks") or {}
    m = ch.get("measure") or {}
    reads = [names.get(t) or t for t in [ch.get("table"), *(ch.get("joins") or [])]]
    ticks = "".join(f'<li class="{"ok" if r["passed"] else "bad"}">{K.icon("ok" if r["passed"] else "x")}'
                    f'<span>{e(r["said"])}</span>' + (f' <span class="faint">({e(r["detail"])})</span>' if r.get("detail") else "")
                    + "</li>" for r in ck.get("results") or [])
    cols = ck.get("columns") or []
    labels = {"group": "Group", "value": "Value"}
    rows = [[_cell(v) for v in r] for r in (ck.get("first_rows") or [])]
    first = K.table([labels.get(c, c) for c in cols], rows, "No rows.") if rows else K.empty("No rows.")
    more = f'<p class="faint" style="font-size:13px">The first {len(rows)} of {ck.get("rows")} rows.</p>' if \
        (ck.get("rows") or 0) > len(rows) else ""
    sql = ('<details class="eng-q"><summary>For engineers: the query</summary>'
           f'<pre class="code">{e(ck.get("sql") or "")}</pre>'
           + (f'<p class="faint" style="font-size:13px">Values: {e(", ".join(f"{n} = {v!r}" for n, v in ck.get("params") or []))}</p>'
              if ck.get("params") else "")
           + (f'<p class="faint" style="font-size:13px">Scanned {ck.get("bytes_scanned", 0) / 1e6:,.2f} MB.</p>'
              if ck.get("bytes_scanned") else "")
           + "</details>")
    return (f'<section class="card chartdef" data-chart="{e(ch.get("id") or "")}"><div class="hd"><h2>{e(ch.get("title") or "")}</h2>'
            f'<span class="sp"></span>{K.chip(KIND_WORDS.get(ch.get("kind"), ""))}</div><div class="bd vstack" style="gap:10px">'
            f'<p>{e(ch.get("sentence") or "")}</p>'
            f'<p class="faint" style="font-size:13px">Shows {e(MEASURE_WORDS.get(m.get("kind"), ""))} · reads {e(", ".join(reads))}</p>'
            f'<ul class="ticks">{ticks}</ul>{first}{more}{sql}</div></section>')


def _cell(v) -> str:
    if isinstance(v, float):
        return f"{v:,.2f}"
    if isinstance(v, int):
        return f"{v:,}"
    return "" if v is None else str(v)


def render_one(w: M.World, did: str, eng: bool, flash: str = "", err: bool = False, runtime=None) -> str | None:
    try:
        doc = D.load(w.root, did)
    except D.DefinitionError:
        doc = None
    if doc is None or doc.get("status") not in D.STATES:
        return None
    names = _names(w)
    live = doc.get("status") == "live"
    charts = "".join(_chart_card(w, c, names, eng) for c in doc.get("charts") or [])
    dropped = doc.get("dropped") or []
    drop = ""
    if dropped:
        drop = K.card("Left out", K.rows([K.row(d["chart"].get("title") or "A chart", "Why: " + str(d.get("reason") or ""),
                                                K.status("Did not pass", "mut")) for d in dropped]),
                      right=K.chip(W.count(len(dropped), "chart")), hid="dropped")
    base = D.load(w.root, doc["replaces"]) if doc.get("replaces") else None
    if live:
        acts = (f'<a class="btn primary" href="{e(grafana_link(w, did))}" target="_blank" rel="noopener">Open in Grafana</a>'
                f'<a class="btn ghost" href="/dashboards/ask?change={quote(did)}">Change</a>'
                f'<form method="post" action="/dashboards/{quote(did)}/remove" class="inl"><button class="btn ghost" '
                f'type="submit" data-confirm="Remove {e(doc.get("title") or "")}? It leaves Grafana; copies you saved there '
                f'yourself stay.">Remove</button></form>')
        intro = (f"Live in Grafana since {K.when(doc.get('changed_at') or doc.get('accepted_at'), w.now)}, accepted by "
                 f"{_who(doc.get('changed_by') or doc.get('accepted_by'))}.")
    else:
        acts = (f'<form method="post" action="/dashboards/{quote(did)}/accept" class="inl"><button class="btn primary" '
                f'type="submit">Accept</button></form>'
                f'<form method="post" action="/dashboards/{quote(did)}/discard" class="inl"><button class="btn ghost" '
                f'type="submit" data-confirm="Discard this draft?">Discard</button></form>')
        intro = (f"Drafted {K.when(doc.get('made_at'), w.now)} from what {_who(doc.get('made_by'))} asked: "
                 f"“{doc.get('request') or ''}”. " + (f"It changes “{base.get('title')}”: the live dashboard stays as it is until "
                                                         "you accept. " if base else "")
                 + "Nothing appears in Grafana until you accept it.")
    summary = K.card("", f'<div class="bd vstack" style="gap:10px"><p>{e(doc.get("sentence") or "")}</p>'
                     f'<p class="faint" style="font-size:13px">{e(intro)}</p>'
                     f'<p class="faint" style="font-size:13px">Every chart below passed {len(CK.CHECKS)} fixed checks. '
                     "The charts are drawn in Grafana; here you see what each one shows and its first rows.</p>"
                     f'<div class="acts" style="display:flex;gap:8px;flex-wrap:wrap">{acts}</div></div>', hid="decide")
    body = (K.head(doc.get("title") or "Dashboard", "", state_chip(doc)) + summary
            + f'<div class="vstack" style="gap:16px" id="charts">{charts}</div>' + drop)
    return K.shell(doc.get("title") or "Dashboard", "dashboards", body, eng, K.Ctx.of(w, f"/dashboards/{quote(did)}", runtime),
                   crumb=[("Dashboards", "/dashboards")], flash=flash, flash_error=err)
