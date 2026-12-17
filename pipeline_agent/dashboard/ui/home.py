"""Home: is the data healthy, what is waiting for you, your data, the four health questions, what
the system did, and what happened in the business."""
from __future__ import annotations

from html import escape as e
from urllib.parse import quote

from ... import feed as F
from ... import plain as P
from . import frame as U
from . import model as M
from . import words as W

FEED_SHOWN = 6
BUSINESS_SHOWN = 5


# ------------------------------------------------------------------ the decisions a person has
def need_actions(n: dict, back: str) -> str:
    """The buttons of one thing that waits for a person. Each sends the form the technical pages
    send (same address, same fields), so it does exactly what that does."""
    inc = n.get("incident") or {}
    iid = inc.get("incident_id") or ""
    out = []
    if n.get("proposal"):
        out.append(f'<a class="btn pri" href="/review/{quote(n["proposal"]["proposal_id"])}">Review the fix</a>')
    col = e(P.column_of(inc.get("check_id") or ""))
    for action, case in n.get("choices") or []:
        f = {"incident_id": iid, "action": action}
        if (action, case) == ("load_column", "column"):
            out.append(U.ask("Load it", f"I work out how to add <b>{col}</b> to the table, with the values exactly as "
                             "delivered, and show you the change. Nothing is changed until you approve it.",
                             "/incident-action", f, back, "Yes, work out how to load it", primary=True))
        elif (action, case) == ("ignore_column", "column"):
            out.append(U.ask("Ignore it", f"<b>{col}</b> is written down as known and is not loaded. Your tables stay "
                             "as they are, and you are not asked about it again. Recorded with your name.",
                             "/incident-action", f, back, "Yes, ignore this column"))
        elif (action, case) == ("confirm", "set_aside"):
            out.append(U.ask("These rows are bad", "The rows stay out of the table and are kept for you to look at. "
                             "This is closed. Recorded with your name.", "/incident-action", f, back,
                             "Yes, keep them out", primary=True, note="Why (optional)"))
        elif (action, case) == ("release", "set_aside"):
            out.append(U.ask("These rows are real", "The rule that set them aside is removed again, after it has been "
                             "tried on all the data, and the rows load with the next load. If a check of the table "
                             "rejects them, this is refused and you are told why.", "/incident-action", f, back,
                             "Yes, load these rows", note="Why the values are real (needed)", note_required=True))
        elif (action, case) == ("rebuild_table", "table"):
            out.append(U.ask("Rebuild it from the sources", "The table is loaded again from its sources, so it holds "
                             "exactly what its loads write. Recorded with your name.", "/incident-action", f, back,
                             "Yes, rebuild it", primary=True))
        elif (action, case) == ("meant_table", "table"):
            out.append(U.ask("This was on purpose", "Recorded with your name. The table stays as it is for now; the "
                             "next full load replaces the change with what the sources give.", "/incident-action", f,
                             back, "Yes, it was on purpose", note="What was changed, and why (optional)"))
        elif (action, case) == ("resolve", "sent_back"):
            out.append(U.ask("Close it", "Nothing is changed and this is closed with your name. If the problem comes "
                             "again, it is raised again.", "/incident-action", f, back, "Yes, close it",
                             note="Why (optional)"))
        elif (action, case) == ("treat", "sent_back"):
            out.append(U.ask("Send it back again", "Say again, in other words, what you want. I look at it once more "
                             "and come back with a change for you to approve, or tell you why it cannot be done.",
                             "/feed/treat", {"incident_id": iid}, back, "Send it back with this instruction",
                             note="What you want instead, in your words", note_required=True,
                             note_name="instruction"))
        elif action == "resolve":
            out.append(U.ask("Close it" if case == "reported" else "Nothing to change",
                             "This is closed with your name" + ("." if case == "reported" else
                                                                " and is not raised again for the same data."),
                             "/incident-action", f, back, "Yes, close it",
                             note="What was done about it (optional)" if case == "reported" else "Why (optional)"))
        elif action == "heal_this":
            out.append(U.ask("Propose a fix" if case == "policy" else "Look into it",
                             "I examine it and come back with a change for you to approve or reject, or tell you why "
                             "nothing needs to change. Nothing is changed without you.", "/incident-action", f, back,
                             "Yes, look into it", primary=True))
    if n.get("hold"):
        out.append(U.ask("Load anyway", "The table is loaded now although this period is missing, incomplete or the "
                         "same as before. What was found stays open. Recorded with your name.", "/load-anyway",
                         {"incident_id": iid, "confirm": "load"}, back, "Yes, load anyway"))
    if iid and not n.get("proposal"):
        out.append(f'<a class="btn" href="/evidence/{quote(iid)}">See the evidence</a>')
    return f'<div class="acts">{"".join(out)}</div>'


def need_item(n: dict, back: str) -> str:
    return (f'<div class="item" data-need="{e(n["key"])}"><div class="text"><div class="title">{e(n["title"])}</div>'
            f'<div class="more">{e(n["text"])}</div></div>{need_actions(n, back)}</div>')


def feed_actions(x: dict, back: str) -> str:
    """See the evidence, I have seen this, Treat this differently: the forms of the Handled page."""
    out = []
    if x.get("incident_id"):
        out.append(f'<a class="btn" href="/evidence/{quote(x["incident_id"])}">See the evidence</a>')
    if not x.get("acknowledged"):
        out.append(U.post_button("/feed/ack", "I have seen this", {"key": x["key"]}, back))
    if x.get("can_treat") and x.get("incident_id"):
        out.append(U.ask("Treat this differently", "Say what you want instead. I look at it again with your "
                         "instruction and come back with a change for you to approve, or tell you why it cannot be "
                         "done. From then on only you close it.", "/feed/treat", {"incident_id": x["incident_id"]},
                         back, "Send it back with this instruction", note="What you want instead, in your words",
                         note_required=True, note_name="instruction"))
    return f'<div class="acts">{"".join(out)}</div>' if out else ""


def feed_title(w: M.World, x: dict) -> str:
    """"Repeated records in <source>: nothing to change"."""
    where = w.where(x)
    return f'{x.get("title") or "Something was handled"}{f" in {where}" if where else ""}: {x.get("kind") or "handled"}'


def feed_text(x: dict) -> str:
    return " ".join(str(x.get(k) or "").strip() for k in ("seen", "why", "effect") if x.get(k))


# ------------------------------------------------------------------ the page
def render(w: M.World, eng: bool, flash: str = "", flash_error: bool = False, runtime: dict | None = None) -> str:
    st = w.status_line(runtime)
    back = "/"
    status = (f'<div class="status{"" if st["healthy"] else " attention"}" id="top"><div><h1>{e(st["title"])}</h1>'
              f'<p>{e(st["text"])}</p></div><div class="when">Last checked {e(W.ago(w.now, w.now))}</div></div>')
    rule = U.for_engineers(f"<p>{e(M.RULE)}</p><p>Stated in <code>pipeline_agent/dashboard/ui/model.py</code> "
                           "(<code>World.status_line</code>).</p>", eng, "For engineers: when this line says healthy")

    needs = w.needs
    need_body = ("".join(need_item(n, back) for n in needs[:12])
                 + (f'<p class="note">{len(needs) - 12} more are listed under <a href="/activity?show=needs">Activity</a>.</p>'
                    if len(needs) > 12 else "")) if needs else '<p class="empty">Nothing is waiting for you.</p>'
    needs_card = U.card("What needs you", need_body, count=f"{len(needs)} waiting" if needs else "", hid="needs")

    def lines(items, key="name"):
        return "".join(f'<div class="line">{e(x[key])} <span class="{W.tone(x["state"])}">{e(x["state"])}</span></div>'
                       for x in items)

    aside = w.set_aside_now()
    if w.cleaned:
        bad = [c for c in w.cleaned if c["state"] == W.CHECK_FAILED]
        n = len(w.cleaned)
        head = (f'{W.count(n, "table")} <span class="warn">{len(bad)} with a failed check</span>' if bad else
                f'{W.count(n, "table")} <span class="good">all checks passed</span>')
        cleaned = (f'<div class="line">{head}</div>'
                   + (f'<div class="note">{W.count(aside, "row")} {"is" if aside == 1 else "are"} set aside right now, and kept.</div>'
                      '<a href="/health#quality" style="font-size:13px;font-weight:500">See what was set aside</a>'
                      if aside else '<div class="note">No rows are set aside right now.</div>'))
    else:
        cleaned = '<div class="note">This workspace builds its tables straight from what comes in.</div>'
    data = (f'<div class="grid3"><div class="box"><div class="cap">Coming in</div>{lines(w.sources) or "<div class=note>No source yet.</div>"}</div>'
            f'<div class="box"><div class="cap">Cleaned</div>{cleaned}</div>'
            f'<div class="box ready"><div class="cap strong">Ready to use</div>{lines(w.tables) or "<div class=note>No table yet.</div>"}</div></div>')
    how = ""
    if w.tables:
        parts = []
        for t in w.tables[:40]:
            steps = w.built_from(t["pipeline_id"])
            if steps:
                parts.append(f'<a href="/data/{quote(t["table"])}">{e(t["name"])}</a> is built from '
                             + ", ".join(e(s["name"]) for s in steps) + ".")
        how = ('<details><summary>How each table is built</summary><p>' + " ".join(parts)
               + ' Open any table under <a href="/data">Data</a> to see its steps, its checks and its history.</p></details>')
    data_card = U.card("Your data", data + how, hid="data")

    h = w.health
    asks = {"ingestion": "Are files arriving, and on time?", "storage": "Are tables loaded and the right size?",
            "quality": "Are the checks passing?", "querying": "Are the tables fast and being used?"}
    tiles = "".join(f'<a class="health" href="/health#{k}"><b>{k.capitalize()}</b>'
                    f'<span class="{W.tone(h[k]["state"])}">{e(h[k]["state"])}</span>'
                    f'<span class="note">{e(asks[k])}</span></a>' for k in asks)
    health_card = U.card("Health", f'<div class="grid4">{tiles}</div>', link=("/health", "Open the health dashboards"), hid="health")

    feed = w.feed
    unseen = F.unacknowledged(feed)
    shown = (unseen or feed)[:FEED_SHOWN]
    did = "".join(f'<details><summary>{e(feed_title(w, x))}</summary><p>{e(feed_text(x))}</p>{feed_actions(x, back)}</details>'
                  for x in shown) or '<p class="empty">The system has not had to handle anything by itself yet.</p>'
    did_card = U.card("What the system did for you", did, hid="did",
                      lead=(f"{W.count(len(unseen), 'entry', 'entries')} you have not looked at yet." if unseen else
                            ("You have looked at everything." if feed else "")),
                      link=("/activity?show=handled", "See all of it") if feed else None)

    biz = w.business
    groups = w.business_groups()
    if groups:
        items = "".join(
            f'<details><summary><span>{e(g["name"])} <span class="count">{g["open"]:,} open</span></span></summary>'
            + "".join(f"<p>{e(m)}</p>" for m in g["newest"])
            + (f'<p class="note">These are the newest {len(g["newest"])} of {g["open"]:,}.</p>' if g["open"] > len(g["newest"]) else "")
            + "</details>" for g in groups[:BUSINESS_SHOWN])
        more = '<p class="note"><a href="/activity?show=business">See them one by one under Activity</a>.</p>'
        biz_card = U.card("In your business", items + more, lead="The data is correct. These are things that happened.")
    elif biz.get("rules"):
        biz_card = U.card("In your business", '<p class="empty">Nothing your business rules watch for has happened.</p>',
                          lead="The data is correct. These are things that happened.")
    else:
        biz_card = U.card("In your business", '<p class="empty">No business rule is set up yet, so nothing is watched '
                          "for here.</p>", lead="Things that happen in the business, in data that is correct.")

    body = status + rule + f'<div class="main">{needs_card}{data_card}{health_card}{did_card}{biz_card}</div>'
    return U.page("Home", "home", body, eng, "/", flash, flash_error, w.now, refresh=True)
