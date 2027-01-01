"""Home (D1, D2): is the data healthy and the four health questions (the hero), what needs you, your
data in one line with rows only for the tables that need attention, and one Activity card with two
tabs (handled for you, in your business)."""
from __future__ import annotations

import datetime as dt

from html import escape as e
from urllib.parse import quote

from ... import feed as F
from ... import normal as N
from ... import plain as P
from . import frame as U
from . import kit as K
from . import model as M
from . import words as W
from .acts import values_asked

FEED_SHOWN = 6
BUSINESS_SHOWN = 5


# ------------------------------------------------------------------ the decisions a person has
def need_actions(n: dict, back: str) -> str:
    """The buttons of one thing that waits for a person. Each sends the form the technical pages
    send (same address, same fields), so it does exactly what that does."""
    inc = n.get("incident") or {}
    iid = inc.get("incident_id") or ""
    out = []
    tried = (n.get("proposal") or {}).get("status") == "TRIED_NOT_PROVEN"
    if n.get("proposal"):
        out.append(f'<a class="btn primary" href="/review/{quote(n["proposal"]["proposal_id"])}">' + ('See the change that was tried' if tried else 'Review the fix') + '</a>')
    if n.get("job"):
        out.append(f'<a class="btn primary" href="/jobs/{quote(n["job"])}">See the difference and decide</a>')
    if n.get("related"):                                # the open finding this failed load comes from (X4, 4.2)
        out.append(f'<a class="btn" href="{e(n["related"])}" data-related>See what caused it</a>')
    col = e(P.column_of(inc.get("check_id") or ""))
    for action, case in [*(n.get("also") or []), *(n.get("choices") or [])]:
        f = {"incident_id": iid, "action": action}
        if (action, case) == ("load_column", "column"):
            tables = n.get("tables") or []
            which = "" if len(tables) < 2 else (
                f"<p>{len(tables)} tables read this source. Which should have it?</p>"
                + "".join(f'<label class="tick"><input type="checkbox" name="table" value="{e(pid)}"> {e(name)}</label>'
                          for pid, name in tables))
            out.append(K.ask("Load it", K.Raw(f"I work out how to add <b>{col}</b> to the table" + ("s you choose" if which else "")
                             + ", with the values exactly as "
                             "delivered, and show you the change. Nothing is changed until you approve it."),
                             "/incident-action", f, back, "Yes, work out how to load it", primary=True, extra=which))
        elif (action, case) == ("ignore_column", "column"):
            out.append(K.ask("Ignore it", K.Raw(f"<b>{col}</b> is written down as known and is not loaded. Your tables stay "
                             "as they are, and you are not asked about it again. Recorded with your name."),
                             "/incident-action", f, back, "Yes, ignore this column"))
        elif (action, case) == ("confirm", "set_aside"):
            out.append(K.ask("These rows are bad", "The rows stay out of the table and are kept for you to look at. "
                             "This is closed. Recorded with your name.", "/incident-action", f, back,
                             "Yes, keep them out", primary=True, note="Why (optional)"))
        elif (action, case) == ("release", "set_aside"):
            out.append(K.ask("These rows are real", "The rule that set them aside is removed again, after it has been "
                             "tried on all the data, and the rows load with the next load. If a check of the table "
                             "rejects them, this is refused and you are told why.", "/incident-action", f, back,
                             "Yes, load these rows", note="Why the values are real (needed)", note_required=True))
        elif (action, case) == ("rule_gone", "rule"):
            out.append(K.ask("These rows are real", "The rule was my assumption, and it is taken away: no later row is held against it. "
                             "Recorded with your name.", "/incident-action", f, back, "Yes, take the rule away", primary=True))
        elif (action, case) == ("rule_right", "rule"):
            out.append(K.ask("The rule is right", f"From the next load on a load that breaks it is stopped and nothing of it is loaded. "
                             f"{int(P._obs(inc).get('rows') or 0):,} row(s) in the table break it now: as long as their files hold them, the next load stops, and I "
                             "work out with you what becomes of them. Recorded with your name.", "/incident-action", f, back, "Yes, hold loads to it"))
        elif (action, case) == ("connect_files", "files"):
            out.append('<a class="btn" href="/setup?add=1">Connect as a new source</a>')
        elif (action, case) == ("set_files_aside", "files"):
            out.append(K.ask("Set aside", "These files are not for your tables. Nothing is deleted: they stay where they are, "
                             "are listed on the page of the source, and you can take this back there. Recorded with your name.",
                             "/incident-action", f, back, "Yes, set them aside", note="Why (optional)",
                             extra='<label class="tick"><input type="checkbox" name="like" value="1"> Also every later file '
                                   "that is named the same but for its numbers</label>"))
        elif (action, case) == ("rebuild_table", "table"):
            out.append(K.ask("Rebuild it from the sources", "The table is loaded again from its sources, so it holds "
                             "exactly what its loads write. Recorded with your name.", "/incident-action", f, back,
                             "Yes, rebuild it", primary=True))
        elif (action, case) == ("meant_table", "table"):
            out.append(K.ask("This was on purpose", "Recorded with your name. The table stays as it is for now; the "
                             "next full load replaces the change with what the sources give.", "/incident-action", f,
                             back, "Yes, it was on purpose", note="What was changed, and why (optional)"))
        elif (action, case) == ("resolve", "sent_back"):
            out.append(K.ask("Close it", "Nothing is changed and this is closed with your name. If the problem comes "
                             "again, it is raised again.", "/incident-action", f, back, "Yes, close it",
                             note="Why (optional)"))
        elif (action, case) == ("treat", "sent_back"):
            out.append(K.ask("Send it back again", "Say again, in other words, what you want. I look at it once more "
                             "and come back with a change for you to approve, or tell you why it cannot be done.",
                             "/feed/treat", {"incident_id": iid}, back, "Send it back with this instruction",
                             note="What you want instead, in your words", note_required=True,
                             note_name="instruction"))
        elif (action, case) == ("treat", "stuck"):
            out.append(K.ask("Ask again", "Say in your own words what is right or what you want. I look at it once more and come "
                             "back with a change for you to approve, or tell you why it cannot be done.",
                             "/feed/treat", {"incident_id": iid}, back, "Ask again with these words",
                             note="What you know about it, or want", note_required=True, note_name="instruction"))
        elif (action, case) == ("close", "stuck"):
            out.append(K.ask("Close it", "Nothing in your data or your tables is changed. It is closed with your name and your "
                             "note, and is not raised again for the same data." + (f" {fine}. The Rules page lists this and "
                             "can take it back." if (fine := N.words(inc)) else ""), "/incident-action", f, back, "Close it",
                             extra=values_asked(inc),
                             note="Why it can be closed (kept with your name)", note_required=True))
        elif (action, case) == ("load_again", "load"):
            out.append(K.ask("Load it again now", "The table is loaded once more, now. This closes when a load succeeds; if it "
                             "fails again you are told why.", "/incident-action", f, back, "Yes, load it now", primary=True))
        elif (action, case) == ("report", "load"):
            if n.get("table"):
                out.append(f'<a class="btn" href="/data/{quote(n["table"])}?report=1#report">Ask for a repair</a>')
        elif action == "resolve":
            out.append(K.ask("Close it" if case == "reported" else "Nothing to change",
                             "This is closed with your name" + ("." if case == "reported" else
                                                                " and is not raised again for the same data."),
                             "/incident-action", f, back, "Yes, close it",
                             note="What was done about it (optional)" if case == "reported" else "Why (optional)"))
        elif action == "heal_this":
            out.append(K.ask("Propose a fix" if case == "policy" else "Look into it",
                             "I examine it and come back with a change for you to approve or reject, or tell you why "
                             "nothing needs to change. Nothing is changed without you.", "/incident-action", f, back,
                             "Yes, look into it", primary=True))
    if n.get("hold") and P.loadable((n["hold"] or {}).get("check_id") or ""):
        out.append(K.ask("Load anyway", P.LOAD_ANYWAY, "/load-anyway",
                         {"incident_id": iid, "confirm": "load"}, back, "Yes, load anyway"))
    if iid and (tried or not n.get("proposal")):
        out.append(f'<a class="btn" href="/evidence/{quote(iid)}">See the evidence</a>')
    return f'<div class="acts">{"".join(out)}</div>'


def need_item(n: dict, back: str) -> str:
    return (f'<div class="item" data-need="{e(n["key"])}"><div class="text"><div class="title">{e(n["title"])}</div>'
            f'<div class="says">{e(n["text"])}</div></div>{need_actions(n, back)}</div>')


def feed_actions(x: dict, back: str) -> str:
    """See the evidence, I have seen this, Treat this differently: the forms of the Handled page."""
    out = []
    if x.get("incident_id"):
        out.append(f'<a class="btn" href="/evidence/{quote(x["incident_id"])}">See the evidence</a>')
    if not x.get("acknowledged"):
        keys = "".join(K.hidden({"key": k}) for k in x.get("keys") or [x["key"]])
        out.append(f'<form method="post" action="/feed/ack" class="inl">{keys}{K.hidden({"back": back})}'
                   '<button class="btn" type="submit">I have seen this</button></form>')
    if x.get("can_treat") and x.get("incident_id"):
        out.append(K.ask("Treat this differently", "Say what you want instead. I look at it again with your "
                         "instruction and come back with a change for you to approve, or tell you why it cannot be "
                         "done. From then on only you close it.", "/feed/treat", {"incident_id": x["incident_id"]},
                         back, "Send it back with this instruction", note="What you want instead, in your words",
                         note_required=True, note_name="instruction"))
    return f'<div class="acts">{"".join(out)}</div>' if out else ""


def feed_title(w: M.World, x: dict) -> str:
    """"Repeated records in <source>: nothing to change"."""
    where = w.where(x)
    n = len(x.get("more") or [])
    return (f'{x.get("title") or "Something was handled"}{f" in {where}" if where else ""}'
            f'{f" and {n} more of the same case" if n else ""}: {x.get("kind") or "handled"}')


def feed_text(x: dict) -> str:
    """The cause first when one was named: it says more than what was seen, and a long text is cut at its end."""
    more = x.get("more") or []
    return " ".join(str(v).strip() for v in ((x.get("why") if x.get("found") else ""), x.get("seen"), *more,
                                             ("" if x.get("found") else x.get("why")), x.get("effect")) if v)


# ------------------------------------------------------------------ the page
TABLE_ROWS = 5            # D1: rows only for tables that need attention, at most this many
ACTIVITY_ROWS = 3         # D2: the newest three of each tab


def source_chip(w: M.World, sid: str) -> str:
    """A source as a chip, coloured by its state (the words of words.py)."""
    s = w.source(sid) or {"name": w.source_name(sid), "state": W.AVAILABLE}
    tone = {"good": "ok", "warn": "warn", "quiet": ""}[W.tone(s["state"])]
    label = s["name"] if tone == "ok" else f'{s["name"]} · {s["state"]}'
    return K.chip(label, tone, dot=True)


TREND_DAYS = 14


def trends(w: M.World) -> dict:
    """{vital: [value per day or None]} for the last TREND_DAYS days, only from what is recorded:
    ingestion: the share of due files that came on time (workspace days); storage: tables that got a
    successful load (wall days); quality: the share of checks that passed at the loads of the day;
    querying: questions asked in the query box. A day with nothing recorded is a gap, not a zero."""
    import datetime as dt
    from .. import health_data as HD
    out = {}
    try:
        scope = HD.scope_of(w.paths, {"range": ["30"]})
    except Exception:                                                  # noqa: BLE001
        return out
    try:                                                               # ingestion, on the workspace clock
        d = HD.ingestion(w.paths, scope)
        end = scope.clock_now.date()
        days = [end - dt.timedelta(days=i) for i in range(TREND_DAYS - 1, -1, -1)]
        idx = {x: i for i, x in enumerate(days)}
        due, ok = [0] * len(days), [0] * len(days)
        for src in d["sources"]:
            for sl in src.get("slots") or []:
                i = idx.get(sl.get("day"))
                if i is None or sl.get("state") in ("not due", "still arriving"):
                    continue
                due[i] += 1
                ok[i] += sl.get("state") == "on time"
        out["ingestion"] = [(o / n if n else None) for o, n in zip(ok, due)]
    except Exception:                                                  # noqa: BLE001
        pass
    wall = [dt.date.today() - dt.timedelta(days=i) for i in range(TREND_DAYS - 1, -1, -1)]
    widx = {x: i for i, x in enumerate(wall)}
    try:                                                               # storage and quality, from the runs
        q = HD.quality(w.paths, scope)
        tables = [set() for _ in wall]
        passed, total = [0] * len(wall), [0] * len(wall)
        for r in q["checks"]["runs"]:
            t = W.parse_time(r.get("started_at"))
            i = widx.get(t.date()) if t else None
            if i is None:
                continue
            if str(r.get("status") or "succeeded") in ("succeeded", "success", "ok") and r.get("pipeline_id"):
                tables[i].add(r["pipeline_id"])
            n = int(r.get("checks_total") or 0)
            total[i] += n
            passed[i] += n - int(r.get("checks_failed") or 0)
        out["storage"] = [len(x) if x else None for x in tables]
        out["quality"] = [(p / n if n else None) for p, n in zip(passed, total)]
    except Exception:                                                  # noqa: BLE001
        pass
    try:                                                               # querying, from the query log
        from .. import query as Q
        log = Q.load_log(w.paths.query_log_db, since=dt.datetime.combine(wall[0], dt.time()), limit=5000)
        by = {x[0]: x[1] + x[2] for x in log["by_day"]}
        vals = [by.get(x.isoformat()) for x in wall]
        out["querying"] = vals if any(v for v in vals) else []
    except Exception:                                                  # noqa: BLE001
        pass
    return out


def vitals(w: M.World) -> str:
    """The four health questions, one line each (D7: each opens its dashboard)."""
    h = w.health
    ing, sto, qua, que = h["ingestion"], h["storage"], h["quality"], h["querying"]
    tone = {W.GOOD: "ok", W.LOOK: "warn"}
    lines = {
        "ingestion": (ing["state"], ing["line"]),
        "storage": (sto["state"], (f'{sto["up_to_date"]} of {sto["tables"]} tables up to date'
                                   if not sto["why"] else sto["why"][0][:1].upper() + sto["why"][0][1:])),
        "quality": (W.needs_word(len(w.cards)) if w.cards else qua["state"],
                    qua["line"]),
        "querying": (que["state"], que.get("line") or ""),
    }
    out = []
    tr = trends(w)
    for k, (state, line) in lines.items():
        t = "warn" if (k == "quality" and w.needs) else "mut" if state == W.NOT_MEASURED else tone.get(state, "mut")
        line_tone = {"ok": "ok", "warn": "warn"}.get(t, "accent")
        out.append(f'<a class="vital" href="/health/{k}"><div class="t">{k.capitalize()}{K.status(state, t)}</div>'
                   f'<div class="q">{e(line)}</div>{K.spark(tr.get(k) or [], line_tone)}</a>')
    return f'<div class="vitals">{"".join(out)}</div>'


def hero(w: M.World, runtime: dict | None) -> str:
    st = w.status_line(runtime)
    det = (runtime or {}).get("detection") or {}
    last = W.parse_time(det.get("last_pass_at"))
    when = ""
    if last is not None:
        when = f"Checked {K.ago(last)}"                    # now, not when the records were read: the pill above says the same
        every = det.get("interval_minutes")
        if every and st["tone"] != "bad":
            left = (last + dt.timedelta(minutes=float(every)) - dt.datetime.now()).total_seconds()
            when += "<br>" + ("Next check in a moment" if left < 90 else "Next check in " + W.count(int(left // 60), "minute"))
    return (f'<section class="hero {st["tone"]}" id="top"><div class="in"><span class="badge">{K.icon({"ok": "ok", "warn": "warn", "bad": "stop"}[st["tone"]])}</span>'
            f'<div><h1>{e(st["title"])}</h1><p>{e(st["text"])}'
            + (' <a href="/activity?show=business">See it</a>' if st.get("news") else "") + f"</p></div>"
            f'<div class="when">{when}</div></div>'
            f"{vitals(w)}</section>")


def need_row(n: dict, back: str) -> str:
    return (f'<div class="need" data-need="{e(n["key"])}"><span class="bar"></span><div class="grow">'
            f'<div class="ttl" style="font-weight:600">{e(n["title"])}</div>'
            f'<div class="muted" style="font-size:13.5px">{e(n["text"])}</div></div>{need_actions(n, back)}</div>')


def card_row(c: dict, back: str) -> str:
    """One card of "Needs you" (World.cards): one thing to decide, or one bad file with its parts."""
    if len(c["parts"]) == 1:
        return need_row(c["parts"][0], back)
    return (f'<div class="need group" data-card="{e(c["key"])}"><span class="bar"></span><div class="grow">'
            f'<div class="ttl" style="font-weight:600">{e(c["title"])}</div>'
            f'<div class="muted" style="font-size:13.5px">{e(c["text"])}</div>' + case_actions(c, back)
            + parts_of(c, back) + "</div></div>")


COLUMNS_SHOWN = 3          # new columns of one file listed one under the other; more of them are folded


def new_columns(parts: list) -> list:
    """The parts of a case that ask about a new column."""
    return [n for n in parts if ("ignore_column", "column") in [*(n.get("also") or []), *(n.get("choices") or [])]]


def parts_of(c: dict, back: str) -> str:
    """The parts of a card, one under the other. Many new columns are one line that opens."""
    cols = new_columns(c["parts"])
    if len(cols) <= COLUMNS_SHOWN:
        return "".join(need_row(n, back) for n in c["parts"])
    names = [P.column_of(n["incident"].get("check_id") or "") for n in cols]
    return ("".join(need_row(n, back) for n in c["parts"] if n not in cols)
            + f'<details class="need group"><summary>{len(cols)} new columns: decide about each one for itself</summary>'
            f'<p class="muted">{e(", ".join(names))}</p>' + "".join(need_row(n, back) for n in cols) + "</details>")


def ignore_columns(case_id: str, names: list, back: str) -> str:
    return K.ask(f"Ignore all {len(names)} new columns", K.Raw(f"<b>{e(', '.join(names))}</b> are written down as known and are not "
                 "loaded. Your tables stay as they are, and you are not asked about them again. A column you want can be loaded "
                 "first, below. Recorded with your name."), "/incident-action", {"incident_id": case_id, "action": "ignore_columns"}, back,
                 f"Yes, ignore all {len(names)}")


def case_actions(c: dict, back: str) -> str:
    """What answers a whole case at once: one note that closes everything in it that a note can close."""
    if not c.get("case"):
        return ""
    names = [P.column_of(n["incident"].get("check_id") or "") for n in new_columns(c["parts"])]
    return (f'<div class="acts"><a class="btn sm" href="/case/{quote(c["case"])}">See the whole case</a>'
            + (ignore_columns(c["case"], names, back) if len(names) > 1 else "")
            + close_case(c["case"], len(c["parts"]), back) + "</div>")


def close_case(case_id: str, n: int, back: str) -> str:
    return K.ask("Close all of it", f"Nothing in your data or your tables is changed. The {n} findings of this case are closed with your "
                 "name and one note, and are not raised again for the same data. What is owed a decision of its own (a change that "
                 "waits for review, a new column, rows set aside) stays, and you are told how many.", "/incident-action",
                 {"incident_id": case_id, "action": "close_case"}, back, "Close them all",
                 note="Why it can be closed (kept with your name)", note_required=True)


def working_row(x: dict) -> str:
    """A finding the system is still working on (not waiting for the person)."""
    iid = (x.get("incident") or {}).get("incident_id") or ""
    return (f'<div class="need working" data-working="{e(x["key"])}"><span class="bar"></span><div class="grow">'
            f'<div class="ttl" style="font-weight:600">{e(x["title"])}</div>'
            f'<div class="muted" style="font-size:13.5px">{e(x["text"])}</div></div>'
            f'<div class="acts">{K.status("Being worked on", "mut")}'
            f'<a class="btn sm ghost" href="/evidence/{quote(iid)}">See the evidence</a></div></div>')


def missing_row(t: dict, back: str) -> str:
    """A table a person asked for that could not be built: why, and the two ways on."""
    where = "/setup" if not t["job"] or t.get("setup") else f"/jobs/{quote(t['job'])}"
    return (f'<div class="need" data-missing="{e(t["table"])}"><span class="bar"></span><div class="grow">'
            f'<div class="ttl" style="font-weight:600">{e(t["name"])}: not built</div>'
            f'<div class="muted" style="font-size:13.5px">{e(W.scrub(t["why"]))} It stays on this list until it is built or you leave it out.</div></div>'
            f'<div class="acts"><a class="btn sm" href="{e(where)}">See why, or try again</a>'
            + K.ask("Leave it out", f"“{t['name']}” is not built, and nothing waits for it any more. You can ask for it again whenever you like. "
                    "Recorded with your name.", "/tables/leave-out", {"table": t["table"]}, back, "Yes, leave it out") + "</div></div>")


def data_card(w: M.World) -> str:
    src, tab = w.sources, w.tables
    on_time = sum(1 for s in src if s["state"] in (W.ON_TIME, W.AVAILABLE, W.ARRIVING))
    changed = sum(1 for s in src if s["state"] == W.NEEDS_YOU)
    fresh = w.health["storage"]["up_to_date"]
    s_words = (f"all on time" if on_time == len(src) else f"{on_time} on time") + (f", {changed} changed" if changed else "")
    making = sum(1 for t in tab if t["state"] == W.BUILDING)
    loading = sum(1 for t in tab if t["state"] == W.LOADING)
    behind = len(tab) - fresh - making - loading
    absent = sum(1 for t in w.missing if t["state"] == "not built")
    making += len(w.missing) - absent
    t_words = "all up to date" if fresh == len(tab) and not w.missing else ", ".join(
        [f"{fresh} up to date"] + ([f"{behind} not"] if behind else []) + ([f"{absent} not built"] if absent else []) + ([f"{making} being built"] if making else [])
        + ([f"{loading} loading new files"] if loading else []))
    big = ("<div class=\"bd\"><div class=\"flow\" style=\"gap:18px\">"
           f'<div><div class="num big">{len(src)}</div><div class="muted">source{"s" if len(src) != 1 else ""} · {e(s_words)}</div></div>'
           f'{K.icon("arrow", "arrow")}'
           f'<div><div class="num big">{len(tab)}</div><div class="muted">table{"s" if len(tab) != 1 else ""} · {e(t_words)}</div></div>'
           "</div></div>")
    need = [t for t in tab if t["state"] not in (W.FRESH, W.BUILDING, W.LOADING) or w.needs_for(pid=t["pipeline_id"])]
    rows = [f'<div class="row"><div class="grow"><div class="ttl">{e(t["name"])}</div><div class="sub">{e(W.scrub(t["why"]))}</div></div>'
            f'<div class="end">{K.status(t["state"].capitalize(), "warn" if t["state"] == "not built" else "accent")}</div></div>' for t in w.missing[:TABLE_ROWS]]
    for t in need[:TABLE_ROWS]:
        waits = bool(w.needs_for(pid=t["pipeline_id"]))
        state = "Waiting for you" if waits else t["state"].capitalize()
        rows.append(f'<a class="row" href="/data/{quote(t["table"])}"><div class="grow"><div class="ttl">{e(t["name"])}</div>'
                    f'<div class="sub">{e(W.count(t["rows"] or 0, "row"))}{" · " + e(t["why"]) if t["why"] else ""}</div></div>'
                    f'<div class="grow"><span class="from">Built from '
                    + " ".join(source_chip(w, s["source_id"]) for s in w.built_from(t["pipeline_id"]))
                    + f'</span></div><div class="end">{K.status(state, "warn")}</div></a>')
    more = (f'<div class="ft"><a href="/data?status=attention">{len(need) - TABLE_ROWS} more need attention</a></div>'
            if len(need) > TABLE_ROWS else "")
    listed = f'<div class="rows" style="border-top:1px solid var(--line)">{"".join(rows)}</div>{more}' if rows else ""
    return K.card("Your data", big + listed, right='<a href="/data">Open Data</a>', hid="data")


def activity_card(w: M.World) -> str:
    feed = F.cases(w.feed)
    unseen = F.unacknowledged(feed)
    handled = []
    for x in (unseen or feed)[:ACTIVITY_ROWS]:
        at = W.parse_time(x.get("at"))
        where = w.where(x)
        title = f'{x.get("title") or "Something was handled"}{f" in {where}" if where else ""}'
        sub = str(x.get("found") or x.get("effect") or x.get("why") or "").strip()
        end = K.chip("New", "acc") if not x.get("acknowledged") else ""
        handled.append(K.row(title, sub, end, href=f"/activity?show=handled#e-{quote(x.get('key') or '')}",
                             lead=f'<span class="tm">{e(K.short_day(at, w.now))}</span>'))
    groups = w.business_groups()
    biz = [K.row(g["name"], ("Latest: " + g["newest"][0]) if g["newest"] else "",
                 (K.chip(f'{g["new"]:,} new', "acc") if g["new"] else "") + K.chip(f'{g["open"]:,} open', "biz", dot=True),
                 href=f"/activity?show=business&rule={quote(str(g['rule_id']))}")
           for g in groups[:ACTIVITY_ROWS]]
    if len(groups) > ACTIVITY_ROWS:                      # never a cut list that does not say so
        left = groups[ACTIVITY_ROWS:]
        biz.append(K.row(f"{W.count(len(left), 'more kind')}: " + ", ".join(g["name"] for g in left), "",
                         K.chip(f"{sum(g['open'] for g in left):,} open", "biz", dot=True), href="/activity?show=business"))
    n_open = sum(g["open"] for g in groups)
    tabs = ('<nav class="tabs">'
            f'<a href="/activity?show=handled" data-pane-tab data-follow="/activity?show=handled" class="on">Handled for you'
            + (f'<span class="ct">{len(unseen)} new</span>' if unseen else "") + "</a>"
            f'<a href="/activity?show=business" data-pane-tab data-follow="/activity?show=business">In your business'
            + (f'<span class="ct biz">{n_open:,} open</span>' if n_open else "") + "</a></nav>")
    p1 = K.rows(handled, "Nothing was handled for you yet.")
    p2 = K.rows(biz, "Nothing your business rules watch for is open." if w.business.get("rules") else
                "No business rule is set up yet, so nothing is watched for here.")
    body = f'<div data-tabs>{tabs}<div data-pane>{p1}</div><div data-pane hidden>{p2}</div></div>'
    return K.card("Activity", body, right='<a href="/activity?show=handled" data-follow>Open Activity</a>', hid="activity")


def render(w: M.World, eng: bool, flash: str = "", flash_error: bool = False, runtime: dict | None = None) -> str:
    back = "/"
    needs = w.cards
    need_card = ""
    from . import dashboardspage as DP
    low = DP.waiting(w.root)                   # brief X3: a dashboard draft waits at low priority, never amber
    drafting = DP.drafting_row(w)              # ... and one being drafted is said (setup's first one included)
    from . import businesspage as BP
    rules = BP.offered_row(w.root)             # alert rules held back for their number: setup said "I ask you"
    absent = [t for t in w.missing if t["state"] == "not built"]
    if needs or w.working or low or drafting or rules or absent:
        shown = needs[:K.PAGE_ROWS]
        working = w.working[:max(0, K.PAGE_ROWS - len(shown))]
        rest = (f'<div class="ft"><a href="/activity?show=needs">See all {len(needs)} under Activity</a></div>'
                if len(needs) > len(shown) else "")
        # brief X3, 1.4: what the system is still working on is listed too ("being worked on"), so the
        # headline always has a visible reason; it is not counted as waiting for you
        chips = (K.chip(f"{len(needs)} waiting", "warn", dot=True) if needs else "") + (
            K.chip(f"{len(w.working)} being worked on", "", dot=True) if w.working else "") + (
            K.chip(f"{len(low) + bool(rules)} low priority", "", dot=True) if low or rules else "")
        chips = (K.chip(f"{len(absent)} not built", "warn", dot=True) if absent else "") + chips
        need_card = K.card("Needs you", "".join(missing_row(t, back) for t in absent) + "".join(card_row(c, back) for c in shown)
                           + "".join(working_row(x) for x in working) + drafting + "".join(DP.low_row(d) for d in low[:3]) + rules + rest,
                           right=chips, hid="needs")
    rule = ""
    if eng:
        rule = K.section("When the headline says healthy", f'<div class="bd prose"><p>{e(M.RULE)}</p><p class="faint">'
                         "Stated in <code>pipeline_agent/dashboard/ui/model.py</code> (World.status_line).</p></div>")
    body = (hero(w, runtime) + need_card
            + f'<div class="g2" style="align-items:start">{data_card(w)}{activity_card(w)}</div>' + rule)
    return K.shell("Home", "home", body, eng, K.Ctx.of(w, "/", runtime), flash=flash, flash_error=flash_error,
                   refresh=True)
