"""The setup conversation, as a page: from "tell me about your data" to running pipelines.

Three screens over the five steps (setup/flow.py does the work; this only shows the session):

    steps 1-2  the conversation on the left; on the right where the data comes from, where the
               tables are kept, and what was understood, each line with its "Correct" button
    steps 3-4  the decisions on the left, each an existing setting with its default; on the right
               what will be built, with real rows, and the one button that confirms it
    step 5     the build, table by table, in plain words

Everything shown about the data is the profile's or a row read from the files. The plain view shows
names and meanings; the engineer view adds ids, what was written and run, and what the rules
dropped from an agent's answer.
"""
from __future__ import annotations

from html import escape as e
from pathlib import Path

from ...setup import changes as CH
from ...setup import decisions as D
from ...setup import identity as ID
from ...setup import session as S
from ...setup import survey as SV
from . import frame as U
from . import words as W

# its look is in static/datautonomic.css (the one style sheet), under "the setup conversation"


def _pills(step: int, busy: bool) -> str:
    lit = {1: (1, 2), 2: (1, 2), 3: (1, 2, 3, 4), 4: (1, 2, 3, 4), 5: (1, 2, 3, 4, 5)}[step]
    out = ""
    for i, name in enumerate(S.STEPS, 1):
        on = i in lit
        target = 1 if i <= 2 else 3
        if on and not busy and step < 5 and target < (1 if step <= 2 else 3):
            out += (f'<form method="post" action="/setup/go"><input type="hidden" name="step" value="{target}">'
                    f'<button class="on" type="submit" title="Go back to this step">{i} {name}</button></form>')
        else:
            out += f'<span class="{"on" if on else ""}">{i} {name}</span>'
    return f'<div class="pills" aria-label="Steps">{out}</div>'


def _shell(title: str, sub: str, body: str, doc: dict, eng: bool, flash: str, err: bool, busy: bool, home: bool) -> str:
    """The setup conversation in the one layout (kit.shell): its steps under the heading."""
    from ..render import REFRESH_JS
    from . import kit as K
    back = K.btn("Back to Home", "/", ghost=True, sm=True) if home else ""   # a workspace with tables already
    inner = (f'<div id="live-region" style="display:contents">{K.head(title, sub, _pills(doc["step"], busy) + back)}{body}</div>'
             '<p class="faint" style="font-size:12.5px">Nothing is built or changed until you confirm it. Every answer is '
             'written into the record of decisions.<span id="generated-at" hidden></span></p>')
    return K.shell("Set up your data", "settings", inner, eng, K.Ctx.light(None, "/setup"), crumb=[("Settings", "/settings")],
                   flash=flash, flash_error=err, head_extra=REFRESH_JS if busy else "")


def _post(action: str, label: str, fields: dict | None = None, cls: str = "btn small") -> str:
    hidden = "".join(f'<input type="hidden" name="{e(k)}" value="{e(str(v))}">' for k, v in (fields or {}).items())
    return f'<form method="post" action="/setup/{action}" style="margin:0">{hidden}<button class="{cls}" type="submit">{e(label)}</button></form>'


# ------------------------------------------------------------------ what a source is, in words
def col_name(src: dict, column: str) -> str:
    u = src.get("understanding") or {}
    return ((u.get("columns") or {}).get(column) or {}).get("name") or column


def understood_line(src: dict, sources: dict) -> str:
    """One source read back: what a row is, how often it arrives, what identifies a row, what it
    links to. Facts from the profile; words as confirmed."""
    u, f = src.get("understanding") or {}, src.get("facts") or {}
    arrives = str(f.get("arrives") or "")
    parts = [u.get("row") or "", "" if not arrives else (arrives[:1].upper() + arrives[1:] + ".") if f.get("cadence") == "static"
             else f"Arrives {arrives}."]
    asked = u.get("asked") or {}
    if u.get("key"):
        parts.append("A row is identified by " + " and ".join(col_name(src, c) for c in u["key"]) + ".")
    elif asked.get("answer") == "report":
        parts.append(f"A row is identified by {ID.in_words(asked['columns'], lambda c: col_name(src, c))}; rows that share them "
                     "are mistakes, reported to you.")
    elif asked and not asked.get("answer"):
        parts.append("What identifies a row is not settled yet.")
    elif f:
        parts.append("Nothing identifies a row by itself.")
    for ln in u.get("links") or []:
        to = sources.get(ln["to"]) or {}
        parts.append(f"{col_name(src, ln['column'])} links it to {(to.get('understanding') or {}).get('name') or ln['to']}.")
    return " ".join(p.strip() for p in parts if p and p.strip())


def _rows(sample: dict, src: dict | None = None) -> str:
    if not sample or not sample.get("rows"):
        return '<p class="empty">No rows could be read for a preview.</p>'
    heads = [col_name(src, c) if src else c for c in sample["columns"]]
    return U.table(heads, [{"head": -1, "cells": r} for r in sample["rows"]]).replace('class="t"', 'class="t rows"')


# ------------------------------------------------------------------ screen A: connect and explain
def _conversation(doc: dict, busy: bool) -> str:
    out = '<div class="cap">Conversation</div>'
    for m in doc["messages"][-40:]:
        out += f'<div class="bub {"me" if m["who"] == "me" else "sys"}">{e(m["text"])}</div>'
    if busy:
        task = (doc.get("work") or {}).get("task")
        out += ('<div class="bub wait">' + ("I am reading your files and putting what I see into words. "
                                             if task == "understand" else "I am working out which tables to build. ")
                + "This takes a minute or two; the page shows it when I am done.</div>")
    ready = bool(doc.get("sources")) and (doc.get("storage") or {}).get("chosen")
    hint = ("Describe your business and this data, in your own words" if ready else
            "First connect your data and choose the storage, on the right")
    out += ('<form class="send" method="post" action="/setup/say">'
            f'<textarea name="text" aria-label="Message" placeholder="{e(hint)}"{" disabled" if busy or not ready else ""}></textarea>'
            f'<button type="submit"{" disabled" if busy or not ready else ""}>Send</button></form>')
    return f'<section class="card chat">{out}</section>'


def _data_card(doc: dict, ws, eng: bool, busy: bool, fixed: bool) -> str:
    data, sources = doc.get("data") or {}, doc.get("sources") or {}
    boxes = ""
    if data.get("path"):
        n = len(sources)
        boxes += ('<div class="box"><div class="line"><b>' + e(data.get("said") or Path(data["path"]).name) + "</b></div>"
                  f'<div class="{"good" if n else "warn"}" style="font-size:13px">{"Connected" if n else "Nothing readable yet"}</div>'
                  f'<div class="sm-note">{W.count(n, "source")} found'
                  + (f', {len(doc["covered"])} more already in use' if doc.get("covered") else "")
                  + "</div></div>")
    listing = ""
    if sources:
        listing = '<ul class="plain">' + "".join(
            f'<li><b>{e((s.get("understanding") or {}).get("name") or s["id"].replace("_", " "))}</b>: '
            f'{W.count(s["files"], "file")}, {e(s["format_words"])}, {e((s.get("facts") or {}).get("arrives") or SV.ARRIVES.get(s["cadence"], s["cadence"]))}'
            + (f' <code class="mono">{e(s["key"])}</code>' if eng else "") + "</li>" for s in sources.values()) + "</ul>"
    bad = ""
    if doc.get("unreadable"):
        bad = ('<div class="cap">What I cannot read yet</div><ul class="plain">' + "".join(
            f'<li><b>{e(u["what"])}</b> ({W.count(u["files"], "file")}). {e(u["why"])}</li>' for u in doc["unreadable"]) + "</ul>")
    form = ""
    if not fixed and not busy:
        form = ('<form method="post" action="/setup/data" class="fields"><label>The folder your files are in, or a database '
                'file, on this computer<input type="text" name="path" placeholder="for example ~/Documents/company-data"'
                f'{"" if not eng or not data.get("path") else f" value={chr(34)}{e(data["path"])}{chr(34)}"}></label>'
                f'<button class="btn" type="submit">{"Connect another folder instead" if data.get("path") else "Connect"}</button></form>')
    elif fixed:
        form = ('<p class="sm-note">This workspace reads one folder. Put new files into it and they are found here; data in '
                "another place needs a workspace of its own.</p>")
    can = (f'<p class="sm-note">I read {e(SV.READS)}. Files can arrive {e(SV.SCHEDULES)}. Other databases, cloud folders and '
           "web services are not available yet.</p>")
    engineer = U.for_engineers(f'<p>data root <code>{e(str(data.get("path") or ""))}</code></p>', eng and bool(data.get("path")))
    return U.card("Where your data comes from", (f'<div class="grid3">{boxes}</div>' if boxes else "") + listing + bad + form
                  + can + engineer, size="small", hid="setup-data")


def _storage_card(doc: dict, ws, eng: bool, busy: bool, fixed: bool) -> str:
    from ...runtime.storage import workspace as SW
    st = doc.get("storage") or {}
    cfg = SW.config(ws)
    chosen = st.get("backend") if st.get("chosen") else None
    bq = cfg.get("bigquery") or {}

    def box(key, title, note, extra=""):
        sel = chosen == key
        return (f'<div class="box{" ready" if sel else ""}"><div class="line"><b>{title}</b>'
                + (' <span class="info" style="font-size:12px">Selected</span>' if sel else "") + "</div>"
                f'<div class="sm-note">{note}</div>{"" if busy or fixed else extra}</div>')
    local = box("local", "On this computer", "A local warehouse. Good for trying it out.",
                "" if chosen == "local" else _post("storage", "Use this computer", {"backend": "local"}))
    form = ('<details class="ask"><summary class="btn small">' + ("Change the project" if chosen == "bigquery" else "Use BigQuery")
            + '</summary><div class="askbox"><form method="post" action="/setup/storage">'
            '<input type="hidden" name="backend" value="bigquery">'
            f'<label class="sm-note">Project id<br><input type="text" name="project" value="{e(str(bq.get("project") or ""))}"></label>'
            f'<label class="sm-note">Location, for example EU or US<br><input type="text" name="location" value="{e(str(bq.get("location") or ""))}"></label>'
            '<label class="sm-note">Where the key file is on this computer (its path, not its contents). Leave empty when '
            'the key is already stored.<br><input type="text" name="key_file" autocomplete="off" placeholder="~/Downloads/key.json"></label>'
            '<p class="sm-note">I store the key in this computer\'s Keychain and never show it. Then I test the storage.</p>'
            '<button class="btn pri" type="submit">Store the key and test</button></form></div></details>')
    cloud = box("bigquery", "BigQuery", (f'Project {e(str(st.get("project") or bq.get("project")))}, with a test area and a live area'
                                         if chosen == "bigquery" else "Your own project, with a test area and a live area."), form)
    said = ""
    if st.get("tested"):
        said = '<p class="sm-note"><span class="good">The storage test passed.</span> I can create, load, read and remove a table there.</p>'
    elif st.get("problems"):
        said = ('<p class="sm-note"><span class="warn">The storage test did not pass, so nothing was switched.</span> '
                + " ".join(e(x) for x in st["problems"]) + "</p>")
    engineer = U.for_engineers("".join(f"<p>{e(x)}</p>" for x in st.get("lines") or []), eng)
    return U.card("Storage", cloud + local + said + '<p class="sm-note">More warehouses will be added here.</p>' + engineer,
                  lead="Where your tables are kept.", size="small", hid="setup-storage")


def _viz_card() -> str:
    return U.card("Visualization", '<div class="box"><div class="line"><b>Grafana, on this computer</b></div><div class="sm-note">'
                  "Dashboards are drawn in Grafana, which comes with the system: there is nothing to connect. You can ask "
                  "for a dashboard once your tables load, here at the end of setup or under Dashboards whenever you like."
                  "</div></div>", lead="Where your dashboards are shown.", size="small", hid="setup-viz")


def _changed_line(key: str, s: dict, busy: bool) -> str:
    """"Changed: … (was …)" after a correction, with Undo."""
    ch = s.get("changed") or {}
    if not ch.get("lines"):
        return ""
    return (f'<div class="line"><span class="info">Changed. {e(CH.told(ch["lines"]))}</span>'
            + ("" if busy else _post("undo", "Undo", {"key": key})) + "</div>")


def _doubts(key: str, s: dict, busy: bool) -> str:
    """What the person should look at on this source: the question, the rows it is about, the answers."""
    out = ""
    u = s.get("understanding") or {}
    for d in ID.doubts(s, lambda c: CH.col(u, c)):
        rows, buttons = "", ""
        if d["kind"] == "repeats":
            for ex in u["asked"].get("examples") or []:
                rows += (f'<p class="sm-note">{e(", ".join(ex["files"]))}</p>'
                         + _rows({"columns": ex["columns"], "rows": ex["rows"]}, s))
            buttons = (_post("repeats", "Separate records: keep every one", {"key": key, "answer": "keep"})
                       + _post("repeats", "Mistakes: report them to me", {"key": key, "answer": "report"}))
        elif d["kind"] == "quantity":
            buttons = _post("identifier", "Yes, it identifies a row", {"key": key})
        out += (f'<div class="says"><span class="warn">{e(d["text"])}</span></div>{rows}'
                + (f'<div class="line">{buttons}</div>' if buttons and not busy else ""))
    return out


def _understood_card(doc: dict, eng: bool, busy: bool) -> str:
    sources = doc["sources"]
    rows = ""
    for key, s in sources.items():
        u = s.get("understanding")
        if not u:
            continue
        correct = "" if busy else (
            '<details class="ask"><summary class="btn small">Correct</summary><div class="askbox">'
            f'<p>What is wrong about {e(u["name"])}? Say it in your own words: what it is called, what one row is, '
            "what identifies a row, what it belongs to.</p>"
            f'<form method="post" action="/setup/correct"><input type="hidden" name="key" value="{e(key)}">'
            '<textarea name="text" required placeholder="for example: one row is one visit, not one customer"></textarea>'
            '<button class="btn pri" type="submit">Send the correction</button></form></div></details>')
        f = s.get("facts") or {}
        cols = ""
        if u.get("columns") or f.get("columns"):
            cols = ('<details><summary>Its columns, and a few real rows</summary><ul class="plain">' + "".join(
                f'<li><b>{e(col_name(s, c["name"]))}</b>'
                + (f' <code class="mono">{e(c["name"])}</code>' if eng else "")
                + (f': {e(((u.get("columns") or {}).get(c["name"]) or {}).get("meaning") or "")}'
                   if ((u.get("columns") or {}).get(c["name"]) or {}).get("meaning") else "")
                + (f' <span class="sm-note">for example {e(", ".join(str(x) for x in c["examples"][:2]))}</span>' if c.get("examples") else "")
                + "</li>" for c in f.get("columns") or []) + "</ul>"
                + _rows(((doc.get("plan") or {}).get("samples") or {}).get(key) or s.get("sample") or {}, s) + "</details>")
        engineer = U.for_engineers(
            f'<p><code>{e(key)}</code> &middot; id <code>{e(s["id"])}</code> &middot; pattern <code>{e(str(f.get("pattern") or ""))}</code>'
            f' &middot; keys found <code>{e(str(f.get("keys") or []))}</code></p>', eng)
        rows += (f'<div class="und"><div class="text"><b>{e(u["name"])}</b>'
                 f'<div class="says">{e(u.get("meaning") or "")}</div>'
                 f'<div class="says">{e(understood_line(s, sources))}</div>'
                 f'{_changed_line(key, s, busy)}{_doubts(key, s, busy)}{cols}{engineer}</div>{correct}</div>')
    if not rows:
        return ""
    dropped = (doc.get("dropped") or {}).get("understand") or []
    last = doc.get("last_agent") or {}
    engineer = U.for_engineers(
        f'<p>setup agent session: <code>{e(str(last.get("dir") or ""))}</code> ({e(str(last.get("seconds") or ""))} s'
        f'{", " + e(str(last.get("error"))) if last.get("error") else ""})</p>'
        + ("<p>Dropped by the rules:</p><ul>" + "".join(f"<li>{e(x)}</li>" for x in dropped) + "</ul>" if dropped else ""), eng)
    return U.card("What I understood", rows + engineer, size="small", hid="setup-understood")


def _screen_a(doc: dict, ws, eng: bool, busy: bool, fixed: bool) -> str:
    cards = _data_card(doc, ws, eng, busy, fixed) + f'<div class="grid2">{_storage_card(doc, ws, eng, busy, fixed)}{_viz_card()}</div>'
    understood = _understood_card(doc, eng, busy)
    cards += understood
    if understood and not busy:
        cards += _post("confirm", "Continue to decisions", cls="big").replace('style="margin:0"', 'style="margin:0;align-self:flex-end"')
    return f'<div class="setup">{_conversation(doc, busy)}<div class="cards">{cards}</div></div>'


# ------------------------------------------------------------------ screen B: decide and preview
def _radio(name: str, value: str, label: str, on: bool, small: str = "") -> str:
    return (f'<label class="opt"><input type="radio" name="{e(name)}" value="{e(value)}"{" checked" if on else ""} form="dec">'
            f'<span>{e(label)}{f"<small>{small}</small>" if small else ""}</span></label>')


def _here_tz() -> str:
    from ... import workspace as WS
    return WS.local_timezone()


def _check(name: str, label: str, on: bool, small: str = "") -> str:
    return (f'<label class="opt"><input type="checkbox" name="{e(name)}" value="1"{" checked" if on else ""} form="dec">'
            f'<span>{e(label)}{f"<small>{small}</small>" if small else ""}</span></label>')


def _decisions(doc: dict, eng: bool, tz: str | None = None) -> str:
    d = {**D.defaults(), **(doc.get("decisions") or {})}
    sources, plan = doc["sources"], doc.get("plan") or {}
    dated = {k: s for k, s in sources.items() if (s.get("facts") or {}).get("cadence") not in (None, "static")}
    late = d["late"]
    seen = "; ".join(f'{(s.get("understanding") or {}).get("name") or k} usually arrives about '
                     f'{W.count(max(1, round(s["facts"]["arrival_hours"])), "hour")} after its period ends'
                     for k, s in dated.items() if s["facts"].get("arrival_hours") is not None)
    per = "".join(f'<label>{e((s.get("understanding") or {}).get("name") or k)}, hours after it is due'
                  f'<input type="number" name="late_{i}" min="0" max="336" step="0.5" form="dec" '
                  f'value="{late["per_source"].get(k, 1):g}"></label>' for i, (k, s) in enumerate(dated.items()))
    c1 = U.card("When should I call a file late?", '<div class="opts">'
                + "".join(_radio("late", k, v, late["choice"] == k) for k, v in D.LATE.items()) + "</div>"
                + (f'<details{" open" if late["choice"] == "per_source" else ""}><summary>Hours per source</summary>'
                   f'<div class="fields">{per}</div></details>' if per else "")
                + (f'<p class="sm-note">In the files I read: {e(seen)}.</p>' if seen else "")
                + U.for_engineers("<p>thresholds.yaml, <code>sources.&lt;id&gt;.freshness.late_tolerance_hours</code></p>", eng),
                lead="A late file holds the tables that depend on it, so nothing half-finished is shown.", size="small")
    c2 = U.card("If the same record arrives twice", '<div class="opts">'
                + "".join(_radio("twice", k, v, d["twice"] == k) for k, v in D.TWICE.items()) + "</div>"
                + f'<p class="sm-note">{e(D.NOT_YET["twice"])}</p>'
                + U.for_engineers("<p>treatment policy, kinds <code>duplicates.key</code> and <code>duplicates.row</code></p>", eng),
                lead="This happens when a partner sends a file again.", size="small")
    c3 = U.card("If a new column appears in a file", '<div class="opts">'
                + "".join(_radio("new_column", k, v, d["new_column"] == k) for k, v in D.NEW_COLUMN.items()) + "</div>"
                + f'<p class="sm-note">{e(D.NOT_YET["new_column"])}</p>'
                + U.for_engineers("<p>treatment policy, kind <code>schema.new_column</code></p>", eng),
                lead="It may be something you want in your reports, or it may be noise.", size="small")
    tables = {t["id"]: t for t in plan.get("tables") or []}
    alerts = ""
    for a in plan.get("alerts") or []:
        r = a["rule"]
        t = tables.get(r["table"])
        if t is None:
            continue
        alerts += _check(f'alert_{r["id"]}', r["name"], bool(d["alerts"].get(r["id"], True)),
                         e(f'On {t["name"]}. {D.limit_basis(a, t, sources)}')
                         + (f' <code class="mono">{e(r["kind"])} on {e(r["table"])}</code>' if eng else ""))
    looked = bool(plan.get("planned_at"))          # the plan proposes them: until it is in, nothing was looked for yet
    c4 = U.card("Real-world problems to tell you about",
                (f'<div class="opts">{alerts}</div>' if alerts else
                 '<p class="empty">I found none in this data that I can suggest with a clear limit.</p>'
                 if looked and plan.get("ok") else
                 '<p class="empty">I could not work these out this time; they come with the tables I propose.</p>'
                 if looked else
                 '<p class="empty" data-looking>I am still looking for these in your data; they appear here in a minute '
                 'or two, with the tables I propose.</p>')
                + '<p class="sm-note">Each is switched on once its table is built. Adding your own from here is not available yet.</p>',
                lead="These are correct data about something that went wrong in the business. I never change them.", size="small")
    told = d["told"]
    c5 = U.card("How should I reach you?", '<div class="opts">'
                + _check("told_at_once", "Email at once when something needs you", told["at_once"])
                + _check("told_summary", "One summary every morning", told["summary"])
                + f'</div><div class="fields"><label>The summary is sent at<input type="time" name="summary_time" form="dec" value="{e(told["summary_time"])}"></label></div>'
                + (f'<p class="sm-note" data-timezone="{e(tz)}">Times are in {e(tz)}, this workspace\'s time zone'
                   + (" (this computer's)" if tz == _here_tz() else "") + '. You can change it in Settings › People.</p>'
                   if tz else "")
                + f'<p class="sm-note">{e(D.NOT_YET["told"])}</p>', size="small")
    see = d.get("see") or D.defaults()["see"]
    sugg = D.see_suggestions(doc)
    skip = bool(see.get("skip")) and not see.get("request")     # only when chosen: the default is not to skip (X4)
    picks = "".join(f'<label class="opt"><input type="checkbox" name="see_q" value="{e(q)}"'
                    f'{" checked" if q in (see.get("questions") or []) else ""} form="dec"><span>{e(q)}</span></label>' for q in sugg)
    c6 = U.card("What do you want to see from this data?",
                '<input type="hidden" name="see_shown" value="1" form="dec">'
                + (f'<div class="opts" id="see-suggested">{picks}</div>' if picks else "")
                + '<div class="fields"><label for="see-text">In your own words (optional)</label>'
                f'<textarea class="ta" id="see-text" name="see_text" rows="2" maxlength="600" form="dec" '
                f'placeholder="e.g. how busy each station is, week by week">{e(see.get("text") or "")}</textarea></div>'
                + '<div class="opts">' + _check("see_skip", "Skip for now", skip, "You can ask for a dashboard under Dashboards whenever you like.")
                + "</div>"
                + '<p class="sm-note">Once your tables are loaded, I draft a dashboard from this and show it to you first. '
                  "Nothing is shown in Grafana until you accept it.</p>",
                lead="The questions are written from what I found in your files. Tick any, add your own, or skip.",
                size="small", hid="setup-see")
    return c1 + c2 + c3 + c4 + c5 + c6


def _will_build(doc: dict, eng: bool, busy: bool) -> str:
    plan, sources = doc.get("plan") or {}, doc["sources"]
    tables = plan.get("tables") or []
    if busy:
        return U.card("What I will build", '<p class="empty">I am working out which tables to build. This takes a minute '
                      "or two; the page shows them when I am done.</p>", size="small", hid="setup-plan")
    if not tables:
        return U.card("What I will build", '<p class="empty">I could not work out which tables to build. Nothing was changed.</p>'
                      + _post("plan", "Try again"), size="small", hid="setup-plan")
    kept = [t for t in tables if t.get("kept")]
    used = [k for k in sources if any(k in t["sources"] for t in kept)]
    unused = [k for k in sources if k not in used]
    samples = plan.get("samples") or {}

    def nm(k):
        return (sources[k].get("understanding") or {}).get("name") or k
    raw = "".join(f'<details><summary>{e(nm(k))}</summary><p>{e((sources[k].get("understanding") or {}).get("meaning") or "")} '
                  f'A few rows of the newest file:</p>{_rows(samples.get(k) or {}, None)}</details>' for k in used)
    clean = "".join(f'<details><summary>{e(nm(k))}</summary><p>{e(understood_line(sources[k], sources))} '
                    f'The same rows, with each value checked and given its type:</p>{_rows(samples.get(k) or {}, sources[k])}</details>'
                    for k in used)
    ready = ""
    for t in tables:
        ex = {}
        for c in t["columns"]:
            frm = c.get("from")
            smp = samples.get(frm["source"]) if frm else None
            if smp and frm["column"] in smp.get("columns", []) and smp.get("rows"):
                ex[c["id"]] = smp["rows"][0][smp["columns"].index(frm["column"])]
        cols = "".join(f'<li><b>{e(c["name"])}</b>' + (f' <code class="mono">{e(c["id"])}</code>' if eng else "")
                       + (f': {e(c["meaning"])}' if c["meaning"] else "")
                       + (f' <span class="sm-note">for example {e(ex[c["id"]])}, from {e(nm(c["from"]["source"]))}</span>' if c["id"] in ex
                          else ' <span class="sm-note">worked out when the table is built</span>' if not c.get("from") else "")
                       + "</li>" for c in t["columns"])
        acts = ""
        if t.get("kept"):
            acts = ('<div class="acts"><details class="ask"><summary class="btn small">Rename</summary><div class="askbox">'
                    f'<input type="text" name="name_{e(t["id"])}" form="dec" value="{e(t["name"])}" aria-label="New name">'
                    f'<button class="btn pri" type="submit" form="dec" formaction="/setup/table" name="rename" value="{e(t["id"])}">Save the name</button>'
                    '</div></details>'
                    f'<button class="btn small" type="submit" form="dec" formaction="/setup/table" name="drop" value="{e(t["id"])}">Do not build</button></div>')
        else:
            acts = (f'<div class="acts"><button class="btn small" type="submit" form="dec" formaction="/setup/table" name="keep" value="{e(t["id"])}">Build it after all</button></div>')
        ready += (f'<div class="box{" ready" if t.get("kept") else ""}" style="{"" if t.get("kept") else "opacity:.7"}">'
                  f'<div class="line"><b>{e(t["name"])}</b>{"" if t.get("kept") else " <span class=quiet>Not built</span>"}'
                  + (f' <code class="mono">{e(t["id"])}</code>' if eng else "") + "</div>"
                  f'<div class="sm-note">{e(t["meaning"])} {e(t["row"])}</div>'
                  f'<div class="sm-note">Built from {e(", ".join(nm(k) for k in t["sources"]))}.</div>'
                  f'<details><summary>Its columns</summary><ul class="plain">{cols}</ul></details>'
                  + U.for_engineers(f'<p>{e(t.get("how") or "")}</p>', eng, "How it is built") + acts + "</div>")
    dropped = (doc.get("dropped") or {}).get("plan") or []
    last = doc.get("last_agent") or {}
    body = (f'<div class="box"><div class="cap">Raw</div><div class="line">{W.count(len(used), "source")}, kept exactly as delivered</div>{raw}</div>'
            '<div class="join">checked, typed, repeats removed</div>'
            f'<div class="box"><div class="cap">Cleaned</div><div class="line">One clean table per source</div>{clean}</div>'
            '<div class="join">joined and summarised</div>'
            f'<div class="cap">Ready to use</div>{ready}'
            + (f'<p class="sm-note">Not used by any of these tables, so not loaded for now: {e(", ".join(nm(k) for k in unused))}.</p>' if unused else "")
            + _post("plan", "Propose the tables again")
            + U.for_engineers(f'<p>setup agent session: <code>{e(str(last.get("dir") or ""))}</code></p>'
                              + ("<p>Dropped by the rules:</p><ul>" + "".join(f"<li>{e(x)}</li>" for x in dropped) + "</ul>" if dropped else ""), eng))
    return U.card("What I will build", body, size="small", hid="setup-plan")


def _screen_b(doc: dict, eng: bool, busy: bool, tz: str | None = None) -> str:
    plan = doc.get("plan") or {}
    kept = [t for t in plan.get("tables") or [] if t.get("kept")]
    go = ""
    if kept and not busy:
        go = ('<div class="sm-note">Everything is built and checked in a test area first. Pressing the button is your approval: '
              "what passes is then loaded for real, and your decisions are set.</div>"
              '<button class="big" type="submit" form="dec" formaction="/setup/build">Build my pipelines</button>')
    return ('<form id="dec" method="post" action="/setup/decide"><input type="hidden" name="decisions" value="1"></form>'
            f'<div class="setup b"><div class="decide">{_decisions(doc, eng, tz)}</div>'
            f'<div class="will">{_will_build(doc, eng, busy)}{go}</div></div>')


def given(form: dict, doc: dict) -> dict:
    """The decisions a posted form of screen B carries (for decisions.clean)."""
    def f(k, default=""):
        return (form.get(k) or [default])[0].strip()
    dated = [k for k, s in doc["sources"].items() if (s.get("facts") or {}).get("cadence") not in (None, "static")]
    alerts = (doc.get("plan") or {}).get("alerts") or []
    return {"late": {"choice": f("late", "1h"), "per_source": {k: f(f"late_{i}", "1") for i, k in enumerate(dated)}},
            "twice": f("twice"), "new_column": f("new_column"),
            "alerts": {a["rule"]["id"]: bool(f(f'alert_{a["rule"]["id"]}')) for a in alerts},
            "told": {"at_once": bool(f("told_at_once")), "summary": bool(f("told_summary")), "summary_time": f("summary_time")},
            "see": {"shown": bool(f("see_shown")), "skip": bool(f("see_skip")), "text": f("see_text"),
                    "questions": [q for q in form.get("see_q") or [] if q.strip()]}}


# ------------------------------------------------------------------ step 5: the build
def _screen_build(doc: dict, eng: bool) -> str:
    b = doc.get("build") or {}
    plan = {t["id"]: t for t in (doc.get("plan") or {}).get("tables") or []}
    running = b.get("status") == "running"
    tone = {"done": "good", "failed": "warn", "running": "info", "waiting": "quiet"}
    word = {"done": "Ready", "failed": "Not built", "running": "Working", "waiting": "Waiting"}
    start = b.get("start") or {}
    items = (f'<div class="item"><div class="text"><div class="title">Getting the system ready '
             f'<span class="{tone.get(start.get("status"), "quiet")}">{word.get(start.get("status"), "")}</span></div>'
             f'<div class="says">{e(start.get("said") or "")} {e(start.get("can") or "")}</div></div></div>')
    for tid, t in (b.get("tables") or {}).items():
        retry = _post("retry", "Try again", {"id": tid}) if t["status"] == "failed" and not running else ""
        engineer = U.for_engineers(
            (f'<p>job <a href="/jobs/{e(str(t["job_id"]))}"><code>{e(str(t["job_id"]))}</code></a></p>' if t.get("job_id") else "")
            + (f'<p>recorded error: <code>{e(str(t.get("error")))}</code></p>' if t.get("error") else "")
            + f'<p>table <code>{e(tid)}</code>, attempt {int(t.get("attempts") or 0)}</p>', eng)
        items += (f'<div class="item"><div class="text"><div class="title">{e((plan.get(tid) or t)["name"])} '
                  f'<span class="{tone[t["status"]]}">{word[t["status"]]}</span></div>'
                  f'<div class="says">{e(t.get("said") or "")} {e(t.get("can_said") or "") if t["status"] == "failed" else ""}</div>'
                  f'{engineer}</div><div class="acts">{retry}</div></div>')
    applied = ""
    if b.get("applied"):
        applied = U.card("Your decisions", '<ul class="plain">' + "".join(
            f'<li>{"" if a["ok"] else "<span class=warn>Not set.</span> "}{e(W.scrub(a["said"]))}</li>' for a in b["applied"]) + "</ul>",
            size="small")
    names = b.get("names") or {}
    eng_names = U.for_engineers(f'<p>names saved: <code>{e(str(names.get("saved")))}</code>; left out: '
                                f'<code>{e(str(names.get("left_out")))}</code> {e(str(names.get("error") or ""))}</p>'
                                + (f'<p>error: <code>{e(str(b.get("error")))}</code></p>' if b.get("error") else ""), eng and bool(b))
    done = [t for t in (b.get("tables") or {}).values() if t["status"] == "done"]
    end = ""
    if done:
        end = '<a class="big" href="/">Open Home</a>'
    elif b.get("status") == "failed":
        end = ('<p class="sm-note">Nothing was built. Each line above says why and what you can do. Your answers are kept: '
               "you can try again.</p>")
    lead = ("I carry on if you close this page." if running else
            "All of it is built and loaded." if b.get("status") == "done" else
            "Some of it is built; the rest says why not." if b.get("status") == "partial" else "It did not get built.")
    return (f'<div class="setup step5"><div class="decide">{U.card("Progress", items + eng_names, lead=lead, size="small", hid="setup-build")}'
            f'{end}</div><div class="will">{applied}</div></div>')


# ------------------------------------------------------------------ the page
def render(doc: dict, ws, eng: bool, flash: str = "", err: bool = False, has_pipelines: bool = False) -> str:
    step = int(doc.get("step") or 1)
    building = (doc.get("build") or {}).get("status") == "running"
    busy = (doc.get("work") or {}).get("status") == "running"
    if step <= S.EXPLAIN:
        add = doc.get("mode") == "add"
        return _shell("Tell me about your data" if not add else "Add more of your data",
                      "Connect where it lives, describe it in your own words, and check that I understood it.",
                      _screen_a(doc, ws, eng, busy, fixed=has_pipelines), doc, eng, flash, err, busy, has_pipelines)
    if step <= S.PREVIEW:
        return _shell("A few decisions only you can make",
                      "I chose a sensible answer for each. Change any of them now or later.",
                      _screen_b(doc, eng, busy, getattr(ws, "timezone", None)), doc, eng, flash, err, busy, has_pipelines)
    return _shell("Building your pipelines", "Each table is built and checked in the test area first, then loaded.",
                  _screen_build(doc, eng), doc, eng, flash, err, building, has_pipelines)


WAIT = ("<!doctype html><html lang=en><head><meta charset=utf-8><meta name=viewport content='width=device-width,initial-scale=1'>"
        "<title>One moment</title><style>body{font:15px/1.5 Inter,system-ui,sans-serif;background:#F6F7F9;color:#0F172A;padding:48px}</style>"
        "<script>function go(){fetch('/setup',{cache:'no-store'}).then(function(r){if(r.ok)location.replace('/setup__Q__');else setTimeout(go,700)})"
        ".catch(function(){setTimeout(go,700)})}setTimeout(go,1500)</script></head><body><p>One moment: I am taking that in.</p>"
        "<noscript><p><a href='/setup'>Continue</a></p></noscript></body></html>")


def wait_page(msg: str) -> str:
    """Shown while the service restarts to read a new folder or storage; comes back by itself."""
    from urllib.parse import quote
    return WAIT.replace("__Q__", "?msg=" + quote(msg) if msg else "")
