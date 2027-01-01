"""The setup conversation, as pages: from "tell me about your data" to loaded tables.

Five screens, one per step (setup/flow.py does the work; this only shows the session):

    1 Connect   where the data is, and where the tables are kept (with the names it will use there)
    2 Explain   the conversation on the left; on the right one row per source, those to check first; a
                row opens its panel (/setup?source=<key>): columns, rows, links, "Fix this"
    3 Decide    one row per decision, each an existing setting with its default; then what the person
                wants to see
    4 Preview   what will be built, the alerts proposed, the sources no table uses, "Something
                missing?", and the one button that confirms it
    5 Build     the build, table by table, in plain words

Every field a person types in is kept as it changes (forms with ``data-draft``; flow.py ``draft``) and
shown again from there. Everything shown about the data is the profile's or a row read from the files.
The plain view shows names and meanings; the engineer view adds ids, what was written and run, and
what the rules dropped from an agent's answer.
"""
from __future__ import annotations

from html import escape as e
from pathlib import Path
from urllib.parse import quote

from ...generation import notes as NT
from ...setup import changes as CH
from ...setup import decisions as D
from ...setup import howmany as HM
from ...setup import identity as ID
from ...setup import session as S
from ...setup import survey as SV
from . import frame as U
from . import kit as K
from . import words as W

# its look is in static/datautonomic.css (the one style sheet), under "the setup conversation"


def _free(doc: dict) -> bool:
    """May the person walk between the steps? Not while tables are built, nor once some are."""
    return (doc.get("build") or {}).get("status") in (None, "", "failed")


def _pills(doc: dict) -> str:
    from ...setup.flow import reached
    step, far = int(doc.get("step") or 1), reached(doc)
    out = ""
    for i, name in enumerate(S.STEPS, 1):
        if i == step:
            out += f'<span class="on" aria-current="step">{i} {name}</span>'
        elif i <= far and _free(doc):
            out += (f'<form method="post" action="/setup/go"><input type="hidden" name="step" value="{i}">'
                    f'<button class="seen" type="submit" title="Go to this step">{i} {name}</button></form>')
        else:
            out += f"<span>{i} {name}</span>"
    return f'<div class="pills" aria-label="Steps">{out}</div>'


def signature(doc: dict) -> str:
    """What the page shows of the work going on: the page is read again when it changes (app.js)."""
    import hashlib
    import json
    b = doc.get("build") or {}
    seen = [doc.get("step"), (doc.get("work") or {}).get("status"), len(doc.get("messages") or []), b.get("status"),
            (b.get("start") or {}).get("status"), (b.get("landing") or {}).get("status"), (b.get("finish") or {}).get("status"),
            [[t.get("status"), t.get("said")] for t in (b.get("tables") or {}).values()]]
    return hashlib.sha1(json.dumps(seen, default=str).encode()).hexdigest()[:12]


def _shell(title: str, sub: str, body: str, doc: dict, eng: bool, flash: str, err: bool, busy: bool, home: bool) -> str:
    """The setup conversation in the one layout (kit.shell): its steps under the heading."""
    back = K.btn("Back to Home", "/", ghost=True, sm=True) if home else ""   # a workspace with tables already
    inner = (f'<div id="live-region" style="display:contents" data-setup="{signature(doc)}"{" data-busy" if busy else ""}>'
             f"{K.head(title, sub, _pills(doc) + back)}{body}</div>"
             '<p class="faint" style="font-size:12.5px">' + ("" if doc.get("build") else "Nothing is built or changed until you confirm it. ")
             + "Every answer is written into the record of decisions, and what you type is kept as you type it.</p>")
    return K.shell("Set up your data", "settings", inner, eng, K.Ctx.light(None, "/setup"), crumb=[("Settings", "/settings")],
                   flash=flash, flash_error=err)


def _nav(doc: dict, forward: str = "", busy: bool = False) -> str:
    """Back, and the way on (``forward``: html), at the foot of a screen."""
    step = int(doc.get("step") or 1)
    back = _post("go", "Back", {"step": step - 1}) if step > 1 and _free(doc) else "<span></span>"
    wait = '<span class="faint">I am still working on this step.</span>' if busy else ""
    return f'<div class="stepnav">{back}<span class="sp"></span>{wait}{forward}</div>'


def _kept(doc: dict, form: str, name: str, default: str = "") -> str:
    """What stands in a field: what was typed last, else what is settled."""
    v = ((doc.get("draft") or {}).get(form) or {}).get(name)
    return v[0] if v else default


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
        parts.append("A row is identified by " + ID.in_words(u["key"], lambda c: col_name(src, c)) + ".")
    elif asked.get("answer") == "report":
        parts.append(f"A row is identified by {ID.in_words(asked['columns'], lambda c: col_name(src, c))}; rows that share them "
                     "are mistakes, reported to you.")
    elif asked and not asked.get("answer"):
        parts.append("What identifies a row is not settled yet.")
    elif f:
        parts.append("Nothing identifies a row: each row counts as its own.")
    if ID.clock_columns(src) and u.get("time_zone"):
        parts.append(f"Its times are {CH.zone(u)}." if u["time_zone"] != "unknown" else "Whose clock its times are is not known.")
    for ln in u.get("links") or []:
        to = sources.get(ln["to"]) or {}
        parts.append(f"{col_name(src, ln['column'])} links it to {(to.get('understanding') or {}).get('name') or ln['to']}.")
    return " ".join(p.strip() for p in parts if p and p.strip())


def _rows(sample: dict, src: dict | None = None) -> str:
    if not sample or not sample.get("rows"):
        return '<p class="empty">No rows could be read for a preview.</p>'
    names, rows = [col_name(src, c) if src else c for c in sample["columns"]], sample["rows"][:3]
    # one line per column, so that a source with many columns fits its panel
    return K.table(["Column"] + [f"Row {i}" for i in range(1, len(rows) + 1)],
                   [[n] + [r[i] if i < len(r) else "" for r in rows] for i, n in enumerate(names)]).replace(
                       'class="t stack"', 'class="t stack peek"')


# ------------------------------------------------------------------ screen A: connect and explain
def _conversation(doc: dict, busy: bool) -> str:
    out = ""
    for m in doc["messages"][-40:]:
        out += f'<div class="bub {"me" if m["who"] == "me" else "sys"}">{e(m["text"])}</div>'
    if busy:
        task = (doc.get("work") or {}).get("task")
        out += ('<div class="bub wait">' + ("I am reading your files and putting what I see into words. "
                                             if task == "understand" else "I am looking at your folder again. " if task == "look" else "I am working out which tables to build. ")
                + "This takes a minute or two; the page shows it when I am done.</div>")
    hint = ("Say more, or correct something" if doc.get("understood_at") else
            "What does your business do, where does each of these come from, and what do you want to know from them?")
    send = ('<form class="send" method="post" action="/setup/say" data-draft="say">'
            f'<textarea name="text" aria-label="Message" rows="3" maxlength="4000" placeholder="{e(hint)}">{e(_kept(doc, "say", "text"))}</textarea>'
            f'<button type="submit"{" disabled" if busy else ""}>Send</button></form>')
    # the newest message stays in view (app.js) and the box to type in stands under it
    return ('<section class="card chat"><div class="cap">Conversation</div>'
            f'<div class="log" id="setup-log" tabindex="0" aria-label="Conversation">{out}</div>{send}</section>')


def _folders(s: dict, busy: bool) -> str:
    """Folders with the same columns that are taken as one source: which ones, and the way to keep them apart."""
    parts = s.get("parts") or {}
    if not parts:
        return ""
    names = [v for vs in parts.values() for v in vs]
    return (f'<div class="sm-note" data-folders>These {len(names)} folders have the same columns, so I take them as one source, and the '
            f'folder is one of its columns: {e(", ".join(names[:20]))}{f" and {len(names) - 20} more" if len(names) > 20 else ""}. '
            + ("" if busy else _post("folders", "Keep them apart", {"key": s["key"], "together": "0"}, "btn ghost sm")) + "</div>")


def _data_card(doc: dict, ws, eng: bool, busy: bool, fixed: bool) -> str:
    later = int(doc.get("step") or 1) >= S.BUILD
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
            + (f' <code class="mono">{e(s["key"])}</code>' if eng else "") + _folders(s, busy or later) + "</li>" for s in sources.values()) + "</ul>"
        if data.get("apart") and not busy and not later:
            listing += '<p class="sm-note">Folders you keep apart: ' + "".join(
                f'{e(k)} {_post("folders", "Take them as one source", {"key": k, "together": "1"}, "btn ghost sm")}' for k in data["apart"]) + "</p>"
    bad = ""
    if doc.get("unreadable"):
        bad = ('<div class="cap">What I cannot read yet</div><ul class="plain">' + "".join(
            f'<li><b>{e(u["what"])}</b> ({W.count(u["files"], "file")}). {e(u["why"])}</li>' for u in doc["unreadable"]) + "</ul>")
    form = ""
    if not fixed and not busy:
        form = ('<form method="post" action="/setup/data" class="fields" data-draft="data"><label>The folder your files are in, or a database '
                'file, on this computer<input type="text" name="path" placeholder="for example ~/Documents/company-data"'
                f' value="{e(_kept(doc, "data", "path", str(data.get("path") or "") if eng else ""))}"></label>'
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
    names = ", ".join(f'<span class="mono">{e(x)}</span>' for x in datasets(ws))
    form = ('<details class="ask"' + (" open" if (doc.get("draft") or {}).get("storage") and chosen != "bigquery" else "")
            + '><summary class="btn small">' + ("Change the project" if chosen == "bigquery" else "Use BigQuery")
            + '</summary><div class="askbox"><form method="post" action="/setup/storage" data-draft="storage">'
            '<input type="hidden" name="backend" value="bigquery">'
            f'<label class="sm-note">Project id<br><input type="text" name="project" value="{e(_kept(doc, "storage", "project", str(bq.get("project") or "")))}"></label>'
            f'<label class="sm-note">Location, for example EU or US<br><input type="text" name="location" value="{e(_kept(doc, "storage", "location", str(bq.get("location") or "")))}"></label>'
            '<label class="sm-note">Where the key file is on this computer (its path, not its contents). Leave empty when '
            'the key is already stored.<br><input type="text" name="key_file" autocomplete="off" placeholder="~/Downloads/key.json"></label>'
            '<p class="sm-note">I store the key in this computer\'s Keychain and never show it. Then I test the storage.</p>'
            f'<p class="sm-note">These datasets are made in that project, if they are not there yet: {names}.</p>'
            '<button class="btn pri" type="submit">Store the key and test</button></form></div></details>')
    cloud = box("bigquery", "BigQuery", (f'Project {e(str(st.get("project") or bq.get("project")))}, with a test area and a live area.'
                                         if chosen == "bigquery" else "Your own project, with a test area and a live area.")
                + f" It uses these datasets: {names}.", form)
    said = ""
    if st.get("tested"):
        said = '<p class="sm-note"><span class="good">The storage test passed.</span> I can create, load, read and remove a table there.</p>'
    elif st.get("problems"):
        said = ('<p class="sm-note"><span class="warn">The storage test did not pass, so nothing was switched.</span> '
                + " ".join(e(x) for x in st["problems"]) + "</p>")
    engineer = U.for_engineers("".join(f"<p>{e(x)}</p>" for x in st.get("lines") or []), eng)
    return U.card("Storage", cloud + local + said + '<p class="sm-note">More warehouses will be added here.</p>' + engineer,
                  lead="Where your tables are kept.", size="small", hid="setup-storage")


def datasets(ws) -> list:
    """The BigQuery datasets this workspace uses (or would use), every layer, live and test."""
    from ...runtime.storage import workspace as SW
    bq = SW.config(ws)["bigquery"]
    return [str(SW.dataset_of(bq, area, layer)) for layer in SW.LAYERS for area in ("live", "test")]


GRAFANA = "Dashboards are drawn in Grafana, which comes with the system, once your tables load; there is nothing to connect."


def _undo(key: str, busy: bool) -> str:
    return "" if busy else _post("undo", "Undo", {"key": key}, "btn ghost sm")


def _changed_mark(key: str, s: dict, busy: bool) -> str:
    """On its row a changed source is only marked; what changed is told in its panel (brief X7)."""
    return K.chip("Changed", "acc") + _undo(key, busy) if (s.get("changed") or {}).get("lines") else ""


def _what_changed(key: str, s: dict, busy: bool) -> str:
    """In the panel: what each change made it, and what it was."""
    lines = (s.get("changed") or {}).get("lines") or []
    if not lines:
        return ""
    return ('<h3>What changed</h3><ul class="plain" data-changed>' + "".join(f"<li>{e(CH.line(c))}</li>" for c in lines)
            + f"</ul>{_undo(key, busy)}")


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
        elif d["kind"] == "none":
            rows = "" if busy else (f'<form method="post" action="/setup/identifier" class="fields"><input type="hidden" name="key" value="{e(key)}">{_EVERYWHERE}'
                                    '<button class="btn small" type="submit">Nothing does: count every row</button></form>')
        elif d["kind"] == "alone" and not busy:
            rows = rhythm_form(key, s)
        elif d["kind"] == "zone" and not busy:
            rows = zone_form("/setup/zone", {"key": key}, u.get("time_zone") or "", everywhere=True)
        out += (f'<div class="says"><span class="warn">{e(d["text"])}</span></div>{rows}'
                + (f'<div class="line">{buttons}</div>' if buttons and not busy else ""))
    return out


_EVERYWHERE = '<label class="check"><input type="checkbox" name="everywhere" value="1"> The same for every other source I am asked about</label>'


def rhythm_form(key: str, s: dict) -> str:
    """How often a source comes of which there is one file: only what its name allows is offered."""
    from ... import rhythm as R
    f = s.get("facts") or {}
    now, days = f.get("cadence"), f.get("days") or {}
    week = (days.get("weekdays") or [None])[0] if len(days.get("weekdays") or []) == 1 else None
    may = [c for c in R.STATED if not R.fits({"cadence": c, "weekday": week}, days) and not (c == "weekly" and not week)]
    may.sort(key=lambda c: c != now)
    return (f'<form method="post" action="/setup/rhythm" class="fields"><input type="hidden" name="key" value="{e(key)}">'
            f'<label>It comes<select name="comes" required>{"".join(f"<option value={chr(34)}{c}{chr(34)}>{e(R.arrives(c, week))}</option>" for c in may)}</select></label>'
            f'{_EVERYWHERE}<button class="btn small" type="submit">Save</button></form>')


def zone_form(action: str, hidden: dict, now: str, everywhere: bool = False, label: str = "The clock its times are written by") -> str:
    """The question whose clock a source's times are: every zone there is, or "nobody knows"."""
    from ... import moments as MO
    here = _here_tz()
    first = [z for z in dict.fromkeys([now, here, "UTC"]) if z and z != MO.UNKNOWN]
    opts = "".join(f'<option value="{e(z)}"{" selected" if z == now else ""}>{e(z.replace("_", " "))}'
                   f'{" (this computer)" if z == here else " (world time)" if z == "UTC" else ""}</option>' for z in first)
    opts += "".join(f'<option value="{e(z)}">{e(z.replace("_", " "))}</option>' for z in MO.zones() if z not in first)
    return (f'<form method="post" action="{e(action)}" class="fields">'
            + "".join(f'<input type="hidden" name="{e(k)}" value="{e(v)}">' for k, v in hidden.items())
            + f'<label>{e(label)}<select name="zone" required>'
            + ("" if now and now != MO.UNKNOWN else '<option value="" selected disabled>Choose a zone</option>')
            + opts + f'<option value="{MO.UNKNOWN}"{" selected" if now == MO.UNKNOWN else ""}>I do not know it</option></select></label>'
            + (_EVERYWHERE if everywhere else "")
            + '<button class="btn small" type="submit">Save</button></form>')


def _what_it_is(u: dict) -> str:
    return " ".join(x for x in (str(u.get("meaning") or ""), str(u.get("row") or "")) if x)


def _identified(s: dict) -> str:
    """The identifier, or what stands in its place, in a few words."""
    u, name = s.get("understanding") or {}, (lambda c: col_name(s, c))
    asked = u.get("asked") or {}
    if u.get("key"):
        return ID.in_words(u["key"], name)
    if asked.get("answer") == "report":
        return ID.in_words(asked["columns"], name)
    if asked and not asked.get("answer") or not asked and not u.get("key_confirmed"):
        return "Not settled yet"
    return "Nothing: each row counts"


def _why(doubts: list) -> str:
    """Why a source is to be checked, in a few words; the panel says it whole."""
    return doubts[0]["why"] + (f" (and {len(doubts) - 1} more)" if len(doubts) > 1 else "")


def _understood_card(doc: dict, eng: bool, busy: bool, open_: str = "") -> str:
    """One row per source, the ones to check first; a row opens the source's panel."""
    known = [(k, s, ID.doubts(s, lambda c, s=s: col_name(s, c))) for k, s in doc["sources"].items() if s.get("understanding")]
    if not known:
        return ""
    rows = ""
    for key, s, doubt in sorted(known, key=lambda x: not x[2]):
        u, f = s["understanding"], s.get("facts") or {}
        href = f"/setup?source={quote(key, safe='')}"
        n = len(u.get("links") or [])
        cells = (("Source", f'<a class="rowlink" href="{e(href)}"><b>{e(u["name"])}</b></a>'
                            f'<span class="sub" title="{e(_what_it_is(u))}">{e(_what_it_is(u))}</span>{_changed_mark(key, s, busy)}'),
                 ("Arrives", "No schedule" if f.get("cadence") == "static" and not f.get("rhythm_told") else e(str(f.get("arrives") or "").split(":")[0])), ("Identified by", e(_identified(s))),
                 ("Links", str(n) if n else "None"),
                 ("Status", K.chip("Check this", "warn") + f'<span class="why" data-why title="{e(_why(doubt))}">{e(_why(doubt))}</span>' if doubt
                  else K.chip("Looks right", "ok")))
        rows += (f'<tr data-href="{e(href)}"{" class=on" if key == open_ else ""}>'
                 + "".join(f'<td data-l="{lab}"><div class="one"{" title=" + chr(34) + body + chr(34) if lab in ("Arrives", "Identified by") else ""}>{body}</div></td>' for lab, body in cells) + "</tr>")
    n = sum(1 for x in known if x[2])
    dropped = (doc.get("dropped") or {}).get("understand") or []
    last = doc.get("last_agent") or {}
    engineer = U.for_engineers(
        f'<p>setup agent session: <code>{e(str(last.get("dir") or ""))}</code> ({e(str(last.get("seconds") or ""))} s'
        f'{", " + e(str(last.get("error"))) if last.get("error") else ""})</p>'
        + ("<p>Dropped by the rules:</p><ul>" + "".join(f"<li>{e(x)}</li>" for x in dropped) + "</ul>" if dropped else ""), eng)
    fresh = [s for _, s, _ in known if (s["understanding"] or {}).get("new")]
    if fresh:
        engineer = ('<div class="note acc">' + e(f"{W.count(len(fresh), 'source')} came into the folder after I read it: "
                    + ", ".join(s["understanding"]["name"] for s in fresh)) + ". I know the columns, and have not put them into words yet. "
                    + ("" if busy else _post("new", "Read them", {})) + "</div>") + engineer
    lead = ((f"{W.count(n, 'source')} to check first. " if n else "") + "Open a source to see its columns and rows, and to fix "
            "what is wrong about it.")
    return K.card("What I understood", f'<p class="bd muted" style="padding-bottom:0">{e(lead)}</p>'
                  '<div class="tw" id="setup-sources"><table class="t stack srcs"><thead><tr><th>Source</th><th>Arrives</th><th>Identified by</th>'
                  f'<th>Links</th><th>Status</th></tr></thead><tbody>{rows}</tbody></table></div>' + engineer, hid="setup-understood")


def _panel(doc: dict, key: str, eng: bool, busy: bool) -> str:
    """The side panel of one source: what to check, "Fix this", its links, its columns, real rows."""
    s = (doc.get("sources") or {}).get(key) or {}
    u, f = s.get("understanding"), s.get("facts") or {}
    if not u:
        return ""
    names = {c["name"]: (u.get("columns") or {}).get(c["name"]) or {} for c in f.get("columns") or []}
    facts_of = {c["name"]: c for c in f.get("columns") or []}
    from ... import roles as RO                                      # a link that is understood is what makes a column refer to something
    for ln in u.get("links") or []:
        to = ((doc["sources"].get(ln["to"]) or {}).get("understanding") or {}).get("name") or ln["to"]
        if (facts_of.get(ln["column"]) or {}).get("role"):
            facts_of[ln["column"]] = {**facts_of[ln["column"]], "role": RO.IDENTIFIER, "role_why": f"it refers to a record of {to}"}
    cols = "".join(
        f'<li><b>{e(v.get("name") or c)}</b>' + (f' <code class="mono">{e(c)}</code>' if eng else "")
        + (f': {e(v["meaning"])}' if v.get("meaning") else "") + _its_role(facts_of.get(c) or {})
        + (f' <span class="sm-note">for example {e(", ".join(str(x) for x in ex[:2]))}</span>' if ex else "") + "</li>"
        for c, v, ex in ((c["name"], names[c["name"]], c.get("examples") or []) for c in f.get("columns") or []))
    links = "".join(f'<li>{e(col_name(s, ln["column"]))} is the '
                    f'{e(col_name(doc["sources"].get(ln["to"]) or {}, ln["to_column"]))} of '
                    f'{e(((doc["sources"].get(ln["to"]) or {}).get("understanding") or {}).get("name") or ln["to"])}</li>'
                    for ln in u.get("links") or [])
    fix = (f'<form method="post" action="/setup/correct" data-draft="fix:{e(key)}"><input type="hidden" name="key" value="{e(key)}">'
           '<label class="lbl" for="fix-text">What is wrong here?</label>'
           '<textarea class="ta" id="fix-text" name="text" rows="3" required maxlength="1000" '
           f'placeholder="for example: one row is one visit, not one customer">{e(_kept(doc, f"fix:{key}", "text"))}</textarea>'
           '<p class="sm-note">Say it in your own words: what it is called, what one row is, what identifies a row, what it belongs to.</p>'
           f'<button class="btn primary" type="submit"{" disabled" if busy else ""}>Fix this</button></form>')
    working = ('<div class="note acc">I am working through your correction. It takes a minute or two.</div>' if busy else "")
    engineer = U.for_engineers(
        f'<p><code>{e(key)}</code> &middot; id <code>{e(s["id"])}</code> &middot; pattern <code>{e(str(f.get("pattern") or ""))}</code>'
        f' &middot; keys found <code>{e(str(f.get("keys") or []))}</code></p>', eng)
    return (f'<aside class="panel" id="source-panel" aria-label="{e(u["name"])}"><div class="hd"><h2>{e(u["name"])}</h2><span class="sp"></span>'
            f'{K.btn("Close", "/setup", sm=True)}</div><div class="bd vstack">{working}'
            f'<p>{e(u.get("meaning") or "")}</p><p class="says">{e(understood_line(s, doc["sources"]))}</p>'
            f'{_doubts(key, s, busy)}{_what_changed(key, s, busy)}{fix}'
            + f'<h3>What it links to</h3>{f"<ul class=plain>{links}</ul>" if links else "<p class=muted>Nothing.</p>"}'
            + f'<h3>Its columns</h3><ul class="plain">{cols}</ul><h3>A few rows of its newest file</h3>'
            + _rows(((doc.get("plan") or {}).get("samples") or {}).get(key) or s.get("sample") or {}, s) + engineer + "</div></aside>")


def _its_role(c: dict) -> str:
    """What the values of a column say it is (roles.py), and what stands for "no value" in it."""
    if not c.get("role"):
        return ""
    marks = c.get("missing_values") or []
    return (f' <span class="sm-note">I take it as: {e(c["role"])}, because {e(c.get("role_why") or "")}.'
            + (f' {e(", ".join(marks))} in it means that there is no value.' if marks else "") + "</span>")


def _screen_connect(doc: dict, ws, eng: bool, busy: bool, fixed: bool) -> str:
    ready = bool(doc.get("sources")) and (doc.get("storage") or {}).get("chosen")
    why = "" if ready else ('<span class="faint">' + ("Choose where your tables are kept to go on." if doc.get("sources")
                                                       else "Connect a folder to go on.") + "</span>")
    on = ('<form method="post" action="/setup/connected"><button class="btn primary" type="submit"'
          + ("" if ready and not busy else " disabled") + ">Continue</button></form>")
    return (f'<div class="cards">{_data_card(doc, ws, eng, busy, fixed)}{_storage_card(doc, ws, eng, busy, fixed)}'
            f'<p class="muted">{e(GRAFANA)}</p></div>' + _nav(doc, why + on))


def _screen_explain(doc: dict, eng: bool, busy: bool, source: str = "") -> str:
    understood = _understood_card(doc, eng, busy, source)
    right = understood or K.card("What I understood", '<p class="empty">' + (
        "I am reading your files. What I understand of each source appears here." if busy else
        "Tell me about your business on the left. I then read your files, and what I understand of each source appears here.")
        + "</p>", pad=True, hid="setup-understood")
    go = ('<form method="post" action="/setup/confirm"><button class="btn primary" type="submit"'
          + ("" if understood and not busy else " disabled") + ">Continue</button></form>")
    # brief X7: this screen fits the window; the conversation, the sources and the panel scroll inside themselves
    panel = _panel(doc, source, eng, busy)
    return (f'<div class="setup fit{" open" if panel else ""}">{_conversation(doc, busy)}<div class="cards">{right}</div>{panel}</div>'
            + _nav(doc, go, busy))


# ------------------------------------------------------------------ screens 3 and 4: decide, preview
def _radio(name: str, value: str, label: str, on: bool, small: str = "", form: str = "dec") -> str:
    return (f'<label class="opt"><input type="radio" name="{e(name)}" value="{e(value)}"{" checked" if on else ""} form="{form}">'
            f'<span>{e(label)}{f"<small>{small}</small>" if small else ""}</span></label>')


def _here_tz() -> str:
    from ... import workspace as WS
    return WS.local_timezone()


def _check(name: str, label: str, on: bool, small: str = "", form: str = "dec") -> str:
    return (f'<label class="opt"><input type="checkbox" name="{e(name)}" value="1"{" checked" if on else ""} form="{form}">'
            f'<span>{e(label)}{f"<small>{small}</small>" if small else ""}</span></label>')


def shown(doc: dict) -> dict:
    """The decisions as they stand on the page: what is settled, with what was chosen or typed since
    (also an answer that is not complete yet: it is shown as it was left)."""
    d = {**D.defaults(), **(doc.get("decisions") or {})}
    raw = (doc.get("draft") or {}).get("dec")
    if raw:
        g = given(raw, doc)
        d["late"] = {"choice": g["late"]["choice"] if g["late"]["choice"] in D.LATE else d["late"]["choice"],
                     "per_source": {**d["late"]["per_source"], **g["late"]["per_source"]}}
        for k, options in (("twice", D.TWICE), ("new_column", D.NEW_COLUMN)):
            d[k] = g[k] if g[k] in options else d[k]
        d["told"] = {**d["told"], **{k: v for k, v in g["told"].items() if v is not None}}
        if g["see"]["shown"]:
            d["see"] = {**g["see"], "request": "" if g["see"]["skip"] else
                        " ".join(g["see"]["questions"] + [g["see"]["text"]]).strip()}
    pre = (doc.get("draft") or {}).get("pre")
    if pre:
        d["alerts"] = {**d["alerts"], **given(pre, doc)["alerts"]}
    return d


def _decision(title: str, now: str, detail: str, hid: str, open_: bool = False) -> str:
    return K.openrow(title, now, '<span class="btn sm">Change</span>', detail,
                     attrs=f'id="{hid}" data-decision' + (" open" if open_ else ""))


def _lag(h: float) -> str:
    return W.count(round(h / 24), "day") if h >= 72 else W.count(max(1, round(h)), "hour")


def _decisions(doc: dict, ws, eng: bool, tz: str | None = None) -> str:
    d, sources = shown(doc), doc["sources"]
    dated = {k: s for k, s in sources.items() if (s.get("facts") or {}).get("cadence") not in (None, "static")}
    name = lambda k: (sources[k].get("understanding") or {}).get("name") or k      # noqa: E731
    late = d["late"]
    seen = "; ".join(f'{name(k)} usually arrives about {_lag(s["facts"]["arrival_hours"])} after its period '
                     f'{"starts" if s["facts"].get("cadence") != "weekly" else "is due"}'
                     for k, s in dated.items() if s["facts"].get("arrival_hours") is not None)
    per = "".join(f'<label>{e(name(k))}, hours after it is due'
                  f'<input type="number" name="late_{i}" min="0" max="336" step="0.5" form="dec" '
                  f'value="{e(str(late["per_source"].get(k, 1)).removesuffix(".0"))}"></label>' for i, (k, s) in enumerate(dated.items()))
    rows = _decision("When should I call a file late?", D.LATE[late["choice"]],
                     '<p>A late file holds the tables that depend on it, so nothing half-finished is shown.</p><div class="opts">'
                     + "".join(_radio("late", k, v, late["choice"] == k) for k, v in D.LATE.items()) + "</div>"
                     + (f'<details{" open" if late["choice"] == "per_source" else ""}><summary class="btn small">Hours per source</summary>'
                        f'<div class="fields">{per}</div></details>' if per else "")
                     + (f'<p class="sm-note">In the files I read: {e(seen)}.</p>' if seen else "")
                     + U.for_engineers("<p>thresholds.yaml, <code>sources.&lt;id&gt;.freshness.late_tolerance_hours</code></p>", eng),
                     "dec-late")
    rows += _decision("If the same record arrives twice", D.TWICE[d["twice"]],
                      '<p>This happens when a partner sends a file again.</p><div class="opts">'
                      + "".join(_radio("twice", k, v, d["twice"] == k) for k, v in D.TWICE.items()) + "</div>"
                      + f'<p class="sm-note">{e(D.NOT_YET["twice"])}</p>'
                      + U.for_engineers("<p>treatment policy, kinds <code>duplicates.key</code> and <code>duplicates.row</code></p>", eng),
                      "dec-twice")
    rows += _decision("If a new column appears in a file", D.NEW_COLUMN[d["new_column"]],
                      '<p>It may be something you want in your reports, or it may be noise.</p><div class="opts">'
                      + "".join(_radio("new_column", k, v, d["new_column"] == k) for k, v in D.NEW_COLUMN.items()) + "</div>"
                      + f'<p class="sm-note">{e(D.NOT_YET["new_column"])}</p>'
                      + U.for_engineers("<p>treatment policy, kind <code>schema.new_column</code></p>", eng), "dec-column")
    told, to = d["told"], D.address(ws)
    typed = str(told.get("to") or "")
    rows += _decision("How should I reach you?", D.told_in_words(told, typed or to, D.can_send(ws)), '<div class="opts">'
                      + _check("told_at_once", "Email at once when something needs you", bool(told["at_once"]))
                      + _check("told_summary", "One summary every morning", bool(told["summary"]))
                      + '</div><div class="fields">'
                      + (f'<label>Your email address{"" if to else " (none is set yet)"}<input type="text" inputmode="email" name="told_to" form="dec" '
                         f'value="{e(typed or to)}" placeholder="you@company.com"></label>')
                      + f'<label>The summary is sent at<input type="time" name="summary_time" form="dec" value="{e(str(told["summary_time"]))}"></label></div>'
                      + (f'<p class="sm-note" data-timezone="{e(tz)}">Times are in {e(tz)}, this workspace\'s time zone'
                         + (" (this computer's)" if tz == _here_tz() else "") + ". You can change it in Settings › People.</p>" if tz else "")
                      + f'<p class="sm-note">{e(D.NOT_YET["told"])}</p>', "dec-told", open_=not (typed or to) and bool(told["at_once"]))
    return K.card("Your decisions", f'<div class="rows">{rows}</div>', hid="setup-decisions")


def _see(doc: dict, busy: bool) -> str:
    see = shown(doc).get("see") or D.defaults()["see"]
    sugg = [] if busy and not (doc.get("plan") or {}).get("tables") else D.see_suggestions(doc)
    for q in see.get("questions") or []:                          # one ticked before a new proposal is still theirs
        if q not in sugg:
            sugg.append(q)
    skip = bool(see.get("skip")) and not see.get("request")     # only when chosen: the default is not to skip (X4)
    picks = "".join(f'<label class="opt"><input type="checkbox" name="see_q" value="{e(q)}"'
                    f'{" checked" if q in (see.get("questions") or []) else ""} form="dec"><span>{e(q)}</span></label>' for q in sugg)
    if busy and not sugg:
        picks = ('<p class="empty" data-looking>I am working out which tables to build. Questions they can answer appear here in a '
                 "minute or two; you can already write your own.</p>")
    return U.card("What do you want to see from this data?",
                  '<input type="hidden" name="see_shown" value="1" form="dec">'
                  + (f'<div class="opts" id="see-suggested">{picks}</div>' if picks else "")
                  + '<div class="fields"><label for="see-text">In your own words (optional)</label>'
                  f'<textarea class="ta" id="see-text" name="see_text" rows="2" maxlength="600" form="dec" '
                  f'placeholder="e.g. how busy each station is, week by week">{e(see.get("text") or "")}</textarea></div>'
                  + '<div class="opts">' + _check("see_skip", "Skip for now", skip, "You can ask for a dashboard under Dashboards whenever you like.")
                  + "</div>"
                  + '<p class="sm-note">Once your tables are loaded, I draft a dashboard from this and show it to you first. '
                    "Nothing is shown in Grafana until you accept it.</p>",
                  lead="Each question can be answered from the tables I propose. Tick any, add your own, or skip.",
                  size="small", hid="setup-see")


def _screen_decide(doc: dict, ws, eng: bool, busy: bool, tz: str | None = None) -> str:
    on = f'<button class="btn primary" type="submit" form="dec"{" disabled" if busy else ""}>Continue</button>'
    return ('<form id="dec" method="post" action="/setup/decide" data-draft="dec"><input type="hidden" name="decisions" value="1"></form>'
            f'<div class="cards">{_decisions(doc, ws, eng, tz)}{_see(doc, busy)}</div>' + _nav(doc, on, busy))


def _alerts(doc: dict, eng: bool) -> str:
    plan, sources, d = doc.get("plan") or {}, doc["sources"], shown(doc)
    tables = {t["id"]: t for t in plan.get("tables") or [] if t.get("kept")}
    out = ""
    for a in plan.get("alerts") or []:
        r = a["rule"]
        t = tables.get(r["table"])
        if t is None:
            continue
        out += _check(f'alert_{r["id"]}', r["name"], bool(d["alerts"].get(r["id"], True)),
                      e(f'On {t["name"]}. {D.limit_basis(a, t, sources)} {HM.in_words(a.get("would"))}')
                      + (f' <code class="mono">{e(r["kind"])} on {e(r["table"])}</code>' if eng else ""), form="pre")
    looked = bool(plan.get("planned_at"))          # the plan proposes them: until it is in, nothing was looked for yet
    return U.card("Real-world problems to tell you about",
                  (f'<div class="opts">{out}</div>' if out else
                   '<p class="empty">I found none in this data that I can suggest with a clear limit.</p>'
                   if looked and plan.get("ok") else
                   '<p class="empty">I could not work these out this time; they come with the tables I propose.</p>'
                   if looked else
                   '<p class="empty" data-looking>I am still looking for these in your data; they appear here in a minute '
                   'or two, with the tables I propose.</p>')
                  + '<p class="sm-note">Each is switched on once its table is built.</p>',
                  lead="These are correct data about something that went wrong in the business. I never change them.", size="small",
                  hid="setup-alerts")


def _table_card(t: dict, doc: dict, eng: bool, nm) -> str:
    samples, ex = (doc.get("plan") or {}).get("samples") or {}, {}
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
    if t.get("kept"):
        name = _kept(doc, "pre", f'name_{t["id"]}', t["name"]) or t["name"]
        acts = ('<div class="acts"><details class="ask"><summary class="btn small">Rename</summary><div class="askbox">'
                f'<input type="text" name="name_{e(t["id"])}" form="pre" value="{e(name)}" aria-label="New name">'
                f'<button class="btn pri" type="submit" form="pre" formaction="/setup/table" name="rename" value="{e(t["id"])}">Save the name</button>'
                '</div></details>'
                f'<button class="btn small" type="submit" form="pre" formaction="/setup/table" name="drop" value="{e(t["id"])}">Do not build</button></div>')
    else:
        acts = (f'<div class="acts"><button class="btn small" type="submit" form="pre" formaction="/setup/table" name="keep" value="{e(t["id"])}">Build it after all</button></div>')
    return (f'<div class="box{" ready" if t.get("kept") else ""}" style="{"" if t.get("kept") else "opacity:.7"}">'
            f'<div class="line"><b>{e(t["name"])}</b>{"" if t.get("kept") else " <span class=quiet>Not built</span>"}'
            + (f' <code class="mono">{e(t["id"])}</code>' if eng else "") + "</div>"
            f'<div class="sm-note">{e(t["meaning"])} {e(t["row"])}</div>'
            f'<div class="sm-note">Built from {e(", ".join(nm(k) for k in t["sources"]))}.</div>'
            f'<details><summary class="btn small">Its {W.count(len(t["columns"]), "column")}</summary><ul class="plain">{cols}</ul></details>'
            + U.for_engineers(f'<p>{e(t.get("how") or "")}</p>', eng, "How it is built") + acts + "</div>")


def _screen_preview(doc: dict, ws, eng: bool, busy: bool) -> str:
    plan, sources = doc.get("plan") or {}, doc["sources"]
    tables = plan.get("tables") or []
    kept = [t for t in tables if t.get("kept")]

    def nm(k):
        return (sources[k].get("understanding") or {}).get("name") or k
    unused = [k for k in sources if not any(k in t["sources"] for t in kept)]
    dropped = (doc.get("dropped") or {}).get("plan") or []
    last = doc.get("last_agent") or {}
    n = len(sources)
    if busy:
        built = ('<p class="empty">I am working out which tables to build. This takes a minute or two; the page shows them when I am '
                 "done.</p>")
    elif not tables:
        built = ('<p class="empty">I could not work out which tables to build. Nothing was changed.</p>' + _post("plan", "Try again"))
    else:
        unmet = plan.get("not_as_asked") or []
        built = ((f'<p>{e(plan["changed"])}</p>' if plan.get("changed") else "")
                 + (('<div class="note warn" data-unmet="1"><p><b>Not as you asked</b></p><ul class="plain">' + "".join(
                     f'<li>{e(str(x["asked"]).rstrip(". "))}. {e(x["why"])}' + (f' Instead: {e(x["instead"])}' if x.get("instead") else "") + "</li>"
                     for x in unmet) + "</ul></div>") if unmet else "")
                 + f'<p class="muted">{W.count(n, "source")} kept exactly as delivered, then one clean table per source with every '
                 f'value checked and typed, then {W.count(len(kept), "ready-to-use table")}.</p>'
                 + f'<div class="tcards">{"".join(_table_card(t, doc, eng, nm) for t in tables)}</div>'
                 + U.for_engineers(f'<p>setup agent session: <code>{e(str(last.get("dir") or ""))}</code></p>'
                                   + ("<p>Dropped by the rules:</p><ul>" + "".join(f"<li>{e(x)}</li>" for x in dropped) + "</ul>" if dropped else ""), eng))
    cards = U.card("What I will build", built, size="small", hid="setup-plan")
    cards += _alerts(doc, eng)
    if tables and not busy:
        if unused:
            cards += K.card("Sources no table uses", "<div class=rows>" + "".join(
                K.row(nm(k), _what_it_is(sources[k].get("understanding") or {}),
                      _post("plan", "Add a table from this", {"source": k})) for k in unused) + "</div>",
                foot="They are loaded, cleaned and watched like the others. You can make a table from them now or later.", hid="setup-unused")
    if not busy:
        cards += U.card("Something missing?", '<form method="post" action="/setup/plan" data-draft="missing">'
                        '<label class="lbl" for="missing-text">What should be there, or different?</label>'
                        '<textarea class="ta" id="missing-text" name="text" rows="2" required maxlength="1000" '
                        f'placeholder="for example: I also want to see late deliveries by driver">{e(_kept(doc, "missing", "text"))}</textarea>'
                        '<p class="sm-note">I propose again from this proposal and your words, and say what changed.</p>'
                        '<button class="btn" type="submit">Propose again</button></form>', size="small", hid="setup-missing")
        d = shown(doc)
        names = {k: {"name": nm(k)} for k in sources}
        said = [ln for ln in D.in_words(d, names, []) if not ln.startswith(("Tell me about", "Reach me"))]
        cards += U.card("Your decisions", '<ul class="plain">' + "".join(f"<li>{e(x)}</li>" for x in said)
                        + f'<li>{e(D.told_in_words(d["told"], d["told"].get("to") or D.address(ws), D.can_send(ws)))}</li></ul>', size="small")
    go = ""
    if kept and not busy:
        go = '<button class="btn primary" type="submit" form="pre" formaction="/setup/build">Build my pipelines</button>'
    note = ('<p class="muted">Everything is built and checked in a test area first. Pressing the button is your approval: what passes is '
            "then loaded for real, and your decisions are set.</p>" if go else "")
    return ('<form id="pre" method="post" action="/setup/build" data-draft="pre"><input type="hidden" name="alerts_shown" value="1"></form>'
            f'<div class="cards">{cards}{note}</div>' + _nav(doc, go, busy))


def given(form: dict, doc: dict) -> dict:
    """The decisions a posted form carries (for decisions.clean); alerts only from the form that shows
    them, else as they stand."""
    def f(k, default=""):
        return (form.get(k) or [default])[0].strip()
    dated = [k for k, s in doc["sources"].items() if (s.get("facts") or {}).get("cadence") not in (None, "static")]
    alerts = (doc.get("plan") or {}).get("alerts") or []
    on = (doc.get("decisions") or {}).get("alerts") or {}
    return {"late": {"choice": f("late", "1h"), "per_source": {k: f(f"late_{i}", "1") for i, k in enumerate(dated)}},
            "twice": f("twice"), "new_column": f("new_column"),
            "alerts": {a["rule"]["id"]: bool(f(f'alert_{a["rule"]["id"]}')) for a in alerts} if f("alerts_shown") else dict(on),
            "told": {"at_once": bool(f("told_at_once")), "summary": bool(f("told_summary")), "summary_time": f("summary_time"),
                     "to": f("told_to")},
            "see": {"shown": bool(f("see_shown")), "skip": bool(f("see_skip")), "text": f("see_text"),
                    "questions": [q for q in form.get("see_q") or [] if q.strip()]}}


# ------------------------------------------------------------------ step 5: the build
def _assumed(tid: str, rules: list) -> str:
    """The rules nobody stated, with what they make of the whole history: the first place the owner sees the finished table."""
    from ... import assumed as ASM
    shown = [x for x in rules if x["rows"] or not x["least"]]
    if not shown:
        return ""
    return ('<p><b>Rules I assumed</b></p><p class="muted">Nobody told me these. A row that breaks one is loaded and you are told; no load stops for it '
            'until you say that the rule is right.</p><ul class="plain" data-assumed>'
            + "".join(f"<li>{e(W.scrub(x['words']))}: {e(ASM.does(x))}</li>" for x in shown)
            + f'</ul><p><a href="/data/{quote(tid)}#assumed">Say which of them are right</a></p>')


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
        failed = t["status"] == "failed"
        retry = (_post("retry", "Try again", {"id": tid}) + _post("leave", "Leave it out", {"id": tid})) if failed else ""
        later = " If you try it again now, it takes its turn after the other tables." if failed and running else ""
        engineer = U.for_engineers(
            (f'<p>job <a href="/jobs/{e(str(t["job_id"]))}"><code>{e(str(t["job_id"]))}</code></a></p>' if t.get("job_id") else "")
            + (f'<p>recorded error: <code>{e(str(t.get("error")))}</code></p>' if t.get("error") else "")
            + f'<p>table <code>{e(tid)}</code>, attempt {int(t.get("attempts") or 0)}</p>', eng)
        notes = t.get("notes") or {}
        told = "".join(f"<p><b>{head}</b></p><ul class=plain>" + "".join(f"<li>{e(W.scrub(x))}</li>" for x in notes[k]) + "</ul>"
                       for k, head in NT.HEADS.items()
                       if notes.get(k)) if t["status"] in ("done", "failed") else ""
        told += _assumed(tid, t.get("assumed") or []) if t["status"] == "done" else ""
        items += (f'<div class="item"><div class="text"><div class="title">{e((plan.get(tid) or t)["name"])} '
                  f'<span class="{tone[t["status"]]}">{word[t["status"]]}</span></div>'
                  f'<div class="says">{e(t.get("said") or "")} {e((t.get("can_said") or "") + later) if failed else ""}</div>'
                  f'{told}{engineer}</div><div class="acts">{retry}</div></div>')
    n = sum(1 for t in (b.get("tables") or {}).values() if t["status"] == "failed")
    if n > 1:
        items += (f'<div class="item"><div class="text"><div class="says">{n} tables were not built.</div></div>'
                  f'<div class="acts">{_post("retry", f"Try all {n} again", {"id": ""})}</div></div>')
    land = b.get("landing") or {}
    if land.get("said"):
        items += (f'<div class="item"><div class="text"><div class="title">Sources no table uses '
                  f'<span class="{tone.get(land["status"], "quiet")}">{word.get(land["status"], "").replace("Not built", "Not loaded")}</span></div>'
                  f'<div class="says">{e(land["said"])}</div>'
                  + U.for_engineers(f'<p>job <a href="/jobs/{e(str(land.get("job_id")))}"><code>{e(str(land.get("job_id")))}</code></a></p>'
                                    + (f'<p>recorded error: <code>{e(str(land.get("error")))}</code></p>' if land.get("error") else ""),
                                    eng and bool(land.get("job_id"))) + "</div></div>")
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
        end = '<p style="margin-top:16px"><a class="big" href="/">Open Home</a></p>'
    elif b.get("status") == "failed":
        end = ('<p class="sm-note">Nothing was built. Each line above says why and what you can do. Your answers are kept: '
               "you can try again.</p>")
    lead = ("I carry on if you close this page." if running else
            "All of it is built and loaded." if b.get("status") == "done" else
            "Some of it is built; the rest says why not." if b.get("status") == "partial" else "It did not get built.")
    return (f'<div class="setup step5"><div class="decide">{U.card("Progress", items + eng_names, lead=lead, size="small", hid="setup-build")}'
            f'{end}</div><div class="will">{applied}</div></div>')


# ------------------------------------------------------------------ the page
def render(doc: dict, ws, eng: bool, flash: str = "", err: bool = False, has_pipelines: bool = False, source: str = "") -> str:
    step = int(doc.get("step") or 1)
    building = (doc.get("build") or {}).get("status") == "running"
    busy = (doc.get("work") or {}).get("status") == "running"

    def page(title, sub, body, wait=busy):
        return _shell(title, sub, body, doc, eng, flash, err, wait, has_pipelines)
    if step == S.CONNECT:
        return page("Tell me about your data" if doc.get("mode") != "add" else "Add more of your data",
                    "Connect where it lives, describe it in your own words, and check that I understood it.",
                    _screen_connect(doc, ws, eng, busy, fixed=has_pipelines))
    if step == S.EXPLAIN:
        return page("Tell me what it is", "Describe your business and this data in your own words, then check that I understood it.",
                    _screen_explain(doc, eng, busy, source))
    if step == S.DECIDE:
        return page("A few decisions only you can make", "I chose a sensible answer for each. Change any of them now or later.",
                    _screen_decide(doc, ws, eng, busy, getattr(ws, "timezone", None)))
    if step == S.PREVIEW:
        return page("What I will build", "Nothing is built until you press the button at the end.", _screen_preview(doc, ws, eng, busy))
    if (doc.get("build") or {}).get("status") == "done":
        return page("Your pipelines are built", "Each table was built and checked in the test area first, then loaded.",
                    _screen_build(doc, eng), building)
    return page("Building your pipelines", "Each table is built and checked in the test area first, then loaded.",
                _screen_build(doc, eng), building)


WAIT = ("<!doctype html><html lang=en><head><meta charset=utf-8><meta name=viewport content='width=device-width,initial-scale=1'>"
        "<title>One moment</title><style>body{font:15px/1.5 Inter,system-ui,sans-serif;background:#F6F7F9;color:#0F172A;padding:48px}</style>"
        "<script>function go(){fetch('/setup',{cache:'no-store'}).then(function(r){if(r.ok)location.replace('/setup');else setTimeout(go,700)})"
        ".catch(function(){setTimeout(go,700)})}setTimeout(go,1500)</script></head><body><p>One moment: I am taking that in.</p>"
        "<noscript><p><a href='/setup'>Continue</a></p></noscript></body></html>")


def wait_page() -> str:
    """Shown while the service restarts to read a new folder or storage; comes back by itself. What
    was done is in the conversation."""
    return WAIT
