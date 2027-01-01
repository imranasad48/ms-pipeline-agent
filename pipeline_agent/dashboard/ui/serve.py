"""The everyday pages as the live server gives them: which address is which page, and what a
person is told, in plain words, after a button of one of these pages was used.

Addresses: "/" Home, "/data" (and "/data/<table>", "/data/in/<source>"), "/health", "/activity",
"/governance" (and "/governance/record.csv"), "/settings", "/review/<proposal>", "/evidence/<finding>".
The technical pages keep their addresses; the two whose address an everyday page took are at
"/overview" (was "/") and "/governance/audit" (was "/governance"; "/governance?open=<pipeline>"
still opens that pipeline's contract there).
"""
from __future__ import annotations

from . import kit as K

import re
from urllib.parse import unquote

from . import frame as U
from . import model as M
from . import words as W

MOVED = {"/overview": "/", "/governance/audit": "/governance"}       # address -> what pages.route calls it
BACK = re.compile(r"/(?:$|\?|data(?:/|$|\?)|health(?:/|$|\?)|activity(?:$|\?)|governance(?:$|\?|/)|settings(?:$|\?|/)|review/|evidence/|case/"
                  r"|(?:overview|pipelines|incidents|proposals|rules|system)(?:$|\?))")


# the same place in the other view (D10): turning Engineer on or off keeps a person where they were
TO_ENGINEER = {"/": "/overview", "/data": "/pipelines", "/activity": "/incidents", "/governance": "/rules",
               "/settings": "/system"}
TO_EVERYDAY = {v: k for k, v in TO_ENGINEER.items()}


def view_back(back: str, engineer: bool) -> str:
    """Where the Everyday | Engineer switch lands: the page the person was on, or its counterpart."""
    b = back if re.fullmatch(r"/[\w\-./?=&%#~+]*", back or "") and not back.startswith("//") else "/"
    path = b.split("?")[0].split("#")[0].rstrip("/") or "/"
    return (TO_ENGINEER if engineer else TO_EVERYDAY).get(path, b)


def back_of(form: dict) -> str | None:
    """Where a form of an everyday page wants its answer shown (None: not one of these pages)."""
    b = (form.get("back") or [""])[0].strip()
    return b if b.startswith("/") and not b.startswith("//") and BACK.match(b) and "\n" not in b and "\r" not in b else None


def safe_back(form: dict) -> str:
    """Where to return after the engineer switch: any address of this dashboard."""
    b = (form.get("back") or ["/"])[0].strip()
    return b if re.fullmatch(r"/[\w\-./?=&%#~+]*", b) and not b.startswith("//") else "/"


SAID = {
    ("/incident-action", "load_column"): "I am working out how to load the new column. The change will be shown to you "
                                         "for approval; nothing is changed until then.",
    ("/incident-action", "ignore_column"): "The column is written down as known and is not loaded. You will not be "
                                           "asked about it again. Recorded with your name.",
    ("/incident-action", "ignore_columns"): "The new columns of this file are written down as known and are not loaded. You will not be "
                                            "asked about them again. Recorded with your name.",
    ("/incident-action", "rule_gone"): "The rule is taken away. No later row is held against it. Recorded with your name.",
    ("/incident-action", "rule_right"): "The rule is confirmed. From the next load on, a load that breaks it stops. Recorded with your name.",
    ("/incident-action", "confirm"): "The rows stay out of the table, and this is closed. Recorded with your name.",
    ("/incident-action", "release"): "The rule was removed; the rows load with the next load. Recorded with your name.",
    ("/incident-action", "rebuild_table"): "The table is being loaded again from its sources. Recorded with your name.",
    ("/incident-action", "meant_table"): "Recorded as made on purpose. The next full load replaces the change with what "
                                         "the sources give.",
    ("/incident-action", "resolve"): "Closed, with your name.",
    ("/incident-action", "close"): "Closed with your note. Nothing in your data or your pipelines was changed. Recorded "
                                   "with your name.",
    ("/incident-action", "leave_out"): "I am preparing this and trying it on your data. The change will be shown to you "
                                       "for approval; until then the rows stay in your tables.",
    ("/incident-action", "load_again"): "The table is being loaded again now. This closes by itself when that load succeeds.",
    ("/report-incident", ""): "Thank you. I am looking into what you reported, and will come back with a change for you to "
                              "approve, or tell you what I found. Only you close it.",
    ("/incident-action", "reopen"): "Open again, with your name. It waits for you.",
    ("/incident-action", "heal_this"): "I am looking into it. I will come back with a change for you to approve, or "
                                       "tell you why nothing needs to change.",
    ("/approve", ""): "Approved. The change is installed and is being checked now: the table is loaded again and what "
                      "was seen is looked for once more. Recorded with your name.",
    ("/reject", ""): "Rejected. Nothing was changed; what was seen stays open and waits for you. Recorded with your name.",
    ("/feed/ack", ""): "Noted: marked as seen by you.",
    ("/feed/treat", ""): "Sent back with your instruction, together with whatever else the same answer was given for. I am "
                         "looking at it again and will come back with a change for you to approve, or tell you why it cannot be done.",
    ("/business/close", ""): "Closed, with your name. The data was not changed.",
}


def said(path: str, form: dict, msg: str, err: bool) -> str:
    """What happened, in plain words, for a button of an everyday page."""
    if err:
        why = re.sub(r"^(?:Refused|Not done|Not saved|Error): ?", "", str(msg))
        return "That was not done. " + W.scrub(why)
    action = (form.get("action") or [""])[0].strip() if path == "/incident-action" else ""
    return SAID.get((path, action)) or W.scrub(msg)


# the older technical pages folded into the engineer pages (D10, D13, D18-D20): old address -> new place
REDIRECTS = {"/handled": "/incidents?tab=handled", "/policy": "/rules?tab=policy", "/business": "/rules?tab=business",
             "/governance/audit": "/rules?tab=audit", "/jobs": "/system?tab=jobs", "/evaluation": "/system?tab=evaluation"}


def get(paths, path: str, query: dict, eng: bool, generating=None, runtime=None, jobs=None, airflow=None):
    """(code, body, content type) for a page of dashboard/ui, ("303", address, "redirect") for an
    old address, or None when the address is not one."""
    K.CURRENT.set(paths)
    K.RUNTIME.set(runtime)
    K.BESIDE.set(M.beside(paths))                        # taken before the page is made: a change meanwhile is seen next time
    p = path.rstrip("/") or "/"
    if p == "/index.html":
        p = "/"
    if p == "/system" and (query.get("tab") or [""])[0] == "dashboards":     # brief X4: moved to Dashboards › Service
        return 303, "/dashboards?tab=service", "redirect"
    if p in REDIRECTS:
        from urllib.parse import urlencode
        rest = {k: v for k, v in query.items() if k not in ("tab",)}
        to = REDIRECTS[p]
        return 303, to + (("&" if "?" in to else "?") + urlencode(rest, doseq=True) if rest else ""), "redirect"
    from . import engineer as E
    K.SAID.set((W.scrub((query.get("msg") or [""])[0]), "err" in query))
    if p in E.PAGES:
        return 200, E.PAGES[p](M.world(paths), query, runtime, jobs, airflow=airflow), "text/html; charset=utf-8"
    flash = W.scrub((query.get("msg") or [""])[0])
    err = "err" in query
    html = "text/html; charset=utf-8"

    def world():
        return M.world(paths)

    def page(body, missing):
        return (200, body, html) if body is not None else (404, U.not_found(missing, eng), html)

    if p == "/":
        from . import home
        return 200, home.render(world(), eng, flash, err, runtime), html
    if p == "/data":
        from . import datapage
        return 200, datapage.render(world(), eng, query), html
    if p.startswith("/data/in/"):
        from . import datapage
        return page(datapage.render_source(world(), unquote(p[len("/data/in/"):]), eng, query), "There is no source with this name.")
    if p.startswith("/data/"):
        from . import datapage
        return page(datapage.render_table(world(), unquote(p[len("/data/"):]), eng, query), "There is no table with this name.")
    if p == "/health" or (p.startswith("/health/") and p[len("/health/"):] in ("ingestion", "storage", "quality", "querying")):
        from . import healthpage
        key = p[len("/health/"):] if p != "/health" else "ingestion"
        return 200, healthpage.render(world(), eng, runtime, key, query), html
    if p == "/activity":
        from . import activity
        return 200, activity.render(world(), eng, (query.get("show") or ["all"])[0], flash, err, runtime, query), html
    if p == "/governance" and "open" not in query:
        from . import governancepage
        return 200, governancepage.render(world(), eng, flash, err, runtime, query), html
    if p == "/governance/record.csv":
        from . import governancepage
        return 200, governancepage.record_csv(world()), "text/csv; charset=utf-8"
    if p == "/settings":
        from . import settingspage
        return 200, settingspage.render(world(), eng, flash, err, runtime, query), html
    if p == "/dashboards":                              # brief X3, stage 3
        from . import dashboardspage as DP
        return 200, DP.render(world(), eng, flash, err, runtime, query), html
    if p == "/dashboards/ask":
        from . import dashboardspage as DP
        return 200, DP.render_ask(world(), eng, query, flash, err, runtime), html
    if p.startswith("/dashboards/") and p.count("/") == 2:
        from . import dashboardspage as DP
        return page(DP.render_one(world(), unquote(p[len("/dashboards/"):]), eng, flash, err, runtime, query),
                    "There is no dashboard with this address.")
    if p.startswith("/review/"):
        from . import review
        return page(review.render_review(world(), unquote(p[len("/review/"):]), eng, generating), "There is no such change to review.")
    if p.startswith("/case/"):
        from . import casepage
        return page(casepage.render(world(), unquote(p[len("/case/"):]), eng, flash, err), "There is no such case.")
    if p.startswith("/evidence/"):
        from . import review
        return page(review.render_evidence(world(), unquote(p[len("/evidence/"):]), eng, flash, err), "Nothing is recorded under this address.")
    return None


def dress(page: str, eng: bool, here: str) -> str:
    """A technical page with the top bar as this browser has it (engineer view on or off)."""
    from ..layout import TOPBAR_CLOSE, TOPBAR_OPEN
    a, b = page.find(TOPBAR_OPEN), page.find(TOPBAR_CLOSE)
    if a < 0 or b < a:
        return page
    return page[:a] + U.topbar("", eng, here) + page[b + len(TOPBAR_CLOSE):]


def frame_page(paths, eng: bool, runtime=None) -> str:
    """The frame alone, with nothing in it: what a page that does not update itself takes the bell, the
    counts and the "Checked ... ago" pill from (static/app.js, brief X7)."""
    K.CURRENT.set(paths)
    K.RUNTIME.set(runtime)
    K.SAID.set(("", False))
    K.BESIDE.set(M.beside(paths))
    return K.shell("", "", "", eng, K.Ctx.light(paths, "/"))


def leave_setup_page(paths, eng: bool, action: str, fields: dict) -> str:
    """Leaving a setup that is not finished asks what becomes of it (brief X7): kept, or discarded."""
    from html import escape as e
    from ... import remove as RM
    from ... import workspace as WS
    ws = WS.load(paths.root)
    name = W.name(ws.name)
    try:
        left = RM.discard_plan(ws.root, running_ok=True)["left"]          # it is the one that runs; stopped first
        cannot = ""
    except RM.RemoveRefused as ex:
        left, cannot = [], str(ex)
    stays = (" Empty datasets it may have made in your BigQuery project stay there; you can remove them in the Google Cloud console."
             if left else "")

    def choice(leave, label, cls):
        return (f'<form method="post" action="{e(action)}" class="inl">{K.hidden({**fields, "leave": leave})}'
                f'<button class="{cls}" type="submit">{label}</button></form>')
    body = (K.head(f"The setup of {name} is not finished", "What should become of it?")
            + K.card("Before you leave", '<div class="bd vstack" style="gap:14px;max-width:640px" data-leave-setup>'
                     "<p><b>Keep it to finish later.</b> What you typed and what was understood is kept. It is in the list of "
                     "workspaces as “Setup not finished”, with “Continue setup”.</p>"
                     f"<p><b>Discard it.</b> {e(name)} is removed: its answers, its settings and its place in the list. This cannot "
                     f"be undone. Your data folder is never touched.{stays}</p>"
                     + (f'<p class="faint">It cannot be discarded here: {e(cannot)}.</p>' if cannot else "")
                     + '<div style="display:flex;gap:8px;flex-wrap:wrap">' + choice("keep", "Keep it to finish later", "btn primary")
                     + ("" if cannot else choice("discard", "Discard it", "btn"))
                     + '<a class="btn ghost" href="/setup">Stay here</a></div></div>'))
    return K.shell("Leave the setup", "", body, eng, K.Ctx.light(paths, "/setup"))


def add_workspace_page(paths, eng: bool, msg: str = "", err: bool = False) -> str:
    """D11: a new workspace. It is made like `pa init` (no data yet), put on the list, and switched
    to; its Home is the setup conversation, which asks for the data and the storage."""
    from html import escape as e
    from pathlib import Path
    here = Path(paths.root).resolve().parent if getattr(paths, "root", None) else Path.home()
    body = (K.head("Add a workspace", "A workspace is one set of data with its own tables, checks and history.")
            + K.card("New workspace", '<div class="bd vstack" style="gap:14px;max-width:640px">'
                     + K.note("Only one workspace runs at a time on this computer. When you add this one, the one running now "
                              "is stopped (it keeps its data and its history) and the new one opens on the setup conversation, "
                              "which asks where its data is and where its tables go. This takes about a minute.")
                     + '<form method="post" action="/workspaces/add" class="vstack" style="gap:14px">'
                       '<label class="lbl">Name<input class="in" type="text" name="name" required maxlength="40" '
                       'placeholder="e.g. Retail sales" autocomplete="off"></label>'
                       f'<label class="lbl">Folder <span class="faint" style="font-weight:400">(leave empty for a new folder in '
                       f'{W.scrub(str(here))})</span><input class="in mono" type="text" name="folder" placeholder="{e(str(here))}/…" '
                       'autocomplete="off"></label>'
                       '<div style="display:flex;gap:8px"><button class="btn primary" type="submit">Add it and switch to it</button>'
                       '<a class="btn ghost" href="/">Cancel</a></div></form></div>'))
    ctx = K.Ctx.light(paths, "/workspaces/add")
    return K.shell("Add a workspace", "", body, eng, ctx, crumb=[("Workspaces", None)], flash=W.scrub(msg), flash_error=err)
