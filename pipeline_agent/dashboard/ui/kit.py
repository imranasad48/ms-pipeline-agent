"""The one layout and the one set of components of every page (brief X1, stage 3).

Built on the design system ``dashboard/static/datautonomic.css`` (copied from the design reference,
18 Dec 2026): every colour, size and radius comes from its tokens; light is the everyday view and
``html[data-mode="dark"]`` the engineer view. No page has colours, sizes or table styles of its own:
a part a page needs and this module lacks is added here (and, if it needs a style, to the
stylesheet's end, in the same style).

    shell(...)          the page: left menu (workspace button, menu, Everyday | Engineer), top bar
    card / hero / vital / tile / tabs / chip / status / rows / table / more / empty / note / kv ...

Behaviour (static/app.js, no build step): the workspace list, tabs inside a page, filters that
fetch only their list, "Load more" that fetches only the next rows, charts drawn with Chart.js
(static/chart.umd.min.js) in the token colours. Every page works without it: links and forms
are ordinary links and forms.
"""
from __future__ import annotations

import datetime as dt
import json
from html import escape as e
from urllib.parse import urlencode

APP = "datAutonomic"                    # the name as the logo draws it
PROSE = "Datautonomic"                  # the name in a sentence
COOKIE = "pa_engineer"
PAGE_ROWS = 10                          # every list: 10 rows, then "Load more" and "Load all"
ASK_ABOVE = 2000                        # "Load all" of more rows than this asks first, saying how many


class Raw(str):
    """Already-safe HTML."""


def h(x) -> str:
    """Text made safe for HTML; Raw stays as it is."""
    return x if isinstance(x, Raw) else e(str(x if x is not None else ""))


# ------------------------------------------------------------------ icons (the reference's strokes)
ICONS = {
    "home": '<path d="M3 11.5 12 4l9 7.5"/><path d="M5.5 10v9.5h13V10"/>',
    "data": '<rect x="3.5" y="4.5" width="17" height="15" rx="2"/><path d="M3.5 9.5h17M9 9.5v10"/>',
    "health": '<path d="M3 12h4l2.5-6 4 12 2.5-6h5"/>',
    "dashboards": '<rect x="3.5" y="3.5" width="7.5" height="9" rx="1.5"/><rect x="13" y="3.5" width="7.5" height="5" rx="1.5"/>'
                  '<rect x="3.5" y="14.5" width="7.5" height="6" rx="1.5"/><rect x="13" y="10.5" width="7.5" height="10" rx="1.5"/>',
    "activity": '<path d="M8 6.5h12M8 12h12M8 17.5h12"/><circle cx="4" cy="6.5" r=".6"/><circle cx="4" cy="12" r=".6"/>'
                '<circle cx="4" cy="17.5" r=".6"/>',
    "governance": '<path d="M12 3.5 5 6v5.5c0 4.3 2.9 7.4 7 9 4.1-1.6 7-4.7 7-9V6z"/><path d="m9.2 12 2 2 3.6-3.8"/>',
    "settings": '<circle cx="12" cy="12" r="3"/><path d="M12 3v2.5M12 18.5V21M3 12h2.5M18.5 12H21M5.6 5.6l1.8 1.8M16.6 '
                '16.6l1.8 1.8M5.6 18.4l1.8-1.8M16.6 7.4l1.8-1.8"/>',
    "overview": '<rect x="3.5" y="3.5" width="7" height="7" rx="1.5"/><rect x="13.5" y="3.5" width="7" height="7" rx="1.5"/>'
                '<rect x="3.5" y="13.5" width="7" height="7" rx="1.5"/><rect x="13.5" y="13.5" width="7" height="7" rx="1.5"/>',
    "pipelines": '<circle cx="6" cy="6" r="2.5"/><circle cx="18" cy="18" r="2.5"/><path d="M8.5 6H14a4 4 0 0 1 4 4v5.5"/>',
    "incidents": '<path d="M12 4 2.8 19.5h18.4z"/><path d="M12 10v4.5M12 17.2v.3"/>',
    "proposals": '<path d="M7 3.5h7l4 4v13H7z"/><path d="M14 3.5v4h4M10 13h5M10 16.5h5"/>',
    "rules": '<path d="M5 6.5h14M5 12h14M5 17.5h9"/>',
    "system": '<rect x="4" y="4.5" width="16" height="11" rx="2"/><path d="M8.5 19.5h7M12 15.5v4"/>',
    "updown": '<path d="m8 9 4-4 4 4M8 15l4 4 4-4"/>',
    "person": '<circle cx="12" cy="8.5" r="3.5"/><path d="M5 20a7 7 0 0 1 14 0"/>',
    "code": '<path d="m8.5 7.5-5 4.5 5 4.5M15.5 7.5l5 4.5-5 4.5"/>',
    "clock": '<circle cx="12" cy="12" r="8.5"/><path d="M12 7.5V12l3 2"/>',
    "bell": '<path d="M6.5 16.5V11a5.5 5.5 0 0 1 11 0v5.5l1.5 2h-14z"/><path d="M10 20.5h4"/>',
    "warn": '<path d="M12 4 2.8 19.5h18.4z"/><path d="M12 10v4.5M12 17.2v.3"/>',
    "ok": '<circle cx="12" cy="12" r="8.5"/><path d="m8.5 12.2 2.4 2.4 4.6-4.9"/>',
    "stop": '<circle cx="12" cy="12" r="8.5"/><path d="M9.5 9.5h5v5h-5z"/>',
    "plus": '<path d="M12 5v14M5 12h14"/>',
    "minus": '<path d="M5 12h14"/>',
    "fit": '<path d="M4 9V4h5M20 9V4h-5M4 15v5h5M20 15v5h-5"/>',
    "chat": '<path d="M4.5 5.5h15v10h-8l-4.5 3.5v-3.5h-2.5z"/><path d="M8.5 9.5h7M8.5 12.5h4.5"/>',
    "send": '<path d="M4.5 12 19.5 4.5 15.5 19.5l-3.5-6z"/><path d="M12 13.5l7.5-9"/>',
    "x": '<path d="M6.5 6.5l11 11M17.5 6.5l-11 11"/>',
    "more": '<circle cx="6" cy="12" r="1.3"/><circle cx="12" cy="12" r="1.3"/><circle cx="18" cy="12" r="1.3"/>',
    "chev": '<path d="m9.5 6 6 6-6 6"/>',
    "arrow": '<path d="M5 12h14M13 6l6 6-6 6"/>',
    "search": '<circle cx="11" cy="11" r="6.5"/><path d="m16 16 4 4"/>',
    "down": '<path d="m6.5 9.5 5.5 5.5 5.5-5.5"/>',
    "copy": '<rect x="8.5" y="8.5" width="11" height="11" rx="2"/><path d="M15.5 8.5V6a1.5 1.5 0 0 0-1.5-1.5H6A1.5 1.5 0 0 0 4.5 6v8A1.5 1.5 0 0 0 6 15.5h2.5"/>',
}


def icon(name: str, cls: str = "") -> str:
    return f'<svg class="i {cls}" viewBox="0 0 24 24" aria-hidden="true">{ICONS.get(name, "")}</svg>'


MARK = ('<svg class="mark" viewBox="0 0 32 32" aria-hidden="true"><rect width="32" height="32" rx="8" fill="var(--accent)"/>'
        '<g fill="none" stroke="var(--on-accent)" stroke-width="2.1" stroke-linecap="round" stroke-linejoin="round">'
        '<path d="M8 24.5 16 7.5l8 17"/><path d="M11.2 18.6h2.6l1.4-2.9 1.8 5.4 1.3-2.5h2.5"/></g>'
        '<g fill="var(--on-accent)"><circle cx="16" cy="7.5" r="2.3"/><circle cx="8" cy="24.5" r="2.3"/>'
        '<circle cx="24" cy="24.5" r="2.3"/></g></svg>')
WORD = '<span class="word">dat<b>A</b>utonomic</span>'

# ------------------------------------------------------------------ the two menus
EVERYDAY = (("home", "Home", "/"), ("data", "Data", "/data"), ("health", "Health", "/health"),
            ("dashboards", "Dashboards", "/dashboards"), ("activity", "Activity", "/activity"), ("governance", "Governance", "/governance"),
            ("settings", "Settings", "/settings"))
ENGINEER = (("overview", "Overview", "/overview"), ("pipelines", "Pipelines", "/pipelines"),
            ("incidents", "Incidents", "/incidents"), ("proposals", "Proposals", "/proposals"),
            ("health", "Health", "/health"), ("dashboards", "Dashboards", "/dashboards"), ("rules", "Rules", "/rules"),
            ("system", "System", "/system"))


def engineer_on(cookie_header: str | None) -> bool:
    for part in str(cookie_header or "").split(";"):
        k, _, v = part.strip().partition("=")
        if k == COOKIE:
            return v == "1"
    return False


def cookie_for(on: bool) -> str:
    return f"{COOKIE}={'1' if on else '0'}; Path=/; Max-Age=31536000; SameSite=Lax"


# ------------------------------------------------------------------ what the frame shows about the workspace
# the workspace the request being answered is for (ui/serve.py sets it): pages without a World of their own
import contextvars as _cv  # noqa: E402
CURRENT = _cv.ContextVar("pa_current_paths", default=None)
# what the running service says of itself for the request being answered (ui/serve.py sets it): every
# page's frame shows "Checked ... ago" from it, not only the pages that are handed it (brief X2)
RUNTIME = _cv.ContextVar("pa_current_runtime", default=None)
# what the button just pressed did, (words, is it a refusal): the frame shows it on every page, whether the page knows of it or not
SAID = _cv.ContextVar("pa_just_said", default=("", False))
# what the page being made shows beside the World (model.beside), taken before it is made
BESIDE = _cv.ContextVar("pa_current_beside", default=None)


class Ctx:
    """What the frame says about the workspace and the system, gathered once per page: its name,
    storage, number of tables, the clock, when the system last checked, and how many things need a
    person (the one count: World.needs)."""

    def __init__(self, name="", storage="", tables=0, needs=0, replay_day=None, checked_at=None,
                 next_check_s=None, user="", workspaces=(), here="/", stopped=False, version=""):
        self.version = version
        self.name, self.storage, self.tables, self.needs = name, storage, tables, needs
        self.replay_day, self.checked_at, self.next_check_s = replay_day, checked_at, next_check_s
        self.user, self.workspaces, self.here, self.stopped = user, list(workspaces), here, stopped

    @classmethod
    def of(cls, w, here: str = "/", runtime: dict | None = None) -> "Ctx":
        """From a World (model.py) and, when this is the running service, what it says of itself."""
        from . import words as W
        ws = getattr(w, "ws", None)
        name = W.name(getattr(ws, "name", "") or "")
        storage = ""
        try:
            storage = "BigQuery" if ws.storage.label.lower().startswith("bigquery") else "On this computer"
        except Exception:                                   # noqa: BLE001
            pass
        sc = getattr(w, "scope", None)
        replay = sc.clock_now if sc is not None and getattr(sc, "replay", False) else None
        runtime = runtime or RUNTIME.get()
        det = (runtime or {}).get("detection") or {}
        checked = W.parse_time(det.get("last_pass_at"))
        nxt = None
        if checked is not None and det.get("interval_minutes"):
            nxt = max(0, (checked + dt.timedelta(minutes=float(det["interval_minutes"])) - dt.datetime.now()).total_seconds())
        try:
            from ... import workspaces as WL
            others = WL.listed(getattr(ws, "root", None))
        except Exception:                                   # noqa: BLE001
            others = []
        return cls(name=name, storage=storage, tables=len(getattr(w, "tables", []) or []), needs=len(w.cards),
                   replay_day=replay, checked_at=checked, next_check_s=nxt, user=getattr(ws, "user", "") or "",
                   workspaces=others, here=here, stopped=bool(w.not_watching(runtime)) if runtime else False,
                   version=_version(w))


    @classmethod
    def light(cls, paths=None, here: str = "/") -> "Ctx":
        """For a page that has no World of its own: the one World is reused when it is fresh
        (model.world keeps it a few seconds), else only the workspace's name and storage."""
        try:
            from . import model as M
            from ..data import Paths
            if paths is None:
                paths = CURRENT.get()
            if paths is None:
                import os
                from ... import workspace as WS
                paths = Paths.from_workspace(WS.load(os.environ.get(WS.ENV_VAR) or "."))
            return cls.of(M.world(paths), here)
        except (Exception, SystemExit):                     # noqa: BLE001  (the frame never fails a page;
            # workspace.WorkspaceError is a SystemExit)
            return cls(here=here)


def _version(w) -> str:
    """What this page was made from, as one word (model.version); "" when it cannot be said."""
    from . import model as M
    seen = getattr(w, "_inputs", None)
    return M.version(seen, BESIDE.get()) if seen is not None and BESIDE.get() is not None else ""


def checked_words(t: dt.datetime | None) -> str:
    return f"Checked {ago(t)}" if t is not None else ""


def asset(name: str) -> str:
    """The address of a file of the page's look or behaviour, with when it was last changed: a browser
    keeps it for an hour, and after an update it would run the old one under the new pages."""
    from pathlib import Path
    try:
        return f"/static/{name}?v={int((Path(__file__).resolve().parent.parent / 'static' / name).stat().st_mtime)}"
    except OSError:
        return f"/static/{name}"


def initials(name: str) -> str:
    parts = [p for p in str(name).replace("_", " ").split() if p]
    return ("".join(p[0] for p in parts[:2]) or "?").upper()


def ago(t: dt.datetime | None, now: dt.datetime | None = None) -> str:
    if t is None:
        return "not yet"
    s = ((now or dt.datetime.now()) - t).total_seconds()
    if s < 90:
        return "a moment ago"
    if s < 3600:
        from . import words as W_
        return W_.count(int(s // 60), "minute") + " ago"
    if s < 86400:
        n = int(s // 3600)
        return f"{n} hour{'s' if n != 1 else ''} ago"
    n = int(s // 86400)
    return f"{n} day{'s' if n != 1 else ''} ago"


def _switcher(ctx: Ctx) -> str:
    """The workspace button and its list (D11)."""
    begun = any(o.get("current") and o.get("unfinished") for o in ctx.workspaces)      # brief X7: never "0 tables"
    sub = " · ".join(x for x in (ctx.storage, "Setup not finished" if begun else f"{ctx.tables} table{'s' if ctx.tables != 1 else ''}") if x)
    items = [f'<div class="it on"><span class="av ws-av">{e(initials(ctx.name))}</span><div class="grow">'
             f'<div style="font-weight:600">{e(ctx.name)}</div><div class="faint" style="font-size:12px">{e(sub)}</div></div>'
             f'<span class="st ok"><span class="dot ok"></span>Running</span></div>']
    for o in ctx.workspaces:                   # switching stops this one and starts that one (switcher.py)
        if o.get("current"):
            continue
        inner = (f'<span class="av ws-av off">{e(initials(o["name"]))}</span><div class="grow">'
                 f'<div style="font-weight:600">{e(o["name"])}</div><div class="faint" style="font-size:12px">'
                 f'{e(o.get("sub") or "")}</div></div><span class="st {"warn" if o.get("state") == "Missing" else "mut"}">'
                 f'<span class="dot"></span>{e(o.get("state") or "Stopped")}'
                 + ('<b class="go">Continue setup</b>' if o.get("unfinished") and o.get("state") != "Missing" else "") + "</span>")
        if o.get("state") == "Missing":
            items.append(f'<div class="it" title="{e(o.get("root") or "")}">{inner}</div>')
        else:
            items.append(f'<form method="post" action="/switch" class="it-form"><input type="hidden" name="to" value="{e(o["key"])}">'
                         f'<button class="it" type="submit" title="{"Continue the setup of" if o.get("unfinished") else "Switch to"} {e(o["name"])}">{inner}</button></form>')
    pop = ('<div class="pop" role="menu"><div class="ttl">Workspaces</div>' + "".join(items) + '<div class="sepr"></div>'
           f'<a class="it" href="/workspaces/add" style="color:inherit;text-decoration:none">{icon("plus")}'
           '<div style="font-weight:550">Add workspace</div></a>'
           '<div class="faint" style="font-size:12px;padding:4px 10px 8px">One workspace runs at a time on this computer. '
           'Switching takes about a minute, longer when a load is running. Opening a workspace also runs the loads that came due '
           'while it was closed.</div></div>')
    button = (f'<button class="ws" type="button" data-switch aria-haspopup="menu" title="{e(ctx.name)}: {e(sub)}"><span class="av">{e(initials(ctx.name))}</span>'
              f'<span><div class="nm">{e(ctx.name)}</div><div class="sub">{e(sub)}</div></span>{icon("updown")}</button>')
    return button, pop


def shell(title: str, active: str, body: str, eng: bool, ctx: Ctx, crumb: list | None = None,
          flash: str = "", flash_error: bool = False, head_extra: str = "", refresh: bool = False,
          static=None, asst_open: tuple | None = None) -> str:
    """One page. ``crumb``: [(label, address or None)] before the title in the top bar. ``static``:
    the Links of the static build (`pa dashboard build`): then every link is a relative file name,
    the style sheet is inside the page, and there is no script and nothing to switch."""
    if static is not None:
        return _static_shell(title, active, body, static)
    menu = ENGINEER if eng else EVERYDAY
    nav = []
    for k, label, href in menu:
        ct = ""
        if k == ("incidents" if eng else "activity") and ctx.needs:
            ct = f'<span class="ct warn">{ctx.needs}</span>'
        nav.append(f'<a href="{href}" class="{"on" if k == active else ""}"{" aria-current=page" if k == active else ""}>'
                   f'{icon(k)}{e(label)}{ct}</a>')
    button, pop = _switcher(ctx)
    here = ctx.here or "/"
    if not flash:
        flash, flash_error = SAID.get()
    view = (f'<div class="view"><a href="/view?mode=everyday&amp;back={e(here)}" class="{"" if eng else "on"}" id="view-everyday">'
            f'{icon("person")}<span class="lb">Everyday</span></a>'
            f'<a href="/view?mode=engineer&amp;back={e(here)}" class="{"on" if eng else ""}" id="view-engineer">'
            f'{icon("code")}<span class="lb">Engineer</span></a></div>')
    me = (f'<div class="me"><span class="av">{e(initials(ctx.user or "You"))}</span><span><div style="font-weight:600;'
          f'line-height:1.2">{e(ctx.user or "You")}</div><div class="faint" style="font-size:12px">Owner</div></span></div>')
    side = (f'<aside class="side"><a class="brand" href="/" style="text-decoration:none">{MARK}{WORD}</a>{button}'
            f'<div class="navt">{"Engineer" if eng else "Workspace"}</div><nav class="nav" aria-label="Main">{"".join(nav)}</nav>'
            f'{pop}<span class="grow"></span>{view}{me}</aside>')
    # the page's name is its big heading only (brief X2): a page below another says where it belongs
    # with one small "← Parent" link above its heading
    up = next(((label, href) for label, href in reversed(crumb or []) if href), None)
    parent_ = parent(*up) if up else ""
    pills = ""
    if ctx.replay_day is not None:                 # only a workspace in replay (clock.py) has a replay day
        day = ctx.replay_day.strftime("%-d %b %Y")
        pills += (f'<details class="pillpop" id="replay-pill"><summary class="pill replay" aria-label="What replaying means">'
                  f'{icon("clock")}Replaying · today is {e(day)}</summary><div class="popbox" role="note">'
                  f'<b>This workspace is replaying past data.</b><p>Its date is frozen at {e(day)}: it does not move '
                  'with the real clock, and no new file is due until someone moves it.</p><p>"Late", "expired" and '
                  f'"today" are judged against {e(day)}, not against the real date. Loads, checks and the times '
                  'shown for them still happen in real time.</p></div></details>')
    if ctx.stopped:
        pills += '<span class="pill"><span class="dot bad"></span>Stopped checking</span>'
    elif ctx.checked_at is not None:
        pills += f'<span class="pill"><span class="dot ok live"></span><span data-checked>{e(checked_words(ctx.checked_at))}</span></span>'
    bell = (f'<a class="iconbtn" href="{"/incidents" if eng else "/activity?show=needs"}" aria-label="What needs you">'
            f'{icon("bell")}{f"<span class=n>{ctx.needs}</span>" if ctx.needs else ""}</a>')
    cta = ""                                       # "New pipeline" lives on the Pipelines page only (brief X2)
    from . import asstpanel as AP
    top = (f'<header class="top"><span class="sp"></span>'
           f'{pills}{cta}{AP.ask_button(here)}{bell}</header>')
    note_ = (f'<div class="note {"warn" if flash_error else "acc"}" role="status" id="flash">{e(flash)}</div>' if flash else "")
    full = APP if active == "home" and not eng else f"{title} · {APP}"
    main = f'<main class="page">{parent_}{note_}' + (f'<div id="live-region" style="display:contents" data-live>{body}</div>' if refresh else body) + "</main>"
    return ("<!doctype html>"
            f'<html lang="en" data-mode="{"dark" if eng else "light"}"><head><meta charset="utf-8">'
            '<meta name="viewport" content="width=device-width,initial-scale=1">'
            f"<title>{e(full)}</title>"
            '<link rel="icon" href="/static/logo-mark.svg" type="image/svg+xml">'
            '<link rel="preload" href="/static/fonts/InterVariable.woff2" as="font" type="font/woff2" crossorigin>'
            f'<link rel="stylesheet" href="{asset("datautonomic.css")}">'
            f'<script src="{asset("app.js")}" defer></script>{head_extra}</head>'
            f'<body data-view="{"engineer" if eng else "plain"}" data-version="{e(ctx.version)}"><div class="app{" with-asst" if asst_open else ""}">{side}'
            f'<div class="main">{top}{main}</div>{AP.aside(*asst_open) if asst_open else AP.aside(back=here)}</div></body></html>')


_CSS_CACHE: list = []


def _static_shell(title: str, active: str, body: str, links) -> str:
    """The frame of a page of the static build: the engineer menu of the pages the build writes."""
    if not _CSS_CACHE:
        from pathlib import Path
        css = (Path(__file__).resolve().parent.parent / "static" / "datautonomic.css").read_text()
        _CSS_CACHE.append(css.replace("url(/static/fonts/", "url(fonts/"))
    menu = [("overview", "Overview", links.overview()), ("pipelines", "Pipelines", links.pipelines()),
            ("incidents", "Incidents", links.incidents()), ("proposals", "Proposals", links.proposals()),
            ("health", "Health", links.health("ingestion")), ("rules", "Rules", links.governance())]
    nav = "".join(f'<a href="{e(href)}" class="{"on" if k == active else ""}"{" aria-current=page" if k == active else ""}>'
                  f'{icon(k)}{e(label)}</a>' for k, label, href in menu if href)
    side = (f'<aside class="side"><a class="brand" href="{e(links.overview())}" style="text-decoration:none">{MARK}{WORD}</a>'
            f'<div class="navt">Engineer</div><nav class="nav" aria-label="Main">{nav}</nav><span class="grow"></span>'
            '<div class="faint" style="font-size:12px;padding:8px 10px">A copy written to files: nothing here can be changed.</div></aside>')
    return ("<!doctype html>"
            '<html lang="en" data-mode="dark"><head><meta charset="utf-8">'
            '<meta name="viewport" content="width=device-width,initial-scale=1">'
            f"<title>{e(title)} · {APP}</title><style>{_CSS_CACHE[0]}</style></head>"
            f'<body data-view="engineer"><div class="app">{side}<div class="main"><header class="top"><div class="crumb">'
            f'<b>{e(title)}</b></div></header><main class="page">{body}</main></div></div></body></html>')


# ------------------------------------------------------------------ pieces
def parent(label: str, href: str) -> str:
    """"← Parent page" above a detail page's heading (brief X2)."""
    return f'<a class="parent" href="{e(href)}">← {h(label)}</a>'


def head(title: str, sub: str = "", actions: str = "") -> str:
    return (f'<div class="head"><div><h1>{e(title)}</h1>{f"<p>{h(sub)}</p>" if sub else ""}</div>'
            + (f'<div class="act">{actions}</div>' if actions else "") + "</div>")


def card(title: str, body: str, right: str = "", cls: str = "", hid: str = "", foot: str = "", pad: bool = False) -> str:
    """A card with a header line. ``right``: html at the right of the header. ``pad``: the body is
    text (padded); otherwise it is rows that run to the edges."""
    hd = f'<div class="hd"><h2>{e(title)}</h2><span class="sp"></span>{right}</div>' if title else ""
    return (f'<section class="card {cls}"{f" id={chr(34)}{e(hid)}{chr(34)}" if hid else ""}>{hd}'
            + (f'<div class="bd">{body}</div>' if pad else body)
            + (f'<div class="ft"><span>{foot}</span></div>' if foot else "") + "</section>")


def section(title: str, body: str, sub: str = "", open_: bool = False, hid: str = "", right: str = "") -> str:
    """A card that opens and closes (the common rule: sections that open/close)."""
    return (f'<details class="card sect"{" open" if open_ else ""}{f" id={chr(34)}{e(hid)}{chr(34)}" if hid else ""}>'
            f'<summary class="hd">{icon("chev", "chev")}<h2>{e(title)}</h2>'
            + (f'<span class="faint" style="font-size:13px">{h(sub)}</span>' if sub else "")
            + f'<span class="sp"></span>{right}</summary>{body}</details>')


def chip(text: str, tone: str = "", dot: bool = False, href: str = "", title: str = "") -> str:
    inner = (f'<span class="dot {tone}"></span>' if dot else "") + h(text)
    t = f' title="{e(title)}"' if title else ""
    if href:
        return f'<a class="chip {tone} btnlike" href="{e(href)}"{t}>{inner}</a>'
    return f'<span class="chip {tone}"{t}>{inner}</span>'


def status(text: str, tone: str = "mut") -> str:
    return f'<span class="st {tone}"><span class="dot {tone}"></span>{h(text)}</span>'


def tile(label: str, value, d: str = "", tone: str = "", href: str = "", on: bool = False) -> str:
    """A count box (brief X2): with ``href`` it is pressable -- it filters the list below it, or opens
    the page that has the list -- and looks it; without, it is drawn flat. ``on``: its filter is the
    one in use."""
    tag = "a" if href else "div"
    cls = f"tile {tone}" + (" press" if href else " flat") + (" on" if on else "")
    return (f'<{tag} class="{cls}"{f" href={chr(34)}{e(href)}{chr(34)}" if href else ""}'
            f'{" aria-current=true" if on else ""}>'
            f'<span class="l">{h(label)}{icon("chev", "go") if href else ""}</span><span class="v num">{h(value)}</span>'
            + (f'<span class="d">{h(d)}</span>' if d else "") + f"</{tag}>")


def tiles(*items: str) -> str:
    return f'<div class="tiles">{"".join(items)}</div>'


def note(text: str, tone: str = "") -> str:
    return f'<div class="note {tone}">{h(text)}</div>'


def empty(title: str, text: str = "") -> str:
    return f'<div class="empty"><b>{h(title)}</b>{h(text)}</div>'


def kv(pairs) -> str:
    return "<dl class=\"kv\">" + "".join(f"<dt>{h(k)}</dt><dd>{h(v)}</dd>" for k, v in pairs if v not in (None, "")) + "</dl>"


def btn(label: str, href: str = "", primary: bool = False, sm: bool = False, ghost: bool = False, attrs: str = "") -> str:
    cls = "btn" + (" primary" if primary else "") + (" sm" if sm else "") + (" ghost" if ghost else "")
    if href:
        return f'<a class="{cls}" href="{e(href)}" {attrs}>{h(label)}</a>'
    return f'<button class="{cls}" type="button" {attrs}>{h(label)}</button>'


def tabs(items, host: str = "") -> str:
    """``items``: (label, address, on, count, tone). Links to addresses (each tab its own address)."""
    out = []
    for label, href, on, count, tone in items:
        ct = f' <span class="ct {tone or ""}">{h(count)}</span>' if count not in (None, "", 0) else ""
        out.append(f'<a href="{e(href)}" class="{"on" if on else ""}"{" aria-current=page" if on else ""}>{h(label)}{ct}</a>')
    return f'<nav class="tabs"{f" data-tabhost={chr(34)}{e(host)}{chr(34)}" if host else ""}>{"".join(out)}</nav>'


def seg(items) -> str:
    """(label, address, on)"""
    return '<span class="seg">' + "".join(f'<a href="{e(a)}" class="{"on" if on else ""}">{h(l)}</a>' for l, a, on in items) + "</span>"


def row(title: str, sub: str = "", end: str = "", href: str = "", lead: str = "", cls: str = "", attrs: str = "") -> str:
    """One line of a list: (lead) title / sub ... end. ``href``: the whole row opens it."""
    inner = (lead + f'<div class="grow"><div class="ttl">{h(title)}</div>'
             + (f'<div class="sub">{h(sub)}</div>' if sub else "") + "</div>"
             + (f'<div class="end">{end}</div>' if end else ""))
    if href:
        return f'<a class="row {cls}" href="{e(href)}" {attrs}>{inner}{icon("chev", "chev")}</a>'
    return f'<div class="row {cls}" {attrs}>{inner}</div>'


def openrow(title: str, sub: str, end: str, detail: str, lead: str = "", cls: str = "", attrs: str = "") -> str:
    """A line that opens to show its detail and buttons (the common rule: detail on open)."""
    return (f'<details class="opn {cls}" {attrs}><summary class="row">{lead}<div class="grow"><div class="ttl">{h(title)}</div>'
            + (f'<div class="sub">{h(sub)}</div>' if sub else "") + "</div>"
            + (f'<div class="end">{end}</div>' if end else "") + f'{icon("chev", "chev")}</summary>'
            f'<div class="more">{detail}</div></details>')


def gridhead(labels: list) -> str:
    """The column headers of a list of rows that open (D15): drawn as a table's header."""
    return '<div class="gh" aria-hidden="true">' + "".join(f"<span>{h(x)}</span>" for x in labels) + "<span></span></div>"


def gridrow(cells: list, detail: str, attrs: str = "") -> str:
    """A row under column headers that opens in place: ``cells`` are (value, label, class). On a phone
    each cell carries its label, as a table's rows do."""
    tds = "".join(f'<span class="gc {cls}" data-l="{e(lab)}">{h(v)}</span>' for v, lab, cls in cells)
    return (f'<details class="opn grow-t" {attrs}><summary class="row gr">{tds}{icon("chev", "chev")}</summary>'
            f'<div class="more">{detail}</div></details>')


def rows(items: list, empty_title: str = "Nothing to show.", empty_text: str = "") -> str:
    return f'<div class="rows">{"".join(items)}</div>' if items else empty(empty_title, empty_text)


def table(headers: list, body_rows: list, empty_title: str = "Nothing to show.", stack: bool = True,
          right: tuple = (), sort: bool = False, labels: list | None = None, sort_links: list | None = None) -> str:
    """A table that never scrolls sideways: on a phone each row becomes a card (``stack``).
    ``body_rows``: lists of cells (text, Raw, or (cell, css class)); a row may be a dict
    {"cells": [...], "href": address}. Text in a cell wraps; nothing is cut off."""
    if not body_rows:
        return empty(empty_title)
    labels = labels or headers
    def head_cell(i, x):
        link = (sort_links or [None] * len(headers))[i] if i < len(sort_links or []) else None
        if link:                                         # sorted by the server: every row, not only those loaded
            href, state = link
            cls = "sort link" + (f" {state}" if state else "") + (" r" if i in right else "")
            aria = {"asc": "ascending", "desc": "descending"}.get(state, "none")
            return f'<th class="{cls}" aria-sort="{aria}"><a href="{e(href)}">{h(x)}</a></th>'
        return f'<th{" class=r" if i in right else ""}{" class=sort data-sort" if sort else ""}>{h(x)}</th>'
    th = "".join(head_cell(i, x) for i, x in enumerate(headers))
    out = []
    for r in body_rows:
        href = None
        if isinstance(r, dict):
            href, r = r.get("href"), r["cells"]
        tds = []
        for i, c in enumerate(r):
            cls = "r" if i in right else ""
            if isinstance(c, tuple):
                c, extra = c
                cls = (cls + " " + extra).strip()
            body = h(c)
            if i == 0 and href:
                body = f'<a href="{e(href)}" class="rowlink">{body}</a>'
            tds.append(f'<td data-l="{e(str(labels[i]) if i < len(labels) else "")}"{f" class={chr(34)}{cls}{chr(34)}" if cls else ""}>'
                       f'<span>{body}</span></td>')
        out.append(f'<tr{" data-href=" + chr(34) + e(href) + chr(34) if href else ""}>{"".join(tds)}</tr>')
    return (f'<div class="tw"><table class="t{" stack" if stack else ""}"><thead><tr>{th}</tr></thead>'
            f'<tbody>{"".join(out)}</tbody></table></div>')


def more(href: str, list_id: str, shown: int, total: int) -> str:
    """"Load more": fetches only the next rows of the list ``list_id`` (app.js); a plain link without it."""
    if shown >= total:
        return ""
    rest = total - shown
    every = href + ("&" if "?" in href else "?") + "all=1"
    ask = (f' data-confirm="Load all {rest:,} remaining rows? A list this long can take a while to show."'
           if rest > ASK_ABOVE else "")
    return (f'<div class="loadmore" data-more-of="{e(list_id)}"><a class="btn sm" href="{e(href)}" data-more="{e(list_id)}">'
            f'Load more <span class="faint">({shown:,} of {total:,} shown)</span></a>'
            f'<a class="btn sm ghost" href="{e(every)}" data-more="{e(list_id)}" data-all{ask}>Load all'
            f'{f" {total:,}" if rest > ASK_ABOVE else ""}</a></div>')


def page_of(query: dict, size: int = PAGE_ROWS) -> tuple:
    """(offset, limit) from ``?offset=`` and ``?limit=`` (limit at most 200); ``?all=1``: every row
    from the offset on ("Load all")."""
    def num(k, d):
        try:
            v = query.get(k)
            return max(0, int((v if isinstance(v, list) else [v])[0] if v not in (None, [], "") else d))
        except (TypeError, ValueError):
            return d
    if str((query.get("all") or [""])[0] if isinstance(query.get("all"), list) else query.get("all") or "") == "1":
        return num("offset", 0), 10 ** 9
    return num("offset", 0), min(200, num("limit", size) or size)


def url(path: str, query: dict, **change) -> str:
    """``path`` with ``query`` (as parse_qs gives it) changed by ``change`` (None removes a key)."""
    q = {k: (v[0] if isinstance(v, list) else v) for k, v in (query or {}).items() if k not in ("msg", "err", "part", "all")}
    for k, v in change.items():
        if v is None or v == "":
            q.pop(k, None)
        else:
            q[k] = v
    return path + ("?" + urlencode(q) if q else "")


def listing(list_id: str, items: list, total: int, offset: int, path: str, query: dict, empty_title: str,
            empty_text: str = "", wrap_rows: bool = True, count: int | None = None, head: str = "") -> str:
    """A list with its "Load more": the rows from ``offset`` and the button for the rest. The list
    has an id, so a filter or "Load more" can fetch only it (``?part=<list_id>``). ``count``: how
    many entries ``items`` holds when it also holds separators (day bands)."""
    shown = offset + (len(items) if count is None else count)
    nxt = more(url(path, query, offset=shown, part=list_id), list_id, shown, total)
    body = "".join(items)
    if offset:                                                # a fetched part: rows and the button only
        return body + nxt
    if not items:
        return f'<div id="{e(list_id)}" data-list>{empty(empty_title, empty_text)}</div>'
    inner = f'<div class="rows{" gridt" if head else ""}">{head}{body}</div>' if wrap_rows else body
    return f'<div id="{e(list_id)}" data-list>{inner}{nxt}</div>'


def filters(action: str, list_id: str, fields: str) -> str:
    """A filter bar that applies at once and fetches only its list (no Apply button needed)."""
    return (f'<form class="filters" method="get" action="{e(action)}" data-filter="{e(list_id)}">{fields}'
            '<noscript><button class="btn sm" type="submit">Apply</button></noscript></form>')


def search(name: str, value: str, placeholder: str) -> str:
    return (f'<label class="field">{icon("search")}<input type="search" name="{e(name)}" value="{e(value)}" '
            f'placeholder="{e(placeholder)}" aria-label="{e(placeholder)}"></label>')


def select(name: str, label: str, options, value: str) -> str:
    """options: (value, words)"""
    opts = "".join(f'<option value="{e(v)}"{" selected" if str(v) == str(value) else ""}>{h(t)}</option>' for v, t in options)
    return f'<label class="sel"><span class="k">{e(label)}</span><select name="{e(name)}">{opts}</select></label>'


def hidden(fields: dict) -> str:
    return "".join(f'<input type="hidden" name="{e(k)}" value="{e(str(v))}">' for k, v in fields.items() if v is not None)


def post_button(action: str, label: str, fields: dict, back: str, primary: bool = False, sm: bool = False) -> str:
    return (f'<form method="post" action="{e(action)}" class="inl">{hidden({**fields, "back": back})}'
            f'<button class="btn{" primary" if primary else ""}{" sm" if sm else ""}" type="submit">{h(label)}</button></form>')


def ask(label: str, text: str, action: str, fields: dict, back: str, confirm: str, primary: bool = False,
        note: str | None = None, note_required: bool = False, note_name: str = "note", extra: str = "",
        danger: bool = False) -> str:
    """A decision in two steps: the button opens what it will do in plain words, with the button that does it."""
    box = "" if note is None else (f'<textarea class="ta" name="{e(note_name)}" placeholder="{e(note)}"'
                                    f'{" required" if note_required else ""} rows="3"></textarea>')
    return (f'<details class="ask"><summary class="btn{" primary" if primary else ""}{" danger" if danger else ""}">{h(label)}</summary>'
            f'<div class="askbox"><p>{h(text)}</p><form method="post" action="{e(action)}">{hidden({**fields, "back": back})}'
            f'{extra}{box}<div style="display:flex;gap:8px"><button class="btn primary" type="submit">{h(confirm)}</button></div>'
            '</form></div></details>')


def spark(values: list, tone: str = "ok") -> str:
    """A small line of recent values (Home's vitals). No line when nothing is recorded."""
    vals = [v for v in values if v is not None]
    if len(vals) < 2:
        return ""
    lo, hi = min(vals), max(vals)
    span = (hi - lo) or 1
    n = len(values) - 1
    stroke = f"var(--{tone}-solid)" if tone in ("ok", "warn", "bad") else "var(--accent)"
    pts = " ".join(f"{i * 160 / n:.1f},{(25 - (v - lo) / span * 20) if hi != lo else 14:.1f}"
                   for i, v in enumerate(values) if v is not None)
    return (f'<svg class="spark" viewBox="0 0 160 28" preserveAspectRatio="none"><polyline points="{pts}" fill="none" '
            f'stroke="{stroke}" stroke-width="1.8" stroke-linejoin="round" stroke-linecap="round" '
            'vector-effect="non-scaling-stroke"/></svg>')


def chart(kind: str, labels: list, series: list, height: int = 220, stacked: bool = False, unit: str = "",
          empty_text: str = "Not recorded yet.") -> str:
    """A Chart.js chart (static/app.js draws it in the token colours). ``series``: [{"name",
    "values", "tone": accent|ok|warn|bad|mute}]. No values recorded: says so, draws nothing."""
    if not labels or not any(any(v not in (None, 0) for v in s.get("values") or []) for s in series):
        return f'<div class="empty" style="padding:22px 12px">{h(empty_text)}</div>'
    spec = {"kind": kind, "labels": labels, "series": series, "stacked": stacked, "unit": unit}
    return (f'<div class="chartbox" style="height:{height}px"><canvas data-chart="{e(json.dumps(spec, default=str))}" '
            f'role="img" aria-label="{e(", ".join(s["name"] for s in series))}"></canvas></div>')


def legend(items) -> str:
    """(label, tone)"""
    def sw(t):
        return ("background:transparent;border:1px dashed var(--line-2,var(--line))" if t == "na"
                else "background:var(--surface-3)" if t == "mute" else f"background:var(--{t}-solid)")
    return '<div class="legend">' + "".join(f'<span><i style="{sw(t)}"></i>{h(l)}</span>' for l, t in items) + "</div>"


def when(t, now=None) -> str:
    """Local time: "09:12" today, "Yesterday, 16:20", "12 Dec, 08:00" (never "Yesterday" or a weekday for a
    time of the real world in a workspace that replays past data: words.RealTime)."""
    from . import words as W
    x = W.parse_time(t)
    if x is None:
        return ""
    now = now or dt.datetime.now()
    n = (now.date() - x.date()).days
    n = 99 if n and isinstance(now, W.RealTime) else n       # an hour alone claims no day
    if n == 0:
        return x.strftime("%H:%M")
    if n == 1:
        return "Yesterday, " + x.strftime("%H:%M")
    if 0 < n < 7:
        return x.strftime("%a, %H:%M")
    return x.strftime("%-d %b, %H:%M") if x.year == now.year else x.strftime("%-d %b %Y")


def short_day(t, now=None) -> str:
    """"09:12" today, else "Sun", "12 Dec" (the time column of a list)."""
    from . import words as W
    x = W.parse_time(t)
    if x is None:
        return ""
    now = now or dt.datetime.now()
    n = (now.date() - x.date()).days
    n = 99 if n and isinstance(now, W.RealTime) else n       # an hour alone claims no day
    return x.strftime("%H:%M") if n == 0 else x.strftime("%a") if 0 < n < 7 else x.strftime("%-d %b")
