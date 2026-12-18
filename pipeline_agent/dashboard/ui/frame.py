"""The one frame of every page: the look, the menu, the "Engineer view" switch, and the small
pieces the pages are made of (cards, tiles, bars, tables, status words).

One style sheet, no external asset, no script a page depends on. The engineer view is a cookie
of the browser (``pa_engineer=1``): off by default.
"""
from __future__ import annotations

import datetime as dt
from html import escape as e

APP_NAME = "datAutonomic"
COOKIE = "pa_engineer"

# the menu a person sees: (key, label, address)
MENU = (("home", "Home", "/"), ("data", "Data", "/data"), ("health", "Health", "/health"),
        ("dashboards", "Dashboards", "/dashboards"), ("activity", "Activity", "/activity"), ("governance", "Governance", "/governance"),
        ("settings", "Settings", "/settings"))

# today's technical pages, reached in the engineer view: (key of layout.NAV or its own, label, address)
TECHNICAL = (("overview", "Overview", "/overview"), ("handled", "Handled", "/handled"),
             ("pipelines", "Pipelines", "/pipelines"), ("incidents", "Incidents", "/incidents"),
             ("proposals", "Proposals", "/proposals"), ("health", "Health in detail", "/health/ingestion"),
             ("business", "Business", "/business"), ("policy", "Policy", "/policy"),
             ("governance", "Governance audit", "/governance/audit"), ("jobs", "Jobs", "/jobs"),
             ("new", "New pipeline", "/new"))

def engineer_on(cookie_header: str | None) -> bool:
    """Is the engineer view switched on in this browser? (The ``Cookie`` header as it was sent.)"""
    for part in str(cookie_header or "").split(";"):
        k, _, v = part.strip().partition("=")
        if k == COOKIE:
            return v == "1"
    return False


def cookie_for(on: bool) -> str:
    """The ``Set-Cookie`` value that remembers the engineer view in this browser for a year."""
    return f"{COOKIE}={'1' if on else '0'}; Path=/; Max-Age=31536000; SameSite=Lax"


# ------------------------------------------------------------------ the top of every page
def topbar(active: str, eng: bool, here: str = "/", live: bool = True) -> str:
    """The app name, the menu and the engineer switch. ``here``: where the switch comes back to."""
    menu = "".join(f'<a href="{e(href)}"{" aria-current=page" if k == active else ""}>{e(label)}</a>'
                   for k, label, href in MENU)
    switch = (f'<form method="post" action="/engineer-view" style="margin:0">'
              f'<input type="hidden" name="on" value="{"0" if eng else "1"}">'
              f'<input type="hidden" name="back" value="{e(here)}">'
              f'<button class="engsw" type="submit" id="engineer-switch">Engineer view: {"on" if eng else "off"}</button></form>'
              if live else "")
    return (f'<div class="topbar"><div class="left"><a class="brand" href="/">{APP_NAME}</a>'
            f'<nav class="menu" aria-label="Main">{menu}</nav></div>{switch}</div>')


def techbar(active: str = "") -> str:
    """The row of today's technical pages (engineer view)."""
    links = "".join(f'<a href="{e(href)}"{" aria-current=page" if k == active else ""}>{e(label)}</a>'
                    for k, label, href in TECHNICAL)
    return f'<nav class="techbar" aria-label="Technical pages"><span>For engineers</span>{links}</nav>'


def page(title: str, active: str, body: str, eng: bool = False, here: str = "/", flash: str = "",
         flash_error: bool = False, now: dt.datetime | None = None, refresh: bool = False, ctx=None,
         crumb: list | None = None) -> str:
    """One page, in the one layout of kit.py (brief X1). ``ctx``: what the frame says of the
    workspace (kit.Ctx); without it, the workspace the request is for (kit.Ctx.light)."""
    from . import kit as K
    return K.shell(title, active, body, eng, ctx or K.Ctx.light(None, here), flash=flash, flash_error=flash_error,
                   refresh=refresh, crumb=crumb)


def heading(title: str, sub: str = "") -> str:
    from . import kit as K
    return K.head(title, sub)


def not_found(message: str, eng: bool = False) -> str:
    from . import kit as K
    body = K.head("Not found") + K.card("", K.empty(message, "") + '<div class="bd"><a href="/">Back to Home</a></div>')
    return page("Not found", "", body, eng)


# ------------------------------------------------------------------ pieces (the parts of kit.py, as the older pages call them)
def card(title: str, body: str, lead: str = "", link: tuple | None = None, count: str = "", cls: str = "",
         hid: str = "", size: str = "") -> str:
    """A card with a heading; its body is padded text. ``link``: (address, words) on the right of the heading."""
    from . import kit as K
    right = (f'<span class="ct warn">{e(count)}</span>' if count else "") + (
        f'<a href="{e(link[0])}" style="font-size:13px">{e(link[1])}</a>' if link else "")
    inner = (f'<p class="muted" style="margin:0">{e(lead)}</p>' if lead else "") + body
    return K.card(title, f'<div class="bd vstack">{inner}</div>', right=right, cls=cls, hid=hid)


def tile(n, label: str, warn: bool = False, mid: bool = False) -> str:
    from . import kit as K
    return K.tile(label, n, "", "warn" if warn else "")


def bar(name: str, fraction: float | None, value: str, amber: bool = False) -> str:
    """One row of a breakdown: a name, how full, and what that is in words."""
    pct = 0 if fraction is None else max(0.0, min(1.0, float(fraction))) * 100
    return (f'<div class="bar"><div class="name">{e(name)}</div><div class="meter" style="flex:1">'
            f'<i style="width:{pct:.0f}%{";background:var(--warn-solid)" if amber else ""}"></i></div>'
            f'<div class="val faint">{e(value)}</div></div>')


def table(headers: list, rows: list, empty: str = "Nothing to show.", widths: tuple = ()) -> str:
    """``rows``: lists of cells; a cell is text, or (text, css class), or Raw html."""
    from . import kit as K
    body = []
    for r in rows:
        body.append(r["cells"] if isinstance(r, dict) else r)
    conv = [[(K.Raw(c[0]) if isinstance(c[0], Raw) else c[0], c[1]) if isinstance(c, tuple) else
             (K.Raw(c) if isinstance(c, Raw) else c) for c in r] for r in body]
    return K.table(headers, conv, empty)


class Raw(str):
    """Already-safe HTML."""


def for_engineers(body: str, eng: bool, title: str = "For engineers") -> str:
    """The technical detail of a card: there only in the engineer view, folded until opened."""
    if not eng or not body:
        return ""
    return f'<details class="eng sect"><summary>{e(title)}</summary><div class="engbody">{body}</div></details>'


def post_button(action: str, label: str, fields: dict, back: str, primary: bool = False, small: bool = False) -> str:
    """A button that sends one of the existing forms as it is."""
    from . import kit as K
    return K.post_button(action, label, fields, back, primary=primary, sm=small)


def ask(label: str, text: str, action: str, fields: dict, back: str, confirm: str, primary: bool = False,
        note: str | None = None, note_required: bool = False, note_name: str = "note", extra: str = "") -> str:
    """A decision in two steps (kit.ask)."""
    from . import kit as K
    return K.ask(label, K.Raw(text), action, fields, back, confirm, primary=primary, note=note, note_required=note_required,
                 note_name=note_name, extra=extra)
