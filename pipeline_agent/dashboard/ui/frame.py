"""The one frame of every page: the look, the menu, the "Engineer view" switch, and the small
pieces the pages are made of (cards, tiles, bars, tables, status words).

One style sheet, no external asset, no script a page depends on. The engineer view is a cookie
of the browser (``pa_engineer=1``): off by default.
"""
from __future__ import annotations

import datetime as dt
from html import escape as e

APP_NAME = "Pipeline Agent"
COOKIE = "pa_engineer"

# the menu a person sees: (key, label, address)
MENU = (("home", "Home", "/"), ("data", "Data", "/data"), ("health", "Health", "/health"),
        ("activity", "Activity", "/activity"), ("governance", "Governance", "/governance"),
        ("settings", "Settings", "/settings"))

# today's technical pages, reached in the engineer view: (key of layout.NAV or its own, label, address)
TECHNICAL = (("overview", "Overview", "/overview"), ("handled", "Handled", "/handled"),
             ("pipelines", "Pipelines", "/pipelines"), ("incidents", "Incidents", "/incidents"),
             ("proposals", "Proposals", "/proposals"), ("health", "Health in detail", "/health/ingestion"),
             ("business", "Business", "/business"), ("policy", "Policy", "/policy"),
             ("governance", "Governance audit", "/governance/audit"), ("jobs", "Jobs", "/jobs"),
             ("new", "New pipeline", "/new"))

# colours and sizes of the design (ui-design/html), named once
TOKENS = """
--bg:#F6F7F9;--card:#FFFFFF;--ink:#0F172A;--muted:#475569;--line:#E2E5EA;--line-soft:#EEF0F3;--line-strong:#CBD2DB;
--blue:#1D4ED8;--blue-dark:#1E3A8A;--blue-soft:#EEF3FF;--green:#166534;--green-ink:#14532D;--green-soft:#E8F5EC;
--amber:#9A3412;--amber-bar:#F2A65A;--amber-soft:#FDF0E4;--track:#E6E9EE;--off:#94A3B8;
"""

# the top of every page, old and new: its own rules, so the technical pages can carry it too
TOP_CSS = """
.topbar{display:flex;flex-wrap:wrap;gap:16px;justify-content:space-between;align-items:center}
.topbar .left{display:flex;flex-wrap:wrap;gap:24px;align-items:center}
.topbar .brand{font-size:18px;font-weight:700;color:#0F172A;text-decoration:none}
.menu{display:flex;flex-wrap:wrap;gap:4px;font-size:14px;font-weight:500}
.menu a{padding:12px 14px;border-radius:8px;color:#475569;text-decoration:none}
.menu a:hover{background:#EEF0F3;color:#0F172A;text-decoration:none}
.menu a[aria-current]{background:#E6E9EE;color:#0F172A}
.engsw{min-height:44px;padding:0 16px;border-radius:8px;font:600 14px/1 Inter,system-ui,-apple-system,"Segoe UI",Roboto,sans-serif;border:1px solid #CBD2DB;background:#FFFFFF;color:#0F172A;cursor:pointer}
.engsw:hover{border-color:#475569}
.techbar{display:flex;flex-wrap:wrap;gap:4px;align-items:center;font-size:13px;margin-top:-12px;padding:6px 10px;background:#FFFFFF;border:1px solid #E2E5EA;border-radius:10px}
.techbar span{color:#475569;font-weight:600;padding:0 8px 0 4px}
.techbar a{padding:8px 10px;border-radius:8px;color:#475569;text-decoration:none}
.techbar a:hover{background:#EEF0F3;color:#0F172A}
.techbar a[aria-current]{background:#E6E9EE;color:#0F172A}
@media (max-width:720px){.menu a{padding:10px 10px}}
"""

CSS = TOP_CSS + ":root{color-scheme:light;" + TOKENS.replace("\n", "") + """}
*{box-sizing:border-box}
html,body{margin:0;background:var(--bg);color:var(--ink);font:14px/1.5 Inter,system-ui,-apple-system,"Segoe UI",Roboto,sans-serif}
a{color:var(--blue)}a:hover{color:var(--blue-dark)}
button,input,select,textarea{font-family:inherit}
.shell{padding:20px 32px 40px;max-width:1280px;margin:0 auto;display:flex;flex-direction:column;gap:24px}
.btn{display:inline-flex;align-items:center;justify-content:center;min-height:44px;padding:0 16px;border-radius:8px;font-size:14px;font-weight:600;border:1px solid var(--line-strong);background:var(--card);color:var(--ink);cursor:pointer;text-decoration:none}
.btn:hover{border-color:var(--muted);color:var(--ink)}
.btn.pri{background:var(--blue);border-color:var(--blue);color:#FFFFFF}.btn.pri:hover{background:var(--blue-dark);border-color:var(--blue-dark);color:#FFFFFF}
.btn.small{min-height:36px;padding:0 12px;font-size:13px}
.head{display:flex;flex-wrap:wrap;gap:12px;justify-content:space-between;align-items:flex-end}
.head h1{margin:0 0 6px;font-size:30px;font-weight:700;letter-spacing:-0.01em}
.head p{margin:0;font-size:15px;color:var(--muted)}
.status{background:var(--green-soft);color:var(--green-ink);border-radius:14px;padding:20px 24px;display:flex;flex-wrap:wrap;gap:16px;align-items:center;justify-content:space-between}
.status h1{margin:0 0 4px;font-size:26px;font-weight:700;letter-spacing:-0.01em}
.status p{margin:0;font-size:15px}.status .when{font-size:13px}
.status.attention{background:var(--amber-soft);color:#7C2D12}
.cols{display:flex;flex-wrap:wrap;gap:24px;align-items:flex-start}
.main{flex:999 1 620px;min-width:0;display:flex;flex-direction:column;gap:20px}
.side{flex:1 1 320px;min-width:0;display:flex;flex-direction:column;gap:20px}
.card{background:var(--card);border:1px solid var(--line);border-radius:14px;padding:20px;display:flex;flex-direction:column;gap:14px;min-width:0}
.card h2{margin:0;font-size:17px;font-weight:600}.card h2 .count,summary .count{font-size:13px;font-weight:600;color:var(--amber);margin-left:6px}
.card h2.big{font-size:18px}.card h2.small{font-size:16px}
.card .lead{margin:0;font-size:14px;color:var(--muted)}
.cardhead{display:flex;flex-wrap:wrap;gap:12px;justify-content:space-between;align-items:baseline}
.cardhead a{font-size:13px;font-weight:500}
.item{border:1px solid var(--line);border-radius:10px;padding:16px;display:flex;flex-wrap:wrap;gap:12px;align-items:center;justify-content:space-between}
.item .text{flex:1 1 320px;min-width:0}.item .title{font-size:15px;font-weight:600}
.item .more{font-size:13px;color:var(--muted);line-height:1.5}
.acts{display:flex;flex-wrap:wrap;gap:8px;align-items:flex-start}
.acts form{margin:0;display:flex;flex-wrap:wrap;gap:8px;align-items:center}
.grid3{display:grid;grid-template-columns:repeat(3,minmax(0,1fr));gap:12px}
.grid4{display:grid;grid-template-columns:repeat(4,minmax(0,1fr));gap:12px}
.grid2{display:grid;grid-template-columns:repeat(2,minmax(0,1fr));gap:20px}
.tiles2{display:grid;grid-template-columns:repeat(2,minmax(0,1fr));gap:10px}
.box{border:1px solid var(--line);border-radius:10px;padding:14px;display:flex;flex-direction:column;gap:8px;min-width:0}
.box.ready{border:2px solid var(--blue)}
.cap{font-size:12px;font-weight:600;color:var(--muted);text-transform:uppercase;letter-spacing:0.06em}
.box.ready>.cap.strong{color:var(--blue-dark)}
.line{font-size:14px;overflow-wrap:anywhere}.note{font-size:13px;color:var(--muted);line-height:1.5}
.good{color:var(--green);font-weight:600}.warn{color:var(--amber);font-weight:600}.quiet{color:var(--muted);font-weight:600}
.info{color:var(--blue-dark);font-weight:600}
.rowlink{display:flex;justify-content:space-between;gap:8px;align-items:center;min-height:44px;padding:6px 12px;border:1px solid var(--line);border-radius:8px;font-size:14px;color:var(--ink);text-decoration:none}
.rowlink:hover{border-color:var(--line-strong);color:var(--ink)}
.rowlink[aria-current]{border:2px solid var(--blue);background:var(--blue-soft)}
.rowlink span:first-child{min-width:0;overflow-wrap:anywhere}.rowlink span:last-child{font-size:13px;white-space:nowrap}
.tile{background:var(--bg);border-radius:10px;padding:12px 14px;min-width:0}
.tile .n{font-size:24px;font-weight:700;overflow-wrap:anywhere}.tile .l{font-size:13px;color:var(--muted)}
.tile.mid .n{font-size:22px}
a.health{border:1px solid var(--line);border-radius:10px;padding:14px;display:flex;flex-direction:column;gap:4px;color:var(--ink);text-decoration:none}
a.health:hover{border-color:var(--line-strong)}a.health b{font-size:14px;font-weight:600}a.health span{font-size:13px}
.bars{display:flex;flex-direction:column;gap:10px}
.bar{display:flex;align-items:center;gap:12px;font-size:14px}
.bar .name{flex:0 0 150px;min-width:0;overflow-wrap:anywhere}.bar .track{flex:1;height:8px;background:var(--track);border-radius:4px;overflow:hidden;min-width:40px}
.bar .fill{height:8px;background:var(--blue);border-radius:4px}.bar .fill.amber{background:var(--amber-bar)}
.bar .val{flex:0 0 130px;font-size:13px;color:var(--muted)}.bar .val.warn{color:var(--amber);font-weight:400}
details{border-top:1px solid var(--line-soft)}
summary{cursor:pointer;min-height:44px;display:flex;align-items:center;justify-content:space-between;gap:12px;font-size:14px;font-weight:600;list-style:none}
summary::-webkit-details-marker{display:none}
summary::after{content:"Show";font-size:13px;font-weight:500;color:var(--blue);white-space:nowrap}
details[open]>summary::after{content:"Hide"}
details>p{margin:0 0 12px;font-size:14px;line-height:1.6;color:var(--muted)}
details .acts{margin-bottom:14px}
details.eng>summary{font-size:13px;color:var(--muted)}
details.eng .engbody{font-size:13px;line-height:1.6;color:var(--muted);margin:0 0 8px;overflow-x:auto}
details.eng code,.mono{font:12px ui-monospace,SFMono-Regular,Menlo,Consolas,monospace;overflow-wrap:anywhere}
details.ask{border-top:0}details.ask>summary{min-height:44px;display:inline-flex}details.ask>summary::after{content:""}
details.ask[open]>summary{border-color:var(--line-strong);background:var(--card);color:var(--ink)}
.askbox{margin-top:10px;padding:14px;border:1px solid var(--line-strong);border-radius:10px;max-width:560px;display:flex;flex-direction:column;gap:10px}
.askbox p{margin:0;font-size:14px;line-height:1.5;color:var(--ink)}
.askbox form{display:flex;flex-direction:column;gap:10px;align-items:flex-start}
textarea,input[type=text],input[type=time],input[type=number],select{font-size:14px;border:1px solid var(--line-strong);border-radius:10px;padding:10px 12px;background:var(--card);color:var(--ink);max-width:100%}
textarea{width:100%;min-height:72px;resize:vertical}
.scroll{overflow-x:auto;max-width:100%}
table.t{width:100%;border-collapse:separate;border-spacing:0;font-size:14px}
.t th,.t td{text-align:left;padding:12px 12px 12px 0;border-bottom:1px solid var(--line-soft);vertical-align:top;line-height:1.45}
.t thead th{font-size:12px;font-weight:600;color:var(--muted);text-transform:uppercase;letter-spacing:0.06em;white-space:nowrap}
.t tbody th{font-weight:600}.t tbody tr:last-child td,.t tbody tr:last-child th{border-bottom:0}
.t td.when{color:var(--muted);white-space:nowrap}
.flow{display:flex;flex-wrap:wrap;align-items:center;gap:8px;font-size:14px}
.flow .step{border:1px solid var(--line-strong);border-radius:8px;padding:8px 12px}.flow .step.end{border:2px solid var(--blue);font-weight:600}
.flow .join{color:var(--muted)}
.chips{display:flex;flex-wrap:wrap;gap:8px}
.chip{display:inline-flex;align-items:center;min-height:44px;padding:0 16px;border-radius:999px;font-size:14px;font-weight:500;border:1px solid var(--line-strong);background:var(--card);color:var(--ink);text-decoration:none}
.chip[aria-current]{background:var(--blue);border-color:var(--blue);color:#FFFFFF}
.entry summary{font-weight:600;color:var(--ink)}
.entry summary .sum{flex:1 1 auto;display:flex;flex-wrap:wrap;gap:10px;align-items:center;min-width:0;padding:8px 0}
.entry .at{flex:0 0 52px;color:var(--muted);font-weight:500}
.pill{font-size:12px;font-weight:600;border:1px solid currentColor;border-radius:999px;padding:2px 10px;white-space:nowrap}
.pill.needs{color:var(--amber)}.pill.handled{color:var(--green)}.pill.loaded{color:var(--muted)}.pill.business,.pill.approved{color:var(--blue-dark)}
.entry .text{flex:1 1 200px;min-width:0}
.changes>div{font-size:14px;line-height:1.5}.changes b{display:block;font-weight:600}.changes span{color:var(--muted)}
.flash{background:var(--blue-soft);border:1px solid var(--blue);border-radius:10px;padding:14px 16px;font-size:14px}
.flash.err{background:var(--amber-soft);border-color:var(--amber);color:#7C2D12}
.empty{margin:0;font-size:14px;color:var(--muted)}
.setting{display:flex;gap:12px;align-items:center;justify-content:space-between;border:1px solid var(--line);border-radius:10px;padding:14px}
.setting .text,.setting>div:first-child{flex:1 1 auto;min-width:0}.setting>span,.setting>form{flex:0 0 auto;white-space:nowrap;font-size:13px}.setting+.setting{margin-top:10px}.setting .name{font-size:14px;font-weight:600}
.setting .state{font-size:13px;font-weight:600;margin-left:8px}
.switch{flex:0 0 48px;height:44px;border:0;background:none;padding:0;cursor:pointer;display:flex;align-items:center}
.switch i{display:block;width:48px;height:28px;border-radius:14px;background:var(--off);position:relative}
.switch i::after{content:"";position:absolute;top:2px;left:2px;width:24px;height:24px;border-radius:12px;background:#FFFFFF}
.switch.on i{background:var(--blue)}.switch.on i::after{left:22px}
.meter{height:8px;background:var(--track);border-radius:4px;overflow:hidden}.meter i{display:block;height:8px;background:var(--blue);border-radius:4px}
.meter i.amber{background:var(--amber-bar)}
ul.plain{margin:0;padding-left:20px;font-size:14px;line-height:1.6;display:flex;flex-direction:column;gap:6px}
pre.diff{background:var(--bg);border:1px solid var(--line);border-radius:10px;padding:10px 12px;overflow-x:auto;font:12px/1.45 ui-monospace,SFMono-Regular,Menlo,Consolas,monospace;margin:0}
pre.diff .add{color:var(--green)}pre.diff .del{color:var(--amber)}pre.diff .hunk{color:var(--blue-dark)}
.foot{font-size:12px;color:var(--muted)}
@media (max-width:720px){
.shell{padding:16px 16px 32px;gap:20px}
.grid3,.grid4,.grid2{grid-template-columns:minmax(0,1fr)}
.grid4{grid-template-columns:repeat(2,minmax(0,1fr))}
.head h1{font-size:26px}.status h1{font-size:22px}
.bar{flex-wrap:wrap;gap:4px 12px}.bar .name{flex:1 1 100%}.bar .val{flex:0 0 auto}
.t{min-width:520px}
}
"""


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
         flash_error: bool = False, now: dt.datetime | None = None, refresh: bool = False) -> str:
    """One everyday page. ``refresh``: the part inside ``#live-region`` is fetched again every few
    seconds (not while a person is typing or has something open)."""
    from ..render import REFRESH_JS
    now = now or dt.datetime.now()
    full = APP_NAME if active == "home" else f"{title} · {APP_NAME}"
    note = f'<div class="flash{" err" if flash_error else ""}" role="status">{e(flash)}</div>' if flash else ""
    return ("<!doctype html><html lang=en><head><meta charset=utf-8>"
            "<meta name=viewport content='width=device-width,initial-scale=1'>"
            f"<title>{e(full)}</title><style>{CSS}</style>{REFRESH_JS if refresh else ''}</head>"
            f'<body data-view="{"engineer" if eng else "plain"}"><div class="shell">'
            + topbar(active, eng, here) + (techbar() if eng else "") + note
            + (f'<div id="live-region" style="display:contents">{body}</div>' if refresh else body)
            + f'<div class="foot">Shown as of <span id="generated-at">{e(now.strftime("%H:%M"))}</span>.</div>'
            "</div></body></html>")


def heading(title: str, sub: str = "") -> str:
    return f'<div class="head"><div><h1>{e(title)}</h1>{f"<p>{e(sub)}</p>" if sub else ""}</div></div>'


def not_found(message: str, eng: bool = False) -> str:
    body = (heading("Not found") + f'<section class="card"><p class="empty">{e(message)}</p>'
            '<p class="empty"><a href="/">Back to Home</a></p></section>')
    return page("Not found", "", body, eng)


# ------------------------------------------------------------------ pieces
def card(title: str, body: str, lead: str = "", link: tuple | None = None, count: str = "", cls: str = "",
         hid: str = "", size: str = "") -> str:
    """A white card with a heading. ``link``: (address, words) on the right of the heading."""
    head = f'<h2{f" class={size}" if size else ""}>{e(title)}{f" <span class=count>{e(count)}</span>" if count else ""}</h2>'
    if link:
        head = f'<div class="cardhead">{head}<a href="{e(link[0])}">{e(link[1])}</a></div>'
    return (f'<section class="card{" " + cls if cls else ""}"{f" id={hid}" if hid else ""}>{head}'
            + (f'<p class="lead">{e(lead)}</p>' if lead else "") + body + "</section>")


def tile(n, label: str, warn: bool = False, mid: bool = False) -> str:
    return (f'<div class="tile{" mid" if mid else ""}"><div class="n{" warn" if warn else ""}">{e(str(n))}</div>'
            f'<div class="l">{e(label)}</div></div>')


def bar(name: str, fraction: float | None, value: str, amber: bool = False) -> str:
    """One row of a breakdown: a name, how full, and what that is in words."""
    pct = 0 if fraction is None else max(0.0, min(1.0, float(fraction))) * 100
    return (f'<div class="bar"><div class="name">{e(name)}</div><div class="track">'
            f'<div class="fill{" amber" if amber else ""}" style="width:{pct:.0f}%"></div></div>'
            f'<div class="val{" warn" if amber else ""}">{e(value)}</div></div>')


def table(headers: list, rows: list, empty: str = "Nothing to show.", widths: tuple = ()) -> str:
    """``rows``: lists of cells; a cell is text, or (text, css class), or Raw html. The first cell
    of a row is its heading unless the row says otherwise."""
    if not rows:
        return f'<p class="empty">{e(empty)}</p>'
    ws = list(widths) + [""] * len(headers)
    th = "".join(f'<th scope="col"{f" style=width:{w}" if w else ""}>{e(x)}</th>' for x, w in zip(headers, ws))

    def cell(i, c, head_at):
        cls = ""
        if isinstance(c, tuple):
            c, cls = c
        body = c if isinstance(c, Raw) else e(str(c))
        tag = "th" if i == head_at else "td"
        return f'<{tag}{" scope=row" if tag == "th" else ""}{f" class={chr(34)}{cls}{chr(34)}" if cls else ""}>{body}</{tag}>'

    out = []
    for r in rows:
        head_at = 0
        if isinstance(r, dict):
            head_at, r = r.get("head", 0), r["cells"]
        out.append("<tr>" + "".join(cell(i, c, head_at) for i, c in enumerate(r)) + "</tr>")
    return (f'<div class="scroll"><table class="t"><thead><tr>{th}</tr></thead><tbody>{"".join(out)}</tbody>'
            "</table></div>")


class Raw(str):
    """Already-safe HTML."""


def for_engineers(body: str, eng: bool, title: str = "For engineers") -> str:
    """The technical detail of a card: there only in the engineer view, folded until opened."""
    if not eng or not body:
        return ""
    return f'<details class="eng"><summary>{e(title)}</summary><div class="engbody">{body}</div></details>'


def post_button(action: str, label: str, fields: dict, back: str, primary: bool = False, small: bool = False) -> str:
    """A button that sends one of the existing forms as it is."""
    hidden = "".join(f'<input type="hidden" name="{e(k)}" value="{e(str(v))}">' for k, v in {**fields, "back": back}.items())
    return (f'<form method="post" action="{e(action)}">{hidden}'
            f'<button class="btn{" pri" if primary else ""}{" small" if small else ""}" type="submit">{e(label)}</button></form>')


def ask(label: str, text: str, action: str, fields: dict, back: str, confirm: str, primary: bool = False,
        note: str | None = None, note_required: bool = False, note_name: str = "note", extra: str = "") -> str:
    """A decision in two steps: the button opens what it will do in plain words, with the button
    that does it. ``note``: the placeholder of a text box (None: no box)."""
    hidden = "".join(f'<input type="hidden" name="{e(k)}" value="{e(str(v))}">' for k, v in {**fields, "back": back}.items())
    box = "" if note is None else (f'<textarea name="{e(note_name)}" placeholder="{e(note)}"'
                                   f'{" required" if note_required else ""}></textarea>')
    return (f'<details class="ask"><summary class="btn{" pri" if primary else ""}">{e(label)}</summary>'
            f'<div class="askbox"><p>{text}</p><form method="post" action="{e(action)}">{hidden}{extra}{box}'
            f'<button class="btn pri" type="submit">{e(confirm)}</button></form></div></details>')
