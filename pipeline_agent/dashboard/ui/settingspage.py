"""Settings: where the data comes from, where it is kept (with the real use of the warehouse's
free allowance and the limits of the project), and how the person is told (changeable here)."""
from __future__ import annotations

from html import escape as e

from .. import health_data as HD
from . import kit as K
from . import model as M
from . import words as W

FORMATS = {"csv": "CSV files", "json": "JSON files", "jsonl": "JSON files", "ndjson": "JSON files", "xlsx": "Excel files",
           "xls": "Excel files", "parquet": "Parquet files", "sqlite": "a database", "sql": "a database",
           "database": "a database", "db": "a database", "xml": "XML files", "txt": "text files", "log": "log files"}


def storage_facts(w: M.World) -> dict | None:
    """What the storage layer says about itself, without the network (runtime/storage/connect.describe)."""
    if w.ws is None:
        return None

    def read():
        from ...runtime.storage import connect as C
        return C.describe(w.ws)
    try:
        return HD.cached(("ui-storage", str(w.root)), read, ttl=30.0)
    except Exception:                                                  # noqa: BLE001
        return None


LAYER_WORDS = {"raw": "raw", "cleaned": "cleaned", "ready": "ready to use"}


def stored_meter(d: dict) -> str:
    """The free-storage meter: what the tables of every layer of the live area hold (as the read
    copies last knew them); what it does not count is said under "How this is counted"."""
    try:
        from ...runtime.storage.bigquery import FREE_STORAGE_BYTES
    except Exception:                                                  # noqa: BLE001
        return ""
    by = {k: int(v or 0) for k, v in (d.get("held") or {}).items()}
    if not by:
        by = {"ready": sum(int(t.get("bytes") or 0) for t in d.get("tables") or [])}
    held = sum(by.values())
    return _meter("Storage for your live tables", f"{W.size(held)} of {W.size(FREE_STORAGE_BYTES)}", held / FREE_STORAGE_BYTES,
                  "Raw, cleaned and ready-to-use tables together.")


def counted(d: dict) -> str:
    by = {k: int(v or 0) for k, v in (d.get("held") or {}).items()}
    parts = ", ".join(f"{LAYER_WORDS.get(k, k)} {W.size(v)}" for k, v in by.items())
    tries = len(d.get("test_scopes") or [])
    test = ("The test area holds no tables now." if not tries else
            f"The test area holds the tables of {W.count(tries, 'try', 'tries')} right now; they are not counted.")
    out = ([f"Storage counts every table of the live area ({parts}), as last recorded. {test}"] if parts else []) + [
        "The warehouse counts more than this figure can show, such as earlier versions of replaced tables that it keeps "
        "for some days, so it can refuse loads for lack of free storage before this figure reaches the limit.",
        "Queries count what the warehouse billed for this project this month, as it reports it."]
    last = d.get("last_check") or {}
    out += [W.scrub(x) for x in last.get("limits") or []]
    return "".join(f"<p>{e(x)}</p>" for x in out)


def _meter(label: str, figure: str, share: float, note: str) -> str:
    tone = "var(--warn-solid)" if share >= 0.8 else "var(--accent)"
    return (f'<div><div style="display:flex;justify-content:space-between;gap:12px;margin-bottom:6px;flex-wrap:wrap">'
            f'<span style="font-weight:550">{e(label)}</span><span class="num muted">{e(figure)}</span></div>'
            f'<div class="meter"><i style="width:{max(1.0, min(100.0, share * 100)):.1f}%;background:{tone}"></i></div>'
            f'<div class="faint" style="font-size:12.5px;margin-top:6px">{e(note)}</div></div>')


SECTIONS = (("sources", "Sources", "pipelines"), ("storage", "Storage", "data"), ("notifications", "Notifications", "bell"),
            ("people", "People", "person"), ("visualization", "Visualization", "health"))


def _node(name: str, text: str, on: bool) -> str:
    return (f'<div class="node" style="flex:1;min-width:240px;{"border-color:var(--accent);box-shadow:0 0 0 3px var(--accent-bg)" if on else ""}">'
            f'<div style="display:flex;align-items:center;gap:8px"><span class="n">{e(name)}</span><span style="margin-left:auto">'
            f'{K.status("In use" if on else "Not in use", "ok" if on else "mut")}</span></div>'
            f'<div class="s" style="margin-top:4px">{e(text)}</div></div>')


def sources_section(w: M.World, eng: bool) -> str:
    groups = {}
    for s in w.sources:
        groups.setdefault(FORMATS.get(str(s.get("format") or "").lower(), "files"), []).append(s)
    items = []
    for kind, ss in groups.items():
        bad = [s for s in ss if W.tone(s["state"]) == "warn"]
        items.append(K.row(f"{W.count(len(ss), 'source')}: {kind}", ", ".join(s["name"] for s in ss),
                           K.status("Needs a look" if bad else "Connected", "warn" if bad else "ok")))
    foot = ('Open a source under <a href="/data?tab=sources">Data</a> to see what arrives and when. New data '
            'is added with <a href="/setup?add=1">the setup conversation</a>.'
            + (' A new pipeline: <a href="/new">New pipeline</a>.' if eng else ""))
    again = K.card("Add more data", '<p class="muted">Run the setup conversation again to add a new area of the business. '
                   'It offers only what no table reads yet.</p><form method="post" action="/setup/open" style="margin-top:10px">'
                   '<button class="btn" type="submit">Open the setup conversation</button></form>', hid="start-again", pad=True)
    return K.card("Where your data comes from", K.rows(items, "No source is set up yet."), foot=foot) + again


def storage_section(w: M.World, eng: bool) -> str:
    d = storage_facts(w)
    if d is None:
        return K.card("Where your tables are kept", K.empty("The storage of this workspace cannot be described right now."))
    cloud = d["backend"] == "bigquery"
    bq = d.get("bigquery") or {}
    nodes = (_node("BigQuery", f"Project {bq.get('project')}. A test area and a live area." if cloud else
                   W.scrub(str(d.get("bigquery_unused") or "Not set up for this workspace")).capitalize() + ".", cloud)
             + _node("On this computer", "A local warehouse for trying things out." if cloud else
                     "A local warehouse: a test area and a live area.", not cloud))
    out = K.card("Where your tables are kept", f'<div class="bd"><div class="flow" style="align-items:stretch">{nodes}</div></div>')
    meters = []
    q = d.get("queries")
    if q:
        meters.append(_meter("Queries", f"{W.size(q['bytes'])} of {W.size(q['allowance'])}", float(q.get("share") or 0),
                             f"{q['queries']:,} queries this month. You are warned at {float(q.get('warn_fraction') or 0):.0%}."))
    if cloud:
        meters.append(stored_meter(d))
    if meters:
        out += K.card("Free allowance used this month", f'<div class="bd"><div style="display:flex;flex-direction:column;gap:20px">'
                      f'{"".join(meters)}</div></div>'
                      + f'<details class="sect"><summary class="ft" style="color:var(--accent)">How this is counted, and the limits '
                        f'of this project</summary><div class="bd prose">{counted(d)}</div></details>')
    if eng:
        out += K.card("For engineers", '<div class="bd">' + K.kv([(k, K.Raw(f"<code>{e(str(v))}</code>"))
                                                                 for k, v in (d.get("areas") or {}).items()])
                      + '<p style="margin-top:8px"><a href="/health/storage">Storage in detail</a></p></div>')
    return out


def people_section(w: M.World, eng: bool) -> str:
    owner = (w.ws.user if w.ws is not None else None) or "The person at this computer"
    form = ('<form method="post" action="/settings/people" class="flow" style="gap:8px;flex-wrap:wrap">'
            '<input type="hidden" name="back" value="/settings?s=people">'
            f'<input id="owner-name" name="name" value="{e(str(owner))}" maxlength="80" required autocomplete="name" '
            'aria-label="Your name">'
            '<button class="btn sm" type="submit">Change the name</button></form>')
    return K.card("People", K.rows([K.row(str(owner), "Owner · can approve changes",
                                          lead=f'<span class="av">{e(K.initials(str(owner)))}</span>')])
                  + f'<div class="bd"><p class="muted" style="margin:0 0 8px">Decisions are recorded under this name. '
                    f'It starts as the full name this computer knows you by.</p>{form}</div>',
                  foot="Inviting people is not available yet: there is no sign-in. Whoever opens these "
                       "pages on this computer decides under this name.") + timezone_card(w)


def timezone_card(w: M.World) -> str:
    """The workspace's time zone (brief X4, 3.5): every time shown is in it; it can be changed here."""
    from zoneinfo import available_timezones
    from ... import workspace as WS
    tz = w.ws.timezone if w.ws is not None else "UTC"
    here = WS.local_timezone()
    zones = sorted(available_timezones() | {"UTC"})
    opts = "".join(f'<option value="{e(z)}"{" selected" if z == tz else ""}>{e(z)}</option>' for z in zones)
    form = ('<form method="post" action="/settings/timezone" class="flow" style="gap:8px;flex-wrap:wrap">'
            f'<label class="sel"><span class="k">Time zone</span><select name="timezone" id="tz-select">{opts}</select></label>'
            '<button class="btn sm" type="submit">Change the time zone</button></form>')
    return K.card("Time zone", f'<div class="bd" data-timezone="{e(tz)}"><p class="muted" style="margin:0 0 8px">'
                  f'Every time these pages show is in <b>{e(tz)}</b>. It is also how the times of your files are read. '
                  + (f"This computer is in {e(here)}." if here != tz else "This is this computer's time zone too.")
                  + f'</p>{form}</div>', hid="timezone")


def viz_section(w: M.World, eng: bool) -> str:
    """Grafana, where dashboards are shown (brief X3): its state, how dashboards are made, and the
    note about a person's own copies."""
    from ...dashboards import checks as CK
    from ...dashboards import definition as DD
    from ...dashboards import grafana as GF
    g = GF.state_cached(w.ws)
    live = [d for d in DD.all_(w.root) if d.get("status") == "live"]
    drafts = [d for d in DD.all_(w.root) if d.get("status") == "draft"]
    if not g["enabled"]:
        state = K.row("Grafana", "switched off in this workspace's settings (grafana: enabled: false)", K.status("Off", "mut"))
    else:
        state = K.row("Grafana", f"on this computer only, at {g['url']}" + (f" · version {g['version']}" if g["version"] else ""),
                      K.status("Running" if g["up"] else "Not running", "ok" if g["up"] else "mut"))
    rows = [state,
            K.row("Dashboards in Grafana", f"{W.count(len(live), 'dashboard')} in the folder “{GF.FOLDER}”"
                  + (f"; {W.count(len(drafts), 'draft')} waiting for you" if drafts else ""),
                  f'<a class="btn sm ghost" href="/dashboards">Dashboards</a>'),
            K.row("Sign-in", "Grafana has no sign-in. Anyone who can use this computer can open it and change what they "
                             "see there. It cannot be reached from another computer.", K.status("None", "mut"))]
    opener = (f'<a class="btn" href="{e(g["url"])}" target="_blank" rel="noopener">Open Grafana</a>' if g["up"] else "")
    how = K.card("How dashboards are made", '<div class="bd prose">'
                 "<p>You say in your own words what you want to see (Dashboards › Ask for a dashboard). An AI assistant "
                 "picks the charts from your ready-to-use tables. It never writes the query behind a chart: fixed rules "
                 f"write it, and every chart must pass {len(CK.CHECKS)} checks before you see it, among them that its "
                 "numbers add up. A chart that fails is left out, with the reason.</p>"
                 "<p>You see a draft first. Nothing appears in Grafana until you accept it.</p>"
                 "<p><b>Your own versions:</b> if you change a dashboard inside Grafana, keep it with “Save as”. The "
                 "system never touches your copy. The system's own dashboards change only when you accept a change "
                 "in this app.</p></div>", hid="how")
    return K.card("Where your dashboards are shown", K.rows(rows), right=opener, hid="grafana") + how


def render(w: M.World, eng: bool, flash: str = "", flash_error: bool = False, runtime: dict | None = None,
           query: dict | None = None) -> str:
    query = query or {}
    sec = (query.get("s") or ["sources"])[0]
    sec = sec if sec in {k for k, _, _ in SECTIONS} else "sources"
    nav = ('<nav class="nav card" style="padding:8px">'
           + "".join(f'<a href="/settings{"" if k == "sources" else "?s=" + k}" class="{"on" if k == sec else ""}"'
                     f'{" aria-current=page" if k == sec else ""}>{K.icon(ic)}{e(label)}</a>' for k, label, ic in SECTIONS)
           + "</nav>")
    body_ = {"sources": sources_section, "storage": storage_section, "notifications": lambda w, eng: _told(w, "/settings?s=notifications"),
             "people": people_section, "visualization": viz_section}[sec](w, eng)
    body = (K.head("Settings", "Where your data comes from, where it goes, and how you are told.")
            + f'<div class="split">{nav}<div style="display:flex;flex-direction:column;gap:16px;min-width:0">{body_}</div></div>')
    here = "/settings" + ("" if sec == "sources" else f"?s={sec}")
    return K.shell("Settings", "settings", body, eng, K.Ctx.of(w, here, runtime), flash=flash, flash_error=flash_error)


def _switch(on: bool, key: str, back: str, label: str) -> str:
    return (f'<form method="post" action="/settings/notify" class="inl">{K.hidden({"back": back, "key": key, "value": "off" if on else "on"})}'
            f'<button class="switch{" on" if on else ""}" type="submit" role="switch" aria-checked="{"true" if on else "false"}" '
            f'aria-label="{e(label)}"><i></i></button></form>')


def _told(w: M.World, back: str) -> str:
    if w.ws is None:
        return K.card("How you are told", K.empty("This is set up with the workspace."))
    from ... import digest as D
    a = w.ws.alerts
    on = bool(a.get("enabled", True))
    to = (a.get("smtp") or {}).get("to")
    mail = a.get("backend") == "smtp" and bool(to)
    where = f"Sent to {to}." if mail else "No email address is set up: messages are kept on this computer."
    t = D.digest_time(w.ws)
    tv = f"{t:%H:%M}" if t is not None else D.DEFAULT_TIME
    rows = [K.row("Email when something needs you", where, _switch(on, "enabled", back, "Email when something needs you")),
            K.row("One summary every day", "Switched off." if t is None else f"Sent at {t:%H:%M}." if on else
                  f"Set for {t:%H:%M}, but email is switched off.", _switch(t is not None, "digest", back, "One summary every day"))]
    form = (f'<form method="post" action="/settings/notify" class="acts" style="align-items:center">'
            f'{K.hidden({"back": back, "key": "digest_time"})}<label for="dt">Send the summary at</label>'
            f'<input id="dt" class="in" type="time" name="value" value="{tv}" required style="width:130px">'
            '<button class="btn sm" type="submit">Save</button></form>')
    return K.card("How you are told", K.rows(rows) + f'<div class="bd">{form}</div>', hid="told",
                  foot='Which findings are emailed at once, and which only appear in the summary, is part '
                       'of <a href="/governance">your rules</a>.')
