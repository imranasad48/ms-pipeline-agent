"""Settings: where the data comes from, where it is kept (with the real use of the warehouse's
free allowance and the limits of the project), and how the person is told (changeable here)."""
from __future__ import annotations

from html import escape as e

from .. import health_data as HD
from . import frame as U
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


def stored(d: dict) -> str:
    """The free-storage figure, saying exactly what it counts: the tables of every layer of the live
    area (as the read copies last knew them). The test area's tables and the warehouse's own copies
    of earlier versions are not in it, and the card says so."""
    try:
        from ...runtime.storage.bigquery import FREE_STORAGE_BYTES
    except Exception:                                                  # noqa: BLE001
        return ""
    by = {k: int(v or 0) for k, v in (d.get("held") or {}).items()}
    if not by:                                                         # an older description: the ready tables only
        by = {"ready": sum(int(t.get("bytes") or 0) for t in d.get("tables") or [])}
    held = sum(by.values())
    share = held / FREE_STORAGE_BYTES
    parts = ", ".join(f"{LAYER_WORDS.get(k, k)} {W.size(v)}" for k, v in by.items())
    tries = len(d.get("test_scopes") or [])
    test = ("The test area holds no tables now." if not tries else
            f"The test area holds the tables of {W.count(tries, 'try', 'tries')} right now; they are not counted here.")
    return ('<div class="cap">Free storage used by your live tables</div>'
            f'<div class="line"><b>{W.size(held)} of {W.size(FREE_STORAGE_BYTES)}</b> '
            f'<span class="{"warn" if share >= 0.8 else "good"}">{share:.1%}</span></div>'
            f'<div class="meter"><i class="{"amber" if share >= 0.8 else ""}" style="width:{max(1.0, min(100.0, share * 100)):.0f}%"></i></div>'
            f'<div class="note">Counted: every table of the live area ({e(parts)}), as last recorded. {e(test)}</div>'
            '<div class="note">The warehouse counts more than this figure can show, such as earlier versions of '
            "replaced tables that it keeps for some days, so it can refuse loads for lack of free storage before "
            "this figure reaches the limit.</div>")


def render(w: M.World, eng: bool, flash: str = "", flash_error: bool = False) -> str:
    back = "/settings"
    groups = {}
    for s in w.sources:
        groups.setdefault(FORMATS.get(str(s.get("format") or "").lower(), "files"), []).append(s)
    src = ""
    for kind, items in groups.items():
        bad = [s for s in items if W.tone(s["state"]) == "warn"]
        src += (f'<div class="setting"><div><b>{W.count(len(items), "source")}: {e(kind)}</b>'
                f'<div class="note">{e(", ".join(s["name"] for s in items))}</div></div>'
                f'<span class="{"warn" if bad else "good"}">{"Needs a look" if bad else "Connected"}</span></div>')
    sources = U.card("Sources", (src or '<p class="empty">No source is set up yet.</p>')
                     + '<p class="note">Open a source under <a href="/data">Data</a> to see what arrives and when. New data '
                       'is added with <a href="#start-again">the setup conversation</a>.</p>'
                     + U.for_engineers('<p>A new pipeline, with its sources, is described at <a href="/new">New pipeline</a>.</p>', eng),
                     lead="Where your data comes from.", hid="sources")

    d = storage_facts(w)
    if d is None:
        st = '<p class="empty">The storage of this workspace cannot be described right now.</p>'
    else:
        cloud = d["backend"] == "bigquery"
        bq = d.get("bigquery") or {}
        st = (f'<div class="setting"><div><b>{"BigQuery" if cloud else "On this computer"}</b><div class="note">'
              + (f'Project {e(str(bq.get("project")))}. A test area and a live area, each with raw, cleaned and ready-to-use tables.'
                 if cloud else "A local warehouse: a test area and a live area.")
              + '</div></div><span class="good">In use</span></div>')
        if cloud:
            st += ('<div class="setting"><div><b>On this computer</b><div class="note">A local warehouse for trying things out.'
                   '</div></div><span class="quiet">Not in use</span></div>')
        elif d.get("bigquery_unused"):
            st += (f'<div class="setting"><div><b>BigQuery</b><div class="note">{e(W.scrub(d["bigquery_unused"]).capitalize())}.</div></div>'
                   '<span class="quiet">Not in use</span></div>')
        q = d.get("queries")
        if q:
            share = float(q.get("share") or 0)
            st += ('<div class="cap">Free monthly query allowance used</div>'
                   f'<div class="line"><b>{W.size(q["bytes"])} of {W.size(q["allowance"])}</b> <span class="{"warn" if q.get("warn") else "good"}">{share:.0%}</span></div>'
                   f'<div class="meter"><i class="{"amber" if q.get("warn") else ""}" style="width:{min(100.0, share * 100):.0f}%"></i></div>'
                   f'<div class="note">{q["queries"]:,} queries this month. You are warned at {float(q.get("warn_fraction") or 0):.0%}. '
                   "Beyond the allowance the warehouse refuses queries until next month.</div>")
        if cloud:
            st += stored(d)
        last = d.get("last_check") or {}
        if last.get("limits"):
            st += ('<details><summary>The limits of this project</summary>'
                   + "".join(f"<p>{e(W.scrub(x))}</p>" for x in last["limits"])
                   + f'<p class="note">Found by the storage test of {e(W.when(last.get("at"), w.now))}.</p></details>')
        st += U.for_engineers(
            "<p>" + " &middot; ".join(f"{e(k)}: <code>{e(str(v))}</code>" for k, v in (d.get("areas") or {}).items())
            + '</p><p><a href="/health/storage">Storage in detail</a></p>', eng)
    storage = U.card("Storage", st, lead="Where your tables are kept.", hid="storage")

    viz = U.card("Visualization", '<p class="empty">No dashboard tool is connected yet. When one is, it will read the '
                 "ready-to-use tables only.</p>", lead="Where your dashboards are made.", hid="visualization")

    told = _told(w, back)
    owner = (w.ws.cfg.get("user") if w.ws is not None else None) or "The person at this computer"
    people = U.card("People", f'<div class="line">{e(str(owner))} <span class="quiet">Owner, can approve</span></div>'
                    '<p class="note">Inviting people is not available yet: there is no sign-in.</p>', size="small")
    gov = U.card("Rules and decisions", '<p>What the system does for each kind of problem, and the record of who decided '
                 'what, live under Governance.</p><a href="/governance" style="font-size:13px;font-weight:500">Open Governance</a>',
                 size="small")
    again = U.card("Start again", '<p>Run the setup conversation again to add a new area of the business.</p>'
                   '<form method="post" action="/setup/open" style="margin:0"><button class="btn" type="submit">'
                   "Open the setup conversation</button></form>", size="small", hid="start-again")
    body = (U.heading("Settings", "Where your data comes from, where it goes, and how you are told.")
            + f'<div class="cols"><div class="main">{sources}{storage}{viz}</div><aside class="side">{told}{people}{gov}{again}</aside></div>')
    return U.page("Settings", "settings", body, eng, "/settings", flash, flash_error, w.now)


def _switch(on: bool, key: str, back: str, label: str) -> str:
    return (f'<form method="post" action="/settings/notify"><input type="hidden" name="back" value="{back}">'
            f'<input type="hidden" name="key" value="{key}"><input type="hidden" name="value" value="{"off" if on else "on"}">'
            f'<button class="switch{" on" if on else ""}" type="submit" role="switch" aria-checked="{"true" if on else "false"}" '
            f'aria-label="{e(label)}"><i></i></button></form>')


def _told(w: M.World, back: str) -> str:
    if w.ws is None:
        return U.card("How you are told", '<p class="empty">This is set up with the workspace.</p>', size="small", hid="told")
    from ... import digest as D
    a = w.ws.alerts
    on = bool(a.get("enabled", True))
    to = (a.get("smtp") or {}).get("to")
    mail = a.get("backend") == "smtp" and bool(to)
    where = f"Sent to {to}" if mail else "No email address is set up: messages are kept on this computer"
    t = D.digest_time(w.ws)
    tv = f"{t:%H:%M}" if t is not None else D.DEFAULT_TIME
    body = (f'<div class="setting"><div><b>Email when something needs you</b><div class="note">{e(where)}.</div></div>'
            f'{_switch(on, "enabled", back, "Email when something needs you")}</div>'
            f'<div class="setting"><div><b>One summary every day</b><div class="note">'
            + ("Switched off." if t is None else f"Sent at {t:%H:%M}." if on else f"Set for {t:%H:%M}, but email is switched off.")
            + "</div></div>"
            + _switch(t is not None, "digest", back, "One summary every day") + "</div>"
            + '<form method="post" action="/settings/notify" class="inlineform">'
              f'<input type="hidden" name="back" value="{back}"><input type="hidden" name="key" value="digest_time">'
              f'<label>Send the summary at <input type="time" name="value" value="{tv}" required style="width:120px"></label>'
            + '<button class="btn small" type="submit">Save</button></form>'
            + '<p class="note">Which findings are emailed at once, and which only appear in the summary, is part of '
              '<a href="/governance#rules">your rules</a>.</p>')
    return U.card("How you are told", body, size="small", hid="told")
