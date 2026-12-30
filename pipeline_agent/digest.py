"""The daily digest: one email a day that says, in plain language and with links, what the system
handled by itself, what it set aside, which business alerts were raised and what is waiting for a
person's decision.

  * the time is set in the workspace (workspace.yaml, alerts.digest_time, "HH:MM" local; default
    08:00); `pa alerts digest --send` sends one on demand;
  * the immediate emails (a treatment of "notify immediately", pipeline broke, fix staged, needs a
    human) are another route and go on as before;
  * no event is listed in two digests: every item has a key, and the keys a digest carried are kept
    (state store, table digest_items). What is still waiting from an earlier digest is counted,
    not listed again;
  * a digest is an alert like any other for delivery: decided once (an alert intent with the text
    in it), sent at most once by the alerter's ledger.
"""
from __future__ import annotations

from .dashboard.ui.words import count as _count

import datetime as dt
import json

from . import business as B
from . import feed as F
from . import plain as P
from . import state as S

DIGEST = "DIGEST"
DEFAULT_TIME = "08:00"
MAX_LISTED = 12                            # kinds in one section
MORE = {"waiting": "/activity?show=needs", "business": "/activity?show=business",
        "set_aside": "/activity?show=handled", "handled": "/activity?show=handled", "worth": "/activity?show=worth"}

SCHEMA = ("CREATE TABLE IF NOT EXISTS digest_items (key TEXT PRIMARY KEY, digest TEXT NOT NULL, at TEXT NOT NULL)")


def digest_time(ws) -> dt.time | None:
    """When the workspace's daily digest goes out (None: switched off with digest_time: off)."""
    raw = str((ws.alerts or {}).get("digest_time", DEFAULT_TIME) or "").strip().lower()
    if raw in ("off", "none", "false", "no"):
        return None
    try:
        h, m = raw.split(":")
        return dt.time(int(h), int(m))
    except ValueError:
        return dt.time(8, 0)


def _sent(store) -> set:
    with store.tx() as con:
        con.execute(SCHEMA)
    return {r["key"] for r in store.query("SELECT key FROM digest_items")}


def collect(ws, store) -> dict:
    """Everything a digest would say now: {section: {"new": [item], "earlier": n}} (an item:
    {key, text, link}). "new": not in any digest yet."""
    sent = _sent(store)
    out = {k: {"new": [], "earlier": 0} for k in ("handled", "set_aside", "business", "waiting", "worth")}

    def add(section, key, text, link, kind=""):
        if key in sent:
            out[section]["earlier"] += 1
        else:
            out[section]["new"].append({"key": key, "text": text, "link": link, "kind": kind or text})
    from . import names as N
    words = N.load(ws.contracts)

    def called(kind, ident):
        return words.name(kind, ident) or ident
    for x in F.entries(ws.incidents_db, ws.warehouse, limit=5000, names=words):
        if x["type"] == "quarantine":
            add("set_aside", x["key"], f"{x['seen']} {x['effect']}", x["link"], str(x.get("title") or ""))
        else:
            where = ", ".join(v for v in (x["pipeline_id"], called("source", x["source_id"]), x["period"] if P.has_period(x["period"]) else "") if v)
            add("handled", x["key"], f"{x['title']} ({where}). {x['seen']} {x['why']} {x['effect']}", x["link"],
                str(x.get("found") or x.get("title") or "").rstrip(". "))
    from .dashboard.data import Paths
    from .dashboard.ui import model as M
    world = M.World(Paths.from_workspace(ws))
    for a in B.alerts(ws.incidents_db, status="open", limit=10 ** 6):
        add("business", f"ba:{a['alert_id']}", f"{a['rule_name']}: {world.alert_says(a)}", f"/activity?show=business&rule={a['rule_id']}",
            a["rule_name"] + (" (in the data already when it was first looked at)" if a.get("existing") else ""))
    names_of = {a["rule_id"]: a["rule_name"] for a in B.alerts(ws.incidents_db, limit=10 ** 7)}
    for rid, n in B.beyond(ws.incidents_db).items():          # more than are listed one by one: said with the number
        add("business", f"beyond:{rid}:{n}", f"{names_of.get(rid, rid)}: {n:,} more, older ones, are counted and not listed one by one",
            f"/activity?show=business&rule={rid}")
    for n in world.worth():
        add("worth", n["key"], n["text"], "/activity?show=worth", n["title"])
    for n in world.needs:     # the one definition of "needs you" (brief X1, F5)
        inc, prop = n.get("incident") or {}, n.get("proposal") or {}
        if prop:
            key, link = f"wait:{prop['proposal_id']}", f"/review/{prop['proposal_id']}"
        else:
            key = f"wait:{inc.get('incident_id')}:{inc.get('occurrence')}:{inc.get('status')}"
            link = f"/evidence/{inc.get('incident_id')}" if inc.get("incident_id") else "/activity?show=needs"
        add("waiting", key, f"{n['title']}. {n['text']}", link)
    return out


TITLES = (("waiting", "Waiting for your decision",
           "Nothing below is installed, loaded or closed until you decide."),
          ("business", "Business alerts",
           "Events in the real world that the data reports correctly. They are not data errors; nothing was changed."),
          ("set_aside", "Rows that were set aside",
           "Rows a rule you approved keeps out of a table. They are kept, with the reason."),
          ("worth", "Worth knowing",
           "Unusual and still valid. No check speaks against these; nothing was held or changed."),
          ("handled", "Handled automatically",
           "What the system ended or only recorded without a person. Nothing here changed your data."))


def compose(sections: dict, dashboard: str, name: str, day: str) -> tuple[str, str]:
    """(subject, body) of a digest."""
    counts = {k: len(v["new"]) for k, v in sections.items()}
    subject = (f"[datAutonomic] Daily digest for {name}, {day}: {counts['waiting']} waiting for you, "
               f"{_count(counts['business'], 'business alert')}, {counts['handled'] + counts['set_aside']} handled automatically")
    lines = [f"This is the daily digest of {name} for {day}. Each item is listed once; the links open the evidence.", ""]
    for key, title, lead in TITLES:
        sec = sections[key]
        if key == "worth" and not sec["new"]:                  # the quietest part: named only when it has something
            continue
        lines += [title.upper(), lead]
        if not sec["new"]:
            lines.append("  Nothing new since the last digest.")
        kinds: dict = {}
        for it in sec["new"]:                                # by kind, with counts; one of a kind in full
            kinds.setdefault(it["text"] if key == "waiting" else it.get("kind") or it["text"], []).append(it)
        for kind, its in list(kinds.items())[:MAX_LISTED]:
            lines += [f"  - {its[0]['text']}" if len(its) == 1 else f"  - {kind} ({len(its):,}). The latest: {its[0]['text']}",
                      f"    {dashboard}{its[0]['link'] if len(its) == 1 or key == 'business' else MORE[key]}"]
        if len(kinds) > MAX_LISTED:
            left = list(kinds.values())[MAX_LISTED:]
            lines.append(f"  ... and {sum(map(len, left)):,} more, of {_count(len(left), 'other kind')}: {dashboard}{MORE[key]}")
        if sec["earlier"] and key in ("waiting", "business"):
            lines.append(f"  {sec['earlier']:,} more from earlier digests "
                         + ("are still waiting for you." if key == "waiting" else "are still open."))
        lines.append("")
    lines += [f"Everything in one place: {dashboard}/", ""]
    return subject, "\n".join(lines)


def empty(sections: dict) -> bool:
    return not any(v["new"] for v in sections.values())


def send(ws, store, dashboard: str, when: dt.datetime | None = None, on_demand: bool = False) -> dict:
    """Decide one digest: its text is fixed now and its items are marked as carried. The alerter
    delivers it (once). Returns {sent: bool, key, subject, items}; nothing is decided when there is
    nothing new to say (unless asked for on demand)."""
    when = when or dt.datetime.now()
    sections = collect(ws, store)
    if empty(sections) and not on_demand:
        return {"sent": False, "why": "nothing new to report", "items": 0}
    day = when.date().isoformat()
    key = f"digest:{day}" + (f":{when:%H%M%S%f}" if on_demand else "")
    subject, body = compose(sections, dashboard.rstrip("/"), ws.name, day)
    items = [it["key"] for v in sections.values() for it in v["new"]]
    with store.tx() as con:
        new = store.add_alert_intent(key, 1, "digest", DIGEST, {"trigger": DIGEST, "subject": subject, "body": body})
        if new:
            con.executemany("INSERT OR IGNORE INTO digest_items VALUES (?,?,?)", [(k, key, S.now_iso()) for k in items])
    return {"sent": bool(new), "key": key, "subject": subject, "body": body, "items": len(items) if new else 0}


def due(ws, store, now: dt.datetime | None = None) -> bool:
    """Is today's scheduled digest due and not decided yet?"""
    t = digest_time(ws)
    now = now or dt.datetime.now()
    if t is None or now.time() < t:
        return False
    return store.meta("digest:last_day") != now.date().isoformat()


def tick(ws, store, dashboard: str, now: dt.datetime | None = None) -> dict | None:
    """The service's part: decide today's digest once its time has come."""
    now = now or dt.datetime.now()
    if not due(ws, store, now):
        return None
    out = send(ws, store, dashboard, now)
    store.set_meta("digest:last_day", now.date().isoformat())
    return out
