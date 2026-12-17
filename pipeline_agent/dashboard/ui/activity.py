"""Activity: everything that happened to the data, newest first, grouped by day. Nothing is
hidden: what waits for a person, what the system handled, the loads, what happened in the
business, and every decision a person made."""
from __future__ import annotations

import datetime as dt
from html import escape as e
from urllib.parse import quote

from ... import business as B
from ... import plain as P
from ... import treatment as T
from . import frame as U
from . import home as H
from . import model as M
from . import words as W

DAYS = 14                    # how far back the list goes
MOST = 250                   # and how many entries at most
BUSINESS_MOST = 60
FILTERS = (("all", "Everything"), ("needs", "Needs you"), ("handled", "Handled for you"), ("loads", "Loads"),
           ("business", "In your business"), ("decisions", "Your decisions"))


PILL = {"needs": "needs", "handled": "handled", "loads": "loaded", "business": "business", "decisions": "approved"}


def entries(w: M.World) -> list:
    """[{at: datetime, group, tag, title, text, actions}] newest first."""
    out = []
    back = "/activity"

    def add(at, group, tag, title, text, actions=""):
        t = W.parse_time(at)
        if t is not None:
            out.append({"at": t, "group": group, "tag": tag, "title": title, "text": text, "actions": actions})

    for n in w.needs:
        add(n["at"], "needs", "Needs you", n["title"], n["text"], H.need_actions(n, back))
    for x in w.feed:
        add(x.get("at"), "handled", "Handled", H.feed_title(w, x), H.feed_text(x), H.feed_actions(x, back))
    for x in load_entries(w):
        add(x["at"], "loads", x["tag"], x["title"], x["text"])
    try:
        alerts = B.alerts(w.paths.incidents, limit=BUSINESS_MOST)
    except Exception:                                                  # noqa: BLE001
        alerts = []
    for a in alerts:
        act = ""
        if a.get("status") == "open":
            act = '<div class="acts">' + U.ask(
                "Close", "This alert is closed with your name. The data is not changed.", "/business/close",
                {"alert_id": a["alert_id"]}, back, "Yes, close it", note="What was done about it (optional)") + "</div>"
        add(a.get("raised_at") or a.get("last_at"), "business", "Business", a.get("rule_name") or "A business alert",
            str(a.get("message") or "") + " The data is correct; this is something that happened.", act)
    for r in w.d.get("audit") or []:
        if not r.get("human_decision"):
            continue
        ok = r.get("status") == "APPLIED"
        what = P.name(r.get("check_id") or "").lower()
        add(r.get("decided_at"), "decisions", "Approved" if ok else "Rejected",
            f"{r.get('decided_by')} {'approved' if ok else 'rejected'} a change to {w.table_name(w.pipeline_table(r.get('pipeline_id') or ''))}",
            f"It was proposed after this was seen: {what}." + (f" Reason given: {r['reason']}." if r.get("reason") and not ok else ""))
    for h in T.history(w.root):
        add(h.get("at"), "decisions", "Rule changed", f"{h.get('by') or 'A person'} changed a rule",
            W.scrub(str(h.get("change") or "")))
    for h in _settings_history(w):
        add(h.get("at"), "decisions", "Setting changed", f"{h.get('by') or 'A person'} changed a setting", str(h.get("change") or ""))
    out.sort(key=lambda x: x["at"], reverse=True)
    return out


def load_entries(w: M.World) -> list:
    """The runs of the pipelines as a person reads them (D4): a run that found new files says what it
    loaded; runs that found nothing new are folded, per table and day, into one quiet line that says
    they ran ("ran, nothing new"), not that they loaded. A failed run is its own line.
    [{at, tag, title, text, quiet}], newest first."""
    from .. import health_data as HD
    try:
        rows = HD.runs(w.paths, w.scope)["rows"]
    except Exception:                                                  # noqa: BLE001
        rows = []
    out, quiet = [], {}
    for r in rows:
        t = W.parse_time(r.get("started_at"))
        if t is None:
            continue
        name = w.table_name(w.pipeline_table(r["pipeline_id"]))
        if r.get("status") == "failed":
            out.append({"at": t, "tag": "Load failed", "title": f"A run of {name} failed", "quiet": False,
                        "text": "The table keeps what the run before left." + (f" {W.scrub(str(r['error']))[:200]}" if r.get("error") else "")})
        elif r.get("status") != "succeeded":
            continue
        elif r.get("plan_kind") == "none":
            q = quiet.setdefault((r["pipeline_id"], t.date()), {"n": 0, "at": t, "name": name, "first": t})
            q["n"] += 1
            q["at"], q["first"] = max(q["at"], t), min(q["first"], t)
        else:
            files = int(r.get("files_new") or 0)
            bad = int(r.get("checks_failed") or 0)
            what = (f"{W.count(files, 'new file')} loaded" if files else "Loaded again in full")
            out.append({"at": t, "tag": "Loaded", "title": f"{name}: {what.lower() if files else what.lower()}",
                        "quiet": False,
                        "text": (f"The table now holds {r['rows_written']:,} rows. " if r.get("rows_written") is not None else "")
                                + ("Every check passed." if not bad else f"{W.count(bad, 'check')} failed.")})
    for q in quiet.values():
        times = "once" if q["n"] == 1 else f"{q['n']} times"
        span = "" if q["n"] == 1 else f", from {q['first']:%H:%M} to {q['at']:%H:%M}"
        out.append({"at": q["at"], "tag": "Ran", "title": f"{q['name']} ran {times}, nothing new", "quiet": True,
                    "text": f"Nothing new had arrived, so nothing was loaded and the table did not change{span}. Each run "
                            "checked that the table is still as its last load left it."})
    out.sort(key=lambda x: x["at"], reverse=True)
    return out


def _settings_history(w: M.World) -> list:
    try:
        from ... import notify_settings as NS
        return NS.history(w.root)
    except Exception:                                                  # noqa: BLE001
        return []


def render(w: M.World, eng: bool, show: str = "all", flash: str = "", flash_error: bool = False) -> str:
    show = show if show in dict(FILTERS) else "all"
    everything = entries(w)
    since = w.now - dt.timedelta(days=DAYS)
    listed = [x for x in everything if (show == "all" or x["group"] == show) and (x["at"] >= since or x["group"] == "needs")]
    more = len(listed) > MOST
    listed = listed[:MOST]
    chips = "".join(f'<a class="chip{" on" if k == show else ""}" href="/activity{"" if k == "all" else "?show=" + k}"'
                    f'{" aria-current=true" if k == show else ""}>{e(label)}</a>' for k, label in FILTERS)
    days, order = {}, []
    for x in listed:
        d = x["at"].date()
        if d not in days:
            days[d] = []
            order.append(d)
        days[d].append(x)
    cards = ""
    for d in order:
        rows = "".join(
            f'<details class="entry"><summary><span class="sum"><span class="at">{x["at"]:%H:%M}</span>'
            f'<span class="pill {"needs" if x["tag"] == "Load failed" else PILL[x["group"]]}">{e(x["tag"])}</span>'
            f'<span class="text">{e(x["title"])}</span></span></summary><p>{e(x["text"])}</p>{x["actions"]}</details>'
            for x in days[d])
        cards += U.card(W.day_word(d, w.now.date()), rows)
    if not listed:
        cards = U.card("Nothing here", f'<p class="empty">Nothing of this kind happened in the last {DAYS} days.</p>')
    if more:
        cards += f'<p class="note">Only the newest {MOST} entries are listed. Choose a filter above to see further back.</p>'
    week = w.now - dt.timedelta(days=M.RECENT_DAYS)
    n = {g: sum(1 for x in everything if x["group"] == g and x["at"] >= week) for g in ("handled", "business")}
    loads = sum(1 for x in load_entries(w) if x["tag"] == "Loaded" and x["at"] >= week)
    tiles = ('<div class="tiles2">' + U.tile(loads, "loads with new data") + U.tile(n["handled"], "handled for you")
             + U.tile(len(w.needs), "waiting for you", warn=bool(w.needs)) + U.tile(n["business"], "business alerts") + "</div>")
    at = _digest_words(w)
    side = ('<aside class="side">' + U.card("This week", tiles, size="small")
            + U.card("Your daily summary", f'<p>{e(at)}</p><a href="/settings#told" style="font-size:13px;font-weight:500">'
                     "Change when and how you are told</a>", size="small") + "</aside>")
    body = (U.heading("Activity", "Everything that happened to your data, newest first. Nothing is hidden.")
            + f'<div class="chips">{chips}</div><div class="cols"><div class="main">{cards}</div>{side}</div>')
    return U.page("Activity", "activity", body, eng, "/activity" + ("" if show == "all" else f"?show={quote(show)}"),
                  flash, flash_error, w.now)


def _digest_words(w: M.World) -> str:
    if w.ws is None:
        return "The daily summary is set up with the workspace."
    from ... import digest as D
    a = w.ws.alerts
    t = D.digest_time(w.ws)
    to = (a.get("smtp") or {}).get("to")
    if not a.get("enabled", True):
        return "Email is switched off, so no daily summary is sent."
    if t is None:
        return "The daily summary is switched off."
    return (f"What is new in this list is emailed to you every day at {t:%H:%M}." if to and a.get("backend") == "smtp" else
            f"A daily summary is written every day at {t:%H:%M}. No email address is set up, so it is kept on this computer.")
