"""Activity: everything that happened to the data, newest first, grouped by day. Nothing is
hidden: what waits for a person, what the system handled, the loads, what happened in the
business, and every decision a person made."""
from __future__ import annotations

import re

import datetime as dt
from html import escape as e
from urllib.parse import quote

from ... import business as B
from ... import plain as P
from ... import treatment as T
from . import frame as U
from . import kit as K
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
        k = len(out)
        add(n["at"], "needs", "Needs you", n["title"], n["text"], H.need_actions(n, back))
        if len(out) > k:
            out[-1]["need"], out[-1]["key"] = n, n["key"].replace(":", "-")
    for x in w.feed:
        add(x.get("at"), "handled", "Handled", H.feed_title(w, x), H.feed_text(x), H.feed_actions(x, back))
        out[-1:] and out[-1].setdefault("key", str(x.get("key") or ""))
    for x in load_entries(w):
        add(x["at"], "loads", x["tag"], x["title"], x["text"])
        if x.get("n"):
            out[-1]["n"] = x["n"]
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
        err = str(r.get("error") or "")
        if r.get("status") == "failed" and ("never finished its record" in err or "holds no record of it" in err):
            # brief X4, 5.1: Airflow said the load ended, but it was stopped part-way (or before it began
            # its record): said plainly, with whether it was started again
            again = re.search(r"started the load again through Airflow as run (\S+?)\.?$", err)
            out.append({"at": t, "tag": "Load stopped", "title": f"A load of {name} was stopped part-way",
                        "quiet": False,
                        "text": "It was stopped before it could finish its record (for example it was killed, or ran out "
                                "of memory). "
                                + ("The system noticed and started the load again, so the table is brought up to date."
                                   if again else "A later load reads the same files.")})
        elif r.get("status") == "failed":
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
            out.append({"at": t, "tag": "Loaded", "title": f"{name} was loaded",
                        "quiet": False,
                        "text": " · ".join(x for x in (what, f"{W.count(r['rows_written'], 'row')} after the load"
                                               if r.get("rows_written") is not None else "",
                                               "every check passed" if not bad else f"{W.count(bad, 'check')} failed") if x)})
    once = {}
    for q in quiet.values():
        if q["n"] == 1:                                      # tables that ran once together: one line (the reference's "12 tables")
            once.setdefault((q["at"].date(), q["at"].hour, q["at"].minute // 10), []).append(q)
            continue
        out.append({"at": q["at"], "tag": "Ran", "title": f"{q['name']} ran {q['n']} times", "quiet": True, "n": q["n"],
                    "text": f"Nothing new arrived, so nothing changed (runs from {q['first']:%H:%M} to {q['at']:%H:%M}). "
                            "Each run checked that the table is still as its last load left it."})
    for qs in once.values():
        at = max(q["at"] for q in qs)
        title = f"{qs[0]['name']} ran" if len(qs) == 1 else f"{len(qs)} tables ran"
        out.append({"at": at, "tag": "Ran", "title": title, "quiet": True, "n": len(qs),
                    "text": "Nothing new arrived, so nothing changed."
                            + ("" if len(qs) == 1 else " " + ", ".join(sorted(q["name"] for q in qs)) + ".")})
    out.sort(key=lambda x: x["at"], reverse=True)
    return out


def _settings_history(w: M.World) -> list:
    try:
        from ... import notify_settings as NS
        return NS.history(w.root)
    except Exception:                                                  # noqa: BLE001
        return []


TONE = {"Needs you": "warn", "Handled": "ok", "Loaded": "ok", "Ran": "", "Load failed": "bad", "Business": "biz",
        "Approved": "acc", "Rejected": "acc", "Rule changed": "acc", "Setting changed": "acc"}
CHIP_WORD = {"Approved": "Your decision", "Rejected": "Your decision", "Rule changed": "Your decision",
             "Setting changed": "Your decision"}


def _row(x: dict, now) -> str:
    lead = f'<span class="tm">{e(K.short_day(x["at"], now)) if x["group"] == "needs" else format(x["at"], "%H:%M")}</span>'
    tag = x["tag"]
    end = K.chip(CHIP_WORD.get(tag, tag), TONE.get(tag, ""), dot=bool(TONE.get(tag)))
    sub = x.get("sub") or ""
    detail = x.get("detail") or ""
    if x.get("actions") or detail:
        body = (detail or f'<p class="muted">{e(x["text"])}</p>') + (x.get("actions") or "")
        return K.openrow(x["title"], sub, end, body, lead=lead, attrs=f'id="e-{e(x.get("key") or "")}"' if x.get("key") else "")
    return K.row(x["title"], sub or x["text"], end, lead=lead)


def _sub(text: str, n: int = 140) -> str:
    t = " ".join(str(text or "").split())
    if len(t) <= n:
        return t
    cut = t[:n].rsplit(" ", 1)[0]
    return cut + "…"


def _shape(w: M.World, x: dict) -> dict:
    """Title, one short line under it, and the detail shown when the line is opened."""
    if x["group"] == "needs":
        n = x.get("need") or {}
        pairs = [("What was seen", n.get("text") or x["text"])]
        if n.get("instruction"):
            pairs = [("What you asked", f"“{n['instruction']}”"), ("What happened", n.get("text") or "")]
        x["detail"] = K.kv(pairs)
        x["sub"] = _sub(x["text"])
    elif x["group"] == "handled":
        x["detail"] = f'<p class="muted">{e(x["text"])}</p>'
        x["sub"] = _sub(x["text"])
    else:
        x["sub"] = _sub(x["text"], 200)
    return x


def render(w: M.World, eng: bool, show: str = "all", flash: str = "", flash_error: bool = False,
           runtime: dict | None = None, query: dict | None = None) -> str:
    query = query or {}
    show = show if show in dict(FILTERS) else "all"
    everything = entries(w)
    since = w.now - dt.timedelta(days=DAYS)
    listed = [x for x in everything if (show == "all" or x["group"] == show) and (x["at"] >= since or x["group"] == "needs")]
    listed.sort(key=lambda x: x["group"] != "needs")             # what waits for you first, then newest first
    off, lim = K.page_of(query)
    shown = listed[off:off + lim]
    items = []
    def band(x):
        return "Waiting for you" if x["group"] == "needs" and show == "all" else W.day_word(
            x["at"].date(), w.now.date(), isinstance(w.now, W.RealTime))
    prev = band(listed[off - 1]) if off and off - 1 < len(listed) else None
    for x in shown:
        d = band(x)
        if d != prev:
            items.append(f'<div class="day">{e(d)}</div>')
            prev = d
        items.append(_row(_shape(w, x), w.now))
    here = "/activity"
    lst = K.listing("activity-list", items, len(listed), off, here, query, "Nothing here",
                    f"Nothing of this kind happened in the last {DAYS} days.", count=len(shown))
    if (query.get("part") or [""])[0] == "activity-list":
        return lst
    week = w.now - dt.timedelta(days=M.RECENT_DAYS)
    unseen = sum(1 for x in w.feed if not x.get("acknowledged"))
    open_biz = sum(g["open"] for g in w.business_groups())
    counts = {"needs": (len(w.needs), "warn"), "handled": (f"{unseen} new" if unseen else "", ""),
              "business": (f"{open_biz:,}" if open_biz else "", "biz")}
    tabs = K.tabs([(label, K.url(here, query, show=None if k == "all" else k, offset=None), k == show,
                    *(counts.get(k) or ("", ""))) for k, label in FILTERS])
    main = f'<section class="card">{tabs}{lst}</section>'
    runs = [x for x in load_entries(w) if x["at"] >= week]
    n_runs = sum(int(x.get("n") or 1) for x in runs if x["tag"] in ("Ran", "Loaded", "Load failed"))
    brought = sum(1 for x in runs if x["tag"] == "Loaded")
    handled = sum(1 for x in everything if x["group"] == "handled" and x["at"] >= week)
    tiles = ('<div class="tiles" style="grid-template-columns:1fr 1fr">'
             + K.tile("Runs", n_runs, f"{brought} brought new data", "", K.url(here, query, show="loads", offset=None), show == "loads")
             + K.tile("Handled for you", handled, "", "", K.url(here, query, show="handled", offset=None), show == "handled")
             + K.tile("Waiting for you", len(w.needs), "", "warn" if w.needs else "", K.url(here, query, show="needs", offset=None),
                      show == "needs")
             + K.tile("Open business alerts", f"{open_biz:,}", "", "biz" if open_biz else "",
                      K.url(here, query, show="business", offset=None), show == "business") + "</div>")
    side = ('<div style="display:flex;flex-direction:column;gap:16px">'
            + K.card("This week", f'<div class="bd">{tiles}</div>')
            + K.card("Your daily summary", f'<div class="bd"><p class="muted">{e(_digest_words(w))}</p>'
                     '<p style="margin-top:10px"><a href="/settings?s=notifications">Change when and how you are told</a></p></div>')
            + "</div>")
    body = (K.head("Activity", "Everything that happened to your data, newest first. Nothing is hidden.")
            + f'<div class="cols" style="align-items:start">{main}{side}</div>')
    return K.shell("Activity", "activity", body, eng, K.Ctx.of(w, K.url(here, query, offset=None), runtime),
                   flash=flash, flash_error=flash_error)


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
