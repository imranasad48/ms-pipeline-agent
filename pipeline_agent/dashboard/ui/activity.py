"""Activity: what happened to the data, newest first, grouped by day: what waits for a person, what
the system handled, the loads, what happened in the business (by kind, with counts; each kind has its
whole list), and every decision a person made."""
from __future__ import annotations

import re

import datetime as dt
from html import escape as e
from urllib.parse import quote

from ... import business as B
from ... import feed as F
from ... import plain as P
from ... import treatment as T
from ... import worth as WO
from . import frame as U
from . import kit as K
from . import home as H
from . import model as M
from . import words as W

DAYS = 14                    # how far back the list goes
MOST = 250                   # and how many entries at most
FILTERS = (("all", "Everything"), ("needs", "Needs you"), ("handled", "Handled for you"), ("loads", "Loads"),
           ("business", "In your business"), ("worth", "Worth knowing"), ("decisions", "Your decisions"))


PILL = {"needs": "needs", "handled": "handled", "loads": "loaded", "business": "business", "decisions": "approved"}


def entries(w: M.World) -> list:
    """[{at: datetime, group, tag, title, text, actions}] newest first."""
    out = []
    back = "/activity"

    def add(at, group, tag, title, text, actions=""):
        t = W.parse_time(at)
        if t is not None:
            out.append({"at": t, "group": group, "tag": tag, "title": title, "text": text, "actions": actions})

    for c in w.cards:
        k, n = len(out), c["parts"][0]
        add(c["at"], "needs", "Needs you", c["title"], c["text"], H.need_actions(n, back) if len(c["parts"]) == 1 else
            H.case_actions(c, back) + "".join(H.need_row(x, back) for x in c["parts"]))
        if len(out) > k:
            out[-1]["need"], out[-1]["key"] = n if len(c["parts"]) == 1 else {}, c["key"].replace(":", "-")
    for x in F.cases(w.feed):
        add(x.get("at"), "handled", "Handled", H.feed_title(w, x), H.feed_text(x), H.feed_actions(x, back))
        out[-1:] and out[-1].setdefault("key", str(x.get("key") or ""))
    for x in load_entries(w):
        add(x["at"], "loads", x["tag"], x["title"], x["text"])
        if x.get("n"):
            out[-1]["n"] = x["n"]
        if x.get("raw"):
            out[-1]["raw"] = x["raw"]
    for x in business_entries(w):
        add(x["at"], "business", x["tag"], x["title"], x["text"], x["actions"])
    for n in w.worth():
        add(n["at"], "worth", "Worth knowing", n["title"], n["text"])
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
    for h in WO.history(w.root):
        add(h.get("at"), "decisions", "Rule changed", f"{h.get('by') or 'A person'} changed a rule", str(h.get("change") or ""))
    for h in _settings_history(w):
        add(h.get("at"), "decisions", "Setting changed", f"{h.get('by') or 'A person'} changed a setting", str(h.get("change") or ""))
    out.sort(key=lambda x: x["at"], reverse=True)
    return out


def _alerts(w: M.World, **kw) -> list:
    try:
        return B.alerts(w.paths.incidents, limit=10 ** 6, **kw)
    except Exception:                                                  # noqa: BLE001
        return []


def _close(a: dict, back: str) -> str:
    if a.get("status") != "open":
        return ""
    return '<div class="acts">' + U.ask(
        "Close", "This alert is closed with your name. The data is not changed.", "/business/close",
        {"alert_id": a["alert_id"]}, back, "Yes, close it", note="What was done about it (optional)") + "</div>"


def _closed_words(a: dict) -> str:
    if a.get("closed_by") == B.ITSELF:
        return f"Closed by itself: {str(a.get('note') or '')}"
    return f"Closed by {a.get('closed_by') or 'a person'}" + (f": {a['note']}" if a.get("note") else ".")


def business_entries(w: M.World) -> list:
    """What happened in the business, as entries of the list: what was raised in one pass is one entry
    per kind (one alert: in full), and what was closed says by whom and why."""
    out, open_, shut = [], {}, {}
    for a in _alerts(w):
        t = W.parse_time(a.get("raised_at"))
        if t is not None:
            open_.setdefault((a["rule_id"], bool(a.get("existing")), t.date()), []).append(a)
        t = W.parse_time(a.get("closed_at")) if a.get("status") == "closed" else None
        if t is not None:
            shut.setdefault((a["rule_id"], a.get("closed_by"), a.get("note"), t.date()), []).append(a)
    see = lambda rid: (f'<div class="acts"><a class="btn" href="/activity?show=business&rule={quote(str(rid))}">See them all</a></div>')   # noqa: E731
    for (rid, existing, _), xs in open_.items():
        name, one = xs[0].get("rule_name") or "A business alert", len(xs) == 1
        out.append({"at": xs[0]["raised_at"], "tag": "Business", "title": name if one else f"{name} ({len(xs):,})",
                    "text": ("These were in your data already when it was first looked at. " if existing and not one else
                             "This was in your data already when it was first looked at. " if existing else "")
                    + ("" if one else "The latest: ") + w.alert_says(xs[0]),
                    "actions": _close(xs[0], "/activity?show=business") if one else see(rid)})
    for (rid, _, _, _), xs in shut.items():
        name, one = xs[0].get("rule_name") or "A business alert", len(xs) == 1
        out.append({"at": xs[0]["closed_at"], "tag": "Closed", "title": f"{name}: closed" if one else f"{name}: {len(xs):,} closed",
                    "text": _closed_words(xs[0]) + (" " + str(xs[0].get("message") or "") if one and len(str(xs[0].get("message") or "")) <= 90 else ""),
                    "actions": see(rid)})
    return out


def business_list(w: M.World, query: dict) -> str:
    """In your business: the open alerts by kind with counts, then what was closed lately; with ``rule``,
    every alert of one kind (Load more)."""
    rid = (query.get("rule") or [""])[0]
    off, lim = K.page_of(query)
    if rid:
        every = _alerts(w, rule_id=rid)
        items = []
        for a in every[off:off + lim]:
            t = W.parse_time(a.get("raised_at"))
            end = K.chip("Open", "biz", dot=True) if a["status"] == "open" else K.chip("Closed")
            body = f'<p class="muted">{e(w.alert_says(a))}</p>' + (
                f"<p>{e(_closed_words(a))}</p>" if a["status"] == "closed" else _close(a, K.url("/activity", query, offset=None)))
            sub = (_closed_words(a) if a["status"] == "closed" else "It was in your data already at the first look" if a.get("existing")
                   else f"New, {K.when(t, w.now)}")
            items.append(K.openrow(w.alert_says(a), sub, end, body))
        name = every[0].get("rule_name") if every else "This kind"
        more, n_open = B.beyond(w.paths.incidents).get(rid, 0), sum(1 for a in every if a["status"] == "open")
        top = "" if off else (f'<div class="listline"><a href="/activity?show=business">Every kind</a> › <b>{e(name)}</b> · '
                              + (f'showing {B.of_all(len(every), more)}; {n_open + more:,} open' if more else
                                 f'{n_open:,} open of {len(every):,}') + "</div>")
        return top + K.listing("activity-list", items, len(every), off, "/activity", query, "Nothing of this kind", "")
    items = [K.row(g["name"], "The latest: " + g["newest"][0],
                   (K.chip(f'{g["new"]:,} new', "acc") if g["new"] else "") + K.chip(f'{g["open"]:,} open', "biz", dot=True),
                   href=f"/activity?show=business&rule={quote(str(g['rule_id']))}") if not g["more"] else
             K.row(g["name"], f"Listed one by one: {B.of_all(g['listed'], g['more'])}. The latest: " + g["newest"][0],
                   (K.chip(f'{g["new"]:,} new', "acc") if g["new"] else "") + K.chip(f'{g["open"]:,} open', "biz", dot=True),
                   href=f"/activity?show=business&rule={quote(str(g['rule_id']))}") for g in w.business_groups()]
    closed = sorted((x for x in business_entries(w) if x["tag"] == "Closed"), key=lambda x: x["at"], reverse=True)
    n = len(items)
    items += [K.openrow(x["title"], x["text"], K.chip("Closed"), f'<p class="muted">{e(x["text"])}</p>{x["actions"]}',
                        lead=f'<span class="tm">{e(K.short_day(W.parse_time(x["at"]), w.now))}</span>') for x in closed]
    shown = items[off:off + max(lim, n)] if not off else items[off:off + lim]
    top = "" if off else f'<div class="listline">{e(told_words(w))}</div>'
    return top + K.listing("activity-list", shown, len(items), off, "/activity", query, "Nothing is open in your business",
                           "Nothing your business rules watch for is in your data.")


def told_words(w: M.World) -> str:
    """How a new business alert reaches the person, as it is set up now."""
    from ...setup import decisions as D
    if w.ws is None:
        return "A new one is shown here and on Home."
    if not w.ws.alerts.get("enabled", True):
        return "A new one is shown here and on Home. Emails are switched off."
    to = D.address(w.ws)
    if to and D.can_send(w.ws):
        return f"A new one is shown here and on Home, and emailed to {to} at once."
    return ("A new one is shown here and on Home. " + ("No mail server is set up" if to else "No email address is set up")
            + ", so its email is written to the outbox on this computer instead.")


_AGAIN = re.compile(r"started the load again through Airflow as run (\S+?)\.?$")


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
    try:
        tries = HD.failed_tries(w.paths, w.scope)
    except Exception:                                                  # noqa: BLE001
        tries = []
    try:
        from ...runtime import metadata as RM
        from ...runtime.storage import jobs as J
        asked = RM.jobs_of(w.paths.warehouse)
    except Exception:                                                  # noqa: BLE001  (the list is shown without it)
        asked = {}
    for r in tries:                                          # tried again under the same run: each failure stays on the list
        t = W.parse_time(r.get("finished_at"))
        if t is not None:
            name = w.table_name(w.pipeline_table(r["pipeline_id"]))
            out.append({"at": t, "tag": "Load failed", "title": f"A load of {name} failed at try {r['try']}", "quiet": False,
                        "text": "It was tried again by itself. " + P.run_failed(str(r.get("error") or "")), "raw": str(r.get("error") or "")})
    for r in rows:
        t = W.parse_time(r.get("started_at"))
        if t is None:
            continue
        name = w.table_name(w.pipeline_table(r["pipeline_id"]))
        err = str(r.get("error") or "")
        if r.get("status") == "failed" and ("never finished its record" in err or "holds no record of it" in err):
            # brief X4, 5.1: Airflow said the load ended, but it was stopped part-way (or before it began
            # its record): said plainly, with whether it was started again
            again = _AGAIN.search(err)
            out.append({"at": t, "tag": "Load stopped", "title": f"A load of {name} was stopped part-way",
                        "quiet": False,
                        "text": "It was stopped before it could finish its record (for example it was killed, or ran out "
                                "of memory). "
                                + ("The system noticed and started the load again, so the table is brought up to date."
                                   if again else "A later load reads the same files.")})
        elif r.get("status") == "failed":
            out.append({"at": t, "tag": "Load failed", "title": f"A run of {name} failed", "quiet": False,
                        "text": ("The table holds the new data: it had been written before that. " if "it holds this load" in err
                                 else "The table keeps what the run before left. ") + P.run_failed(err)
                                + (" The system started the load again by itself." if _AGAIN.search(err) else ""), "raw": err})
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
                                               "every check passed" if not bad else f"{W.count(bad, 'check')} failed",
                                               J.words(asked.get((r["pipeline_id"], r["run_id"]))) if asked else "") if x)})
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


TONE = {"Needs you": "warn", "Handled": "ok", "Loaded": "ok", "Ran": "", "Load failed": "bad", "Business": "biz", "Closed": "",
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


def _shape(w: M.World, x: dict, eng: bool = False) -> dict:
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
        if x.get("raw") and eng:                              # the error as recorded: for engineers only (X7)
            x["detail"] = f'<p class="muted">{e(x["text"])}</p>' + U.for_engineers(f"<p><code>{e(x['raw'])}</code></p>", eng)
    return x


def render(w: M.World, eng: bool, show: str = "all", flash: str = "", flash_error: bool = False,
           runtime: dict | None = None, query: dict | None = None) -> str:
    query = query or {}
    show = show if show in dict(FILTERS) else "all"
    everything = entries(w)
    since = w.now - dt.timedelta(days=DAYS)
    listed = [x for x in everything if (show == "all" or x["group"] == show) and (x["at"] >= since or x["group"] == "needs")]
    listed.sort(key=lambda x: x["group"] != "needs")             # what waits for you first, then newest first
    here = "/activity"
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
        items.append(_row(_shape(w, x, eng), w.now))
    lst = business_list(w, query) if show == "business" else K.listing("activity-list", items, len(listed), off, here, query, "Nothing here",
                    f"Nothing of this kind happened in the last {DAYS} days.", count=len(shown))
    if (query.get("part") or [""])[0] == "activity-list":
        return lst
    week = w.now - dt.timedelta(days=M.RECENT_DAYS)
    unseen = len(F.unacknowledged(F.cases(w.feed)))
    open_biz = sum(g["open"] for g in w.business_groups())
    counts = {"needs": (len(w.cards), "warn"), "handled": (f"{unseen} new" if unseen else "", ""),
              "business": (f"{open_biz:,}" if open_biz else "", "biz")}
    tabs = K.tabs([(label, K.url(here, query, show=None if k == "all" else k, offset=None, rule=None), k == show,
                    *(counts.get(k) or ("", ""))) for k, label in FILTERS])
    main = f'<section class="card">{tabs}{lst}</section>'
    runs = [x for x in load_entries(w) if x["at"] >= week]
    n_runs = sum(int(x.get("n") or 1) for x in runs if x["tag"] in ("Ran", "Loaded", "Load failed"))
    brought = sum(1 for x in runs if x["tag"] == "Loaded")
    handled = sum(1 for x in everything if x["group"] == "handled" and x["at"] >= week)
    tiles = ('<div class="tiles" style="grid-template-columns:1fr 1fr">'
             + K.tile("Runs", n_runs, f"{brought} brought new data", "", K.url(here, query, show="loads", offset=None), show == "loads")
             + K.tile("Handled for you", handled, "", "", K.url(here, query, show="handled", offset=None), show == "handled")
             + K.tile("Waiting for you", len(w.cards), "", "warn" if w.cards else "", K.url(here, query, show="needs", offset=None),
                      show == "needs")
             + K.tile("Open business alerts", f"{open_biz:,}", "", "biz" if open_biz else "",
                      K.url(here, query, show="business", offset=None, rule=None), show == "business") + "</div>")
    side = ('<div style="display:flex;flex-direction:column;gap:16px">'
            + K.card("This week", f'<div class="bd">{tiles}</div>')
            + K.card("Your daily summary", f'<div class="bd"><p class="muted">{e(_digest_words(w))}</p>'
                     '<p style="margin-top:10px"><a href="/settings?s=notifications">Change when and how you are told</a></p></div>')
            + "</div>")
    body = (K.head("Activity", f"What happened to your data in the last {DAYS} days, newest first; its loads for the last {M.RECENT_DAYS}. What waits for you is always here.")
            + f'<div class="cols" style="align-items:start">{main}{side}</div>')
    return K.shell("Activity", "activity", body, eng, K.Ctx.of(w, K.url(here, query, offset=None), runtime),
                   flash=flash, flash_error=flash_error, refresh=True)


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
