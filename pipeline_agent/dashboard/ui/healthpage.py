"""Health (D7 + D17): ONE page for both views. Four summary cards (Ingestion, Storage, Quality,
Querying); the chosen one opens its dashboard: shared filters (7/30/90 days, a source or a table),
headline figures, charts (Chart.js; a chart with no recorded history says "not recorded yet"),
then a list with the problems first. The everyday view stops there; the engineer view adds the
detailed tables as closed sections (dashboard/health.py renders them).

Addresses: /health (Ingestion), /health/ingestion, /health/storage, /health/quality,
/health/querying; ?range=7|30|90, ?source=, ?pipeline=. A filter fetches only the dashboard
(``part=dash``); a list's "Load more" only its rows.
"""
from __future__ import annotations

import datetime as dt
import re
from html import escape as e
from urllib.parse import quote

from .. import health_data as HD
from .. import query as Q
from . import kit as K
from . import model as M
from . import words as W

KEYS = ("ingestion", "storage", "quality", "querying")
ASKS = {"ingestion": "Are files arriving, and on time?", "storage": "Are tables loaded and the right size?",
        "quality": "Are the checks passing?", "querying": "Are the tables fast and being used?"}
MEANS = {
    "ingestion": "A file is on time when it arrived before its due time plus the tolerance its schedule allows; late when "
                 "after that; missing when it is due and has not arrived; incomplete when it cannot be read whole. While "
                 "this workspace replays past data, “today” is the day its clock stands at.",
    "storage": "A table is up to date when its last load succeeded and nothing holds it. Rows are what the table holds "
               "after its last load. A run with nothing new is not a load: it checks the table and changes nothing.",
    "quality": "Each table's checks run at every load; a failed check is raised as something found, and what needs a "
               "person is listed under Needs you. Rows set aside are kept, not deleted.",
    "querying": "Questions asked in the query box are recorded with who asked; the system's own counts are recorded as "
                "the system's and are not listed here. Which dashboards read a table is shown "
                "on the table's own page. How fast tables answer them is not measured.",
}


def schedule_short(text: str) -> str:
    """"every day, due 26 h after the period starts" -> "daily, due +26 h" (D7: one line)."""
    t = str(text or "")
    t = re.sub(r"^every day", "daily", t)
    t = re.sub(r"^every hour", "hourly", t)
    t = re.sub(r"^weekly, (\w+)", r"weekly (\1)", t)
    t = re.sub(r"due (\d+(?:\.\d+)?) ?h after the period starts", r"due +\1 h", t)
    t = t.replace("one file, no schedule", "one file, no schedule")
    return t


def _tone(state: str) -> str:
    return {W.GOOD: "ok", W.LOOK: "warn", W.NOT_MEASURED: "mut"}.get(state, "mut")


def _days(scope) -> list:
    """The days of the range on the workspace clock (the data's time)."""
    n = scope.days or 30
    end = scope.clock_now.date()
    return [end - dt.timedelta(days=i) for i in range(n - 1, -1, -1)]


def _label(d) -> str:
    return d.strftime("%-d %b")


# ------------------------------------------------------------------ the four dashboards
def ingestion(w: M.World, scope, query, eng: bool) -> tuple[str, str, str]:
    d = HD.ingestion(w.paths, scope)
    days = _days(scope)
    idx = {x: i for i, x in enumerate(days)}
    expected, on_time, late = [0] * len(days), [0] * len(days), [0] * len(days)
    for s in d["sources"]:
        for sl in s.get("slots") or []:
            i = idx.get(sl.get("day"))
            if i is None or sl.get("state") == "not due":
                continue
            expected[i] += 1
            if sl["state"] == "on time":
                on_time[i] += 1
            elif sl["state"] in ("late", "missing", "incomplete"):
                late[i] += 1
    h = w.health["ingestion"]
    if scope.source or scope.pipeline:                        # one source or table is chosen: the counts are its own (X6)
        today = [sl for s in d["sources"] for sl in s.get("slots") or []
                 if str(sl.get("day")) == scope.clock_now.date().isoformat() and sl.get("state") != "not due"]
        n_of = lambda *st: sum(1 for sl in today if sl["state"] in st)                             # noqa: E731
        h = {**h, "expected": len(today), "on_time": n_of("on time"), "late": n_of("late", "missing", "incomplete"),
             "arriving": n_of("still arriving")}
    t = d["totals"]
    bad_range = t[HD.LATE] + t[HD.MISSING] + t[HD.INCOMPLETE]
    show = (query.get("state") or [""])[0] if isinstance(query.get("state"), list) else (query.get("state") or "")
    here = "/health/ingestion"
    tiles = K.tiles(K.tile("Files expected today", h["expected"],
                           f"{h['arriving']} still to come" if h["arriving"] else "" if scope.source or scope.pipeline else "every source", "", K.url(here, query, state=None, offset=None),
                           not show),
                    K.tile("Arrived on time", h["on_time"], "", "ok" if h["expected"] and h["on_time"] == h["expected"] else "",
                           K.url(here, query, state="ontime", offset=None), show == "ontime"),
                    K.tile("Late or missing", h["late"], "", "warn" if h["late"] else "", K.url(here, query, state="late", offset=None),
                           show == "late"),
                    K.tile(f"Files in {scope.days or 'all'} days", f"{t['files']:,}",
                           f"{bad_range} late, missing or incomplete" if bad_range else "all on time"))
    charts = ('<div class="g2">'
              + K.card("Files expected and arrived, per day",
                       f'<div class="bd">{K.chart("bar", [_label(x) for x in days], [{"name": "Expected", "values": expected, "tone": "mute"}, {"name": "Arrived on time", "values": on_time, "tone": "accent"}, {"name": "Late, missing or incomplete", "values": late, "tone": "warn"}], empty_text="No file was due in this range.")}</div>')
              + K.card("Arrival by source", f'<div class="bd">{_heat(w, d, days)}</div>',
                       right=K.legend([("On time", "ok"), ("Late or incomplete", "warn"), ("Missing", "bad")]))
              + "</div>")
    rows = []
    for s in sorted(d["sources"], key=lambda s: (s["latest"] or {}).get("state") in ("on time", None)):
        c = s["counts"]
        due = sum(int(c.get(k) or 0) for k in ("missing", "incomplete", "late", "on time"))
        latest = s.get("latest") or {}
        st = latest.get("state") or ("available" if s.get("files") else "missing")
        tone = "ok" if st in ("on time", "available") else "mut" if st == "still arriving" else "warn"
        if (show == "ontime" and tone != "ok") or (show == "late" and tone != "warn"):
            continue                                          # a count box chose these (brief X2)
        rows.append({"cells": [w.source_name(s["source_id"]), schedule_short(s.get("schedule")),
                               K.Raw(K.status(st.capitalize(), tone)),
                               f"{int(c.get('on time') or 0)} of {due}" if due else "no schedule",
                               K.when(s.get("last_arrival"), scope.clock_now) or "nothing yet"],
                     "href": f"/data/in/{quote(s['source_id'])}"})
    lst = _list("health-list", ["Source", "Schedule", "Latest file", "On time", "Last arrival"], rows, query, "/health/ingestion")
    if (query.get("part") or [""])[0] == "health-list":
        return tiles, charts, lst
    # D7/D17: Sources is a section that opens (open when a count box or filter chose some of them)
    # a source whose newest file is still to come is not judged yet: it is neither on time nor late
    n_src = sum(1 for s in d["sources"] if (s.get("latest") or {}).get("state") != "still arriving")
    n_ok = sum(1 for s in d["sources"] if ((s.get("latest") or {}).get("state") or ("available" if s.get("files") else "missing"))
               in ("on time", "available"))
    chosen = bool(show) or bool((query.get("source") or [""])[0])
    sources = K.section("Sources", f'<div style="border-top:1px solid var(--line)">{lst}</div>',
                        right=K.status(f"{n_ok} of {n_src} on time" + (f" · {len(d['sources']) - n_src} still to come" if len(d["sources"]) > n_src else ""),
                                         "ok" if n_ok == n_src else "warn"),
                        open_=chosen, hid="sources")
    eng_detail = ""
    if eng:
        from .. import health as HE
        from ..layout import Links
        eng_detail = (coverage_card(w, HD.quality(w.paths, scope), "Coverage: which checks watch which source")
                      + HE.detail(HE.render_ingestion, w.paths, scope, Links(True)))
    return tiles, charts, sources + eng_detail


SHORT = {"freshness": "fresh", "duplicates": "dupes", "ordering": "order", "value_range": "range", "referential": "refs",
         "value_set": "sets", "volume_nulls": "nulls", "stale_data": "stale", "out_of_order": "order", "closed_set": "sets", "closed_sets": "sets"}


def coverage_card(w: M.World, q: dict, title: str) -> str:
    """One row per source, one column per kind of check: is that check watching the source (D7/D17).
    The kinds are named under the grid; a cell says why when pointed at."""
    cov, fams = {}, []
    for sid, fam, state, why in q["coverage"]:
        if fam not in fams:
            fams.append(fam)
        cov.setdefault(sid, {})[fam] = (state, why)
    if not cov:
        return K.card(title, K.empty("No source is declared yet."))
    tone = {"active": "ok", "warming up": "warn", "not applicable": "na", "off": "na"}
    n = {"ok": 0, "warn": 0, "na": 0}
    cells = []
    for sid in sorted(cov):
        cells.append(f'<span class="lab">{e(w.source_name(sid))}</span>')
        for f in fams:
            st, why = cov[sid].get(f) or ("none", "")
            t = tone.get(st, "na")
            n[t] += 1
            cells.append(f'<span class="c {t}" title="{e(f)}: {e(st)}. {e(why)}"></span>')
    axis = "<span></span>" + "".join(f'<span class="x" title="{e(f)}">{e(SHORT.get(f, f))}</span>' for f in fams)
    legend = K.legend([(f"Watching · {n['ok']}", "ok"), (f"Needs more history · {n['warn']}", "warn"),
                       (f"Does not apply · {n['na']}", "na")])
    return K.card(title, f'<div class="bd"><div class="hm fit cov" style="--n:{max(1, len(fams))}">{"".join(cells)}{axis}</div>'
                  '<p class="faint" style="font-size:12.5px;margin-top:6px">Point at a cell for why.</p></div>', right=legend)


HEAT_MAX_COLS = 45     # columns the arrival grid fits in a phone's card at >= 3 px each; more days are grouped


def _heat(w: M.World, d, days) -> str:
    """One row per source, one cell per day, coloured by its worst file (the arrival grid, D7).
    The grid always fits its card: cells shrink with the card, and when there are more days than
    HEAT_MAX_COLS (a cell would fall under 3 px on a phone), neighbouring days share one cell, which
    takes the worst of them. A date axis runs under the grid."""
    rank = {"missing": 3, "incomplete": 2, "late": 2, "still arriving": 1, "on time": 0}
    tone = {3: "bad", 2: "warn", 1: "na", 0: "ok"}
    per = max(1, -(-len(days) // HEAT_MAX_COLS))              # days per cell
    groups = [days[i:i + per] for i in range(0, len(days), per)]
    col = {x: g for g, grp in enumerate(groups) for x in grp}

    def span(grp) -> str:
        return _label(grp[0]) if len(grp) == 1 else f"{_label(grp[0])} – {_label(grp[-1])}"
    out = []
    for s in d["sources"]:
        worst = [None] * len(groups)
        for sl in s.get("slots") or []:
            i = col.get(sl.get("day"))
            if i is None or sl.get("state") not in rank:
                continue
            worst[i] = max(worst[i] if worst[i] is not None else -1, rank[sl["state"]])
        if all(x is None for x in worst) and s.get("cadence") in ("static", None, ""):
            continue                                          # one file, no schedule: nothing to draw per day
        cells = "".join(f'<span class="c {tone.get(x, "na")}" title="{e(span(groups[i]))}: '
                        f'{e({3: "missing", 2: "late or incomplete", 1: "arriving", 0: "on time"}.get(x, "nothing due"))}"></span>'
                        for i, x in enumerate(worst))
        out.append(f'<a class="lab" href="/data/in/{quote(s["source_id"])}" style="color:inherit">{e(w.source_name(s["source_id"]))}</a>{cells}')
    if not out:
        return K.empty("Not recorded yet.", "No source has a schedule to judge arrivals by.")
    # the axis: the first day, about four in between, and the last
    n = len(groups)
    marks = {0, n - 1} | {round(k * (n - 1) / 4) for k in range(1, 4)} if n > 1 else {0}
    axis = '<span class="lab"></span>' + "".join(
        f'<span class="x{" on" if i in marks else ""}">{e(_label(g[0]) if i in marks else "")}</span>'
        for i, g in enumerate(groups))
    what = "One cell per day" if per == 1 else f"One cell per {per} days (the worst of them)"
    return (f'<div class="hm fit" style="--n:{n}">{"".join(out)}{axis}</div>'
            f'<p class="faint" style="font-size:12.5px;margin-top:8px">{what}; sources delivered once, with no '
            "schedule, are not drawn. Hover a cell for its days.</p>")


def _grid(d, scope) -> str:
    """The arrival grid of the technical page (one cell per source and day), kept (D7)."""
    from .. import health as HE
    from ..layout import Links
    try:
        return HE._grid(d, Links(True), scope)
    except Exception:                                         # noqa: BLE001
        return K.empty("Not recorded yet.")


def storage(w: M.World, scope, query, eng: bool) -> tuple[str, str, str]:
    st = HD.storage(w.paths, scope)
    runs = HD.runs(w.paths, scope)["rows"]
    h = w.health["storage"]
    chosen = [t for t in w.tables if not scope.pipeline or t["pipeline_id"] == scope.pipeline]
    if scope.pipeline:                                        # the counts of the chosen table (X6)
        h = {**h, "tables": len(chosen), "up_to_date": sum(1 for t in chosen if t["state"] == W.FRESH),
             "held": len((w.holds or {}).get(scope.pipeline) or []), "why": [t for t in chosen if t in w.not_up_to_date()]}
    from .. import health as HE
    cloud = HE._cloud_bytes(w.paths)
    size = (W.size(cloud["held"]) if cloud else W.size(st["bytes"]) if st.get("exists") else "not recorded yet")
    rows_total = sum(t["rows"] for t in st["tables"])
    show = (query.get("state") or [""])[0] if isinstance(query.get("state"), list) else (query.get("state") or "")
    here = "/health/storage"
    tiles = K.tiles(K.tile("Tables up to date", f"{h['up_to_date']} of {h['tables']}",
                           "", "ok" if not h["why"] else "warn", K.url(here, query, state=None if show else "fresh", offset=None),
                           show == "fresh"),
                    K.tile("Rows", f"{rows_total:,}"),
                    K.tile("Loads on hold", h["held"], "", "warn" if h["held"] else "",
                           K.url(here, query, state="attention", offset=None) if h["held"] else "", show == "attention"),
                    K.tile("Stored", size, "in BigQuery, live area" if cloud else "the warehouse file"))
    wall_days = [dt.date.today() - dt.timedelta(days=i) for i in range((scope.days or 30) - 1, -1, -1)]
    idx = {x: i for i, x in enumerate(wall_days)}
    loaded, ran, failed = [0] * len(wall_days), [0] * len(wall_days), [0] * len(wall_days)
    for r in runs:
        t = W.parse_time(r.get("started_at"))
        i = idx.get(t.date()) if t else None
        if i is None:
            continue
        if r.get("status") == "failed":
            failed[i] += 1
        elif r.get("status") == "succeeded":
            (ran if r.get("plan_kind") == "none" else loaded)[i] += 1
    biggest = sorted(st["tables"], key=lambda t: -t["rows"])[:10]
    charts = ('<div class="g2">'
              + K.card("Runs per day", '<div class="bd">' + K.chart(
                  "bar", [_label(x) for x in wall_days],
                  [{"name": "Loaded new data", "values": loaded, "tone": "accent"},
                   {"name": "Ran, nothing new", "values": ran, "tone": "mute"},
                   {"name": "Failed", "values": failed, "tone": "bad"}], stacked=True,
                  empty_text="No run is recorded in this range.") + "</div>")
              + K.card("Rows per table", '<div class="bd">' + K.chart(
                  "bar", [w.table_name(t["table"]) for t in biggest], [{"name": "Rows", "values": [t["rows"] for t in biggest]}],
                  empty_text="No table has been loaded yet.") + "</div>")
              + "</div>")
    rows = []
    for t in sorted(chosen, key=lambda t: t["state"] == W.FRESH):
        tone = "ok" if t["state"] == W.FRESH else "mut" if t["state"] in (W.NOT_LOADED, W.BUILDING, W.LOADING) else "warn"
        if (show == "fresh" and tone != "ok") or (show == "attention" and (tone == "ok" or t["state"] in (W.BUILDING, W.LOADING))):
            continue
        rows.append({"cells": [t["name"], f"{t['rows']:,}" if t["rows"] is not None else "not loaded",
                               K.when(t["loaded_at"], w.now) or "never", K.Raw(K.status(t["state"].capitalize(), tone))],
                     "href": f"/data/{quote(t['table'])}"})
    lst = _list("health-list", ["Table", "Rows", "New rows last loaded", "State"], rows, query, "/health/storage", right=(1,))
    eng_detail = ""
    if eng:
        from ..layout import Links
        eng_detail = HE.detail(HE.render_storage, w.paths, scope, Links(True))
    return tiles, charts, lst + eng_detail


def quality(w: M.World, scope, query, eng: bool) -> tuple[str, str, str]:
    q = HD.quality(w.paths, scope)
    h, needs = w.health["quality"], w.cards
    if scope.pipeline:                                        # the checks of the chosen table (X6)
        h = w.quality_of(scope.pipeline)
        needs = [c for c in w.cards if any(n["pipeline_id"] == scope.pipeline for n in c["parts"])]
    passed = sum(r["passed"] for r in h["rows"])
    total = sum(r["total"] for r in h["rows"])
    tiles = K.tiles(K.tile("Checks at the last load", f"{passed} of {total}" if total else "none yet",
                           "all passed" if total and passed == total else (f"{total - passed} failed" if total else ""),
                           "ok" if total and passed == total else ("bad" if total else "")),
                    K.tile("Needs you", len(needs), "", "warn" if needs else "",
                           "/incidents" if eng else "/activity?show=needs"),
                    K.tile("Rows set aside", f"{h['set_aside']:,}", "kept, not deleted" if h["set_aside"] else "", "warn" if h["set_aside"] else "",
                           ("/rules?tab=policy" if eng else "/governance#set-aside") if h["set_aside"] else ""),
                    K.tile(f"Found in {scope.days or 'all'} days", len(q["in_range"]), f"{len(q['resolved'])} settled", "",
                           "/incidents?tab=resolved" if eng else "/activity"))
    wall_days = [dt.date.today() - dt.timedelta(days=i) for i in range((scope.days or 30) - 1, -1, -1)]
    idx = {x: i for i, x in enumerate(wall_days)}
    failed, ok = [0] * len(wall_days), [0] * len(wall_days)
    for r in q["checks"]["runs"]:
        t = W.parse_time(r.get("started_at"))
        i = idx.get(t.date()) if t else None
        if i is None:
            continue
        f = int(r.get("checks_failed") or 0)
        failed[i] += f
        ok[i] += int(r.get("checks_total") or 0) - f
    found = {k: v for k, v in q["days"]}
    opened = [int((found.get(x.isoformat()) or [0, 0])[0]) for x in wall_days]
    settled = [int((found.get(x.isoformat()) or [0, 0])[1]) for x in wall_days]
    charts = ('<div class="g2">'
              + K.card("Checks run per day", '<div class="bd">' + K.chart(
                  "bar", [_label(x) for x in wall_days], [{"name": "Passed", "values": ok, "tone": "ok"},
                                                          {"name": "Failed", "values": failed, "tone": "bad"}],
                  stacked=True, empty_text="No check ran in this range.") + "</div>")
              + K.card("Found and settled per day", '<div class="bd">' + K.chart(
                  "bar", [_label(x) for x in wall_days], [{"name": "Found", "values": opened, "tone": "warn"},
                                                          {"name": "Settled", "values": settled, "tone": "accent"}],
                  empty_text="Nothing was found in this range.") + "</div>")
              + "</div>")
    coverage = coverage_card(w, q, "Which checks watch each source")
    rows = []
    for name, c in h["failing"]:
        rows.append({"cells": [name, str(c.get("description") or c.get("check_id") or ""), K.Raw(K.status("Failed", "bad"))]})
    for r in h["rows"]:
        bad = r["total"] - r["passed"]
        rows.append({"cells": [r["name"], f"{r['passed']} of {r['total']} passed at the last loads",
                               K.Raw(K.status("All passed" if not bad else f"{bad} failed", "ok" if not bad else "bad"))]})
    lst = _list("health-list", ["Kind of check", "At the last load", "State"], rows, query, "/health/quality")
    eng_detail = ""
    if eng:
        from .. import health as HE
        from ..layout import Links
        eng_detail = HE.detail(HE.render_quality, w.paths, scope, Links(True))
    return tiles, charts + coverage, lst + eng_detail


def querying(w: M.World, scope, query, eng: bool, sql: str = "", result=None) -> tuple[str, str, str]:
    g = w.health["querying"]
    log = Q.load_log(w.paths.query_log_db, since=scope.wall_from(), limit=2000)
    t = log["totals"]
    share = (f"{g['used'] / g['allowance']:.1%}" if g.get("used") is not None and g.get("allowance") else "")
    tiles = K.tiles(K.tile("Questions asked", t["queries"], f"in {scope.days or 'all'} days, in the query box", "",
                           "#health-list" if t["queries"] else ""),
                    K.tile("Free query allowance used", share or "not recorded yet", "this month" if share else ""),
                    K.tile("How fast tables answer", "Not measured", "neither here nor in Grafana", "mut"),
                    K.tile("The system's own counts", f"{t.get('system', 0):,}", "not listed below"))
    box = (f'<form method="post" action="/health/query" class="vstack" style="gap:10px">{K.hidden({"back": "/health/querying"})}'
           f'<textarea class="ta mono" name="sql" rows="4" spellcheck="false" placeholder="SELECT ... FROM ... LIMIT 100" required>'
           f'{e(sql)}</textarea><div class="acts"><button class="btn primary" type="submit" name="output" value="page">Ask</button>'
           '<button class="btn" type="submit" name="output" value="csv">Download as CSV</button></div></form>'
           f'<p class="faint" style="font-size:12.5px;margin-top:8px">One read-only question; at most {Q.ROW_LIMIT:,} rows shown, '
           f'stopped after {Q.TIME_LIMIT_S:g} s. Every question is recorded below with your name.</p>')
    if result is not None:
        from .. import health as HE
        box += f'<div class="tech" style="margin-top:12px">{HE.result_html(result)}</div>'
    charts = K.card("Ask the tables a question", f'<div class="bd">{box}</div>', hid="query")
    days = log["by_day"]
    charts += K.card("Questions per day", '<div class="bd">' + K.chart(
        "bar", [x[0][5:] for x in days], [{"name": "Answered", "values": [x[1] for x in days], "tone": "accent"},
                                          {"name": "Refused or failed", "values": [x[2] for x in days], "tone": "bad"}],
        empty_text="No question was asked in this range.") + "</div>")
    folded = {}
    for r in log["rows"]:
        k = " ".join(str(r["sql"]).split())
        f = folded.setdefault(k, {"r": r, "n": 0})
        f["n"] += 1
    rows = [{"cells": [K.when(f["r"]["at"], w.now), f["r"]["actor"] or "unknown",
                       K.Raw(f'<span class="mono" style="font-size:12px">{e(k[:220])}{"…" if len(k) > 220 else ""}</span>'),
                       f"{f['n']} time{'s' if f['n'] != 1 else ''}", f["r"]["status"]]}
            for k, f in folded.items()]
    lst = _list("health-list", ["Last asked", "Who", "Question", "Asked", "Outcome"], rows, query, "/health/querying")
    eng_detail = ""
    if eng:
        from .. import health as HE
        from ..layout import Links
        eng_detail = HE.detail(HE.render_querying, w.paths, scope, Links(True))
        eng_detail = re.sub(r'<details class="card sect"[^>]*>\s*<summary class="hd">.{0,400}?<h2>Query</h2>.*?</details>', "",
                            eng_detail, count=1, flags=re.S)        # the box is above already
    return tiles, charts, lst + eng_detail


def _list(list_id, heads, rows, query, path, right=()):
    off, lim = K.page_of(query)
    shown = rows[off:off + lim]
    body = K.table(heads, shown, "Nothing to list.", right=right)
    if off:                                                   # a fetched part: only the rows and the next button
        m = re.search(r"<tbody>(.*)</tbody>", body, flags=re.S)
        return (f'<table><tbody>{m.group(1) if m else ""}</tbody></table>'
                + K.more(K.url(path, query, offset=off + len(shown), part=list_id), list_id, off + len(shown), len(rows)))
    nxt = K.more(K.url(path, query, offset=len(shown), part=list_id), list_id, len(shown), len(rows))
    return K.card("", f'<div id="{list_id}" data-list>{body}{nxt}</div>')


# ------------------------------------------------------------------ the page
def render(w: M.World, eng: bool, runtime: dict | None = None, key: str = "ingestion", query: dict | None = None,
           sql: str = "", result=None) -> str:
    query = query or {}
    key = key if key in KEYS else "ingestion"
    scope = HD.scope_of(w.paths, query)
    part = (query.get("part") or [""])[0]
    if part == "health-list":
        q2 = dict(query)
        fn = {"ingestion": ingestion, "storage": storage, "quality": quality, "querying": querying}[key]
        return fn(w, scope, q2, False)[2]
    h = dict(w.health)
    stopped = w.not_watching(runtime)
    if stopped:
        h["ingestion"] = {**h["ingestion"], "state": W.LOOK}
    cards = []
    for k in KEYS:
        st = h[k]["state"]
        word, tone = st, _tone(st)
        if k == "quality" and w.cards:
            word, tone = W.needs_word(len(w.cards)), "warn"
        sel = ' style="border-color:var(--accent);box-shadow:0 0 0 3px var(--accent-bg)"' if k == key else ""
        cards.append(f'<a class="tile" href="{e(K.url("/health/" + k, query, offset=None, source=None, pipeline=None))}"{sel}'
                     f'{" aria-current=page" if k == key else ""}><span class="l" style="font-weight:600;color:var(--ink);'
                     f'font-size:14px">{k.capitalize()}</span><span style="margin:2px 0">{K.status(word, tone)}</span>'
                     f'<span class="d" style="font-size:12.5px">{e(ASKS[k])}</span></a>')
    summary = f'<div class="tiles" style="grid-template-columns:repeat(auto-fit,minmax(210px,1fr))">{"".join(cards)}</div>'
    rng = (query.get("range") or [scope.range])[0]
    seg = K.seg([(f"{n} days", K.url(f"/health/{key}", query, range=str(n), offset=None), str(n) == str(rng)) for n in (7, 30, 90)])
    pick = ""
    if key == "ingestion":
        pick = K.select("source", "Source", [("", f"All {len(w.sources)}")] + [(s["id"], s["name"]) for s in w.sources],
                        (query.get("source") or [""])[0])
    elif key in ("storage", "quality"):
        pick = K.select("pipeline", "Table", [("", f"All {len(w.tables)}")] + [(t["pipeline_id"], t["name"]) for t in w.tables],
                        (query.get("pipeline") or [""])[0])
    filt = (f'<form class="filters" method="get" action="/health/{key}" data-filter="dash">{K.hidden({"range": rng})}{seg}{pick}'
            '<span class="sp" style="flex:1"></span><a href="#means" class="faint" style="font-size:12.5px">What these mean</a>'
            '<noscript><button class="btn sm" type="submit">Apply</button></noscript></form>')
    fn = {"ingestion": ingestion, "storage": storage, "quality": quality}.get(key)
    try:
        tiles, charts, rest = (fn(w, scope, query, eng) if fn else querying(w, scope, query, eng, sql, result))
    except Exception as ex:                                   # noqa: BLE001  (one dashboard never fails the page)
        tiles, charts, rest = "", K.note(f"This dashboard could not be read ({type(ex).__name__}).", "warn"), ""
    replay = (K.note(f"This workspace is replaying past data: “today” is {scope.clock_now:%-d %B %Y}. Arrivals are judged "
                     "against that day; runs and loads are shown on this computer's clock.") if scope.replay else "")
    dash = f'<div id="dash" class="vstack">{replay}{tiles}{charts}{rest}</div>'
    if part == "dash":
        return dash
    means = K.section("What these mean", f'<div class="bd prose"><p>{e(MEANS[key])}</p></div>', hid="means")
    body = K.head("Health", "Four questions about your data, checked every few minutes.") + summary + filt + dash + means
    here = K.url(f"/health/{key}" if key != "ingestion" else "/health", query, offset=None)
    return K.shell(key.capitalize(), "health", body, eng, K.Ctx.of(w, here, runtime), crumb=None if key == "ingestion" else [("Health", "/health")])
