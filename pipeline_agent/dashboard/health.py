"""The Health area: four pages and the row lists behind their numbers.

    /health/ingestion   is data arriving, on time and complete?
    /health/storage     what is in the warehouse and how is it changing?
    /health/quality     how good is the data, and what happened when it was not?
    /health/querying    can the data be queried, safely, and how is that going?
    /health/files  /health/runs  /health/incidents  /health/checks  /health/quarantine
                        the rows behind a number on one of the pages

Every page starts with one sentence of health and a row of headline numbers, then the detail.
All of it is read (health_data.py says from where); nothing here is specific to one dataset.
Time axes about the data use source periods judged against the workspace clock; time axes about
what the platform did use the wall clock. Each chart says which.
"""
from __future__ import annotations

from ..dashboard.ui.words import count as _count, counted as _counted

import contextvars
import datetime as dt
import json
import statistics
from html import escape as e

from . import charts as CH
from . import health_data as HD
from . import query as Q
from .data import Paths
from .layout import (HEALTH_PAGES, Links, Raw, a, code, fmt_int, fmt_ts, fmt_utc, heading, page, status_class,
                     table, tag)

TITLES = {"ingestion": "Ingestion", "storage": "Storage", "quality": "Quality", "querying": "Querying"}
DATA_AXIS = "source periods, workspace clock"
WALL_AXIS = "wall clock"
STATE_CLASS = {HD.ON_TIME: "c-ok", HD.LATE: "c-warn", HD.MISSING: "c-critical", HD.INCOMPLETE: "c-incomplete",
               HD.ARRIVING: "c-arriving", HD.NOT_DUE: "c-none"}
STATE_TAG = {HD.ON_TIME: "ok", HD.LATE: "warn", HD.MISSING: "critical", HD.INCOMPLETE: "warn",
             HD.ARRIVING: "info", HD.NOT_DUE: "muted"}
COVERAGE_CLASS = {"active": "c-ok", "warming up": "c-warn", "not applicable": "c-none"}
ROW_LISTS = ("files", "runs", "incidents", "checks", "quarantine")


# ------------------------------------------------------------------ small helpers
def fmt_bytes(n) -> str:
    if n is None:
        return "-"
    n = float(n)
    for unit in ("B", "kB", "MB", "GB", "TB"):
        if abs(n) < 1000 or unit == "TB":
            return f"{n:,.0f} {unit}" if unit == "B" else f"{n:,.1f} {unit}"
        n /= 1000
    return "-"


def fmt_duration(seconds) -> str:
    if seconds is None:
        return "-"
    s = float(seconds)
    if s < 90:
        return f"{s:.0f} s"
    if s < 5400:
        return f"{s / 60:.0f} min"
    if s < 48 * 3600:
        return f"{s / 3600:.1f} h"
    return f"{s / 86400:.1f} d"


def _axis(which: str) -> str:
    return f'<span class="axis-note">{e(which)}</span>'


# the detail of a dashboard inside the one Health page (brief X1, D17): each card a closed section
_DETAIL = contextvars.ContextVar("health_detail_only", default=False)


def detail(fn, *args, **kw) -> str:
    """What ``fn`` (a render_* of this module) shows below its headline numbers, as closed sections."""
    tok = _DETAIL.set(True)
    try:
        return fn(*args, **kw)
    finally:
        _DETAIL.reset(tok)


def _card(title: str, body: str, axis: str = "", more: str = "", anchor: str = "") -> str:
    if _DETAIL.get():
        from .ui import kit as K
        return K.section(title, f'<div class="bd">{body}</div>', sub=axis + (f" · {more}" if more else ""), hid=anchor)
    return (f'<section class="card"{f" id={anchor}" if anchor else ""}><h2>{e(title)}{_axis(axis) if axis else ""}'
            f'{f"<span class=more>{more}</span>" if more else ""}</h2>{body}</section>')


def _tiles(items: list) -> str:
    """items: [(number text, label, href | None, css class)]."""
    out = []
    for n, label, href, cls in items:
        inner = f'<div class="n {e(cls)}">{e(str(n))}</div><div class="l">{e(label)}</div>'
        out.append(f'<a class="tile press" href="{e(href)}">{inner}</a>' if href else f'<div class="tile flat">{inner}</div>')
    return f'<div class="grid tiles">{"".join(out)}</div>'


def _clock_note(scope: HD.Scope) -> str:
    if scope.replay:
        return (f'<p class="clock"><span class="tag warn">replay</span> The workspace clock is frozen at '
                f'<b>{e(fmt_ts(scope.clock_now))}</b>: what is due, late or missing is judged against that time, '
                f'not the wall clock ({e(fmt_ts(scope.wall_now))}). Runs, incidents and queries are shown on the wall clock.</p>')
    return (f'<p class="clock">The workspace clock is the wall clock ({e(fmt_ts(scope.wall_now))}): '
            'data and platform time axes agree.</p>')


def _subnav(active: str, links: Links, scope: HD.Scope) -> str:
    out = []
    for k in HEALTH_PAGES:
        href = links.health(k, **scope.params()) or links.health(k)
        out.append(f'<a href="{e(href)}"{" aria-current=page" if k == active else ""}>{e(TITLES[k])}</a>')
    return f'<nav class="subnav" aria-label="Health">{"".join(out)}</nav>'


def _filters(active: str, links: Links, scope: HD.Scope, model: HD.Model, extra: dict | None = None) -> str:
    if not links.live:
        return '<p class="muted">Filters and the rows behind each number need the live server (<code>pa up</code>).</p>'

    def select(name, values, cur, any_label="all"):
        vals = list(values)
        if cur and cur not in vals:
            vals = [cur] + vals
        opts = f'<option value="">{e(any_label)}</option>' + "".join(
            f'<option value="{e(v)}"{" selected" if v == cur else ""}>{e(v)}</option>' for v in vals)
        return f'<label>{e(name)}<select name="{e(name)}">{opts}</select></label>'
    rng = "".join(f'<option value="{e(k)}"{" selected" if k == scope.range else ""}>{e(label)}</option>'
                  for k, label in HD.RANGES)
    hidden = "".join(f'<input type="hidden" name="{e(k)}" value="{e(str(v))}">' for k, v in (extra or {}).items() if v)
    active_chips = ""
    if scope.pipeline or scope.source:
        chips = []
        for k in ("pipeline", "source"):
            v = getattr(scope, k)
            if v:
                chips.append(f'<a class="chip" aria-current=page title="remove this filter" '
                             f'href="{e(links.health(active, **scope.params(**{k: ""})))}">{e(k)}: {e(v)} &times;</a>')
        active_chips = f'<div class="chips"><span class="muted">Active filters:</span>{"".join(chips)}</div>'
    return (f'<form class="filters" method="get" action="/health/{e(active)}">'
            + select("pipeline", model.pipelines, scope.pipeline) + select("source", sorted(model.specs), scope.source)
            + f'<label>range<select name="range">{rng}</select></label>{hidden}'
            '<button class="secondary" type="submit">Apply</button></form>' + active_chips)


def _shell(active: str, title: str, statement: str, tiles: str, body: str, links: Links, scope: HD.Scope,
           model: HD.Model, now, health_cls: str = "", extra_filters: dict | None = None, body_end: str = "") -> str:
    err = (f'<section class="card notice err"><b>The contracts could not be read:</b> {e(model.error)}. '
           'Schedules, coverage and owners are missing below until that is fixed.</section>') if model.error else ""
    if _DETAIL.get():
        return (f'<section class="card notice err"><b>The contracts could not be read:</b> {e(model.error)}.</section>'
                if model.error else "") + body
    head = (heading("Health", "Is data arriving, where is it stored, how good is it, and can it be queried.")
            + _subnav(active, links, scope)
            + f'<section class="card"><p class="statement {e(health_cls)}">{statement}</p>'
            + _clock_note(scope) + _filters(active, links, scope, model, extra_filters) + "</section>")
    return page(f"{title} health", "health", head + err + tiles + body, links, now, body_end=body_end)


def _range_text(scope: HD.Scope) -> str:
    return "all recorded time" if scope.days is None else f"the last {scope.days} days"


# ------------------------------------------------------------------ 1. ingestion
def _grid(d: dict, links: Links, scope: HD.Scope) -> str:
    dated = [s for s in d["sources"] if s["cadence"] != "static"]
    if not dated:
        return '<p class="empty">No source has a schedule: there are no periods to lay out.</p>'
    days = sorted({sl["day"] for s in dated for sl in s["slots"] if sl["day"] is not None})
    if not days:
        return '<p class="empty">No file of a scheduled source is expected in this range.</p>'
    first, last = days[0], days[-1]
    span = [first + dt.timedelta(days=i) for i in range((last - first).days + 1)][-120:]
    cols = [x.isoformat()[5:] for x in span]
    key = {x: x.isoformat()[5:] for x in span}
    rows = []
    for s in dated:
        by_day: dict = {}
        for sl in s["slots"]:
            if sl["day"] in key:
                by_day.setdefault(sl["day"], []).append(sl)
        cells = {}
        for day, sls in by_day.items():
            worst = min(sls, key=lambda x: HD.ARRIVAL_ORDER.index(x["state"]))["state"]
            n = {st: sum(x["state"] == st for x in sls) for st in HD.ARRIVAL_ORDER}
            parts = ", ".join(f"{v} {k}" for k, v in n.items() if v)
            parts += "".join(f" ({x['note']})" for x in sls[:3] if x.get("note"))
            held = any(x["held"] for x in sls)
            period = sls[0]["period"]
            cells[key[day]] = {
                "cls": STATE_CLASS[worst], "text": "H" if held else "",
                "title": f"{s['source_id']} {period}: {parts}" + (" (a load is held on this period)" if held else ""),
                "href": links.health("files", source=s["source_id"], day=day.isoformat(), range=scope.range)}
        rows.append({"label": s["source_id"], "cells": cells,
                     "href": links.health("ingestion", **scope.params(source=s["source_id"]))})
    note = ""
    if len(span) < (last - first).days + 1:
        note = f'<p class="chart-note">The most recent {_count(len(span), "day")} are shown; narrow the range to see earlier ones.</p>'
    legend = CH.legend([(STATE_CLASS[k], k) for k in HD.ARRIVAL_ORDER if k != HD.NOT_DUE]) + (
        '<p class="chart-note">One cell is one day of one source and takes the colour of its worst file, so an hourly '
        'source stays one row: hover for the counts, click for the files. A source delivered weekly has a cell on the '
        'day its file is due. <b>H</b>: a load is held on that period.</p>')
    return CH.cell_grid(rows, cols, label="arrival grid") + note + legend


def _hour_grid(src: dict, links: Links, scope: HD.Scope) -> str:
    slots = [s for s in src["slots"] if s["hour"] is not None]
    if not slots:
        return ""
    days = sorted({s["day"] for s in slots})[-45:]
    cols = [f"{h:02d}" for h in range(24)]
    rows = []
    for day in days:
        cells = {}
        for s in slots:
            if s["day"] == day:
                cells[f"{s['hour']:02d}"] = {
                    "cls": STATE_CLASS[s["state"]], "text": "H" if s["held"] else "",
                    "title": f"{s['rel']}: {s['state']}" + (f" ({s['note']})" if s.get("note") else "") + (f", arrived {fmt_ts(s['arrived'])}" if s["arrived"] else ""),
                    "href": links.health("files", source=src["source_id"], day=day.isoformat(), range=scope.range)}
        rows.append({"label": day.isoformat(), "cells": cells})
    return _card(f"{src['source_id']}: every hour", CH.cell_grid(
        rows, cols, label_width=96, label="hourly arrival grid", col_every=1), DATA_AXIS)


def _volume(d: dict, links: Links, scope: HD.Scope) -> str:
    srcs = d["sources"]
    if not srcs:
        return _card("Volume per period", '<p class="empty">No source matches this filter.</p>', DATA_AXIS)
    if len(srcs) == 1:
        s = srcs[0]
        present = [sl for sl in s["slots"] if sl["arrived"] is not None]

        def lab(sl):
            if sl["day"] is None:
                return "the file"
            return sl["day"].isoformat()[5:] + (f" {sl['hour']:02d}h" if sl["hour"] is not None else "")
        rows_pts = [(lab(sl), (s["file_rows"].get(sl["ref"]) or (None,))[0]) for sl in present]
        have_rows = any(v is not None for _, v in rows_pts)
        per_day: dict = {}
        for sl in present:
            k = lab(sl)[:5] if sl["day"] is not None else "the file"
            per_day[k] = per_day.get(k, 0) + 1
        band_note = (f"the learned normal band is {fmt_int(s['band'][0])} to {fmt_int(s['band'][1])} rows per file"
                     if s["band"] else "no normal band has been learned for this source yet")
        return _card(f"Volume per period: {s['source_id']}", (
            '<div class="grid two"><div><h3>Rows per file</h3>'
            + CH.line_chart([{"name": "rows", "points": rows_pts}], band=s["band"] if have_rows else None,
                            label="rows per file", empty="No pipeline run has read these files yet: rows are recorded "
                            "when a run reads a file.", band_label="learned normal band")
            + f'<p class="chart-note">Rows as the latest run that read this source counted them; {e(band_note)}.</p></div>'
            '<div><h3>Bytes per file</h3>'
            + CH.line_chart([{"name": "bytes", "points": [(lab(sl), sl["bytes"]) for sl in present], "cls": "c-alt"}],
                            label="bytes per file", empty="No file in this range.")
            + '</div><div><h3>Files per day</h3>'
            + CH.bar_chart(list(per_day), [{"name": "files", "values": list(per_day.values()), "cls": "c-info"}],
                           label="files per day", empty="No file in this range.") + "</div></div>"), DATA_AXIS)
    rows = []
    for s in srcs:
        present = [sl for sl in s["slots"] if sl["arrived"] is not None]
        rpts = [(s["file_rows"].get(sl["ref"]) or (None,))[0] for sl in present]
        band = f"{fmt_int(s['band'][0])} to {fmt_int(s['band'][1])}" if s["band"] else Raw('<span class="muted">not learned</span>')
        rows.append([a(links.health("ingestion", **scope.params(source=s["source_id"])), s["source_id"]),
                     a(links.health("files", source=s["source_id"], range=scope.range), fmt_int(s["files"])),
                     fmt_int(s["rows"]) if s["rows"] is not None else Raw('<span class="muted">not read yet</span>'),
                     fmt_bytes(s["bytes"]), band, Raw(CH.sparkline(rpts))])
    return _card("Volume per period", table(
        ["source", "files", "rows", "bytes", "normal rows per file", "rows per file over the range"], rows, num={1, 2, 3})
        + '<p class="chart-note">Choose a source to see its rows, bytes and files per period as charts, with the learned '
          'normal band. Rows are those the latest run that read the source counted.</p>', DATA_AXIS)


def _runs_cards(d: dict, links: Links, scope: HD.Scope) -> str:
    r = d["runs"]
    rows = []
    for p in r["per_pipeline"]:
        last = p["last"]
        med = statistics.median(p["durations"]) if p["durations"] else None
        rows.append([a(links.pipeline(p["pipeline_id"]), p["pipeline_id"]),
                     a(links.health("runs", pipeline=p["pipeline_id"], range=scope.range), fmt_int(p["runs"])),
                     fmt_int(p["succeeded"]),
                     a(links.health("runs", pipeline=p["pipeline_id"], status="failed", range=scope.range), fmt_int(p["failed"]),
                       "critical" if p["failed"] else ""),
                     a(links.health("runs", pipeline=p["pipeline_id"], status="held", range=scope.range), fmt_int(p["held"]),
                       "warn" if p["held"] else ""),
                     fmt_duration(med), tag(last["status"]), fmt_utc(last["started_at"]),
                     fmt_int(last["rows_read"]), fmt_int(last["rows_written"]),
                     Raw(CH.sparkline(list(reversed(p["rows"]))))])
    body = table(["pipeline", "runs", "succeeded", "failed", "held", "median duration", "last run", "started",
                  "rows read", "rows written", "rows written per run"], rows, num={1, 2, 3, 4, 5, 8, 9},
                 empty=f"No pipeline run is recorded in {_range_text(scope)}.")
    held_rows = []
    for pid, hs in sorted(d["holds"].items()):
        for h in hs:
            held_rows.append([a(links.pipeline(pid), pid), h.get("source_id", ""), h.get("period", ""),
                              code(h.get("check_id", "")),
                              a(links.incidents(pipeline=pid, period=h.get("period", "")), h.get("incident_id", "")),
                              fmt_ts(h.get("since", ""))])
    held = table(["pipeline held", "source", "period", "because of", "incident", "since"], held_rows,
                 empty="No load is held: every pipeline loads on its schedule.")
    return (_card("Pipeline runs", body, WALL_AXIS, anchor="runs")
            + _card("Loads held now", held + '<p class="chart-note">A held run reads nothing and writes nothing; the table '
                    'keeps its last good state until the incident resolves or a person chooses “load anyway”.</p>',
                    anchor="held"))


def _loads(d: dict, links: Links) -> str:
    """Per pipeline: the load mode, the last periods processed, and how soon after arrival."""
    rows = []
    for x in d.get("loads") or []:
        mode = "incremental" if x["load_mode"] == "incremental" else "full rebuild"
        if x["load_mode"] == "incremental" and x["proof"] not in (None, "ok"):
            mode_cell = Raw(f'{e(mode)} {tag("rebuilding in full", "warn")}')
        else:
            mode_cell = mode
        if x["kind"] is None:
            what = Raw('<span class="muted">no load since loads are recorded per period; its next run records one</span>')
        elif x["kind"] == "periods":
            what = f"{', '.join(reversed(x['periods']))}" + (
                f" (+{x['periods_processed'] - len(x['periods'])} more)" if (x["periods_processed"] or 0) > len(x["periods"]) else "")
        else:
            what = f"everything ({x['reason'] or 'full rebuild'})"
        rows.append([a(links.pipeline(x["pipeline_id"]), x["pipeline_id"]), mode_cell,
                     fmt_utc(x["loaded_at"]) if x["loaded_at"] else "", what,
                     fmt_int(x["periods_skipped"]) if x["kind"] == "periods" else "",
                     fmt_duration(x["seconds_after_ready"]) if x["seconds_after_ready"] is not None else "",
                     fmt_duration(x["median_after_ready"]) if x["median_after_ready"] is not None else "",
                     f"{x['parse_misses']} / {(x['parse_misses'] or 0) + (x['parse_hits'] or 0)}"
                     if x["parse_misses"] is not None else ""])
    if not rows:
        return ""
    return _card("Loads", table(
        ["pipeline", "load mode", "last load of new files", "periods processed", "periods left as loaded",
         "loaded after arrival", "median", "files parsed / read"], rows, num={4},
        empty="No pipeline matches this filter.") + (
        '<p class="chart-note">Loaded after arrival: from the moment the newest new file was ready to be read until '
        'its rows were in the table (the last load, and the median of every load of new files on record). Incremental: '
        'a run replaces only the periods whose files are new or changed; the mode is granted by the independence test '
        '(<code>pa pipelines load-mode</code>) and proven again at every full rebuild. Files parsed: the others were '
        'unchanged and came from the parse cache.</p>'), anchor="loads")


def _not_ready(d: dict, links: Links) -> str:
    """Files that are there but not ready to be read yet: being written, or waiting for their signal."""
    rows = d.get("not_ready") or []
    if not rows:
        return ""
    tags = {"arriving": ("still arriving", "info"), "incomplete": ("incomplete", "critical")}
    return _card("Not ready to be read", table(
        ["file", "source", "state", "why", "last change"],
        [[code(r["rel"]), a(links.health("ingestion", source=r["source_id"]), r["source_id"]) if r["source_id"] else "",
          tag(*tags.get(r["state"], (r["state"], "muted"))), r["reason"], (r.get("since") or "").replace("T", " ")]
         for r in rows[:50]])
        + '<p class="chart-note">A file is read once it has stopped changing for its settle time (or its completion '
          'signal is there) and is whole. Until then nothing reads it and nothing is raised; past its lateness '
          'tolerance it is an incident.</p>', axis="wall clock")


def render_ingestion(paths: Paths, scope: HD.Scope, links: Links, now=None) -> str:
    d = HD.ingestion(paths, scope)
    t, n = d["totals"], len(d["sources"])
    if paths.data_root is None:
        statement, cls = "No data root is configured for this dashboard: arrivals cannot be shown.", "muted"
    elif not n:
        statement, cls = "No source is declared by a contract yet: nothing is expected to arrive.", "muted"
    elif d["bad"]:
        statement = (f"{len(d['bad'])} of {n} sources " + ('has' if len(d['bad']) == 1 else 'have') + f" a late, missing or incomplete file in {_range_text(scope)}.")
        cls = "critical" if t[HD.MISSING] else "warn"
    else:
        who = f"All {n} sources delivered" if n != 1 else "The source delivered"
        statement, cls = f"{who} every file that is due, on time, in {_range_text(scope)}.", "ok"
    tiles = _tiles([
        (n, "sources", None, ""),
        (fmt_int(t["files"]), "files arrived", links.health("files", **scope.params()), ""),
        (fmt_int(t[HD.LATE]), "late", links.health("files", **scope.params(state=HD.LATE)), "warn" if t[HD.LATE] else ""),
        (fmt_int(t[HD.MISSING]), "missing", links.health("files", **scope.params(state=HD.MISSING)),
         "critical" if t[HD.MISSING] else ""),
        (fmt_int(t["held"]), "loads held now", (links.health("ingestion", **scope.params()) or "") + "#held" if links.live else None,
         "warn" if t["held"] else ""),
        (fmt_int(d["runs"]["counts"]["failed"]), "runs failed", links.health("runs", **scope.params(status="failed")),
         "critical" if d["runs"]["counts"]["failed"] else "")])
    rows = []
    for s in d["sources"]:
        latest = s["latest"]
        c = s["counts"]

        def cnt(state, s=s, c=c):
            return a(links.health("files", source=s["source_id"], state=state, range=scope.range), fmt_int(c[state]),
                     STATE_TAG[state] if c[state] and state != HD.ON_TIME else "")
        rows.append([a(links.health("ingestion", **scope.params(source=s["source_id"])), s["source_id"]),
                     Raw(", ".join(a(links.pipeline(p), p) for p in s["pipelines"])),
                     s["delivery"], s["schedule"],
                     fmt_ts(s["last_arrival"]) if s["last_arrival"] else Raw('<span class="muted">no file</span>'),
                     Raw(f'{e(latest["period"])} {tag(latest["state"], STATE_TAG[latest["state"]])}'
                         + (f' {tag("held", "warn")}' if latest["held"] else "")) if latest else Raw('<span class="muted">-</span>'),
                     cnt(HD.ON_TIME), cnt(HD.LATE), cnt(HD.MISSING), cnt(HD.INCOMPLETE)])
    sources = table(["source", "read by", "delivery", "schedule", "last arrival", "latest expected period", "on time",
                     "late", "missing", "incomplete"], rows, num={6, 7, 8, 9},
                    empty="No source matches this filter.")
    one = d["sources"][0] if len(d["sources"]) == 1 else None
    body = (_not_ready(d, links) + _card("Arrival grid", _grid(d, links, scope), DATA_AXIS)
            + (_hour_grid(one, links, scope) if one and one["cadence"] == "hourly" else "")
            + _card("Sources", sources + '<p class="chart-note">Arrival is the file’s time in the data root, which is what '
                    'the freshness check judges. Late: after its due time plus the tolerance. Still arriving: the period '
                    'has begun and the file is not due yet.</p>', DATA_AXIS)
            + _loads(d, links) + _volume(d, links, scope) + _runs_cards(d, links, scope))
    return _shell("ingestion", "Ingestion", e(statement), tiles, body, links, scope, d["model"], now, cls)


# ------------------------------------------------------------------ 2. storage
def _storage_card(paths: Paths) -> str:
    """Which storage the workspace uses, its two areas, what it can and cannot do, and what the last
    `pa storage test` found: the same facts as `pa storage show`, read without the network."""
    if not paths.root:
        return ""
    try:
        from .. import workspace as W
        from ..runtime.storage import connect as CN
        d = CN.describe(W.load(paths.root))
    except Exception as ex:                                   # noqa: BLE001  (a card never fails the page)
        return _card("Storage in use", f'<p class="empty">The storage settings could not be read ({e(type(ex).__name__)}).</p>')
    f = d["facts"]
    kv = [("in use", f"{f['label']} ({f['where']})"), ("live area", d["areas"]["live"]), ("test area", d["areas"]["test"]),
          ("in the test area now", ", ".join(d["test_scopes"]) if d["test_scopes"] else "nothing: it is clean")]
    if f.get("run_record"):
        kv.append(("run record", f["run_record"]))
    if d["bigquery_unused"]:
        kv.append(("BigQuery", d["bigquery_unused"]))
    if d["key"]:
        kv.append(("key", d["key"]))
    soon = [t for t in d["tables"] if t.get("days_left") is not None]
    if soon:
        first = min(soon, key=lambda t: t["days_left"])
        kv.append(("expiry", f"{_counted(len(soon), 'table', 'expires', 'expire')}; the first is {first['table']} in {_count(round(first['days_left']), 'day')}"))
    lc = d["last_check"]
    kv.append(("last check", f"{lc['at']}: {'everything a load depends on worked' if lc['ok'] else 'something failed'}"
               if lc else "never (run pa storage test)"))
    if lc and lc.get("writers"):
        kv.append(("who else can write", CN.writers_text(lc["writers"])))
    out = '<dl class="kv">' + "".join(f"<dt>{e(k)}</dt><dd>{e(v)}</dd>" for k, v in kv) + "</dl>"
    out += _warehouse_checks(W.load(paths.root))
    notes = [("how it works", c) for c in f.get("capabilities") or []] + [("limit", x) for x in f.get("limits") or []]
    if lc:
        notes += [("limit", x) for x in lc.get("limits") or [] if x not in (f.get("limits") or [])]
        notes += [("failed", ln["text"]) for ln in lc["lines"] if not ln["ok"]]
    if notes:
        out += "<ul>" + "".join(f"<li><b>{e(k)}</b>: {e(v)}</li>" for k, v in notes) + "</ul>"
    keep = d.get("keep") or {}
    if keep.get("missing"):
        out += ('<h3>Tables that are missing</h3><ul>' + "".join(
            f"<li><b>missing</b>: {e(CN.missing_text(t, m))}</li>" for t, m in sorted(keep["missing"].items())) + "</ul>")
    if soon:
        rows = [[code(t["table"]), fmt_int(t.get("rows") or 0),
                 Raw(f'<b>{_count(round(t["days_left"]), "day")}</b> (soon)') if t["days_left"] < 7 else _count(round(t["days_left"]), "day")]
                for t in sorted(soon, key=lambda t: t["days_left"])]
        out += ("<details><summary>Time left before each table expires</summary>"
                + table(["table", "rows", "expires in"], rows, num={1})
                + '<p class="chart-note">Every load of a table moves its expiry out to the full period again. A table '
                  "that does expire is loaded again from the sources by its pipeline, and that is written below.</p></details>")
    use = CN.usage_text(d)
    if use:
        out += "<h3>What the system has used</h3><ul>" + "".join(f"<li>{e(u)}</li>" for u in use) + "</ul>"
    if d.get("log"):
        out += ("<details><summary>Storage log: tables that went missing and came back</summary>" + table(
            ["when (UTC)", "table", "what", "detail"],
            [[str(x["at"])[:19].replace("T", " "), code(x["table"] or ""), x["event"], x["detail"]] for x in d["log"]])
            + "</details>")
    out += ('<p class="chart-note">Scheduled and on-arrival loads write the live area. Everything that tries something '
            '(a new pipeline’s test run, a proposal’s proof) writes the test area; live changes only after approval. '
            'Changed from the command line: <code>pa storage show | connect | test | use</code>.</p>')
    return _card("Storage in use", out, anchor="storage-in-use")


def _warehouse_checks(ws) -> str:
    """What the warehouse checks last saw of each live table (runtime/storage/watch.py)."""
    from ..runtime.storage import watch as WC
    doc = WC.read_state(ws)
    if not doc.get("tables"):
        return ("<h3>Warehouse checks</h3><p class=\"empty\">The warehouse checks have not looked at the tables yet: "
                "they start when the service runs, and look at each table after its first load.</p>")
    conf = doc.get("settings") or WC.DEFAULTS
    rows = [[code(t), x.get("state", ""), x.get("tier", ""), fmt_ts(x.get("at")), fmt_ts(x.get("full_at")) if x.get("full_at")
             else "not yet"] for t, x in sorted(doc["tables"].items())]
    return ("<h3>Warehouse checks</h3>"
            f'<p class="sub">Every {_count(conf["every_minutes"], "minute") if conf["every_minutes"] != 1 else "minute"} each table is looked at without reading its rows '
            "(that it is there, its columns, its row count, when it last changed and whether a load of this system "
            f'did it); every {_count(conf["full_every_hours"], "hour") if conf["full_every_hours"] != 1 else "hour"}, and at once when something looks wrong, every row is '
            f"read back and compared with what the loads wrote. Last pass {fmt_ts(doc.get('at'))}: "
            f"{_count(doc.get('calls', 0), 'call')} to the warehouse, {doc.get('seconds', 0):.1f} s, no query.</p>"
            + table(["table", "what was seen", "how", "when", "last read in full"], rows))


def _cloud_bytes(paths: Paths) -> dict | None:
    """{"held": bytes of the live area per its read copies, "layers": {layer: bytes}, "where"} when the
    workspace keeps its tables in BigQuery (None for the local backend: its file is measured instead)."""
    if not paths.root:
        return None
    try:
        from .. import workspace as W
        from ..runtime.storage import connect as CN
        d = CN.describe(W.load(paths.root))
    except Exception:                                         # noqa: BLE001
        return None
    if not str(d["facts"].get("label") or "").lower().startswith("bigquery"):
        return None
    held = d.get("held") or {}
    total = sum(held.values()) or sum(t.get("bytes") or 0 for t in d.get("tables") or [])
    return {"held": total, "layers": held, "where": d["facts"].get("where") or "", "doc": d}


def _cloud_size(cloud: dict) -> str:
    rows = [[k, fmt_bytes(v)] for k, v in sorted((cloud.get("layers") or {}).items())]
    from ..runtime.storage import connect as CN
    use = CN.usage_text(cloud["doc"])
    return ((table(["layer of the live area", "stored"], rows, num={1}) if rows else "")
            + ("<ul>" + "".join(f"<li>{e(u)}</li>" for u in use) + "</ul>" if use else "")
            + '<p class="chart-note">As the live area\'s tables were last recorded. BigQuery also counts what these figures '
              "cannot see (the test area, earlier versions it keeps for time travel), so it can refuse loads for lack of "
              "free storage before this reaches the limit. No local file holds these tables.</p>")


def render_storage(paths: Paths, scope: HD.Scope, links: Links, now=None) -> str:
    st = HD.storage(paths, scope)
    model = st["model"]
    tables = st["tables"]
    total_rows = sum(t["rows"] for t in tables)
    q_now = sum(r["rows"] for r in st["quarantine_now"])
    free = st["disk"].free if st["disk"] else None
    cloud = _cloud_bytes(paths)                     # F10: a BigQuery workspace's figures, not the local file's
    if cloud is not None:
        free = None
    if cloud is not None and tables:
        statement = (f"{_counted(len(tables), 'destination table', 'holds', 'hold')} {_count(total_rows, 'row')}; the live area holds "
                     f"{fmt_bytes(cloud['held'])} in BigQuery ({cloud['where']}).")
        cls = "ok"
    elif not st["exists"]:
        statement, cls = "There is no warehouse yet: no pipeline has loaded a table.", "muted"
    elif not st["readable"]:
        statement, cls = "The warehouse is being loaded right now and could not be read; reload in a moment.", "warn"
    else:
        low = free is not None and st["bytes"] and free < 2 * st["bytes"]
        statement = (f"{_counted(len(tables), 'destination table', 'holds', 'hold')} {_count(total_rows, 'row')} in a warehouse of "
                     f"{fmt_bytes(st['bytes'])}" + (f"; {fmt_bytes(free)} are free on its volume" if free is not None else "")
                     + (", which is less than twice the warehouse (a full refresh builds the new table beside the old one)."
                        if low else "."))
        cls = "warn" if low else "ok"
    events = HD.schema_history(paths, model, st, scope)
    schema_changes = sum(ev["kind"] == "table schema" and "first recording" not in ev["what"] for ev in events)
    tiles = _tiles([(len(tables), "destination tables", None, ""), (fmt_int(total_rows), "rows", None, ""),
                    *([(fmt_bytes(cloud["held"]), "held in BigQuery (live area)", None, "")] if cloud is not None else
                      [(fmt_bytes(st["bytes"]) if st["exists"] else "-", "warehouse size", None, ""),
                       (fmt_bytes(free), "free on the volume", None, "")]),
                    (fmt_int(q_now), "rows in quarantine", (links.health("storage", **scope.params()) or "") + "#quarantine"
                     if links.live else None, "warn" if q_now else ""),
                    (fmt_int(schema_changes), "schema changes recorded", None, "")])
    rows = []
    for t in tables:
        g = st["growth"].get(t["table"], [])
        rows.append([code(t["table"]), a(links.pipeline(t["pipeline_id"]), t["pipeline_id"]), fmt_int(t["rows"]),
                     len(t["columns"]), fmt_utc(t["last"]) if t["last"] else Raw('<span class="muted">never loaded</span>'),
                     t["load_mode"], a(links.health("runs", pipeline=t["pipeline_id"], status="succeeded", range=scope.range),
                                       fmt_int(len(g))),
                     Raw(CH.sparkline([x["rows_written"] for x in g]))])
    tbl = table(["table", "pipeline", "rows", "columns", "last load", "load mode", "loads in range", "rows per load"], rows,
                num={2, 3, 6}, empty="No destination table matches this filter, or none has been loaded yet.")
    extra = ""
    if st["unowned"]:
        extra += ("<h3>Tables no contract declares</h3>" + table(
            ["table", "rows", "columns"], [[code(t["table"]), fmt_int(t["rows"]), len(t["columns"])] for t in st["unowned"]],
            num={1, 2}))
    if st["platform"]:
        extra += ("<details><summary>Run metadata tables kept by the platform</summary>" + table(
            ["table", "rows", "columns"], [[code(t["table"]), fmt_int(t["rows"]), len(t["columns"])] for t in st["platform"]],
            num={1, 2}) + "</details>")
    size_note = ("" if cloud is not None else
                 '<p class="chart-note">Size on disk per table is not obtainable: this SQLite build has no page statistics '
                 '(dbstat), and a table’s pages cannot be measured without it. The warehouse file as a whole is measured '
                 'below.</p>')
    # growth: the largest tables as small charts
    charts = []
    for t in sorted(tables, key=lambda t: -t["rows"])[:6 if not scope.pipeline else 12]:
        g = st["growth"].get(t["table"], [])
        if not g:
            continue
        charts.append(f'<div><h3>{e(t["table"])}</h3>' + CH.line_chart(
            [{"name": "rows", "points": [(fmt_utc(x["started_at"])[5:16], x["rows_written"]) for x in g]}],
            width=540, height=150, label=f"rows of {t['table']} per load") + "</div>")
    growth = (f'<div class="grid two">{"".join(charts)}</div>' if charts else
              f'<p class="empty">No successful load is recorded in {e(_range_text(scope))}.</p>')
    growth += ('<p class="chart-note">One point per successful load: the rows in the table after it. A full rebuild writes '
               'the whole table and an incremental load replaces only the periods that changed; either way the line '
               'follows the size of the source history.</p>')
    schema = "".join(
        f'<details><summary><code>{e(t["table"])}</code> <span class="muted">{_count(len(t["columns"]), "column")}</span></summary>'
        + table(["column", "type"], [[c, typ or Raw('<span class="muted">none declared</span>')] for c, typ in t["columns"]])
        + "</details>" for t in tables) or '<p class="empty">No destination table to describe.</p>'
    hist = table(["pipeline", "when", "kind", "what"],
                 [[a(links.pipeline(ev["pipeline_id"]), ev["pipeline_id"]),
                   (fmt_utc(ev["at"]) if "T" in str(ev["at"]) and str(ev["at"]).endswith("+00:00") else fmt_ts(ev["at"]))
                   or Raw('<span class="muted">order of the log</span>'),
                   ev["kind"], Raw(e(ev["what"]) + (f' ({a(links.proposals("APPLIED"), ev["proposal_id"])})'
                                                    if ev.get("proposal_id") else ""))] for ev in events],
                 empty="No contract version, change-log entry or applied proposal is recorded for these pipelines.")
    rec_note = ('<p class="chart-note">Recorded from now on: every successful load notes the table’s columns and types '
                '(<code>_pa_table_states</code>), so a change of the table itself appears here from the first load after '
                'this was added. Earlier changes are known only through contract versions, change logs and applied '
                'proposals.</p>')
    qn = table(["pipeline", "rule", "kind", "source", "rows set aside now", "since"],
               [[a(links.pipeline(r["pipeline_id"]), r["pipeline_id"]), code(r["rule_id"]), r["rule"], r["source_id"],
                 a(links.health("quarantine", pipeline=r["pipeline_id"], rule=r["rule_id"]), fmt_int(r["rows"])),
                 fmt_utc(r["at"])] for r in st["quarantine_now"]], num={4},
               empty="No row is in quarantine: every pipeline loaded everything it read.")
    series: dict = {}
    for r in st["quarantine_runs"]:
        series.setdefault(f"{r['pipeline_id']} / {r['rule_id']}", []).append((fmt_utc(r["started_at"])[5:16], r["rows"]))
    qchart = CH.line_chart([{"name": k, "points": v} for k, v in sorted(series.items())][:6], label="rows set aside per run",
                           empty=f"No run set a row aside in {_range_text(scope)}.")
    sizes = [(fmt_utc(s["recorded_at"])[5:16], s["warehouse_bytes"] / 1e6) for s in st["states"] if s["warehouse_bytes"]]
    size_chart = CH.line_chart([{"name": "warehouse", "points": sizes, "cls": "c-alt"}], unit=" MB", label="warehouse size",
                               empty="No load has run since the size started being recorded: the first point appears "
                                     "with the next successful load.")
    disk = st["disk"]
    size_body = ('<div class="grid two"><div><dl class="kv">'
                 f'<dt>warehouse file</dt><dd>{e(fmt_bytes(st["bytes"]) if st["exists"] else "none")}</dd>'
                 + (f'<dt>volume</dt><dd>{e(fmt_bytes(disk.total))} in all, {e(fmt_bytes(disk.used))} used, '
                    f'<b>{e(fmt_bytes(disk.free))} free</b></dd>' if disk else "<dt>volume</dt><dd>not readable</dd>")
                 + f'</dl></div><div><h3>Warehouse size after each load{_axis(WALL_AXIS)}</h3>{size_chart}</div></div>')
    body = (_storage_card(paths)
            + _card("Destination tables", tbl + size_note + extra)
            + _card("Growth: rows per table across loads", growth, WALL_AXIS)
            + _card("Schema", "<h3>Columns and types now</h3>" + schema + "<h3>History</h3>" + hist + rec_note)
            + _card("Quarantine", "<h3>Set aside now</h3>" + qn + f"<h3>Rows set aside per run{_axis(WALL_AXIS)}</h3>" + qchart,
                    anchor="quarantine")
            + (_card("Size in BigQuery", _cloud_size(cloud)) if cloud is not None else
               _card("Warehouse size and disk space", size_body)))
    return _shell("storage", "Storage", e(statement), tiles, body, links, scope, model, now, cls)


# ------------------------------------------------------------------ 3. quality
def render_quality(paths: Paths, scope: HD.Scope, links: Links, now=None) -> str:
    d = HD.quality(paths, scope)
    model, ck = d["model"], d["checks"]
    active = d["active"]
    crit = sum(i["severity"] == "critical" for i in active)
    waiting = sum(x["status"] == "READY_FOR_APPROVAL" for x in d["audit"])
    rate = ck["rate"]
    if not d["incidents"] and rate is None:
        statement, cls = "Nothing has been checked yet: no pipeline run and no detection pass is recorded.", "muted"
    else:
        parts = [("1 incident is open" if len(active) == 1 else f"{len(active)} incidents are open") + (f", {crit} of them critical" if crit else "")
                 if active else "No incident is open"]
        parts.append(f"{rate:.1f}% of {fmt_int(ck['total'])} validation checks passed in {_range_text(scope)}"
                     if rate is not None else f"no validation check ran in {_range_text(scope)}")
        statement = "; ".join(parts) + "."
        cls = "critical" if crit else "warn" if active or (rate is not None and rate < 100) else "ok"

    def inc(**f):
        return links.health("incidents", **scope.params(**f))
    tiles = _tiles([
        (len(active), "incidents open", inc(state="open"), "warn" if active else ""),
        (crit, "critical open", inc(state="open", severity="critical"), "critical" if crit else ""),
        (len(d["in_range"]), "opened in range", inc(when="opened"), ""),
        (len(d["resolved"]), "resolved in range", inc(when="resolved"), ""),
        (f"{rate:.1f}%" if rate is not None else "-", "checks passed", links.health("checks", **scope.params()),
         "ok" if rate == 100 else "warn" if rate is not None else ""),
        (waiting, "proposals to approve", links.proposals("READY_FOR_APPROVAL"), "warn" if waiting else "")])
    # checks
    rows = []
    for p in ck["per_pipeline"]:
        pr = 100.0 * (p["total"] - p["failed"]) / p["total"] if p["total"] else None
        rows.append([a(links.pipeline(p["pipeline_id"]), p["pipeline_id"]),
                     a(links.health("runs", pipeline=p["pipeline_id"], range=scope.range), fmt_int(p["runs"])),
                     a(links.health("checks", pipeline=p["pipeline_id"], range=scope.range), fmt_int(p["total"])),
                     a(links.health("checks", pipeline=p["pipeline_id"], failed="1", range=scope.range), fmt_int(p["failed"]),
                       "critical" if p["failed"] else ""),
                     f"{pr:.1f}%" if pr is not None else "-", Raw(CH.sparkline([r for _, r in p["rates"]], cls="c-ok"))])
    per_day: dict = {}
    for r in ck["runs"]:
        day = fmt_utc(r["started_at"])[:10]
        x = per_day.setdefault(day, [0, 0])
        x[0] += r["checks_total"] or 0
        x[1] += r["checks_failed"] or 0
    rate_chart = CH.line_chart(
        [{"name": "passed", "points": [(k[5:], 100.0 * (v[0] - v[1]) / v[0]) for k, v in sorted(per_day.items()) if v[0]],
          "cls": "c-ok"}], unit="%", label="share of checks passed per day",
        empty=f"No validation check ran in {_range_text(scope)}.")
    failing = table(["pipeline", "check", "type", "runs", "failed", "last failed", "most failing rows"],
                    [[a(links.pipeline(c["pipeline_id"]), c["pipeline_id"]), code(c["check_id"]), c["check_type"] or "",
                      fmt_int(c["runs"]),
                      a(links.health("checks", pipeline=c["pipeline_id"], check=c["check_id"], failed="1", range=scope.range),
                        fmt_int(c["runs"] - (c["passed"] or 0)), "critical"),
                      fmt_utc(c["last_failed"]), fmt_int(c["worst_rows"])] for c in ck["failing"][:100]],
                    num={3, 4, 6}, empty=f"No validation check failed in {_range_text(scope)}.")
    checks_card = _card("Check results", (
        '<div class="grid two"><div><h3>Per pipeline</h3>'
        + table(["pipeline", "runs", "checks run", "failed", "pass rate", "pass rate per run"], rows, num={1, 2, 3, 4},
                empty=f"No run with validation checks in {_range_text(scope)}.")
        + f'</div><div><h3>Share of checks passed per day</h3>{rate_chart}</div></div>'
        + "<h3>Checks that failed</h3>" + failing), WALL_AXIS)
    # incidents
    ages = list(d["ages"])
    sev_rows = []
    for sev in ("critical", "warn", "info"):
        x = d["by_sev_age"].get(sev)
        if x:
            sev_rows.append([Raw(f'<span class="{status_class(sev)}">{e(sev)}</span>')] + [
                a(inc(state="open", severity=sev, age=k), fmt_int(x[k])) for k in ages]
                + [a(inc(state="open", severity=sev), fmt_int(sum(x.values())))])
    open_tbl = table(["severity"] + ages + ["all"], sev_rows, num={1, 2, 3, 4}, empty="No incident is open.")
    day_keys = [k for k, _ in d["days"]]
    per_day_chart = CH.bar_chart(
        [k[5:] for k in day_keys],
        [{"name": "opened", "values": [v[0] for _, v in d["days"]], "cls": "c-warn"},
         {"name": "resolved", "values": [v[1] for _, v in d["days"]], "cls": "c-ok"}],
        label="incidents opened and resolved per day", hrefs={k[5:]: inc(day=k) for k in day_keys} if links.live else None,
        empty=f"No incident was opened or resolved in {_range_text(scope)}.")
    fam = table(["check family", "opened in range", "still open"],
                [[a(inc(family=k, when="opened"), k), fmt_int(v["total"]),
                  a(inc(family=k, state="open"), fmt_int(v["open"]), "warn" if v["open"] else "")]
                 for k, v in d["family"].items()], num={1, 2}, empty=f"No incident in {_range_text(scope)}.")
    out_rows = [[k, a(inc(outcome=k, when="opened"), fmt_int(v))] for k, v in d["outcomes"].items() if v]
    outcomes = table(["how it ended", "incidents"], out_rows, num={1}, empty=f"No incident in {_range_text(scope)}.")

    def stats(vals):
        if not vals:
            return "-", "-", 0
        return fmt_duration(HD.percentile(vals, 0.5)), fmt_duration(HD.percentile(vals, 0.9)), len(vals)
    ttr = stats(d["ttr"])
    if scope.replay:
        ttd_row = ["time to detect", Raw('<span class="muted">not shown under a replayed clock: files carry their original '
                                         'arrival times, so the difference to the detection time means nothing</span>'), "", ""]
    elif d["ttd"] is None:
        ttd_row = ["time to detect", Raw('<span class="muted">no data root: file arrival times are unknown</span>'), "", ""]
    else:
        s = stats(d["ttd"])
        ttd_row = ["time to detect (file arrival to incident)", s[0], s[1], fmt_int(s[2])]
    times = table(["", "median", "90th percentile", "incidents"],
                  [ttd_row, ["time to resolve (incident raised to resolved)", ttr[0], ttr[1], fmt_int(ttr[2])]], num={3})
    incidents_card = _card("Incidents", (
        '<div class="grid two"><div><h3>Open now, by severity and age</h3>' + open_tbl
        + "<h3>By check family</h3>" + fam + "</div><div>"
        + "<h3>Opened and resolved per day</h3>" + per_day_chart + "<h3>How each ended</h3>" + outcomes
        + (f'<p><a href="{e(links.handled())}">What the system handled without a person, with the reason for each '
           '&rarr;</a></p>')
        + "</div></div><h3>Time to detect and to resolve</h3>" + times), WALL_AXIS)
    # healing
    by_status: dict = {}
    by_decision: dict = {}
    for x in d["audit"]:
        by_status[x["status"]] = by_status.get(x["status"], 0) + 1
        by_decision[x["decision"]] = by_decision.get(x["decision"], 0) + 1
    approved, rejected = by_status.get("APPLIED", 0), by_status.get("REJECTED", 0)
    healing = (
        '<div class="grid two"><div><h3>Proposals by outcome</h3>'
        + table(["outcome", "proposals"], [[a(links.proposals(k), tag(k)), fmt_int(v)] for k, v in sorted(by_status.items())],
                num={1}, empty="No healing proposal has been made.")
        + "</div><div><h3>By the agent’s decision</h3>"
        + table(["decision", "proposals"], [[k, fmt_int(v)] for k, v in sorted(by_decision.items())], num={1},
                empty="No healing proposal has been made.")
        + f'<p><span class="stat"><b>{approved}</b> approved by a person</span><span class="stat"><b>{rejected}</b> rejected'
          f'</span><span class="stat"><b>{len(d["redefined"])}</b> proposals redefined a check</span></p></div></div>'
        + ("<h3>Check definitions a proposal changed</h3>" + table(
            ["proposal", "checks redefined"], [[code(pid), ", ".join(str(c) for c in checks)] for pid, checks in d["redefined"]])
           if d["redefined"] else ""))
    # coverage
    fams: list = []
    by_source: dict = {}
    for sid, fam_, state, why in d["coverage"]:
        if fam_ not in fams:
            fams.append(fam_)
        by_source.setdefault(sid, {})[fam_] = {"cls": COVERAGE_CLASS.get(state, "c-muted"), "title": f"{sid} / {fam_}: {state}. {why}"}
    counts = {k: sum(1 for r in d["coverage"] if r[2] == k) for k in COVERAGE_CLASS}
    coverage = (CH.cell_grid([{"label": sid, "cells": cells, "href": links.health("quality", **scope.params(source=sid))}
                              for sid, cells in sorted(by_source.items())], fams, cell=20, gap=3, col_every=1,
                             label="check coverage", empty="No source is declared by a contract yet.")
                + (CH.legend([(c, f"{k} ({counts[k]})") for k, c in COVERAGE_CLASS.items()])
                   + '<p class="chart-note">Hover a cell for the reason. Warming up: the check needs more history before '
                     'it can judge.</p>' if by_source else ""))
    body = (checks_card + incidents_card + _card("Healing", healing) + _card("Coverage: check families per source", coverage))
    return _shell("quality", "Quality", e(statement), tiles, body, links, scope, model, now, cls)


# ------------------------------------------------------------------ 4. querying
def _cell(text: str) -> str:
    """One result cell; a long value is clipped by the page and readable in full on hover."""
    return f'<td title="{e(text)}">{e(text)}</td>' if len(text) > 40 else f"<td>{e(text)}</td>"


def result_html(res: Q.Result) -> str:
    if res is None:
        return ""
    line = (f'<p class="chart-note">{_count(len(res.rows), "row")} in {res.duration_ms:,.0f} ms'
            + (f' &middot; read {", ".join(f"<code>{e(t)}</code>" for t in res.tables)}' if res.tables else "") + "</p>")
    if not res.ok:
        cls = "warn" if res.status == Q.CUT_TIME else "err"
        return f'<div class="card notice {cls}"><b>{e(res.status)}</b>: {e(res.message)}</div>' + line
    note = f'<div class="card notice warn">{e(res.message)}</div>' if res.cut_off else ""
    if not res.columns:
        return note + line
    th = "".join(f"<th>{e(str(c))}</th>" for c in res.columns)
    body = "".join("<tr>" + "".join(_cell(Q.cell_text(v)) for v in r) + "</tr>" for r in res.rows)
    tbl = (f'<div class="wrap"><table class="result"><tr>{th}</tr>{body}</table></div>' if res.rows
           else '<p class="empty">The query returned no rows.</p>')
    return note + line + tbl


def render_querying(paths: Paths, scope: HD.Scope, links: Links, now=None, sql: str = "", result: Q.Result | None = None,
                    table_name: str = "") -> str:
    model = HD.load_model(paths)
    tables = HD.browser(paths)
    own = [t for t in tables if not t["metadata"]]
    log = Q.load_log(paths.query_log_db, since=scope.wall_from())
    t = log["totals"]
    exists = bool(tables)
    if not exists:
        statement, cls = "There is no warehouse to query yet: no pipeline has loaded a table.", "muted"
    else:
        statement = (f"{_count(len(own), 'table')} can be queried read-only. "
                     + (f"{t['queries']} queries were run from this page in {_range_text(scope)}: {t['refused']} refused, "
                        f"{t['cut_off']} cut off, {t['failed']} failed." if t["queries"] else
                        f"No query has been run from this page in {_range_text(scope)}."))
        cls = "ok"
    tiles = _tiles([(len(own), "tables", None, ""), (fmt_int(sum(x["rows"] for x in own)), "rows", None, ""),
                    (fmt_int(t["queries"]), "queries run", (links.health("querying") or "") + "#log" if links.live else None, ""),
                    (fmt_int(t["refused"]), "refused", None, "warn" if t["refused"] else ""),
                    (fmt_int(t["cut_off"]), "cut off", None, "warn" if t["cut_off"] else ""),
                    (f"{t['median_ms']:,.0f} ms" if t["median_ms"] is not None else "-", "median duration", None, "")])
    # browser
    names = {x["table"] for x in tables}
    rows = [[a(links.health("querying", table=x["table"]), x["table"]), fmt_int(x["rows"]), len(x["columns"]),
             ", ".join(c for c, _ in x["columns"][:8]) + (" …" if len(x["columns"]) > 8 else "")] for x in own]
    browser = table(["table", "rows", "columns", "first columns"], rows, num={1, 2},
                    empty="No destination table has been loaded yet.")
    meta = [x for x in tables if x["metadata"]]
    if meta:
        browser += ("<details><summary>Run metadata tables kept by the platform (also queryable)</summary>" + table(
            ["table", "rows", "columns"], [[a(links.health("querying", table=x["table"]), x["table"]), fmt_int(x["rows"]),
                                            ", ".join(c for c, _ in x["columns"])] for x in meta], num={1}) + "</details>")
    detail = ""
    if table_name and table_name in names:
        x = next(x for x in tables if x["table"] == table_name)
        sample = Q.run(paths.warehouse, f"SELECT * FROM {HD.quote_ident(table_name)} LIMIT 20", row_limit=20)
        detail = _card(f"Table {table_name}", (
            f'<p>{_count(x["rows"] or 0, "row")}, {_count(len(x["columns"]), "column")}. '
            + (f'<a href="{e(links.health("querying", sql=f"SELECT * FROM {HD.quote_ident(table_name)} LIMIT 100") or "")}">'
               'Put a query for it in the box</a>.' if links.live else "") + "</p>"
            '<details><summary>Columns and types</summary>'
            + table(["column", "type"], [[c, typ or Raw('<span class="muted">none declared</span>')] for c, typ in x["columns"]])
            + "</details><h3>First 20 rows</h3>" + result_html(sample)), anchor="table")
    elif table_name:
        detail = f'<section class="card notice warn">No table “{e(table_name)}” in the warehouse.</section>'
    # query box
    if links.live:
        examples = "".join(f'<a class="chip" href="{e(links.health("querying", sql=q))}#query">{e(label)}</a>'
                           for label, q in HD.example_queries(tables))
        box = (f'<form method="post" action="/health/query"><textarea class="sql" name="sql" spellcheck="false" '
               f'placeholder="SELECT ... FROM ... LIMIT 100" required>{e(sql)}</textarea>'
               '<div class="actions" style="border-top:0;margin-top:8px;padding-top:0">'
               '<button class="primary" type="submit" name="output" value="page">Run query</button>'
               '<button class="secondary" type="submit" name="output" value="csv">Download as CSV</button></div></form>'
               + (f'<div class="chips" style="margin-top:12px"><span class="muted">Examples from this workspace’s tables:'
                  f'</span>{examples}</div>' if examples else "")
               + f'<p class="chart-note">One read-only statement against the warehouse and nothing else. The connection '
                 f'itself refuses every write, a second statement, attaching another database and every pragma; the page '
                 f'shows at most {Q.ROW_LIMIT:,} rows (a CSV download {Q.CSV_ROW_LIMIT:,}) and a query is stopped after '
                 f'{Q.TIME_LIMIT_S:g} s. Every query is logged below.</p>')
        if result is not None:
            box += "<h3>Result</h3>" + result_html(result)
    else:
        box = '<p class="empty">The query box needs the live server (<code>pa up</code>).</p>'
    # monitoring
    def qrow(r):
        return [fmt_ts(r["at"]), r["actor"] or Raw('<span class="muted">unknown</span>'),
                tag(r["status"], "ok" if r["status"] == Q.OK else "warn" if r["status"] in (Q.CUT_ROWS, Q.CUT_TIME) else "critical"),
                f"{r['duration_ms']:,.0f} ms", fmt_int(r["rows"]), ", ".join(r["tables"]), r["output"],
                Raw(f'<code title="{e(r["message"])}">{e(r["sql"][:160])}{"…" if len(r["sql"]) > 160 else ""}</code>')]
    heads = ["when", "who", "outcome", "duration", "rows", "tables read", "as", "statement"]
    days = log["by_day"]
    mon = ('<div class="grid two"><div><h3>Queries per day</h3>'
           + CH.bar_chart([d[0][5:] for d in days], [{"name": "answered", "values": [d[1] for d in days], "cls": "c-ok"},
                                                     {"name": "refused, failed or timed out", "values": [d[2] for d in days],
                                                      "cls": "c-critical"}],
                          label="queries per day", empty=f"No query in {_range_text(scope)}.")
           + "</div><div><h3>Most-read tables</h3>"
           + table(["table", "queries"], [[code(k), fmt_int(v)] for k, v in log["tables"][:10]], num={1},
                   empty="No table has been read from this page yet.") + "</div></div>"
           + "<h3>Slowest queries</h3>" + table(heads, [qrow(r) for r in log["slowest"]], num={3, 4},
                                                empty="No query has been run yet.")
           + "<h3>Query log, newest first</h3>" + table(heads, [qrow(r) for r in log["rows"][:100]], num={3, 4},
                                                         empty=f"No query was run from this page in {_range_text(scope)}."))
    body = (_card("Tables", browser) + detail + _card("Query", box, anchor="query")
            + _card("Query monitoring", mon, WALL_AXIS, anchor="log"))
    return _shell("querying", "Querying", e(statement), tiles, body, links, scope, model, now, cls)


# ------------------------------------------------------------------ the rows behind the numbers
def _rows_page(title: str, sub: str, body: str, links: Links, scope: HD.Scope, back: str, now) -> str:
    head = (heading(title, sub) + _subnav(back, links, scope)
            + f'<p><a href="{e(links.health(back, **scope.params()) or "")}">&larr; back to {e(TITLES[back])}</a></p>')
    return page(title, "health", head + f'<section class="card">{_clock_note(scope)}{body}</section>', links, now)


def render_files(paths: Paths, scope: HD.Scope, links: Links, q: dict, now=None) -> str:
    d = HD.ingestion(paths, scope)
    state, day = q.get("state", ""), q.get("day", "")
    rows = []
    for s in d["sources"]:
        for sl in s["slots"]:
            if state and sl["state"] != state:
                continue
            if day and (sl["day"] is None or sl["day"].isoformat() != day):
                continue
            n = (s["file_rows"].get(sl["ref"]) or (None,))[0]
            rows.append((sl["day"] or dt.date.min, sl["hour"] or 0, [
                s["source_id"], sl["period"], code(sl["rel"]), tag(sl["state"], STATE_TAG[sl["state"]]),
                fmt_ts(sl["due"]) if sl["due"] else "", fmt_ts(sl["arrived"]) if sl["arrived"] else "",
                fmt_bytes(sl["bytes"]), fmt_int(n),
                Raw(" ".join(str(a(links.incidents(source=s["source_id"], period=sl["period"]), c)) for c in sl["why"])
                    + (f' <span class="muted">{e(sl["note"])}</span>' if sl.get("note") else ""))
                + (Raw(" " + tag("held", "warn")) if sl["held"] else "")]))
    rows.sort(key=lambda r: (r[0], r[1]), reverse=True)
    what = " ".join(x for x in (state, f"on {day}" if day else "", f"of {scope.source}" if scope.source else "") if x)
    body = (f'<p>{_count(len(rows), "file")} {e(what)} expected in {e(_range_text(scope))}'
            + (", first 1,000 shown" if len(rows) > 1000 else "") + ".</p>"
            + table(["source", "period", "file", "state", "due", "arrived", "bytes", "rows", "open incidents"],
                    [r[2] for r in rows[:1000]], num={6, 7}, empty="No expected file matches."))
    return _rows_page("Files", f"The files behind a number on the Ingestion page ({DATA_AXIS}).", body, links, scope,
                      "ingestion", now)


def render_runs(paths: Paths, scope: HD.Scope, links: Links, q: dict, now=None) -> str:
    r = HD.runs(paths, scope, status=q.get("status", ""))
    rows = [[a(links.pipeline(x["pipeline_id"]), x["pipeline_id"]), tag(x["status"]), fmt_utc(x["started_at"]),
             fmt_duration(x["seconds"]), x["origin"] or "", x["contract_version"] if x["contract_version"] is not None else "",
             fmt_int(x["rows_read"]), fmt_int(x["rows_written"]),
             f"{(x['checks_total'] or 0) - (x['checks_failed'] or 0)}/{x['checks_total']}" if x["checks_total"] is not None else "",
             Raw(f'<code>{e(x["run_id"])}</code>' + (f'<br><span class="muted">{e(str(x["error"])[:300])}</span>' if x["error"] else ""))]
            for x in r["rows"]]
    body = (f'<p>{_count(int(r["total"] or 0), "run")}' + (f' with state {e(q["status"])}' if q.get("status") else "")
            + f' in {e(_range_text(scope))}' + (f", newest {len(rows)} shown" if r["total"] > len(rows) else "") + ".</p>"
            + table(["pipeline", "state", "started", "duration", "origin", "contract", "rows read", "rows written",
                     "checks passed", "run"], rows, num={6, 7}, empty="No run matches."))
    return _rows_page("Pipeline runs", f"The runs behind a number on a Health page ({WALL_AXIS}).", body, links, scope,
                      "ingestion", now)


def render_incident_rows(paths: Paths, scope: HD.Scope, links: Links, q: dict, now=None) -> str:
    d = HD.quality(paths, scope)
    decisions = {x["proposal_id"]: x["decision"] for x in d["audit"]}
    when = q.get("when", "")
    pool = d["in_range"] if when == "opened" else d["resolved"] if when == "resolved" else d["incidents"]
    rows = []
    for i in pool:
        if q.get("state") == "open" and i["status"] == "resolved":
            continue
        if q.get("severity") and i["severity"] != q["severity"]:
            continue
        if q.get("family") and i["check_family"] != q["family"]:
            continue
        if q.get("outcome") and HD.outcome_of(i, decisions) != q["outcome"]:
            continue
        if q.get("day") and q["day"] not in (str(i["detected_at"])[:10], str(i["resolved_at"] or "")[:10]):
            continue
        if q.get("age"):
            age = (HD._seconds(i["detected_at"], scope.wall_now.isoformat()) or 0) / 86400
            if ("under 1 day" if age < 1 else "1 to 7 days" if age <= 7 else "over 7 days") != q["age"]:
                continue
        rows.append(i)
    rows.sort(key=lambda i: str(i["detected_at"]), reverse=True)
    what = ", ".join(f"{k}: {v}" for k, v in q.items() if v and k in ("state", "severity", "family", "outcome", "day", "age", "when"))
    body = (f'<p>{_count(len(rows), "incident")}' + (f" ({e(what)})" if what else "")
            + (", newest 500 shown" if len(rows) > 500 else "") + ".</p>"
            + table(["source period", "severity", "state", "how it ended", "pipeline", "source", "check", "detected", "resolved", "id"],
                    [[i["period"], Raw(f'<span class="{status_class(i["severity"])}">{e(i["severity"])}</span>'), tag(i["status"]),
                      HD.outcome_of(i, decisions), a(links.pipeline(i["pipeline_id"]), i["pipeline_id"]), i["source_id"],
                      code(i["check_id"]), fmt_ts(i["detected_at"]), fmt_ts(i["resolved_at"]) if i["resolved_at"] else "",
                      a(links.incidents(pipeline=i["pipeline_id"], period=i["period"]), i["incident_id"])] for i in rows[:500]],
                    empty="No incident matches."))
    return _rows_page("Incidents", f"The incidents behind a number on the Quality page ({WALL_AXIS}; the period column is the source period).",
                      body, links, scope, "quality", now)


def render_check_rows(paths: Paths, scope: HD.Scope, links: Links, q: dict, now=None) -> str:
    rows = HD.check_rows(paths, scope.pipeline, q.get("check", ""), bool(q.get("failed")))
    since = scope.wall_from_utc()
    rows = [r for r in rows if not since or str(r["started_at"]) >= since]
    body = (f"<p>{_count(len(rows), 'check result')}, newest first" + (", failed only" if q.get("failed") else "")
            + (f', check <code>{e(q["check"])}</code>' if q.get("check") else "") + " (at most 300).</p>"
            + table(["pipeline", "run started", "check", "type", "result", "rows checked", "failing rows", "message"],
                    [[a(links.pipeline(r["pipeline_id"]), r["pipeline_id"]), fmt_utc(r["started_at"]), code(r["check_id"]),
                      r["check_type"] or "", tag("pass" if r["passed"] else "fail"), fmt_int(r["rows_checked"]),
                      fmt_int(r["failing_rows"]), r["message"] or ""] for r in rows], num={5, 6},
                    empty="No check result matches."))
    return _rows_page("Check results", f"The validation checks behind a number on the Quality page ({WALL_AXIS}).", body,
                      links, scope, "quality", now)


def render_quarantine_rows(paths: Paths, scope: HD.Scope, links: Links, q: dict, now=None) -> str:
    rows = HD.quarantine_rows(paths, scope.pipeline, q.get("rule", "")) if scope.pipeline else []

    def original(text):
        try:
            v = json.loads(text)
            text = ", ".join(f"{k}={v[k]!r}" for k in v) if isinstance(v, dict) else str(text)
        except (TypeError, ValueError):
            pass
        return Raw(f"<code>{e(str(text)[:400])}</code>")
    body = (f"<p>{_count(len(rows), 'row')} set aside for <b>{e(scope.pipeline or 'no pipeline chosen')}</b>"
            + (f', rule <code>{e(q["rule"])}</code>' if q.get("rule") else "") + " (at most 200 shown). "
            "They are kept with their original values and are not in the table.</p>"
            + table(["rule", "reason", "file", "period", "row", "original values", "set aside"],
                    [[code(r["rule_id"]), r["reason"], code(r["source_file"]), r["period"] or "", r["row"],
                      original(r["original"]), fmt_utc(r["quarantined_at"])] for r in rows], num={4},
                    empty="No row is in quarantine for this pipeline and rule."))
    return _rows_page("Quarantined rows", "The rows behind a number on the Storage page.", body, links, scope, "storage", now)


# ------------------------------------------------------------------ dispatcher
def _plain(query: dict) -> dict:
    return {k: str((v[0] if v else "") if isinstance(v, list) else (v or "")).strip() for k, v in (query or {}).items()}


def route_health(paths: Paths, path: str, query: dict | None = None, live: bool = True, now=None,
                 result: Q.Result | None = None, sql: str | None = None) -> tuple[int, str] | None:
    """(status, html) for a /health path, None when the path is not one."""
    path = path.rstrip("/") or "/"
    if path != "/health" and not path.startswith("/health/"):
        return None
    sub = path[len("/health/"):] if path != "/health" else "ingestion"
    q = _plain(query or {})
    scope = HD.scope_of(paths, query or {}, now)
    links = Links(live, set(HD.load_model(paths).pipelines))
    if sub == "ingestion":
        return 200, render_ingestion(paths, scope, links, now)
    if sub == "storage":
        return 200, render_storage(paths, scope, links, now)
    if sub == "quality":
        return 200, render_quality(paths, scope, links, now)
    if sub == "querying":
        return 200, render_querying(paths, scope, links, now, sql if sql is not None else q.get("sql", ""), result,
                                    q.get("table", ""))
    if live and sub in ROW_LISTS:
        fn = {"files": render_files, "runs": render_runs, "incidents": render_incident_rows,
              "checks": render_check_rows, "quarantine": render_quarantine_rows}[sub]
        return 200, fn(paths, scope, links, q, now)
    return None
