"""Data (D6): a list of the tables a person uses (tab Tables) and of what comes in (tab Sources),
with search and filters that fetch only the list, 10 rows and "Load more", and "How tables
relate". A page per table and per source: its name and meaning, its state, three figures, and
sections that open: Overview (a small flow), Columns (with a search), Recent changes (newest 3).

The cleaned layer is shown in the engineer view only (D6). What depends on what is the dbt
project's own record (dashboard/layers.py reads it); a pipeline that is not a dbt one is built
straight from its sources.
"""
from __future__ import annotations

import re
from html import escape as e
from pathlib import Path
from urllib.parse import quote

from ... import names as N
from ... import plain as P
from . import home as H
from . import kit as K
from . import model as M
from . import relmap as RM
from . import words as W

CHANGES_SHOWN = 3
COLUMNS_SHOWN = 10


# ------------------------------------------------------------------ small parts
def used_by(w: M.World, table: str) -> str:
    """Which dashboards read this table (brief X3): known from their definitions, live or waiting."""
    from ...dashboards import definition as DD
    ds = DD.using(w.root, table) if w.root is not None else []
    if not ds:
        return "No dashboard reads it yet."
    links = ", ".join(f'<a href="/dashboards/{quote(d["id"])}">{e(d.get("title") or d["id"])}</a>'
                      + ("" if d.get("status") == "live" else " (a draft)") for d in ds)
    return f"Read by {'the dashboard' if len(ds) == 1 else 'the dashboards'} {links}."


def tone_of(state: str) -> str:
    return {"good": "ok", "warn": "warn", "quiet": "mut"}[W.tone(state)]


def table_state(w: M.World, t: dict) -> tuple[str, str]:
    """(words, tone) of a ready-to-use table, as a person reads it."""
    if w.needs_for(pid=t["pipeline_id"]):
        return "Waiting for you", "warn"
    return {W.FRESH: ("Up to date", "ok"), W.ON_HOLD: ("On hold", "warn"), W.BEHIND: ("Behind", "warn"),
            W.NOT_LOADED: ("Not loaded yet", "mut"), W.BUILDING: ("Being built", "mut"), W.LOADING: ("Loading new files", "mut")}.get(t["state"], (t["state"].capitalize(), "warn"))


def source_chip(w: M.World, sid: str) -> str:
    s = w.source(sid) or {"name": w.source_name(sid), "state": W.AVAILABLE}
    tone = tone_of(s["state"])
    return K.chip(s["name"] if tone == "ok" else f'{s["name"]} · {s["state"]}', tone, dot=True)


def table_chip(w: M.World, t: dict) -> str:
    words, tone = table_state(w, t)
    return K.chip(t["name"] if tone == "ok" else f'{t["name"]} · {words.lower()}', tone, dot=True)


def table_row(w: M.World, t: dict) -> str:
    words, tone = table_state(w, t)
    rows = "not loaded yet" if t["rows"] is None else W.count(t["rows"], "row")
    sub = rows + (f" · {t['why']}" if t["why"] else f" · new rows {W.ago(t['loaded_at'], w.now)}" if t["loaded_at"] else "")
    chips = " ".join(source_chip(w, s["source_id"]) for s in w.built_from(t["pipeline_id"]))
    return (f'<a class="row" href="/data/{quote(t["table"])}"><div class="grow"><div class="ttl">{e(t["name"])}</div>'
            f'<div class="sub">{e(sub)}</div></div><div class="grow"><span class="from">Built from {chips}</span></div>'
            f'<div class="end">{K.status(words, tone)}</div>{K.icon("chev", "chev")}</a>')


def source_row(w: M.World, s: dict) -> str:
    used = [t for t in w.tables if s["id"] in t["sources"]]
    sub = (f"{W.cadence(s['cadence'])} · " if s.get("cadence") else "") + (
        f"last arrived {W.ago(s['last_arrival'], w.clock_now)}" if s.get("last_arrival") else "nothing arrived yet")
    chips = " ".join(table_chip(w, t) for t in used) or '<span class="faint">no table yet</span>'
    return (f'<a class="row" href="/data/in/{quote(s["id"])}"><div class="grow"><div class="ttl">{e(s["name"])}</div>'
            f'<div class="sub">{e(sub)}</div></div><div class="grow"><span class="from">Used to build {chips}</span></div>'
            f'<div class="end">{K.status(s["state"].capitalize(), tone_of(s["state"]))}</div>{K.icon("chev", "chev")}</a>')


def cleaned_row(w: M.World, c: dict) -> str:
    rows = "not loaded yet" if c["rows"] is None else W.count(c["rows"], "row")
    return (f'<a class="row" href="/data/in/{quote(c["source_id"])}#cleaned"><div class="grow"><div class="ttl">'
            f'{e(c["name"])}, cleaned</div><div class="sub">{e(rows)} · built {e(W.ago(c["loaded_at"], w.now))}</div></div>'
            f'<div class="end">{K.status(c["state"].capitalize(), tone_of(c["state"]))}</div>{K.icon("chev", "chev")}</a>')


# ------------------------------------------------------------------ how tables relate: ui/relmap.py


# ------------------------------------------------------------------ the list
def _match(text: str, q: str) -> bool:
    return not q or q.lower() in text.lower()


def table_list(w: M.World, query: dict) -> tuple[list, int]:
    q = (query.get("q") or [""])[0].strip()
    status = (query.get("status") or ["all"])[0]
    src = (query.get("from") or [""])[0]
    items = []
    for t in w.tables:
        words, tone = table_state(w, t)
        if status == "attention" and tone == "ok" or status == "ok" and tone != "ok":
            continue
        if src and src not in t["sources"]:
            continue
        if not _match(t["name"] + " " + t["table"] + " " + " ".join(w.source_name(s) for s in t["sources"]), q):
            continue
        items.append(t)
    items.sort(key=lambda t: (table_state(w, t)[1] == "ok", t["name"]))
    return items, len(items)


def source_list(w: M.World, query: dict) -> tuple[list, int]:
    q = (query.get("q") or [""])[0].strip()
    status = (query.get("status") or ["all"])[0]
    items = [s for s in w.sources if _match(s["name"] + " " + s["id"], q)
             and not (status == "attention" and tone_of(s["state"]) == "ok")
             and not (status == "ok" and tone_of(s["state"]) != "ok")]
    items.sort(key=lambda s: (tone_of(s["state"]) == "ok", s["name"]))
    return items, len(items)


def render(w: M.World, eng: bool, query: dict | None = None) -> str:
    query = query or {}
    tab = (query.get("tab") or ["tables"])[0]
    tab = tab if tab in ("tables", "sources", "cleaned") else "tables"
    if tab == "cleaned" and not eng:
        tab = "tables"
    off, lim = K.page_of(query)
    part = (query.get("part") or [""])[0]
    if tab == "tables":
        items, total = table_list(w, query)
        rows = [table_row(w, t) for t in items[off:off + lim]]
    elif tab == "sources":
        items, total = source_list(w, query)
        rows = [source_row(w, s) for s in items[off:off + lim]]
    else:
        items = [c for c in w.cleaned if _match(c["name"], (query.get("q") or [""])[0])]
        total = len(items)
        rows = [cleaned_row(w, c) for c in items[off:off + lim]]
    filtered = any(query.get(k) for k in ("q", "status", "from"))
    none = {"tables": ("No table yet.", "Tables appear here once the setup conversation has built them."),
            "sources": ("No source yet.", "Sources appear here once the setup conversation has connected them.")}.get(
        tab, ("No cleaned table yet.", ""))
    listing = K.listing("data-list", rows, total, off, "/data", query, *(("Nothing matches.", "Change the search or the filters.")
                                                                        if filtered else none))
    if part == "data-list":
        return listing
    q = (query.get("q") or [""])[0]
    fields = (K.hidden({"tab": tab}) + K.search("q", q, "Find a table" if tab == "tables" else "Find a source")
              + K.select("status", "Status", [("all", "All"), ("attention", "Needs attention"), ("ok", "Up to date" if tab == "tables" else "On time")],
                         (query.get("status") or ["all"])[0]))
    if tab == "tables":
        fields += K.select("from", "Built from", [("", "Any source")] + [(s["id"], s["name"]) for s in w.sources],
                           (query.get("from") or [""])[0])
    tabs = [("Tables", "/data", tab == "tables", len(w.tables), ""),
            ("Sources", "/data?tab=sources", tab == "sources", len(w.sources), "")]
    if eng and w.cleaned:
        tabs.append(("Cleaned", "/data?tab=cleaned", tab == "cleaned", len(w.cleaned), ""))
    sub = "Every table you can use, and the sources each one is built from."
    body = (K.head("Data", sub, K.btn("How tables relate", "#relate"))
            + f'<section class="card">{K.tabs(tabs)}<div class="bd" style="padding-bottom:12px">'
            + K.filters("/data", "data-list", fields) + "</div>"
            + f'<div style="border-top:1px solid var(--line)">{listing}</div></section>'
            + RM.card(w, eng, query))
    here = K.url("/data", query, offset=None)
    return K.shell("Data", "data", body, eng, K.Ctx.of(w, here))


# ------------------------------------------------------------------ a table
def _first_sentences(text: str, n: int = 2) -> str:
    text = " ".join(str(text or "").split())
    out, rest = [], text
    while rest and len(out) < n:
        i = rest.find(". ")
        if i < 0:
            out.append(rest)
            break
        out.append(rest[:i + 1])
        rest = rest[i + 2:]
    return " ".join(out)


TOLD = "told"                         # broken by some rows, and only told (assumed.py)


def _table_checks(w: M.World, t: dict) -> tuple[dict, list, dict]:
    """({column: [check]}, [checks of the whole table], {check id: passed at the last load})."""
    c = w.contracts.get(t["pipeline_id"]) or {}
    from ... import assumed as ASM
    result = {str(x.get("check_id")): TOLD if ASM.told(x) else bool(x.get("passed")) for x in (t["run"] or {}).get("checks") or []}
    by_col, whole = {}, []
    for ch in c.get("checks") or c.get("validation_checks") or []:
        params = ch.get("params") or {}
        cols = params.get("columns") if isinstance(params.get("columns"), list) else (
            [params["column"]] if params.get("column") else [])
        if ch.get("type") == "columns" or not cols:
            whole.append(ch)
        else:
            for col in cols:
                by_col.setdefault(str(col), []).append(ch)
    return by_col, whole, result


def _sentence(s: str) -> str:
    s = str(s or "").strip()
    return s if "_" in s.split(" ", 1)[0] else (s[:1].upper() + s[1:] if s else "")


def changes(w: M.World, pid: str = "", sid: str = "") -> list:
    """What happened lately to one table (or one source): [{at, title, text, tone, word, href, need}], newest first."""
    out = []
    for n in w.needs_for(pid=pid, sid=sid):
        out.append({"at": n["at"], "title": n["title"], "text": n["text"], "tone": "warn", "word": "Needs you",
                    "need": n})
    for x in w.feed:
        if (pid and x.get("pipeline_id") == pid) or (sid and x.get("source_id") == sid):
            out.append({"at": x.get("at"), "title": f'{x.get("title")}: {x.get("kind") or "handled"}',
                        "text": str(x.get("effect") or x.get("why") or ""), "tone": "ok", "word": "Handled",
                        "href": f"/evidence/{quote(x['incident_id'])}" if x.get("incident_id") else ""})
    for r in w.d.get("audit") or []:
        if pid and r.get("pipeline_id") == pid and r.get("human_decision"):
            ok = r.get("status") == "APPLIED"
            out.append({"at": r.get("decided_at"), "title": f'A change was {"approved" if ok else "rejected"} by {r.get("decided_by")}',
                        "text": f'It was proposed after this was seen: {P.name(r.get("check_id") or "").lower()}.',
                        "tone": "acc", "word": "Your decision", "href": f"/review/{quote(r.get('proposal_id') or '')}"})
    out = [x for x in out if W.parse_time(x["at"]) is not None]
    out.sort(key=lambda x: W.parse_time(x["at"]), reverse=True)
    out.sort(key=lambda x: not x.get("need"))                # what waits for a person first
    return out


def changes_section(w: M.World, items: list, link: str, back: str) -> str:
    from . import home as H
    rows = []
    for x in items[:CHANGES_SHOWN]:
        at = f'<span class="tm">{e(K.short_day(x["at"], w.now))}</span>'
        end = K.chip(x["word"], x["tone"], dot=x["tone"] != "acc")
        if x.get("need"):
            rows.append(K.openrow(x["title"], "", end, f'<p>{e(x["text"])}</p>' + H.need_actions(x["need"], back), lead=at))
        else:
            rows.append(K.openrow(x["title"], "", end, f'<p>{e(x["text"])}</p>'
                                  + (f'<div><a class="btn sm" href="{e(x["href"])}">Open it</a></div>' if x.get("href") else ""),
                                  lead=at))
    waiting = sum(1 for x in items if x.get("need"))
    right = K.chip(f"{waiting} waiting", "warn", dot=True) if waiting else (K.chip(str(len(items))) if items else "")
    body = (f'<div style="border-top:1px solid var(--line)">{K.rows(rows, "Nothing has happened here lately.")}'
            f'<div class="ft"><a href="{e(link)}">See all activity</a></div></div>')
    return K.section("Recent changes", body, right=right, open_=bool(waiting), hid="changes")


def _check_cell(checks, result, said) -> str:
    if not checks:
        return K.Raw('<span class="faint">no check</span>')
    known = [result[c["id"]] for c in checks if c.get("id") in result]
    st = (K.status("not checked yet", "mut") if not known else K.status("Passed", "ok") if all(x is True for x in known)
          else K.status("Failed", "bad") if False in known else K.status("Some rows break it", "warn"))
    return K.Raw(f'{st}<div class="faint" style="font-size:12.5px;margin-top:2px">' + "<br>".join(e(said(c)) for c in checks) + "</div>")


def names_of_columns(w: M.World, sid: str) -> dict:
    """What a source's columns are called apart from the name shown (pipeline_agent/columns.py): {"beside":
    {declared column: words}, "further": [(delivered name, stored name)] no contract declares}."""
    from ... import columns as COL
    from ...contracts import kinds as K_
    from ...contracts import shared as SH
    from ...runtime import metadata as RM
    decl = None
    for f in sorted(Path(w.paths.manifests).glob("*.yaml")):
        try:
            raw = SH.load(f) or {}
            decl = next((s for s in raw.get("sources") or [] if s.get("id") == sid), None) if K_.is_dbt(raw) else None
        except Exception:                                  # noqa: BLE001  (a contract that cannot be read is told elsewhere)
            continue
        if decl:
            break
    if not decl:
        return {"beside": {}, "further": []}
    try:
        known = COL.register(RM.storage(w.paths.warehouse).sibling(K_.RAW), sid)
    except Exception:                                      # noqa: BLE001  (nothing loaded yet)
        known = {}
    names, other = COL.stored(decl), COL.other_delivered(decl)
    beside = {}
    for c, n in names.items():
        said = ([f"kept as {n}"] if n != c else []) + ([f"also delivered as {', '.join(other[c])}"] if other.get(c) else [])
        if said:
            beside[c] = "; ".join(said)
    mine = {*names, *[n for ns in other.values() for n in ns]}
    return {"beside": beside, "further": [(d, r) for d, r in known.items() if d not in mine]}


FURTHER_SHOWN = 10


def further_columns(further: list) -> str:
    if not further:
        return ""
    said = ", ".join(f"<b>{e(d)}</b>" + (f' <span class="faint">(kept as {e(r)})</span>' if d != r else "")
                     for d, r in further[:FURTHER_SHOWN])
    more = f" and {len(further) - FURTHER_SHOWN:,} more" if len(further) > FURTHER_SHOWN else ""
    return (f'<div class="bd" id="further"><p class="muted">Its files also give {W.count(len(further), "column")} that no table '
            f"uses. They are kept as delivered: {said}{more}.</p></div>")


def what_it_is(w: M.World, spec, col: str, typ) -> K.Raw:
    """The kind of value, what the column is and why the checks take it as that (roles.py)."""
    from ... import roles as RO
    from ...detection.config import load_learned
    if spec is None:
        return K.Raw(e(W.type_word(typ)))
    role, why, origin = RO.role({"learned": load_learned(Path(w.paths.learned) / f"{spec.source_id}.yaml")}, spec, col)
    marks = (getattr(spec, "missing_values", None) or {}).get(col) or ()
    return K.Raw(e(W.type_word(typ)) + (f'<div class="faint">{e(role)}: {e(why)} ({e(origin)})</div>' if role else "")
                 + (f'<div class="faint">{e(", ".join(marks))} in it means that there is no value</div>' if marks else ""))


def columns_section(w: M.World, kind: str, ident: str, cols: list, eng: bool, check_cell=None, query: dict | None = None,
                    base: str = "", beside: dict | None = None, after: str = "", what=None) -> str:
    """The columns, with a search; 10 then "Show all"."""
    query = query or {}
    q = (query.get("cq") or [""])[0].strip().lower()
    show_all = (query.get("call") or [""])[0] == "1"
    rows = []
    for col, typ in cols:
        name = w.column_name(kind, ident, col)
        meaning = w.column_meaning(kind, ident, col) if kind == "table" else w.names.column_meaning(kind, ident, col)
        if q and q not in (name + " " + col + " " + (meaning or "")).lower():
            continue
        label = f'<b style="font-weight:600">{e(name)}</b>' + (f' <span class="faint mono">({e(col)})</span>' if (eng or name.lower().replace(" ", "_") != col.lower()) and name != col else "")
        if (beside or {}).get(col):
            label += f'<div class="faint">{e(beside[col])}</div>'
        cells = [K.Raw(label), K.Raw(f'<span class="muted">{e(meaning or "")}</span>' if meaning else '<span class="faint">not described</span>'),
                 W.type_word(typ) if what is None else what(col, typ)]
        if check_cell is not None:
            cells.append(check_cell(col))
        rows.append(cells)
    total = len(rows)
    shown = rows if (show_all or q) else rows[:COLUMNS_SHOWN]
    heads = ["Column", "What it holds", "Kind of value"] + (["Checks at the last load"] if check_cell else [])
    table = K.table(heads, shown, "No column matches." if q else "The columns are shown once the table has been loaded.")
    more = (f'<div class="loadmore"><a class="btn ghost sm" href="{e(K.url(base, query, call="1"))}#columns">Show all {W.count(total, "column")}</a></div>'
            if len(shown) < total else "")
    search = (f'<div class="bd" style="padding-bottom:0"><form class="filters" method="get" action="{e(base)}#columns">'
              f'{K.search("cq", (query.get("cq") or [""])[0], "Find a column")}</form></div>')
    return K.section("Columns", f'<div style="border-top:1px solid var(--line)">{search}{table}{more}{after}</div>',
                     right=K.chip(str(len(cols))), open_=bool(q or show_all), hid="columns")


def render_table(w: M.World, table: str, eng: bool, query: dict | None = None) -> str | None:
    t = w.table(table)
    if t is None:
        return None
    query = query or {}
    base = f"/data/{quote(t['table'])}"
    by_col, whole, result = _table_checks(w, t)

    def said(c):
        from ... import assumed as ASM                        # a limit is said as it is checked, whatever was written beside it
        text = _sentence(ASM.says(c) if c.get("type") in ASM.LIMITS else c.get("description") or c.get("type"))
        return text if eng else N.reword(w.names, text, "table", t["table"])
    st = next((x for x in w.sto.get("tables") or [] if x.get("table") == t["table"]), None) or {}
    cols = list(st.get("columns") or [])
    words, tone = table_state(w, t)
    passed, total = t["checks"]
    prev = st.get("rows_before") if isinstance(st, dict) else None
    ran = (t["run"] or {}).get("started_at")
    # F6: two different times, each labelled: the last run (every run, also one with nothing new) and
    # the last time new rows were loaded
    tiles = K.tiles(
        K.tile("State", words, t["why"] or (f"Last run {K.when(ran, w.now)}" if ran else ""), tone),
        K.tile("Rows", "not loaded" if t["rows"] is None else f"{t['rows']:,}",
               f"New rows last loaded {K.when(t['loaded_at'], w.now)}" if t["loaded_at"] else ""),
        K.tile("Columns", str(len(cols)) if cols else "not recorded yet", "", "", "#columns" if cols else ""),
        K.tile("Checks at last load", f"{passed} of {total}" if total else "none yet",
               "all passed" if total and passed == total else (f"{total - passed} failed" if total else ""),
               "ok" if total and passed == total else ("bad" if total else ""),
               ("#checks" if whole else "#columns") if total else ""))
    steps = w.built_from(t["pipeline_id"])
    nodes = "".join(
        f'<a class="node" href="/data/in/{quote(s["source_id"])}" style="color:inherit;text-decoration:none">'
        f'<div class="n">{e(s["name"])}</div><div class="s">'
        + (lambda src: K.status(src["state"].capitalize(), tone_of(src["state"])) + (f' · {e(W.cadence(src["cadence"]))}' if src.get("cadence") else ""))(
            w.source(s["source_id"]) or {"state": W.AVAILABLE, "cadence": ""})
        + (" · cleaned first" if s["cleaned"] and eng else "") + "</div></a>" for s in steps)
    meaning = " ".join(x for x in (w.names.meaning("table", t["table"]), w.names.row("table", t["table"])) if x)
    flow = (f'<div class="flow"><div style="display:flex;flex-direction:column;gap:10px">{nodes}</div>'
            f'{K.icon("arrow", "arrow")}<div class="node out"><div class="n">{e(t["name"])}</div><div class="s">{e(w.names.row("table", t["table"]) or "Ready to use")}</div></div></div>')
    sched = (w.contracts.get(t["pipeline_id"]) or {}).get("schedule") or {}
    cadence = sched.get("cadence") if isinstance(sched, dict) else None
    runs_line = (f"Runs {W.cadence(cadence)}. " if cadence else "") + "It is brought up to date only when something new has come in."
    how_line = brought_up_to_date(w, t)
    names = [w.source_name(x["source_id"]) for x in steps]
    built = ("Built from " + (", ".join(names[:-1]) + " and " + names[-1] if len(names) > 1 else names[0]) + ". "
             if names else "")
    overview = K.section("Overview", f'<div style="border-top:1px solid var(--line)"><div class="bd">{flow}'
                         f'<p class="muted" style="margin-top:14px">{e(built + runs_line)} {used_by(w, t["table"])}</p>'
                         f'{how_line}</div></div>', open_=True)

    def check_cell(col):
        return _check_cell(by_col.get(col, []), result, said)
    columns = columns_section(w, "table", t["table"], cols, eng, check_cell, query, base)
    whole_rows = [[said(c), K.Raw(_check_cell([c], result, lambda _c: ""))] for c in whole]
    whole_sec = (K.section("Checks on the whole table", f'<div style="border-top:1px solid var(--line)">'
                           f'{K.table(["Check", "At the last load"], whole_rows)}</div>', right=K.chip(str(len(whole_rows))),
                           hid="checks")
                 if whole_rows else "")
    recent = changes_section(w, changes(w, pid=t["pipeline_id"]), f"/activity?table={quote(t['table'])}", base)
    engineer = ""
    if eng:
        run = t["run"] or {}
        lay = (w.layers.get(t["pipeline_id"]) or {})
        engineer = K.section("For engineers", '<div style="border-top:1px solid var(--line)"><div class="bd">' + K.kv([
            ("Pipeline", K.Raw(f'<a href="/pipeline/{quote(t["pipeline_id"])}" class="mono">{e(t["pipeline_id"])}</a>')),
            ("Contract version", str(t.get("version"))), ("Load mode", str(t.get("load_mode"))),
            ("Destination", K.Raw(f'<span class="mono">{e(t["table"])}</span>')),
            ("Latest run", K.Raw(f'<span class="mono">{e(str(run.get("run_id") or "none"))}</span> · {e(str(run.get("status") or "-"))}'))])
            + "</div>" + K.table(["Layer", "Table", "Rows", "Loaded"],
                                 [[x.get("layer"), K.Raw(f'<span class="mono">{e(str(x.get("table")))}</span>'),
                                   f'{x["rows"]:,}' if x.get("rows") is not None else "-", K.when(x.get("loaded_at"), w.now) or "-"]
                                  for x in lay.get("tables") or []], "No layer record.") + "</div>")
    from ...generation import notes as NT
    from .model import _jobs_dir
    said_by = NT.of_table(_jobs_dir(w.paths), t["pipeline_id"], w.paths.root) if w.paths and w.paths.root else {}
    asks = notes_section(said_by, hid="owner-notes") + assumed_section(w, t, base)
    better = change_section(w, t, base, (query.get("report") or [""])[0] == "1")
    want = (query.get("preview") or [""])[0] == "1"
    acts = (K.btn("Preview rows", f"{base}?preview=1#preview") if not want else "") + K.btn(
        "See its activity", f"/activity?table={quote(t['table'])}")
    preview = preview_section(w, t, eng, base, query) if want else ""
    body = (K.head(t["name"], meaning or _first_sentences(t["brief"]), acts) + tiles + preview + overview + asks + rows_section(w, t, eng) + columns
            + values_section(w, list(t["sources"]), base, reads=_reads(w, t, [c for c, *_ in cols])) + whole_sec + recent + better + engineer)
    return K.shell(t["name"], "data", body, eng, K.Ctx.of(w, base), crumb=[("Data", "/data")])


def notes_section(notes: dict, hid: str = "") -> str:
    """What the system wants the owner to know about how a table was made (generation/notes.py)."""
    if not notes:
        return ""
    from ...generation import notes as NT
    part = lambda head, items: (f"<p><b>{head}</b></p><ul class=plain>" + "".join(f"<li>{e(W.scrub(x))}</li>" for x in items) + "</ul>"  # noqa: E731
                                if items else "")
    return K.section("How it was made: what you should know", '<div style="border-top:1px solid var(--line)"><div class="bd" data-notes>'
                     + "".join(part(head, notes.get(k) or []) for k, head in NT.HEADS.items())
                     + part("Changed since this was written, so a sentence above may no longer hold",
                            [f"{K.short_day(x['at'])}: {x['what'] or 'a change was approved'}" for x in notes.get("since") or []])
                     + '<p class="sm-note">Is one of them wrong? Say so under “Something is wrong with this table”, and it is worked out again.</p>'
                     "</div></div>", open_=True, hid=hid)


def assumed_section(w: M.World, t: dict, back: str) -> str:
    """The rules about values that nobody stated, with what each makes of the rows in the table, and the owner's two
    answers (assumed.py; brief AC2, stage 4)."""
    from ... import assumed as ASM
    from ...contracts import shared as SH
    pid = t["pipeline_id"]
    try:
        raw = SH.load(Path(w.paths.manifests) / f"{pid}.yaml") or {}
        rules = ASM.listed(w.paths.warehouse, pid, raw, lambda c: w.column_name("table", t["table"], c))
    except Exception:                                      # noqa: BLE001  (a contract that cannot be read is told elsewhere)
        return ""
    if not rules:
        return ""

    def row(x):
        f = {"pipeline_id": pid, "rule": x["id"]}
        stops = f"{x['rows']:,} row(s) in the table break it now: as long as their files hold them, the next load stops. " if x["rows"] else ""
        return [x["words"][:1].upper() + x["words"][1:], ASM.does(x), K.Raw(
            K.ask("It is right", "From the next load on, a load that breaks it is stopped and nothing of it is loaded. " + stops + "Recorded with your name.",
                  "/rule-says", {**f, "what": ASM.RIGHT}, back, "Yes, hold loads to it")
            + K.ask("Take it away", "No row is held against it any more. Recorded with your name.", "/rule-says", {**f, "what": ASM.GONE}, back,
                    "Yes, take it away"))]
    real, low = [x for x in rules if x["rows"] or not x["least"]], [x for x in rules if not x["rows"] and x["least"]]
    head = ["The rule", "The rows in the table", ""]
    body = ('<div class="bd"><p class="muted">I made these up when I built the table; nobody told me that they are right. A row that breaks one is '
            "loaded and you are told. No load is stopped by it until you say that it is right.</p></div>"
            + (K.table(head, [row(x) for x in real]) if real else "")
            + (f'<details><summary class="btn ghost sm">{len(low)} that only say a figure is not below nought or one</summary>{K.table(head, [row(x) for x in low])}</details>'
               if low else ""))
    return K.section("Rules I assumed", f'<div style="border-top:1px solid var(--line)" data-assumed>{body}</div>', right=K.chip(str(len(rules))),
                     open_=any(x["rows"] for x in rules), hid="assumed")


def delivery_section(w: M.World, spec, sid: str, back: str) -> str:
    """How the source is delivered, as the system believes it, and the form to say that it is otherwise (brief AC, stage 5)."""
    from ... import moments as MO
    from ...contracts import periods as P
    from ...ledger import DAYS, as_it_came
    from .setuppage import _here_tz
    times = [c for c, t in spec.expected_schema.items() if t == "datetime"]
    named = P.relative(spec.path_pattern)
    weekly = spec.cadence == "weekly" and spec.weekday is not None
    rows = [("Its files are named", K.Raw(f'<span class="mono">{e(named)}</span>'))]
    from ... import rhythm as R
    from .. import health_data as HD
    sch = {"cadence": spec.cadence, "weekday": spec.weekday, "rhythm": spec.rhythm, "said": spec.said}
    rows.append(("It comes", R.in_words(sch, len(HD.source_files(w.paths, spec)))))
    if spec.cadence in P.LONG and spec.available_after_hours is not None:
        rows.append(("A file is late", f"{spec.available_after_hours / 24:,.0f} days after its {P.SPAN[spec.cadence]} begins"))
    elif spec.cadence == "irregular" and spec.max_silence_days:
        rows.append(("You are told", f"when no file has come for {spec.max_silence_days} days"))
    for name, vals in spec.parts.items():
        rows.append((W.name(name), f"{len(vals)} known: " + ", ".join(vals[:12]) + (f" and {len(vals) - 12} more" if len(vals) > 12 else "")))
    for x in reversed(spec.earlier):
        rows.append((f"Until {x['until']}", f"files {as_it_came(dict(x))}"))
    zone = spec.time_zone
    if times or zone:
        rows.append(("Its times are", f"the clock of {zone.replace('_', ' ')}" if zone and zone != MO.UNKNOWN else
                     "kept as they are written: nobody has said whose clock they are, so they are not compared with the time somewhere else"
                     if zone else "read as they are written. Where one carries no zone, nobody has said whose clock it is"))
    day = (w.clock_now.date() if hasattr(w.clock_now, "date") else w.clock_now)
    now = spec.rhythm or spec.cadence
    fields = ('<label>How often it comes <select class="in" name="comes">'
              + "".join(f'<option value="{"" if c == now else c}"{" selected" if c == now else ""}>{e(R.ARRIVES[c])}</option>'
                        for c in dict.fromkeys([now, *R.STATED]))
              + '</select></label><label>or in your own words <input class="in" name="comes_said" maxlength="300" '
              'placeholder="for example: a new file every month, on the first"></label>')
    if weekly:
        fields += ('<label>The day it comes on <select class="in" name="weekday">'
                   + "".join(f'<option value="{i}"{" selected" if i == spec.weekday else ""}>{d}</option>' for i, d in enumerate(DAYS)) + "</select></label>")
    fields += f'<label>How its files are named <input class="in mono" name="pattern" value="{e(named)}" required></label>'
    if spec.dated:
        fields += ('<p class="sm-note">{YYYY} stands for the year, {MM} for the month, {DD} for the day, {HH} for the hour, {GGGG} and {WW} for the '
                   "year and number of a week, {Q} for the number of a quarter.</p>"
                   f'<label>The day or the names hold from this day on (empty: they always did) <input class="in" type="date" name="since" value="{e(str(day))}"></label>')
    zones = [z for z in dict.fromkeys([zone, _here_tz(), "UTC"]) if z and z != MO.UNKNOWN]
    fields += ('<label>Whose clock its times are <select class="in" name="zone">'
               + (f'<option value="" selected>{"Not said" if not zone else "I do not know it"}</option>' if not zone or zone == MO.UNKNOWN else "")
               + "".join(f'<option value="{e(z)}"{" selected" if z == zone else ""}>{e(z.replace("_", " "))}</option>'
                         for z in [*zones, *(z for z in MO.zones() if z not in zones)])
               + ('' if zone == MO.UNKNOWN else f'<option value="{MO.UNKNOWN}">I do not know it</option>') + "</select></label>")
    form = ('<details class="ask" id="says"><summary class="btn">This is not right any more</summary><div class="askbox">'
            "<p>Say how it is. The change is tried on all the files first, and shown to you with what it does to every table that reads this source. "
            "Nothing changes before you approve it.</p>"
            f'<form method="post" action="/source-says">{K.hidden({"source_id": sid, "back": back})}{fields}'
            '<div style="display:flex;gap:8px"><button class="btn primary" type="submit">Try this change</button></div></form></div></details>')
    return K.section("How it is delivered", f'<div style="border-top:1px solid var(--line)"><div class="bd">{K.kv(rows)}<div class="acts" '
                     f'style="margin-top:12px">{form}</div></div></div>', open_=True, hid="delivery")


VALUES_SHOWN = 12


def _reads(w: M.World, t: dict, columns: list):
    """Does this table read that column of a cleaned table? A name that stands in the queries that build it, or among its own
    columns (a query may take all of them with a star). None when no query builds it: then nothing is left out."""
    texts = [p.read_text() for p in sorted((Path(w.paths.root) / "pipelines" / str(t["pipeline_id"]) / "models").glob("*.sql"))]
    if not texts:
        return None
    words = {x.lower() for s in texts for x in re.findall(r"\w+", s)} | {str(c).lower() for c in columns}
    return lambda stored: str(stored).lower() in words


def values_section(w: M.World, sids: list, back: str, form: bool = False, reads=None) -> str:
    """The books on values (dbt/values.py): what reading made of the delivered text, and the owner's answer about a word
    (brief AC2, stage 2). ``form``: on the page of the source, where any word of any column can be named. ``reads``: on the
    page of a table, whether it reads a column; the others are told on the page of the source, and this one says so."""
    from ... import columns as COL
    from ...dbt import values as V
    from ...healing import owner_says as OW
    body, lost = "", 0
    for sid in sids:
        try:
            decl = OW.declaration(Path(w.paths.manifests), sid)[1]
            doc = V.of_warehouse(w.paths.warehouse, sid)
        except Exception:                                      # noqa: BLE001  (nothing loaded yet, or its contract is told elsewhere)
            continue
        own = {n: c for c, n in COL.stored(decl).items()}
        name = lambda c, sid=sid: w.column_name("source", sid, c)                          # noqa: E731
        answer = lambda c, word, means, text, sid=sid: K.Raw(                              # noqa: E731
            f'<form method="post" action="/source-says">{K.hidden({"source_id": sid, "back": back, "column": c, "word": word, "means": means})}'
            f'<button class="btn ghost sm" type="submit">{text}</button></form>')
        rows, others = [], set()
        for stored, kind, was, n in V.lines(doc or {}):
            c = own.get(stored, stored)
            if reads is not None and not reads(stored):
                others.add(stored)
                continue
            text = (decl.get("expected_schema") or {}).get(c) == "string"
            lost += n if kind in V.LOSES else 0
            rows.append([name(c), V.said(kind, was, n), answer(c, was, "value", "It is a value") if kind == V.WORD and text else
                         K.Raw('<span class="faint">it cannot be a number or a date</span>') if kind == V.WORD else ""])
        for c, words in (decl.get("read_as_values") or {}).items():
            if reads is not None and not reads(COL.stored(decl).get(c, c)):
                continue
            rows += [[name(c), f"“{x}” is a value: you said so", answer(c, x, "none", "It means no value")] for x in words]
        head = f'<div class="bd" style="padding-bottom:0"><b>{e(w.source_name(sid))}</b></div>' if len(sids) > 1 else ""
        if doc is None:
            body += head + '<div class="bd"><p class="muted">Nothing is known about its values before its next load.</p></div>'
        elif doc.get("uncounted"):
            body += head + '<div class="bd"><p class="muted" data-uncounted>What reading did to its values could not be counted at the last load, so nothing is known about it here.</p></div>'
        elif not rows:
            body += head + f'<div class="bd"><p class="muted">Every one of its {W.count(int(doc.get("rows") or 0), "row")} was read exactly as it was delivered{", in the columns this table uses" if others else ""}.</p></div>'
        else:
            body += head + K.table(["Column", f"In {W.count(int(doc.get('rows') or 0), 'row')}", ""], rows[:VALUES_SHOWN])
            if len(rows) > VALUES_SHOWN:
                body += (f'<details><summary class="btn ghost sm">Show all {len(rows):,}</summary>'
                         + K.table(["Column", f"In {W.count(int(doc.get('rows') or 0), 'row')}", ""], rows[VALUES_SHOWN:]) + "</details>")
        if (doc or {}).get("partly"):
            body += (f'<div class="bd"><p class="muted">{W.count(int(doc.get("rows") or 0), "row")} of this source {"is" if doc.get("rows") == 1 else "are"} counted here. '
                     "The others were loaded before this was counted, or could not be.</p></div>")
        if others:
            body += (f'<div class="bd"><p class="muted">{W.count(len(others), "other column")} this table does not use '
                     f'{"was" if len(others) == 1 else "were"} changed by reading too: <a href="/data/in/{quote(sid)}#values">see the page of the source</a>.</p></div>')
        if form:
            cols = [c for c, t in (decl.get("expected_schema") or {}).items()]
            body += ('<div class="bd"><details class="ask"><summary class="btn">Another word means “no value”</summary><div class="askbox">'
                     f'<form method="post" action="/source-says">{K.hidden({"source_id": sid, "back": back, "means": "none"})}'
                     '<label>In the column <select class="in" name="column">' + "".join(f'<option value="{e(c)}">{e(name(c))}</option>' for c in cols)
                     + '</select></label><label>The word, as it is written <input class="in" name="word" maxlength="80" required></label>'
                     '<button class="btn primary" type="submit">Try this change</button></form></div></details></div>')
    if not body:
        return ""
    said = ('<div class="bd"><p class="muted">The files are kept as they came. To be counted and compared, their values are read as numbers, days and '
            "words. This is what reading did to them. An answer is tried on all the files first, for every table that reads them, and shown to you.</p></div>")
    return K.section("How the values were read", f'<div style="border-top:1px solid var(--line)" data-values>{said}{body}</div>',
                     right=K.chip(W.count(lost, "value") + " lost something", "warn") if lost else "", open_=bool(lost), hid="values")


def report_form(w: M.World, pid: str, sids: list, back: str, open_: bool = False) -> str:
    """"Report a problem" (brief AC, stage 1): what a person sees and no check does. The day is the delivery's."""
    day = (w.clock_now.date() if hasattr(w.clock_now, "date") else w.clock_now)
    src = (K.hidden({"source_id": sids[0]}) if len(sids) == 1 else
           '<label>Where it comes from <select class="in" name="source_id">'
           + "".join(f'<option value="{e(s)}">{e(w.source_name(s))}</option>' for s in sids) + "</select></label>")
    from ... import typed
    before = typed.left(w.root, "/report-incident", pipeline_id=pid) or {}          # a report that did not get through
    words, day = (before.get("words") or {}).get("text") or "", (before.get("about") or {}).get("day") or day
    return (f'<details class="ask" id="report"{" open" if open_ or words else ""}><summary class="btn">Report a problem</summary><div class="askbox">'
            "<p>Say what looks wrong to you, also when every check passed. I look into it and come back with a change for you to "
            "approve, or tell you what I found. Only you close it.</p>"
            f'<form method="post" action="/report-incident">{K.hidden({"pipeline_id": pid, "back": back})}{src}'
            f'<label>A day on which it shows <input class="in" type="date" name="day" value="{e(str(day))}" required></label>'
            + ('<p class="muted">What you wrote before was kept, and has not been reported yet:</p>' if words else "") +
            f'<textarea class="ta" name="text" rows="3" required placeholder="What is wrong, and what would be right">{e(words)}</textarea>'
            '<div style="display:flex;gap:8px"><button class="btn primary" type="submit">Report it</button></div></form></div></details>')


def change_section(w: M.World, t: dict, back: str, reporting: bool = False) -> str:
    """The two things a person can always do about a table: say that something in it is wrong, and have it built anew
    from a description of their own."""
    pid = t["pipeline_id"]
    rebuild = (
        '<details class="ask" id="rebuild"><summary class="btn">Rebuild this table</summary><div class="askbox">'
        "<p>The table is worked out anew from the words below, on the same sources. The new one is built and checked in the test "
        "area first; the one in use keeps serving until then, and nothing changes when it fails. When it would lose or change a "
        "column, you are asked first.</p>"
        f'<form method="post" action="/rebuild-table">{K.hidden({"pipeline_id": pid, "confirm": "replace", "back": back})}'
        f'<textarea class="ta" name="prompt" rows="5" maxlength="4000" required>{e(str(t.get("brief") or ""))}</textarea>'
        '<div style="display:flex;gap:8px"><button class="btn primary" type="submit">Yes, rebuild it</button></div></form></div></details>')
    return K.section("Something is wrong or missing?", '<div style="border-top:1px solid var(--line)"><div class="bd"><div class="acts">'
                     f'{report_form(w, pid, t["sources"], back, reporting) if t["sources"] else ""}{rebuild}</div></div></div>',
                     open_=reporting, hid="change")


def brought_up_to_date(w: M.World, t: dict) -> str:
    """How this table takes in new rows, with the reason, and what the last load did and proved. '' for a
    table whose loads keep no such record."""
    from ...dbt import onlynew as ON
    from ...runtime import metadata as RM
    from ...runtime.storage import jobs as J
    try:
        st = RM.storage(w.paths.warehouse)
        rule, work = ON.rule_of(st, t["pipeline_id"]), ON.work_of(st, t["pipeline_id"], loads_only=True)
    except Exception as ex:                                            # noqa: BLE001  (the page is shown without it)
        return f'<p class="muted" id="how">How it is brought up to date could not be read just now ({type(ex).__name__}).</p>'
    out = []
    if rule:
        out.append(f"<b>How new rows come in.</b> {e(rule['words'])}")
    if work:
        did = {"whole": "worked the whole table out", ON.RL.REBUILD: "worked the whole table out again",
               ON.RL.APPEND: "only added the new rows", ON.RL.KEYS: "worked out again only what the new rows touch"}.get(work["how"], work["how"])
        line = f"The last load {did}" + (f" ({work['why']})" if work.get("why") else "")
        line += (f": {W.count(int(work['rows_read']), 'row')} read, {int(work['rows_added'] or 0):,} came and "
                 f"{int(work['rows_removed'] or 0):,} went." if work["rows_read"] is not None else
                 f": {W.count(int(work['rows_added'] or 0), 'row')} in the table.")
        if work["same"] == 1:
            line += " Its counts and sums per period are those of a full rebuild."
        elif work["same"] == 0:
            line += " With only the new rows added its counts and sums were not those of a full rebuild, so the same load built it whole."
        out.append(e(line))
        asked = J.words(RM.jobs_of(w.paths.warehouse, t["pipeline_id"]).get((t["pipeline_id"], work["run_id"])), st.name)
        if asked:
            out.append(f'<span id="asked">{e(f"It took {asked}. A warehouse bills at least 10 MB for each table a query reads; uploads are not billed.")}</span>')
    return "".join(f'<p class="muted" style="margin-top:8px">{x}</p>' for x in out) and (
        '<div id="how">' + "".join(f'<p class="muted" style="margin-top:8px">{x}</p>' for x in out) + "</div>")


# ------------------------------------------------------------------ preview rows (D6)
PREVIEW_ROWS = 20
CELL_MAX = 60


def preview_rows(w: M.World, table: str, n: int = PREVIEW_ROWS):
    """(columns, rows) of ``n`` rows taken evenly through a live table, or (None, why). Read with the
    storage's row listing: a LIMIT on this computer, BigQuery's row-listing API (no query is run,
    nothing is billed)."""
    from ...runtime.storage import workspace as SW
    try:
        got = SW.live(w.ws).spread(table, n) if w.ws is not None else None
    except Exception as ex:                                            # noqa: BLE001
        return None, f"The rows could not be read just now ({type(ex).__name__})."
    if got is None:
        return None, "The table is not in the warehouse yet."
    return got, ""


def _cell(v) -> str:
    if v is None:
        return "–"
    t = str(v)
    return t if len(t) <= CELL_MAX else t[:CELL_MAX - 1] + "…"


PREVIEW_COLS = 6


def preview_section(w: M.World, t: dict, eng: bool, base: str, query: dict | None = None) -> str:
    """The first rows, six columns at a time (a wide table never scrolls sideways): "Columns 1-6 of
    21" with the previous and next columns a press away; on a phone each row is a card."""
    got, why = preview_rows(w, t["table"])
    nav = ""
    if got is None:
        inner = K.empty("No rows to show.", why)
    else:
        cols, rows = got
        try:
            at = max(0, min(int((query or {}).get("pcol", ["0"])[0]), max(0, len(cols) - 1)))
        except ValueError:
            at = 0
        at -= at % PREVIEW_COLS
        part = cols[at:at + PREVIEW_COLS]
        heads = [w.column_name("table", t["table"], c) + (f" ({c})" if eng else "") for c in part]
        inner = ('<div class="fitt">' + K.table(heads, [[_cell(v) for v in r[at:at + PREVIEW_COLS]] for r in rows],
                                                    "The table has no rows yet.") + "</div>")
        if len(cols) > PREVIEW_COLS:
            prev = (K.btn("Previous columns", f"{base}?preview=1&pcol={at - PREVIEW_COLS}#preview", sm=True, ghost=True)
                    if at else "")
            nxt = (K.btn("Next columns", f"{base}?preview=1&pcol={at + PREVIEW_COLS}#preview", sm=True, ghost=True)
                   if at + PREVIEW_COLS < len(cols) else "")
            nav = (f'<div class="listline bt"><span>Columns {at + 1}–{at + len(part)} of {len(cols)}</span>'
                   f'<span class="sp"></span>{prev}{nxt}</div>')
    sub = (f"{W.count(len(got[1]), 'row')} taken evenly through the table, read without running a query" if got and got[1] else "")
    return K.section("Preview rows", f'<div style="border-top:1px solid var(--line)">{nav}{inner}</div>', sub=sub,
                     open_=True, hid="preview", right=K.btn("Hide", base, ghost=True, sm=True))


# ------------------------------------------------------------------ a source


def rows_section(w: M.World, t: dict, eng: bool) -> str:
    """The books on this table's rows (brief AC, stage 1): what came in, everything that was left out, put
    together or multiplied on the way, each with its rule and count, and what is in the table. When the two ends do
    not meet, that is said."""
    from ...dbt import flow as FL
    from .. import health_data as HD
    try:
        b = HD.rows_books(w.paths, t["pipeline_id"], t["table"])
    except Exception as ex:                                            # noqa: BLE001  (the page is shown without it)
        return K.section("Rows", f'<div class="bd"><p class="muted">Where the rows went could not be read just now ({type(ex).__name__}).</p></div>',
                         hid="rows")
    if not b or b.get("rows") is None:
        return ""
    out, warn = [], ""
    for x in b.get("sources") or []:
        if x.get("rows") is not None:
            out.append(K.row(f"{W.count(int(x['rows']), 'row')} delivered by {w.source_name(x['source_id'])}", f"in {W.count(int(x['files'] or 0), 'file')}", ""))
    for x in b.get("aside") or []:
        out.append(K.row(f"{W.count(int(x['rows']), 'row')} of {w.source_name(x['source_id'])} set aside", str(x["rule"]), K.status("set aside", "warn")))
    flow, held = b.get("flow"), int(b["rows"])
    if flow and not flow.get("why"):
        for x in FL.words(flow):
            text = x["text"]
            for s in w.built_from(t["pipeline_id"]):               # a source under the name people know
                text = re.sub(rf"(?<![\w.]){re.escape(s['source_id'])}(?![\w])", lambda _m, s=s: s["name"], text)
            end = {"out": K.status("left out", "warn"), "one": K.status("put together", "mut"), "more": K.status("more than once", "warn"),
                   "note": K.status("not used", "mut")}.get(x["kind"], "")
            out.append(K.row(text, f"The rule: {x['rule']}" if x["rule"] and x["kind"] in ("out", "more", "note") else "", end))
        if int(flow.get("rows") or 0) != held:
            warn = (f"The rows do not add up: by its own rules this table has {int(flow.get('rows') or 0):,}, and it holds {held:,}. "
                    "Load it again; if they still differ, report it below.")
    elif flow:
        warn = f"What this table leaves out could not be counted: {flow['why']}. The difference between what came in and what it holds is not explained here."
    elif b.get("own") and None not in b["own"]:
        read, built = (int(x) for x in b["own"])
        if read != built:
            out.append(K.row(f"{W.count(abs(read - built), 'row')} {'fewer' if built < read else 'more'} than came in",
                             "This table is worked out by its own code: what it leaves out, puts together or adds is written there and is not counted step by step.",
                             K.status("its own code", "mut")))
    else:
        warn = "Where its rows went is counted from the next load on."
    out.append(K.row(f"{W.count(held, 'row')} in the table", "", K.status("in the table", "ok")))
    note = f'<div class="bd"><p class="muted">{e(warn)}</p></div>' if warn else ""
    return K.section("Rows", f'<div style="border-top:1px solid var(--line)" data-rows="{"open" if warn else "balanced"}">{note}{K.rows(out)}</div>',
                     sub="What came in, and what became of it", hid="rows", open_=bool(warn and flow))


def files_section(w: M.World, sid: str, back: str) -> str:
    """The books of one source (brief AC, stage 1): every file is in one state, counted; the files that are not
    loaded are listed first, each with its reason and what can be done."""
    from ... import ledger as LG
    from .. import health_data as HD
    model = w.ing.get("model")
    try:
        got = HD.books(w.paths, model, sid) if model is not None and sid in model.specs else []
    except Exception as ex:                                            # noqa: BLE001  (the page is shown without it)
        return K.section("Files", f'<div class="bd"><p class="muted">The list of files could not be read just now ({type(ex).__name__}).</p></div>',
                         hid="files")
    by = {st: [x for x in got if x["state"] == st] for st in LG.STATES}
    shown = (getattr(model, "config", None) or {}).get("files", {}).get("shown_on_page", 10)
    tone = {LG.UNPLACED: "warn", LG.REFUSED: "warn", LG.HELD: "warn", LG.LOADED: "ok"}
    need = next((n for n in w.needs_for(sid=sid) if str((n.get("incident") or {}).get("check_id")) == LG.CHECK), None)
    out = []
    for st, xs in by.items():
        if not xs:
            continue
        rows = []
        for x in sorted(xs, key=lambda x: str(x["at"]), reverse=True)[:shown]:
            why, end = x["why"], ""
            if st == LG.REFUSED:
                why = P.name(why)
            if x.get("key") and st in (LG.REFUSED, LG.HELD):
                end = f'<a class="btn sm" href="/evidence/{quote(x["key"])}">See what was found</a>'
            elif x.get("key"):
                end = K.post_button("/files/take-back", "Take this back", {"key": x["key"]}, back, sm=True)
            rows.append(K.row(x["rel"], _sentence(why) if why else f"Arrived {K.when(x['at'], w.clock_now)}", end))
        if len(xs) > shown:
            rows.append(K.row(f"and {len(xs) - shown:,} more", "", ""))
        head = f'<div class="bd" style="padding-bottom:6px">{K.status(W.count(len(xs), "file") + " " + st, tone.get(st, "mut"))}'
        if st == LG.UNPLACED:
            head += ('<p class="muted">Their rows are in no table.</p>'
                     + (H.need_actions(need, back) if need else '<p class="faint">The next check says what can be done about them.</p>'))
        out.append(f'<div data-books="{e(st)}">{head}</div>{K.rows(rows)}</div>')
    said = ", ".join(f"{len(xs):,} {st}" for st, xs in by.items() if xs) or "none yet"
    return K.section("Files", f'<div style="border-top:1px solid var(--line)">{"".join(out)}</div>' if out else "", sub=said,
                     open_=any(by[s] for s in (LG.UNPLACED, LG.REFUSED)), hid="files")


def render_source(w: M.World, sid: str, eng: bool, query: dict | None = None) -> str | None:
    s = w.source(sid)
    if s is None:
        return None
    query = query or {}
    base = f"/data/in/{quote(sid)}"
    model = w.ing.get("model")
    spec = (getattr(model, "specs", None) or {}).get(sid)
    c = s["counts"]
    due = sum(int(c.get(k) or 0) for k in ("missing", "incomplete", "late", "on time"))
    ok = int(c.get("on time") or 0)
    tiles = K.tiles(
        K.tile("State", s["state"].capitalize(), W.cadence(s["cadence"]) if s.get("cadence") else "", tone_of(s["state"])),
        K.tile(f"Files, last {M.RECENT_DAYS} days", f"{s['files']:,}", "", "",
               f"/health/ingestion?source={quote(sid)}&range=7" if s["files"] else ""),
        K.tile("On time", f"{ok} of {due}" if due else "no schedule", "", "ok" if due and ok == due else ("warn" if due else ""),
               f"/health/ingestion?source={quote(sid)}&range=7" if due else ""),
        K.tile("Last arrival", W.ago(s.get("last_arrival"), w.clock_now) if s.get("last_arrival") else "not yet",
               W.when(s.get("last_arrival"), w.clock_now) if s.get("last_arrival") else ""))
    used = [t for t in w.tables if sid in t["sources"]]
    nodes = "".join(f'<a class="node out" href="/data/{quote(t["table"])}" style="color:inherit;text-decoration:none">'
                    f'<div class="n">{e(t["name"])}</div><div class="s">{K.status(*table_state(w, t))}</div></a>' for t in used)
    flow = (f'<div class="flow"><div class="node"><div class="n">{e(s["name"])}</div><div class="s">'
            f'{e("Arrives " + str(s.get("schedule") or W.cadence(s["cadence"]) or "when it is delivered"))}</div></div>'
            f'{K.icon("arrow", "arrow")}<div style="display:flex;flex-direction:column;gap:10px">{nodes or "<span class=faint>No table is built from it yet.</span>"}</div></div>')
    cl = next((x for x in w.cleaned if x["source_id"] == sid), None)
    cleaned = ""
    if cl and eng:
        cleaned = (f'<p class="muted" id="cleaned" style="margin-top:14px">Its cleaned table: '
                   + ("not loaded yet" if cl["rows"] is None else W.count(cl['rows'], 'row'))
                   + f', last built {e(W.ago(cl["loaded_at"], w.now))}, {e(cl["state"])}.'
                   + (f' {W.count(cl["set_aside"], "row")} set aside by a rule you approved; they are kept, not deleted.'
                      if cl["set_aside"] else "") + "</p>")
    elif cl and cl["set_aside"]:
        cleaned = (f'<p class="muted" style="margin-top:14px">{W.count(cl["set_aside"], "row")} of it are set aside by a rule '
                   "you approved; they are kept, not deleted.</p>")
    overview = K.section("Overview", f'<div style="border-top:1px solid var(--line)"><div class="bd">{flow}{cleaned}</div></div>',
                         open_=True)
    cols = list((getattr(spec, "expected_schema", None) or {}).items())
    called = names_of_columns(w, sid)
    columns = columns_section(w, "source", sid, cols, eng, None, query, base, called["beside"], further_columns(called["further"]),
                              what=lambda c, t: what_it_is(w, spec, c, t))
    recent = changes_section(w, changes(w, sid=sid), f"/activity?source={quote(sid)}", base)
    files = files_section(w, sid, base)
    how = delivery_section(w, spec, sid, base) if spec is not None else ""
    engineer = ""
    if eng:
        engineer = K.section("For engineers", '<div style="border-top:1px solid var(--line)"><div class="bd">' + K.kv([
            ("Source", K.Raw(f'<span class="mono">{e(sid)}</span>')), ("Format", str(s.get("format"))),
            ("Read by", K.Raw(", ".join(f'<a class="mono" href="/pipeline/{quote(p)}">{e(p)}</a>' for p in s["pipelines"]))),
            ("Pattern", K.Raw(f'<span class="mono">{e(str(getattr(spec, "path_pattern", "")))}</span>'))])
            + f'<p style="margin-top:10px"><a href="/health/ingestion?source={quote(sid)}">Arrival of every file</a></p></div></div>')
    said = " ".join(x for x in (w.names.meaning("source", sid), w.names.row("source", sid)) if x)
    body = K.head(s["name"], said or "What comes in, exactly as it is delivered.",
                  K.btn("See its activity", f"/activity?source={quote(sid)}")) + tiles + overview + how + files + columns + values_section(w, [sid], base, form=True) + recent + engineer
    return K.shell(s["name"], "data", body, eng, K.Ctx.of(w, base), crumb=[("Data", "/data?tab=sources")])
