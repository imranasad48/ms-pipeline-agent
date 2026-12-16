"""Data: how the data flows from what comes in, through the cleaned tables, to the tables a person
uses; and a page per table (and per source) with what it is, what it is built from, its columns
and checks, its real size and last update, and what changed in it lately.

What depends on what is the dbt project's own record (dashboard/layers.py reads it). A pipeline
that is not a dbt one has no cleaned step: its table is built straight from its sources.
"""
from __future__ import annotations

from html import escape as e
from urllib.parse import quote

from ... import plain as P
from ... import names as N
from . import frame as U
from . import model as M
from . import words as W

CHANGES_SHOWN = 6


def _rowlink(href: str, name: str, word: str, tone: str, current: bool = False) -> str:
    return (f'<a class="rowlink" href="{e(href)}"{" aria-current=true" if current else ""}><span>{e(name)}</span>'
            f'<span class="{tone}">{e(word)}</span></a>')


def flow(w: M.World, current: str = "") -> str:
    """The three columns. ``current``: "table:<name>" or "source:<id>" of the page being shown."""
    come = "".join(_rowlink(f"/data/in/{quote(s['id'])}#table", s["name"],
                            s["state"] if s["state"] != W.ON_TIME else W.cadence(s["cadence"]), W.tone(s["state"]),
                            current == "source:" + s["id"]) for s in w.sources)
    clean = "".join(_rowlink(f"/data/in/{quote(c['source_id'])}#cleaned", c["name"], c["state"], W.tone(c["state"]))
                    for c in w.cleaned)
    ready = "".join(_rowlink(f"/data/{quote(t['table'])}#table", t["name"], t["state"], W.tone(t["state"]),
                             current == "table:" + t["table"]) for t in w.tables)
    cols = [f'<div class="box"><div class="cap">Coming in</div><div class="note">Kept exactly as delivered</div>'
            f'{come or "<div class=note>No source yet.</div>"}</div>']
    if w.cleaned:
        cols.append('<div class="box"><div class="cap">Cleaned</div><div class="note">Typed and checked, one table per '
                    f'source</div>{clean}</div>')
    cols.append('<div class="box ready"><div class="cap">Ready to use</div><div class="note">What your reports read</div>'
                f'{ready or "<div class=note>No table yet.</div>"}</div>')
    return f'<div class="grid{len(cols)}" data-flow>{"".join(cols)}</div>'


def _first_sentences(text: str, n: int = 2) -> str:
    """The opening of the workspace's own description of a table."""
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


def _table_checks(w: M.World, t: dict) -> tuple[dict, list, dict]:
    """({column: [check]}, [checks of the whole table], {check id: passed at the last load})."""
    c = w.contracts.get(t["pipeline_id"]) or {}
    result = {str(x.get("check_id")): bool(x.get("passed")) for x in (t["run"] or {}).get("checks") or []}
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


def _status(checks: list, result: dict) -> tuple[str, str]:
    if not checks:
        return "", ""
    known = [result[c["id"]] for c in checks if c.get("id") in result]
    if not known:
        return "not checked yet", "quiet"
    return ("Passed", "good") if all(known) else ("Failed", "warn")


def _sentence(s: str) -> str:
    s = str(s or "").strip()
    return s if "_" in s.split(" ", 1)[0] else (s[:1].upper() + s[1:] if s else "")     # a column's name stays as written


def changes(w: M.World, pid: str = "", sid: str = "") -> list:
    """What happened lately to one table (or one source): [(time, sentence)], newest first."""
    out = []
    for n in w.needs_for(pid=pid, sid=sid):
        out.append((n["at"], n["title"] + ". " + ("It is waiting for you." if not n.get("proposal") else "")))
    for x in w.feed:
        if (pid and x.get("pipeline_id") == pid) or (sid and x.get("source_id") == sid):
            out.append((x.get("at"), f'{x.get("title")}: {x.get("kind")}. {x.get("why") or ""}'))
    for r in w.d.get("audit") or []:
        if pid and r.get("pipeline_id") == pid and r.get("human_decision"):
            verb = "approved" if r.get("status") == "APPLIED" else "rejected"
            out.append((r.get("decided_at"), f'A proposed change ({P.name(r.get("check_id") or "").lower()}) was {verb} '
                                             f'by {r.get("decided_by")}.'))
    out = [(a, b) for a, b in out if W.parse_time(a) is not None]
    out.sort(key=lambda x: W.parse_time(x[0]), reverse=True)
    return out[:CHANGES_SHOWN]


def _changes_card(w: M.World, items: list, what: str) -> str:
    body = "".join(f'<div><b>{e(W.when(at, w.now))}</b><span>{e(text.strip())}</span></div>' for at, text in items) \
        or f'<p class="empty">Nothing has happened to this {what} lately.</p>'
    return U.card(f"Recent changes to this {what}", f'<div class="changes" style="display:flex;flex-direction:column;gap:14px">{body}</div>'
                  '<a href="/activity" style="font-size:13px;font-weight:500">See all activity</a>', size="small")


def _column_cell(name: str, meaning: str, column: str, eng: bool):
    """A column as a person calls it, with what it means beneath; its id only in the engineer view."""
    return U.Raw(f"{e(name)}" + (f'<div class="note" style="font-weight:400">{e(meaning)}</div>' if meaning else "")
                 + (f'<div class="note" style="font-weight:400"><code>{e(column)}</code></div>' if eng and name != column else ""))


# ------------------------------------------------------------------ pages
def render(w: M.World, eng: bool) -> str:
    body = (U.heading("Your data", "Every table the system keeps, from what arrives to what you use.")
            + U.card("How your data flows", flow(w))
            + U.card("Open a table", '<p class="empty">Choose a table above to see what it is, what it is built from, '
                     "its columns and checks, and what changed in it lately.</p>"))
    return U.page("Data", "data", body, eng, "/data", now=w.now)


def render_table(w: M.World, table: str, eng: bool) -> str | None:
    t = w.table(table)
    if t is None:
        return None
    by_col, whole, result = _table_checks(w, t)

    def said(c):                                   # a check's own description; its ids only in the engineer view
        text = _sentence(c.get("description") or c.get("type"))
        return text if eng else N.reword(w.names, text, "table", t["table"])
    st = next((x for x in w.sto.get("tables") or [] if x.get("table") == t["table"]), None) or {}
    rows = []
    for col, typ in st.get("columns") or []:
        checks = by_col.get(col, [])
        word, tone = _status(checks, result)
        rows.append([_column_cell(w.column_name("table", t["table"], col), w.column_meaning("table", t["table"], col), col, eng),
                     W.type_word(typ),
                     U.Raw("<br>".join(e(said(c)) for c in checks) or "&mdash;"),
                     (word, tone)])
    passed, total = t["checks"]
    tiles = ('<div class="grid3" style="gap:10px">'
             + U.tile("not loaded yet" if t["rows"] is None else f"{t['rows']:,}", "rows", mid=True)
             + U.tile(W.ago(t["loaded_at"], w.now), "last updated", mid=True)
             + U.tile(f"{passed} of {total}" if total else "none yet", "checks passed", warn=passed < total, mid=True)
             + "</div>")
    steps = w.built_from(t["pipeline_id"])
    built = '<div class="flow">' + '<span class="join">joined with</span>'.join(
        f'<a class="step" style="color:inherit;text-decoration:none" href="/data/in/{quote(s["source_id"])}">'
        f'{e(s["name"])}{", cleaned" if s["cleaned"] else ""}</a>' for s in steps) + (
        f'<span class="join">gives</span><span class="step end">{e(t["name"])}</span></div>') if steps else ""
    whole_rows = [[said(c), _status([c], result)] for c in whole]
    engineer = ""
    if eng:
        run = t["run"] or {}
        lay = (w.layers.get(t["pipeline_id"]) or {})
        engineer = (
            f'<p>Pipeline <a href="/pipeline/{quote(t["pipeline_id"])}"><code>{e(t["pipeline_id"])}</code></a>, '
            f'contract version {e(str(t.get("version")))}, load mode <code>{e(str(t.get("load_mode")))}</code>, destination '
            f'<code>{e(t["table"])}</code>. Latest run <code>{e(str(run.get("run_id") or "none"))}</code> '
            f'({e(str(run.get("status") or "-"))}, {e(str(run.get("rows_written") if run.get("rows_written") is not None else "-"))} rows written).</p>'
            + U.table(["Layer", "Table", "Rows", "Loaded"],
                      [[x.get("layer"), U.Raw(f'<code>{e(str(x.get("table")))}</code>'), x.get("rows") if x.get("rows") is not None else "-",
                        str(x.get("loaded_at") or "-")] for x in lay.get("tables") or []], empty="No layer record.")
            + U.table(["Check", "Type", "Result"],
                      [[U.Raw(f'<code>{e(str(c.get("check_id")))}</code>'), c.get("check_type") or "",
                        "pass" if c.get("passed") else "fail"] for c in run.get("checks") or []], empty="No checks recorded.")
            + f'<p><a href="/health/storage?pipeline={quote(t["pipeline_id"])}">Row counts per load</a> &middot; '
              f'<a href="/health/quality?pipeline={quote(t["pipeline_id"])}">check results per run</a> &middot; '
              f'<a href="/governance?open={quote(t["pipeline_id"])}#contract-{quote(t["pipeline_id"])}">the contract</a></p>')
    said = " ".join(x for x in (w.names.meaning("table", t["table"]), w.names.row("table", t["table"])) if x)
    head = (f'<div class="cardhead"><div><h2 style="font-size:20px;margin:0 0 2px">{e(t["name"])}</h2>'
            f'<div class="lead" style="font-size:14px;color:var(--muted)">{e(said or _first_sentences(t["brief"]))}</div></div>'
            f'<div class="{W.tone(t["state"])}" style="font-size:14px">{e(t["state"].capitalize())}'
            + (f'<div class="note" style="font-weight:400">{e(t["why"])}</div>' if t["why"] else "") + "</div></div>")
    main = ('<section class="card" style="flex:999 1 620px">' + head + tiles
            + (f'<div class="cap">Built from</div>{built}' if built else "")
            + '<div class="cap">What is in it</div>'
            + U.table(["Column", "Kind of value", "Check", "Status"], rows, widths=("24%", "18%", "44%", "14%"),
                      empty="The columns are shown once the table has been loaded.")
            + (('<div class="cap">Checks on the whole table</div>' + U.table(["Check", "Status"], whole_rows, widths=("80%", "20%")))
               if whole_rows else "")
            + U.for_engineers(engineer, eng) + "</section>")
    side = ('<aside class="side">' + _changes_card(w, changes(w, pid=t["pipeline_id"]), "table")
            + U.card("Who uses it", '<p class="empty">No dashboard tool is connected yet, so the system does not know '
                     "which reports read this table.</p>", size="small") + "</aside>")
    body = (U.heading("Your data", "Every table the system keeps, from what arrives to what you use.")
            + U.card("How your data flows", flow(w, "table:" + t["table"]))
            + f'<div class="cols" id="table">{main}{side}</div>')
    return U.page(t["name"], "data", body, eng, f"/data/{quote(t['table'])}", now=w.now)


def render_source(w: M.World, sid: str, eng: bool) -> str | None:
    s = w.source(sid)
    if s is None:
        return None
    model = w.ing.get("model")
    spec = (getattr(model, "specs", None) or {}).get(sid)
    c = s["counts"]
    due = sum(int(c.get(k) or 0) for k in ("missing", "incomplete", "late", "on time"))
    tiles = ('<div class="grid3" style="gap:10px">'
             + U.tile(f"{s['files']:,}", f"files in the last {M.RECENT_DAYS} days", mid=True)
             + U.tile(f"{int(c.get('on time') or 0)} of {due}" if due else "no schedule", "arrived on time", mid=True,
                      warn=bool(due) and int(c.get("on time") or 0) < due)
             + U.tile(W.ago(s.get("last_arrival"), w.clock_now) if s.get("last_arrival") else "not yet", "last arrival", mid=True)
             + "</div>")
    feeds = [t for t in w.tables if sid in t["sources"]]
    used = '<div class="flow">' + "".join(
        f'<a class="step" style="color:inherit;text-decoration:none" href="/data/{quote(t["table"])}">{e(t["name"])}</a>'
        for t in feeds) + "</div>" if feeds else '<p class="empty">No table is built from it yet.</p>'
    cols = [[_column_cell(w.column_name("source", sid, col), w.names.column_meaning("source", sid, col), col, eng), W.type_word(typ)]
            for col, typ in (getattr(spec, "expected_schema", None) or {}).items()]
    said = " ".join(x for x in (w.names.meaning("source", sid), w.names.row("source", sid)) if x)
    cl = next((x for x in w.cleaned if x["source_id"] == sid), None)
    cleaned = ""
    if cl:
        cleaned = ('<div class="cap" id="cleaned">Its cleaned table</div><div class="line">'
                   + ("not loaded yet" if cl["rows"] is None else f"{cl['rows']:,} rows")
                   + f', last built {e(W.ago(cl["loaded_at"], w.now))} <span class="{W.tone(cl["state"])}">{e(cl["state"])}</span></div>'
                   + (f'<div class="note">{W.count(cl["set_aside"], "row")} set aside by a rule you approved; they are kept, not deleted.</div>'
                      if cl["set_aside"] else ""))
    engineer = ""
    if eng:
        engineer = (f'<p>Source <code>{e(sid)}</code>, format <code>{e(str(s.get("format")))}</code>, read by '
                    + ", ".join(f'<a href="/pipeline/{quote(p)}"><code>{e(p)}</code></a>' for p in s["pipelines"])
                    + f'. Pattern <code>{e(str(getattr(spec, "path_pattern", "")))}</code>.</p>'
                    f'<p><a href="/health/ingestion?source={quote(sid)}">Arrival of every file</a> &middot; '
                    f'<a href="/health/files?source={quote(sid)}">the files</a></p>')
    head = (f'<div class="cardhead"><div><h2 style="font-size:20px;margin:0 0 2px">{e(s["name"])}</h2>'
            f'<div class="lead" style="font-size:14px;color:var(--muted)">{e(said + " " if said else "")}Arrives {e(str(s.get("schedule") or W.cadence(s["cadence"])))}.</div></div>'
            f'<div class="{W.tone(s["state"])}" style="font-size:14px">{e(s["state"].capitalize())}</div></div>')
    main = ('<section class="card" style="flex:999 1 620px">' + head + tiles + '<div class="cap">Used to build</div>' + used
            + cleaned + '<div class="cap">What is in it</div>'
            + U.table(["Column", "Kind of value"], cols, widths=("50%", "50%"), empty="Its columns are not written down.")
            + U.for_engineers(engineer, eng) + "</section>")
    side = '<aside class="side">' + _changes_card(w, changes(w, sid=sid), "source") + "</aside>"
    body = (U.heading("Your data", "Every table the system keeps, from what arrives to what you use.")
            + U.card("How your data flows", flow(w, "source:" + sid)) + f'<div class="cols" id="table">{main}{side}</div>')
    return U.page(s["name"], "data", body, eng, f"/data/in/{quote(sid)}", now=w.now)
