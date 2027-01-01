"""Only the new rows: what a load of a dbt pipeline reads, works out and writes (docs/dbt.md).

A delivery adds rows. This module sees to it that a load does work for those rows and not for all
that came before them:

    raw       the landing appends the new deliveries (runtime/landing.py)
    cleaned   the cleaned model is run on the raw rows of the new deliveries alone, and what it gives
              is appended
    ready     a fixed rule read from the model's own SQL (dbt/rule.py) says whether the new rows of the
              table come from the new rows alone, whether only some keys can change, or whether the
              table must be worked out again. All of it happens inside the engine that builds; only the
              rows that are different leave it
    proof     the table as it will be is compared with what the whole query over the whole cleaned
              layer gives: counts and sums, period by period. A difference is recorded, told, and
              makes this same load work the table out again

WHAT MAY BE BUILT ON. Each layer's record says from which deliveries (period: rows, fingerprint of the
raw rows) a table was made. New rows may be added only to a table whose deliveries are ALL still in raw
exactly as they were: a delivery that changed, was replaced or went makes everything above it be made
again. The same when the model, a declaration or the system's macros changed, when a person asks for
it, and whenever something needed for the short way is not there.

WHERE THE LOCAL ENGINE KEEPS ITS TABLES. A warehouse that runs SQL holds the cleaned and ready tables
itself. For the local file they are also kept in a DuckDB file beside the parse cache: a copy, used only
when it says it is of exactly the tables that are live, and made again from them when it is not there.
"""
from __future__ import annotations

import hashlib
import json
import re
from pathlib import Path

from ..columns import stored
from ..contracts import kinds as K
from ..runtime import context as C
from . import project as P
from . import rule as RL

DDL = """
CREATE TABLE IF NOT EXISTS _pa_table_rule (
  pipeline_id TEXT PRIMARY KEY, table_name TEXT NOT NULL, fingerprint TEXT, how TEXT NOT NULL, words TEXT NOT NULL,
  rule_sql TEXT, parts_json TEXT NOT NULL, identity TEXT, run_id TEXT, recorded_at TEXT);
CREATE TABLE IF NOT EXISTS _pa_table_words (
  pipeline_id TEXT PRIMARY KEY, fingerprint TEXT, words_sql TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS _pa_load_work (
  pipeline_id TEXT NOT NULL, run_id TEXT NOT NULL, how TEXT NOT NULL, why TEXT, rows_read INTEGER, rows_added INTEGER,
  rows_removed INTEGER, same INTEGER, detail_json TEXT, recorded_at TEXT, PRIMARY KEY (pipeline_id, run_id));
"""
PARTS_DDL = """
CREATE TABLE IF NOT EXISTS _pa_cleaned_parts (
  table_name TEXT PRIMARY KEY, shape TEXT NOT NULL, parts_json TEXT NOT NULL);
"""
WHOLE = "whole"


def allowed(loc, raw: dict, run_id: str) -> str:
    """Why this load cannot go the short way at all ("" = it can): a try in the test area builds what it
    tries as a whole."""
    if loc.rewrite or C.test_scope_of(run_id) or (loc.holds is None and not loc.as_live):
        return "a try in the test area builds the whole table"
    if not loc.cache:
        return "this load has no folder to keep what the next one builds on"
    if len(K.tables(raw)[K.READY]) != 1:
        return "it keeps several tables that are built together"
    return ""


def since(old: dict | None, new: dict) -> list | None:
    """The deliveries that came after ``old`` was made; None when one of its own is not as it was."""
    if not old or any(new.get(p) != v for p, v in old.items()):
        return None
    return sorted(set(new) - set(old))


def shape(source_id: str, project: Path) -> str:
    """The cleaned model of a source and the macros it uses, without the rows."""
    h = hashlib.sha1((Path(project) / "models" / "cleaned" / f"{P.cleaned_name(source_id)}.sql").read_bytes())
    for f in sorted((Path(project) / "macros").glob("*.sql")):
        h.update(f.name.encode() + f.read_bytes())
    return h.hexdigest()


def _row(store, table: str, sql: str, params) -> dict | None:
    import sqlite3

    def q(con):
        if not con.execute("SELECT 1 FROM sqlite_master WHERE name=?", (table,)).fetchone():
            return None
        con.row_factory = sqlite3.Row
        r = con.execute(sql, params).fetchone()
        return dict(r) if r else None
    try:
        return store.read(q, timeout_s=30)
    except FileNotFoundError:
        return None


def rule_of(store, pipeline_id: str) -> dict | None:
    """How the table of this pipeline is brought up to date, as its last load recorded it."""
    r = _row(store, "_pa_table_rule", "SELECT * FROM _pa_table_rule WHERE pipeline_id=?", (pipeline_id,))
    return {**r, "parts": json.loads(r.pop("parts_json"))} if r else None


def words_of(store, pipeline_id: str, fp: str) -> str | None:
    """The model in the words of the warehouse that builds it (dbt/words.py), as a load of this very model kept it."""
    r = _row(store, "_pa_table_words", "SELECT * FROM _pa_table_words WHERE pipeline_id=?", (pipeline_id,))
    return r["words_sql"] if r and r["fingerprint"] == fp else None


def work_of(store, pipeline_id: str, run_id: str | None = None, loads_only: bool = False) -> dict | None:
    """What one load (default: the last) read, added and removed, and what its proof said. A full comparison a
    person asked for is on record beside the loads (dbt/compare.py); ``loads_only`` leaves it out."""
    r = _row(store, "_pa_load_work", "SELECT * FROM _pa_load_work WHERE pipeline_id=?" + (" AND run_id=?" if run_id else "")
             + (" AND how<>'compared'" if loads_only else "")
             + " ORDER BY recorded_at DESC, rowid DESC LIMIT 1", (pipeline_id, *([run_id] if run_id else [])))
    return {**r, "detail": json.loads(r.pop("detail_json") or "{}")} if r else None


def whole_record(pipeline_id: str, table: str, run_id: str, why: str, rows: int, at: str) -> list:
    """The record of a load that built everything: how and why a person reads it on the table's page. It holds
    nothing a later load could build on, so that one makes the table again and starts the short way."""
    return [["INSERT OR REPLACE INTO _pa_table_rule VALUES (?,?,?,?,?,?,?,?,?,?)",
             [pipeline_id, table, None, RL.REBUILD, RL.words(table, {"how": RL.REBUILD, "why": why}), None, "{}", None, run_id, at]],
            ["INSERT OR REPLACE INTO _pa_load_work VALUES (?,?,?,?,?,?,?,?,?,?)",
             [pipeline_id, run_id, WHOLE, why, None, rows, None, None, "{}", at]]]


def cleaned_parts(store, source_id: str) -> dict | None:
    r = _row(store, "_pa_cleaned_parts", "SELECT * FROM _pa_cleaned_parts WHERE table_name=?", (source_id,))
    return {"shape": r["shape"], "parts": json.loads(r["parts_json"])} if r else None


def as_left(store, table: str) -> str | None:
    """The table's identity when it is the one its last load left; None when it is not (or not there)."""
    r = _row(store, "_pa_table_expect", "SELECT identity FROM _pa_table_expect WHERE table_name=?", (table,))
    now = store.identity(table)
    return now if r and r["identity"] == now and now != "absent" else None


def decide(stores: dict, raw: dict, project: Path, build: dict, state: dict, plan, fp: str, kept: dict | None,
           others: dict | None = None) -> dict:
    """What this load builds on. ``others``: {source: why a rule sets other rows of its earlier deliveries aside
    now} (dbt/aside.py). ``build``: the cleaned tables it has to bring up to date; ``kept``: what the
    local engine's own copy says it holds (None: it has none, or keeps none)."""
    pid, table = str(raw["pipeline_id"]), str(raw["destination"]["table"])
    meta, had = state["meta"] or {}, rule_of(stores[K.READY], pid)
    live = as_left(stores[K.READY], table) if meta else None
    live = live if live and live == meta.get("table_check") else None
    why = ("it is its first load" if not state["meta"] else "a person asked for it" if plan.request_id else
           "the table is not as its last load left it" if not live else
           "the model, the contract or the day it counts from changed" if meta.get("fingerprint") != fp else
           "how it was made is not on record" if not had or had["fingerprint"] != fp or had["identity"] != live
           or not had["rule_sql"] else next((w for _, w in sorted((others or {}).items())), ""))
    if plan.request_id or not live:
        kept = None
    # the copy is of the table one load wrote: a load that went the long way since then wrote another, also when a cheap
    # identity (a local table's is its number of rows) cannot tell the two apart
    if kept and (kept.get("identity") != live or not had or kept.get("run") != had["run_id"]):
        kept = None
    sources = {}
    for s in raw["sources"]:
        sid = str(s["id"])
        now, sh = stores[K.RAW].parts(sid), shape(sid, project)
        rec = cleaned_parts(stores[K.CLEANED], sid)
        there = as_left(stores[K.CLEANED], sid)
        fits = bool(rec and rec["shape"] == sh and there)
        new = since(rec["parts"], now) if fits else None
        mine = (kept or {}).get("cleaned", {}).get(sid) or {}
        one = {"parts": now, "shape": sh, "identity": there, "build": "", "base": "layer", "fresh": [],
               "held": sum(v[0] for v in now.values())}
        if sid in build:
            one["build"] = "new" if new is not None and rec["parts"] else WHOLE
            if one["build"] == "new":
                one["fresh"] = new
                if mine.get("shape") == sh and mine.get("parts") == rec["parts"]:
                    one["base"] = "kept"
            else:
                one["base"] = ""
        elif mine.get("shape") == sh and since(mine.get("parts"), now) is not None:
            one["base"], one["fresh"] = "kept", since(mine["parts"], now)
        moved = since((had or {}).get("parts", {}).get(sid), now) if had else None
        if not had or sid not in had["parts"]:
            moved = None
        elif had["parts"][sid] == now:
            moved = []
        if moved is None and not why:
            why = f"earlier rows of {sid} changed or were replaced"
        if moved and one["build"] == WHOLE and not why:
            why = f"the cleaned rows of {sid} are made again"
        one["moved"] = moved or []
        sources[sid] = one
    return {"table": table, "live": live, "why": why, "sources": sources, "kept": bool(kept),
            "moving": sorted(s for s, x in sources.items() if x["moved"]),
            "rule_sql": (had or {}).get("rule_sql") if not why else None}


# ------------------------------------------------------------------------------- the rule on this load
def judge(sql: str, raw: dict, moving, parse) -> dict:
    """The rule for a load in which only ``moving`` sources have new rows. ``parse``: the local engine's
    reading of a query (duck.py)."""
    got = parse({"q": sql})
    doc = got["queries"]["q"]
    if doc.get("error"):
        return {"how": RL.REBUILD, "why": "its query is not one this system can follow", "keys": []}
    tables, types = {}, {}
    for s in raw["sources"]:
        sid = str(s["id"])
        names = stored(s)
        cols = {names[c]: str(t) for c, t in (s.get("expected_schema") or {}).items()}
        tables[("seen", sid.lower())] = (sid, [*cols, "_source_file", "_period", "_row"])
        # the rows the rules leave of it: a row stays or goes by itself, and what was decided about it before holds
        # (decide: ``others``), so new rows of the source are new rows here
        tables[("ready", P.kept_name(str(raw["pipeline_id"]), sid).lower())] = tables[("seen", sid.lower())]
        types.update({(sid, c): t for c, t in cols.items()})
    fixed = set(got["fixed"]) - {"age"}                     # with one argument it counts from the current day
    return RL.judge(doc["statements"][0]["node"], tables, set(moving), fixed, set(got["aggregates"]), types)


def usual(raw: dict) -> set:
    """The sources that bring new rows: those delivered by period (a source without one is replaced)."""
    from ..detection.manifest import compile_source
    return {str(s["id"]) for s in raw["sources"] if compile_source(s).dated}


# ------------------------------------------------------------------------------- comparing two tables
def measures(columns: list, area) -> tuple:
    """(the period a row belongs to, [(name, aggregate, is a number that may carry noise)]) of a table."""
    when = next((c for c, k in columns if k in ("date", "datetime")), None)
    text = area.text
    period = f"coalesce(substr(cast({area.ident(when)} as {text}), 1, 7), '')" if when else f"cast('' as {text})"
    out = [("pa_rows", "count(*)")]
    for i, (c, k) in enumerate(columns):
        x = area.ident(c)
        out.append((f"n{i}", f"count({x})"))
        if k in ("int64", "float64"):
            out.append((f"s{i}", f"coalesce(sum(cast({x} as {area.number})), 0)"))
        elif k == "string":
            # as text: a contract's text can be a moment in the engine, and that has no length
            out.append((f"s{i}", f"coalesce(sum(length(cast({x} as {text}))), 0)"))
    return period, out


def reconcile_sql(expected: str, result: str, columns: list, area, tolerance: float) -> str:
    """The periods in which the two tables have other counts or sums."""
    period, ms = measures(columns, area)

    def side(rel):
        return f"select {period} as pa_when, {', '.join(f'{m} as {n}' for n, m in ms)} from {rel} x group by 1"
    off = " or ".join(["e.pa_when is null", "r.pa_when is null", *(
        f"abs(e.{n} - r.{n}) > {tolerance!r} * greatest(1, abs(e.{n}), abs(r.{n}))" for n, _ in ms)])
    return (f"select coalesce(e.pa_when, r.pa_when) as pa_when, e.pa_rows as should_be, r.pa_rows as is_now "
            f"from ({side('(' + expected.strip().rstrip(';') + ')')}) e full outer join ({side(result)}) r "
            f"on e.pa_when = r.pa_when where {off} order by 1")


def differs_sql(old: str, new: str, area) -> tuple:
    """(rows of ``new`` that come, rows of ``old`` that go) as queries: a content the two hold in another
    number of copies goes whole and comes whole. ``old`` ends with the load time, which is not compared."""
    a, b = area.row_text("o", new["columns"]), area.row_text("n", new["columns"])
    changed = (f"select coalesce(x.j, y.j) as j from (select {a} as j, count(*) as c from {old} o group by 1) x "
               f"full outer join (select {b} as j, count(*) as c from {new['name']} n group by 1) y on x.j = y.j "
               f"where x.c is null or y.c is null or x.c <> y.c")
    return (f"select n.* from {new['name']} n where {b} in ({changed})",
            f"select o.* from {old} o where {a} in ({changed})")


def said(how: str, why: str, table: str, keys: list) -> str:
    return RL.words(table, {"how": how, "why": why, "keys": keys})


def tidy(name: str) -> str:
    return re.sub(r"[^A-Za-z0-9_]", "_", name)

