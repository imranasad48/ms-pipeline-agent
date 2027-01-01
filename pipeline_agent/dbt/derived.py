"""The figures a table works out are looked at when it is built, from the first load on (brief AC, stage 7).

What a source delivers is watched file by file. What a table makes of it (a difference of two readings, a sum, a
rate) exists only once the table is built, and a wrong one passes every check of the files. So every load asks the
engine, of each number the table's own query works out:

    far out      is there a figure far outside the table's own spread: more than ``results.beyond`` times the one
                 that 99 of 100 of its figures stay below?
    more than    does a sum over rows of a source hold more in all than the source does? Then rows were counted
      there      more than once

It is told and never repaired: the figure may be true, and only a person knows. An answer ("this is fine") holds up
to the size it was given for. ``worked_out`` reads the query with the parser of the build engine (rule.py); a column
carried over from a source is not looked at here, because the source is."""
from __future__ import annotations

import json

from ..contracts import kinds as K
from ..runtime import metadata as M
from . import flow as FL
from . import onlynew as ON
from . import rule as RL

FAR, MORE, FAMILY = "result.far_out", "result.more_than_there", "result"
NUMBERS = ("int64", "float64")
DDL = """
CREATE TABLE IF NOT EXISTS _pa_result_figures (
  pipeline_id TEXT PRIMARY KEY, run_id TEXT NOT NULL, doc_json TEXT NOT NULL, recorded_at TEXT);
"""


def _inner(node: dict) -> dict:
    """An expression without the types it is written as."""
    while isinstance(node, dict) and node.get("class") == "CAST" and isinstance(node.get("child"), dict):
        node = node["child"]
    return node


def _tables(raw: dict, top: dict, label) -> tuple:
    """What the query reads, by the name it reads it under: {(schema, table): (source, its columns)}, and
    {number column: [((schema, table), the column)]}."""
    from .flow import _tables as read
    of, tables, numbers = {}, {}, {}
    for s in raw["sources"]:
        names = ON.stored(s)
        of[str(s["id"]).lower()] = (str(s["id"]), {names[c]: str(t) for c, t in (s.get("expected_schema") or {}).items()})
    for ref in read(top):
        at = (str(ref["schema_name"]), str(ref["table_name"]))
        hit = of.get(label(*at).lower())
        if hit is None or (at[0].lower(), at[1].lower()) in tables:
            continue
        tables[(at[0].lower(), at[1].lower())] = (hit[0], [*hit[1], "_source_file", "_period", "_row"])
        for c, t in hit[1].items():
            if t in NUMBERS:
                numbers.setdefault(c.lower(), []).append((at, c))
    return tables, numbers


def worked_out(sql: str, raw: dict, columns: list, parse, label=lambda _s, t: t) -> dict:
    """{"columns": the number columns the query works out, "sums": {column: ((schema, table), its column)}}.
    ``label``: the source a table the query reads is."""
    got = parse({"q": sql})
    doc = got["queries"]["q"]
    mine = [c for c, k in columns if k in NUMBERS]
    delivered = {str(v).lower() for s in raw["sources"] for v in ON.stored(s).values()}
    if doc.get("error"):
        return {"columns": [c for c in mine if c.lower() not in delivered], "sums": {}}
    top = doc["statements"][0]["node"]
    tables, numbers = _tables(raw, top, label)
    reader = RL.Reader(tables, set(), set(got["fixed"]))
    reader.aggregates = set(got["aggregates"])
    try:
        by = {n.lower(): e for n, e in reader.query(top, {}).columns.items()}
        out = [c for c in mine if c.lower() in by and (by[c.lower()] is None or RL.plain_column(_inner(by[c.lower()])) is None)]
    except RL.Unsure:
        out = [c for c in mine if c.lower() not in delivered]
    return {"columns": out, "sums": _sums(top, out, numbers)}


def _sums(top: dict, out: list, numbers: dict) -> dict:
    """The columns that are the sum of one source's own column: "sum(x) as y" where nothing in the query gives the
    name x to anything else."""
    made: set = set()
    for n in RL._walk(top):
        if n.get("alias") and n.get("class") and not (n["class"] == "COLUMN_REF" and str(n["column_names"][-1]).lower() == n["alias"].lower()):
            made.add(str(n["alias"]).lower())
    found = {}
    for item in top.get("select_list") or []:
        x, name = _inner(item), str(item.get("alias") or "")
        kids = [k.get("expression") if isinstance(k.get("expression"), dict) else k for k in x.get("arguments") or x.get("children") or []]
        if name.lower() not in {c.lower() for c in out} or x.get("class") != "FUNCTION" or x.get("function_name") != "sum" \
                or x.get("distinct") or x.get("filter") or len(kids) != 1 or _inner(kids[0]).get("class") != "COLUMN_REF":
            continue
        c = str(_inner(kids[0])["column_names"][-1]).lower()
        if len(numbers.get(c) or []) == 1 and (c not in made or c == name.lower() and _once(top, c)):
            found[name] = numbers[c][0]
    return found


def _once(top: dict, name: str) -> bool:
    return sum(1 for n in RL._walk(top) if n.get("class") and str(n.get("alias") or "").lower() == name) == 1


# ------------------------------------------------------------------------------- asking the engine
def ask(got: dict, table: str, columns: list, rows_of, source_at, cfg: dict, big: bool, label=lambda _s, t: t) -> dict:
    """{column: {"figures", "usual", "most", "beyond", "limit", "at", "total", "there"}}. ``rows_of(sql)``: the rows
    of a query; the rest as in ``asking``."""
    return FL.driven(asking(got, table, columns, source_at, cfg, big, label), lambda qs: {k: rows_of(q) for k, q in qs.items()})


def asking(got: dict, table: str, columns: list, source_at, cfg: dict, big: bool, label=lambda _s, t: t):
    """The same in turns: gives {name: query}, takes {name: its rows}, and gives back what was found. One query says
    everything about every column, one more everything about a source (brief AC2, stage 6: a warehouse bills a
    query for every table it reads, whatever little it asks). ``source_at(schema, table)``: the name of a table the
    query reads, where the tables are; ``big``: asked of BigQuery."""
    num, out = "float64" if big else "double", {}
    ident = (lambda c: "`" + str(c).replace("`", "") + "`") if big else (lambda c: '"' + str(c).replace('"', '""') + '"')
    words = [c for c, k in columns if k not in NUMBERS][:4]
    if not got["columns"]:
        return out
    size = {c: f"abs(cast({ident(c)} as {num}))" for c in got["columns"]}
    picks = []
    for i, c in enumerate(got["columns"]):
        there = f"case when {ident(c)} <> 0 then "
        x = f"{there}{size[c]} end"
        picks += [f"count({there}1 end) as n{i}", (f"approx_quantiles({x}, 100)[offset(99)]" if big else f"quantile_cont({x}, 0.99)") + f" as u{i}",
                  f"max({x}) as m{i}", f"sum({there}cast({ident(c)} as {num}) end) as t{i}"]
    queries, at_source = {"all": f"select {', '.join(picks)} from {table}"}, {}
    for c, (at, of) in got["sums"].items():
        at_source.setdefault(at, []).append((c, of))
    for j, (at, mine) in enumerate(sorted(at_source.items())):
        queries[f"source{j}"] = "select " + ", ".join(
            f"sum(cast({ident(of)} as {num})) as t{i}, min(cast({ident(of)} as {num})) as l{i}" for i, (_c, of) in enumerate(mine)) + f" from {source_at(*at)}"
    said = yield queries
    [row] = said["all"]
    far = {}
    for i, c in enumerate(got["columns"]):
        n, usual, most, total = row[4 * i:4 * i + 4]
        out[c] = doc = {"figures": int(n or 0), "usual": usual, "most": most, "total": total}
        if n and n >= cfg["min_figures"] and usual and most > cfg["beyond"] * usual:
            doc["limit"] = limit = cfg["beyond"] * usual
            pick = ", ".join(f"{ident(w)} as w{k}" for k, w in enumerate([*words, c]))
            far[f"n{i}"] = f"select count(*) as n from {table} where {size[c]} > {float(limit)!r}"
            far[f"at{i}"] = f"select {pick} from {table} where {size[c]} > {float(limit)!r} order by {size[c]} desc limit 3"
    more = (yield far) if far else {}
    for i, c in enumerate(got["columns"]):
        if f"n{i}" in more:
            out[c]["beyond"] = int(more[f"n{i}"][0][0])
            out[c]["at"] = [dict(zip([*words, c], [None if v is None else v if isinstance(v, (int, float)) else str(v) for v in r]))
                            for r in sorted(more[f"at{i}"], key=lambda r: -abs(float(r[-1])))]
    for j, (at, mine) in enumerate(sorted(at_source.items())):
        [row] = said[f"source{j}"]
        for i, (c, of) in enumerate(mine):
            there, low = row[2 * i:2 * i + 2]
            if there is not None and low is not None and low >= 0:
                out[c]["there"] = {"source": label(*at), "column": of, "total": there}
    return out


def record(pipeline_id: str, run_id: str, doc: dict, at: str) -> list:
    return ["INSERT OR REPLACE INTO _pa_result_figures VALUES (?,?,?,?)", [pipeline_id, run_id, json.dumps(doc, default=str), at]]


def of(warehouse, pipeline_id: str) -> dict | None:
    r = ON._row(M.storage(warehouse), "_pa_result_figures", "SELECT * FROM _pa_result_figures WHERE pipeline_id=?", (pipeline_id,))
    return {**json.loads(r["doc_json"]), "run_id": r["run_id"]} if r else None


# ------------------------------------------------------------------------------- the findings
def findings(warehouse, pipeline_id: str, table: str, cfg: dict, fine=()) -> list:
    """What the last load that measured found. ``fine``: the answers given about this table (normal.py: fine)."""
    from ..detection import kinds as KD
    from ..detection.config import resolve_severity
    doc = of(warehouse, pipeline_id)
    out = []
    for c, d in sorted(((doc or {}).get("columns") or {}).items()):
        if d.get("beyond"):
            out.append((f"{FAR}:{c}", {"most": d["most"], "usual": d["usual"], "count": d["beyond"], "limit": d["limit"], "of": d["figures"], "at": d["at"]}))
        t = d.get("there")
        if t and d.get("total") is not None and d["total"] > t["total"] * (1 + cfg["results"]["tolerance"]) and t["total"] > 0:
            out.append((f"{MORE}:{c}", {"times": d["total"] / t["total"], "total": d["total"], "there": t["total"],
                                        "source": t["source"], "column": t["column"]}))
    made = []
    for check, got in out:
        f = {"source_id": f"warehouse.{table}", "check_id": check, "family": FAMILY, "severity": resolve_severity(cfg, check),
             "expected": {k: got[k] for k in ("usual", "limit", "there") if k in got}, "observed": {"per_file": {table: got}},
             "files": [table], "fingerprint": f"{check}:{got['count']}:{got['most']}" if "count" in got else f"{check}:{got['times']:.2f}"}
        if not KD.covered(f, [r["fine"] for r in fine if r["check_id"] == check]):
            made.append(f)
    return made


