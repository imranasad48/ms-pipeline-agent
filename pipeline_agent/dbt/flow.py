"""Where the rows of a table went: how many a table's own query took in, and how many each part of it left out,
put together or multiplied (brief AC, stage 1: rows in = rows out, or the difference is listed with its rule).

The query is read by the build engine's own parser and followed in the order it works:

    from      the rows of the first table it reads
    join      rows without a match that a join leaves out; rows a match with several others gives twice or more;
              rows of the joined table that nothing asked for
    where     rows a condition leaves out
    group     rows put together into one
    having, qualify, distinct, limit      what is left out after that

Every step is counted by the engine with the query's own words, never worked out here. What cannot be followed is
said with its reason; it is never left out of the answer."""
from __future__ import annotations

import copy
import json
import re

from . import words as WD

DDL = """
CREATE TABLE IF NOT EXISTS _pa_row_flow (
  pipeline_id TEXT PRIMARY KEY, run_id TEXT NOT NULL, doc_json TEXT NOT NULL, recorded_at TEXT);
"""
FROM_HEAD = re.compile(r"^\s*SELECT\s+1\s+FROM\s+", re.I)
SELECT_HEAD = re.compile(r"^\s*SELECT\s+", re.I)
BIGQUERY_TYPES = {"VARCHAR": "STRING", "BIGINT": "INT64", "INTEGER": "INT64", "DOUBLE": "FLOAT64", "BOOLEAN": "BOOL"}


class Unfollowed(Exception):
    """The query has a part whose rows cannot be counted this way (the message says which, for a person)."""


class Reader:
    """Collects what has to be counted. ``label(schema, table)``: what a table the query reads is called."""

    def __init__(self, template: dict, sub: dict, label):
        self.template, self.sub, self.label = template, sub, label
        self.asks: dict = {}                    # id -> node or ("exists", ctes, left, right, condition)
        self.steps: list = []

    # ---- queries to count with
    def _count(self, ctes: list, from_table: dict, where=None) -> str:
        n = copy.deepcopy(self.template)
        n["cte_map"] = {"map": ctes}
        n["from_table"], n["where_clause"] = from_table, where
        return self._keep(n)

    def _count_of(self, ctes: list, node: dict) -> str:
        n = copy.deepcopy(self.sub)
        n["cte_map"] = {"map": ctes}
        n["from_table"]["subquery"]["node"] = {**node, "cte_map": {"map": []}}
        return self._keep(n)

    def _keep(self, what) -> str:
        k = f"q{len(self.asks)}"
        self.asks[k] = what
        return k

    def _add(self, **step) -> None:
        self.steps.append(step)

    # ---- the query, part by part
    def query(self, node: dict, ctes: list, name: str) -> None:
        own = list(((node.get("cte_map") or {}).get("map")) or [])
        for c in own:
            body = c["value"].get("query_node") or (c["value"].get("query") or {}).get("node")
            if body is None:
                raise Unfollowed("it has a step that is written in a way this system does not follow")
            self.query(body, ctes, c["key"])
            ctes = [*ctes, c]
        if node["type"] == "SET_OPERATION_NODE":
            sides = node.get("children") or [node.get("left"), node.get("right")]
            for i, s in enumerate(x for x in sides if x):
                self.query(s, ctes, name)
            if not node.get("setop_all"):
                every = {**node, "setop_all": True}
                self._add(step=name, what="distinct", before=self._count_of(ctes, every), after=self._count_of(ctes, node))
            return
        if node["type"] != "SELECT_NODE":
            raise Unfollowed("it is not a plain query")
        ref = node["from_table"]
        if ref["type"] == "EMPTY":
            return
        at = self.source(ref, ctes, name)
        if node.get("where_clause"):
            after = self._count(ctes, ref, node["where_clause"])
            self._add(step=name, what="where", rule=node["where_clause"], before=at, after=after)
            at = after
        mods = [m for m in node.get("modifiers") or [] if m["type"] != "ORDER_MODIFIER"]
        plain = {**node, "having": None, "qualify": None, "modifiers": []}
        grouped = bool(node.get("group_expressions"))
        if grouped:
            after = self._count_of(ctes, plain)
            self._add(step=name, what="group", rule=[self._by(node, g) for g in node["group_expressions"]], before=at, after=after)
            at = after
        for part in ("having", "qualify"):
            if node.get(part):
                plain = {**plain, part: node[part]}
                after = self._count_of(ctes, plain)
                self._add(step=name, what=part, rule=node[part], before=at, after=after)
                at = after
        for m in mods:
            plain = {**plain, "modifiers": [*plain["modifiers"], m]} if m["type"] == "DISTINCT_MODIFIER" else {
                **plain, "modifiers": node["modifiers"]}
            after = self._count_of(ctes, plain)
            self._add(step=name, what="distinct" if m["type"] == "DISTINCT_MODIFIER" else "limit", before=at, after=after)
            at = after

    @staticmethod
    def _by(node: dict, g: dict) -> dict:
        """What a query groups by: "group by 1" means its first column."""
        said = g.get("literal") or {}
        v = int(said["text"]) if g.get("class") == "CONSTANT" and str(said.get("text") or "").isdigit() else None
        if isinstance(v, int) and 0 < v <= len(node["select_list"]):
            x = node["select_list"][v - 1]
            return {"name": x["alias"]} if x.get("alias") else x
        return g

    def source(self, ref: dict, ctes: list, name: str) -> str:
        """Follow a FROM; the id of the count of its rows."""
        for x in ([ref] if ref["type"] == "SUBQUERY" else []):
            self.query(x["subquery"]["node"], ctes, x.get("alias") or name)
        if ref["type"] != "JOIN":
            at = self._count(ctes, ref)
            if ref["type"] == "BASE_TABLE" and ref.get("schema_name"):
                self._add(step=name, what="read", table=self.named(ref), before=at, after=at)
            return at
        before = self.source(ref["left"], ctes, name)
        if ref["right"]["type"] == "SUBQUERY":
            self.query(ref["right"]["subquery"]["node"], ctes, ref["right"].get("alias") or name)
        after = self._count(ctes, ref)
        kind = ref["join_type"]
        if ref.get("ref_type") not in ("REGULAR", "CROSS") or kind not in ("INNER", "LEFT", "RIGHT", "OUTER", "SEMI", "ANTI"):
            raise Unfollowed(f"it joins in a way this system does not follow ({str(kind).lower()})")
        step = {"step": name, "what": "join", "kind": kind.lower(), "table": self.named(ref["right"]), "left": self.named(ref["left"]),
                "rule": ref.get("condition") or {"names": ref.get("using_columns") or []}, "before": before, "after": after}
        if ref.get("ref_type") == "REGULAR":
            if kind in ("INNER", "RIGHT"):
                step["matched"] = self._keep(("matched", ctes, ref["left"], ref["right"], ref))
            if kind in ("INNER", "LEFT") and ref["right"]["type"] == "BASE_TABLE":
                step["right"] = self._count(ctes, ref["right"])
                step["right_matched"] = self._keep(("matched", ctes, ref["right"], ref["left"], ref))
        self._add(**step)
        return after

    def named(self, ref: dict) -> str:
        if ref["type"] == "JOIN":
            return self.named(ref["left"])
        if ref["type"] == "BASE_TABLE":
            return self.label(str(ref.get("schema_name") or ""), ref["table_name"])
        return ref.get("alias") or "what it reads"


def _for_bigquery(sql: str) -> str:
    """The engine's writing of a query in the other engine's words (names, types, the count of rows)."""
    out = []
    for part in re.split(r"('(?:[^']|'')*')", sql):
        if part.startswith("'"):
            out.append("'" + part[1:-1].replace("\\", "\\\\").replace("''", "\\'") + "'")
            continue
        part = part.replace('"', "`").replace("count_star()", "count(*)")
        out.append(re.sub(r"\b(" + "|".join(BIGQUERY_TYPES) + r")\b", lambda m: BIGQUERY_TYPES[m.group(1)], part))
    return "".join(out)


def driven(turns, ask):
    """Something that asks in turns, each turn answered by ``ask({name: query})``."""
    try:
        queries = next(turns)
        while True:
            queries = turns.send(ask(queries))
    except StopIteration as end:
        return end.value


def following_both(sql: str, words: str, helper, label, place):
    """``following`` for a warehouse: what is counted is asked in its words (dbt/words.py), what is told is told in the
    query's own."""
    told, asked = following(sql, helper, label, place, bigquery=True), following(words, helper, label, place, bigquery=True)
    try:
        mine = next(told)
    except StopIteration as end:                               # its query could not be followed: why
        return end.value
    theirs = next(asked)
    if set(mine) != set(theirs):
        return {"why": "its query in the warehouse's words is not built as the query itself"}
    try:
        told.send((yield theirs))
    except StopIteration as end:
        return end.value


def follow(sql: str, helper, ask, label, place=None, bigquery: bool = False) -> dict:
    """``following``, answered by ``ask({id: sql})``: {id: a number}, from where the tables are."""
    return driven(following(sql, helper, label, place, bigquery), ask)


def following(sql: str, helper, label, place=None, bigquery: bool = False):
    """{"steps": [...], "rows": n} of a query, or {"why": what could not be followed}.
    ``helper(steps)``: the local engine's hands (duck.py "do"); it gives {id: a query of one number} once and takes
    {id: the number}; ``place(schema, table)``: the name of a table there, when it is another one than in the query."""
    got = helper([{"parse": {"q": sql, "t": "select count(*) as n", "s": "select count(*) as n from (select 1 as x) as pa_q", "one": "select 1"}}])
    qs = got["parse"]["queries"]
    if qs["q"].get("error"):
        return {"why": "its query is not one this system can read"}
    top = qs["q"]["statements"][0]["node"]
    template, sub, one = (qs[k]["statements"][0]["node"] for k in ("t", "s", "one"))
    names: dict = {}
    if place is not None:
        for ref in _tables(top):
            names.setdefault(f"pa_at_{len(names)}_", (ref["schema_name"], ref["table_name"], place(ref["schema_name"], ref["table_name"])))
    r = Reader(template, sub, label)
    try:
        r.query(top, [], "")
        total = r._count_of([], top) if not (top.get("cte_map") or {}).get("map") else r._count_of(top["cte_map"]["map"], top)
    except Unfollowed as ex:
        return {"why": str(ex)}
    write, put = [], {}

    def text(key, node):
        write.append({"write": key, "node": node})
    for k, a in r.asks.items():
        if isinstance(a, dict):
            text(k, a)
            continue
        _, ctes, left, right, ref = a
        head = copy.deepcopy(template)
        head["cte_map"], head["from_table"] = {"map": ctes}, left
        if not ref.get("condition"):
            if bigquery:
                return {"why": "it matches rows by a list of names, which cannot be counted there"}
            head["from_table"] = {**ref, "left": left, "right": right, "join_type": "SEMI"}
            text(k, head)
            continue
        text(k + "h", head)
        text(k + "r", {**copy.deepcopy(one), "from_table": right})
        text(k + "c", {**copy.deepcopy(one), "select_list": [ref["condition"]]})
        put[k] = True
    rules = {}
    for i, s in enumerate(r.steps):
        for j, x in enumerate(s["rule"] if isinstance(s.get("rule"), list) else [s["rule"]] if s.get("rule") else []):
            if "class" in x:
                rules[(i, j)] = f"r{i}_{j}"
                text(f"r{i}_{j}", {**copy.deepcopy(one), "select_list": [x]})
    said = helper(write)

    def clean(k):
        return said[k].strip().rstrip(";")
    queries = {}
    for k in r.asks:
        queries[k] = (f"{clean(k + 'h')} WHERE EXISTS (SELECT 1 FROM {FROM_HEAD.sub('', clean(k + 'r'))} WHERE "
                      f"{SELECT_HEAD.sub('', clean(k + 'c'))})") if k in put else clean(k)
    if bigquery:
        for k, q in queries.items():
            bare, held = WD.split(q)
            queries[k] = WD.opened(_for_bigquery(bare), held)
    for schema, table, there in names.values():
        for a in ('"{}"', "{}") if not bigquery else ("`{}`", "{}"):
            for b in ('"{}"', "{}") if not bigquery else ("`{}`", "{}"):
                queries = {k: re.sub(r"(?:[`\"]?\w+[`\"]?\.)?" + re.escape(a.format(schema) + "." + b.format(table)) + r"(?![\w`\"])",
                                     lambda _m: there, q) for k, q in queries.items()}
    n = {k: int(v) for k, v in (yield queries).items()}
    steps = []
    for i, s in enumerate(r.steps):
        out = {k: v for k, v in s.items() if k not in ("rule", "matched", "right", "right_matched")}
        out["before"], out["after"] = n[s["before"]], n[s["after"]]
        words = [re.sub(r"\s+", " ", SELECT_HEAD.sub("", clean(rules[(i, j)]))) if (i, j) in rules else x.get("name") or ", ".join(x.get("names") or [])
                 for j, x in enumerate(s["rule"] if isinstance(s.get("rule"), list) else [s["rule"]] if s.get("rule") else [])]
        if words:
            out["rule"] = words if s["what"] == "group" else _bare(words[0])
        if "matched" in s:
            out["lost"] = out["before"] - n[s["matched"]]
        if "right" in s:
            out["unasked"] = n[s["right"]] - n[s["right_matched"]]
        steps.append(out)
    return {"steps": steps, "rows": n[total]}


def _bare(text: str) -> str:
    """A condition without the brackets the engine writes around all of it."""
    while text.startswith("(") and text.endswith(")"):
        depth = 0
        for i, c in enumerate(text):
            depth += (c == "(") - (c == ")")
            if depth == 0 and i < len(text) - 1:
                return text
        text = text[1:-1].strip()
    return text


def _tables(node):
    if isinstance(node, dict):
        if node.get("type") == "BASE_TABLE" and node.get("schema_name"):
            yield node
        for v in node.values():
            yield from _tables(v)
    elif isinstance(node, list):
        for v in node:
            yield from _tables(v)


# ------------------------------------------------------------------------------- the record and its words
def record(pipeline_id: str, run_id: str, doc: dict, at: str) -> list:
    return ["INSERT OR REPLACE INTO _pa_row_flow VALUES (?,?,?,?)", [pipeline_id, run_id, json.dumps(doc), at]]


def flow_of(store, pipeline_id: str) -> dict | None:
    """What the last load that counted found ({"steps", "rows", "run_id", "at"} or {"why"}); None: no load has."""
    from .onlynew import _row
    r = _row(store, "_pa_row_flow", "SELECT * FROM _pa_row_flow WHERE pipeline_id=?", (pipeline_id,))
    return {**json.loads(r["doc_json"]), "run_id": r["run_id"], "at": r["recorded_at"]} if r else None


def words(doc: dict) -> list:
    """[{"text", "rows", "kind", "rule"}] in the order the table is worked out: "in" rows read, "out" rows left out,
    "one" rows put together, "more" rows that came to be several, "note" rows of a table that was only looked up."""
    from ..dashboard.ui.words import count
    out = []
    for s in doc.get("steps") or []:
        a, b, rule = s["before"], s["after"], s.get("rule")
        step = f" (in its step “{s['step']}”)" if s.get("step") else ""
        if s["what"] == "read":
            out.append({"kind": "in", "rows": a, "text": f"{count(a, 'row')} of {s['table']} read{step}", "rule": ""})
        elif s["what"] == "join":
            lost = s.get("lost") or 0
            if lost:
                out.append({"kind": "out", "rows": lost, "rule": rule,
                            "text": f"{count(lost, 'row')} of {s['left']} left out: nothing in {s['table']} belongs to "
                                    f"{'it' if lost == 1 else 'them'}{step}"})
            more = b - (a - lost)
            if s["kind"] in ("semi", "anti") and more < 0:
                out.append({"kind": "out", "rows": -more, "rule": rule,
                            "text": f"{count(-more, 'row')} of {s['left']} left out by a match with {s['table']}{step}"})
            elif more > 0 and s["kind"] in ("right", "outer"):
                out.append({"kind": "more", "rows": more, "rule": rule, "text": f"{count(more, 'row')} came in from {s['table']}{step}"})
            elif more > 0:
                out.append({"kind": "more", "rows": more, "rule": rule,
                            "text": f"{count(more, 'row')} more than before: some rows of {s['left']} belong to several of {s['table']}{step}"})
            if s.get("unasked"):
                k = s["unasked"]
                out.append({"kind": "note", "rows": k, "rule": rule,
                            "text": f"{count(k, 'row')} of {s['table']} not used: no row of {s['left']} belongs to {'it' if k == 1 else 'them'}{step}"})
        elif s["what"] == "group":
            if a != b:
                out.append({"kind": "one", "rows": a - b, "rule": ", ".join(rule or []),
                            "text": f"{count(a, 'row')} put together into {b:,}: one row for each {', '.join(rule or [])}{step}"})
        elif a != b:
            why = {"where": "a condition of the table", "having": "a condition on what was put together",
                   "qualify": "only the first of several is kept", "distinct": "it was there more than once",
                   "limit": "the table keeps only so many"}[s["what"]]
            out.append({"kind": "out", "rows": a - b, "rule": rule or "", "text": f"{count(a - b, 'row')} left out: {why}{step}"})
    return out
