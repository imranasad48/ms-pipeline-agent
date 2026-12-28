"""How a ready table can be brought up to date: a fixed rule, read from the model's own SQL (docs/dbt.md).

A table is a query over cleaned tables. When a delivery only ADDS rows to some of them, three things
can be true of the query, and which one is true is decided here from its structure, never from its
name, its data or a guess:

    APPEND   every row of the table comes from the rows of one delivery alone: the new rows of the
             table are the query run on the new rows.
    KEYS     the rows of the table fall into groups that never look at each other: every sum, count,
             ranking and match in the query stays inside one value of some column(s) K of the
             table. Only the values of K that the new rows carry can change, so the query is run on
             all rows of those values and nothing else.
    REBUILD  neither can be shown: the whole table is worked out again, inside the storage engine.

How it is shown. The query is read by the SQL parser of the build engine (DuckDB: the models are
written so that they mean the same in every warehouse). Every relation in it is described by

    columns       {name: the expression over a cleaned table's columns it is, or None when it is
                  worked out from several rows}
    limits        one entry per place where rows meet (GROUP BY, a window's PARTITION BY, DISTINCT,
                  an equality of a join between two tables that both have new rows): the set of
                  expressions the rows that meet have in common

A key K is good when it is part of every limit and is written in the table as it is: then "the query
on the rows with K in S" is "the rows of the table with K in S", for every S. Without any limit the
table is APPEND. Whatever this module does not know (a LIMIT, a sub-query, a function that gives
another answer each time, ...) makes the answer REBUILD, with the reason in words.

A cleaned table without new rows is a constant: a match with it adds no limit.
"""
from __future__ import annotations

import json

APPEND, KEYS, REBUILD = "append", "keys", "rebuild"
IDLE = ("query_location", "query_location_length", "alias")
AGGREGATES_NEED_GROUP = "it sums or counts over the whole table"


class Unsure(Exception):
    """The query has something this rule does not follow (the message says what, for a person)."""


# ------------------------------------------------------------------------------- expressions
def _bare(node):
    """An expression without what does not change its value (where it was written, its alias)."""
    if isinstance(node, dict):
        return {k: _bare(v) for k, v in node.items() if k not in IDLE}
    if isinstance(node, list):
        return [_bare(v) for v in node]
    return node


def _key(expr) -> str:
    return json.dumps(expr, sort_keys=True)


def _walk(node):
    if isinstance(node, dict):
        yield node
        for v in node.values():
            yield from _walk(v)
    elif isinstance(node, list):
        for v in node:
            yield from _walk(v)


def base_column(source: str, column: str) -> dict:
    return {"class": "BASE", "source": source, "column": column}


def sources_of(expr) -> set:
    return {n["source"] for n in _walk(expr) if n.get("class") == "BASE"}


class Same:
    """Which expressions are known to be equal where rows meet (a = b in a join)."""

    def __init__(self):
        self.up: dict = {}
        self.expr: dict = {}

    def root(self, expr) -> str:
        k = _key(expr)
        self.expr.setdefault(k, expr)
        while self.up.get(k, k) != k:
            k = self.up[k]
        return k

    def join(self, a, b) -> None:
        ra, rb = self.root(a), self.root(b)
        if ra != rb:
            self.up[max(ra, rb)] = min(ra, rb)

    def members(self, root: str) -> list:
        return [e for k, e in sorted(self.expr.items()) if self.root(e) == root]


class Relation:
    def __init__(self, columns: dict, limits: list, moving: bool, scans: dict):
        self.columns = columns            # {name: expression | None}; names as written, matched without case
        self.limits = limits              # [set of expression keys]
        self.moving = moving              # does it have new rows in this load
        self.scans = scans                # {source with new rows: how often it is read}

    def get(self, name: str):
        for c, e in self.columns.items():
            if c.lower() == name.lower():
                return True, e
        return False, None


def _add(a: dict, b: dict) -> dict:
    return {k: a.get(k, 0) + b.get(k, 0) for k in {**a, **b}}


class Reader:
    """Reads one query. ``tables``: {(schema, name) lower case: (source id, [columns])};
    ``moving``: the sources with new rows; ``fixed``: names of functions that always give the same
    answer for the same values (asked of the engine)."""

    def __init__(self, tables: dict, moving: set, fixed: set):
        self.tables, self.moving, self.fixed = tables, set(moving), fixed
        self.same = Same()

    # ---- an expression in the terms of the cleaned tables; None when it is worked out from several rows
    def expr(self, node, scope: list, aliases: dict | None = None):
        cls = node.get("class")
        if cls == "COLUMN_REF":
            return self.column(node["column_names"], scope, aliases)
        if cls in ("SUBQUERY", "LAMBDA", "PARAMETER", "DEFAULT", "POSITIONAL_REFERENCE", "STAR"):
            raise Unsure({"SUBQUERY": "it has a query inside a condition or a column"}.get(
                cls, f"it uses something this rule does not follow ({cls.lower().replace('_', ' ')})"))
        if cls == "WINDOW":
            for part in ("arguments", "partitions", "orders", "filter_expr", "offset_expr", "default_expr", "start_expr", "end_expr"):
                self._inside(node.get(part), scope, aliases)         # nothing in it this rule does not follow
            return None
        if cls == "FUNCTION":
            name = str(node.get("function_name") or "").lower()
            if name not in self.fixed:
                if name in self.aggregates:
                    for part in ("arguments", "filter", "order_bys"):
                        self._inside(node.get(part), scope, aliases)
                    return None
                raise Unsure(f"it uses {name}, which can give another answer each time or is not known here")
        out, lost = {}, False
        for k, v in node.items():
            if k in IDLE:
                continue
            got = self._inside(v, scope, aliases)
            if got is LOST:
                lost = True
            out[k] = got
        return None if lost else out

    def _inside(self, v, scope, aliases):
        if isinstance(v, dict):
            if "class" in v:
                got = self.expr(v, scope, aliases)
                return LOST if got is None else got
            out = {}
            for k, x in v.items():
                got = self._inside(x, scope, aliases)
                if got is LOST:
                    return LOST
                out[k] = got
            return out
        if isinstance(v, list):
            out = []
            for x in v:
                got = self._inside(x, scope, aliases)
                if got is LOST:
                    return LOST
                out.append(got)
            return out
        return v

    aggregates: set = set()

    def column(self, names: list, scope: list, aliases: dict | None):
        if len(names) == 1:
            for _n, rel in scope:
                there, e = rel.get(names[0])
                if there:
                    return e
            if aliases is not None:
                for a, e in aliases.items():
                    if a.lower() == names[0].lower():
                        return e
            raise Unsure(f"the column {names[0]} was not found in what the query reads")
        for n, rel in scope:
            if n.lower() == names[-2].lower():
                there, e = rel.get(names[-1])
                if there:
                    return e
        raise Unsure(f"the column {'.'.join(names)} was not found in what the query reads")

    # ---- what a query reads
    def table(self, ref, ctes: dict) -> list:
        """[(the name it is known by, Relation)] of a FROM; the limits of its joins are in the relations'
        combined limits, returned as the second value; third: conditions are checked on the way."""
        kind = ref["type"]
        if ref.get("sample"):
            raise Unsure("it takes a sample")
        if ref.get("column_name_alias"):
            raise Unsure("it renames the columns of what it reads in one step")
        if kind == "EMPTY":
            return [], [], False, {}
        if kind == "BASE_TABLE":
            name = ref["table_name"]
            known = ref.get("alias") or name
            if not ref.get("schema_name") and name.lower() in ctes:
                rel = ctes[name.lower()]
            else:
                hit = self.tables.get((str(ref.get("schema_name") or "").lower(), name.lower()))
                if hit is None:
                    raise Unsure(f"it reads {name}, which is not a cleaned table of this pipeline")
                sid, cols = hit
                moving = sid in self.moving
                rel = Relation({c: base_column(sid, c) for c in cols}, [], moving, {sid: 1} if moving else {})
            return [(known, rel)], list(rel.limits), rel.moving, dict(rel.scans)
        if kind == "SUBQUERY":
            rel = self.query(ref["subquery"]["node"], ctes)
            return [(ref.get("alias") or "", rel)], list(rel.limits), rel.moving, dict(rel.scans)
        if kind == "JOIN":
            return self.join(ref, ctes)
        raise Unsure(f"it reads from something this rule does not follow ({kind.lower().replace('_', ' ')})")

    def join(self, ref, ctes):
        left, ll, lm, ls = self.table(ref["left"], ctes)
        right, rl, rm, rs = self.table(ref["right"], ctes)
        kind, how = ref["join_type"], ref.get("ref_type")
        if how not in ("REGULAR", "CROSS") or kind not in ("INNER", "LEFT", "RIGHT", "SEMI", "ANTI"):
            raise Unsure(f"it joins in a way this rule does not follow ({str(kind).lower()} {str(how).lower()})")
        if kind == "RIGHT":                                  # the same join, seen from its other side
            left, ll, lm, ls, right, rl, rm, rs, kind = right, rl, rm, rs, left, ll, lm, ls, "LEFT"
        scope = left + right
        met = []
        cond = ref.get("condition")
        for part in _ands(cond):
            if part.get("class") == "COMPARISON" and part.get("type") == "COMPARE_EQUAL":
                a, b = self._side(part["left"], left), self._side(part["right"], right)
                if a is LOST or b is LOST:
                    a, b = self._side(part["right"], left), self._side(part["left"], right)
                if a not in (None, LOST) and b not in (None, LOST):
                    met.append((a, b))
        if cond is not None:
            self.expr(cond, scope)                           # nothing in it this rule does not follow
        for c in ref.get("using_columns") or []:
            a, b = self.column([c], left, None), self.column([c], right, None)
            if a is not None and b is not None:
                met.append((a, b))
        limits = ll + rl
        if lm and rm:
            common = set()
            for a, b in met:
                self.same.join(a, b)
                common.add(_key(a))
            if not common:
                raise Unsure("it matches rows of two deliveries that need not have anything in common")
            limits.append(common)
        elif rm and kind != "INNER":
            raise Unsure("it keeps rows of a table without new rows whether or not a new row matches them")
        if kind == "LEFT":                                   # a value of the right side is empty where nothing matched
            right = [(n, Relation({c: (e if e is None or not sources_of(e) & self.moving else None)
                                   for c, e in r.columns.items()}, r.limits, r.moving, r.scans)) for n, r in right]
        if kind in ("SEMI", "ANTI"):
            right = []
        return left + right, limits, lm or rm, _add(ls, rs)

    def _side(self, node, scope):
        try:
            return self.expr(node, scope)
        except Unsure:
            return LOST

    # ---- a query
    def query(self, node, ctes: dict) -> Relation:
        ctes = dict(ctes)
        for e in (node.get("cte_map") or {}).get("map") or []:
            if e["value"].get("aliases"):
                raise Unsure("it renames the columns of a named query in one step")
            body = e["value"].get("query_node") or e["value"]["query"]["node"]
            ctes[e["key"].lower()] = self.query(body, ctes)
        kind = node["type"]
        if kind == "SET_OPERATION_NODE":
            return self._modified(node, self.union(node, ctes))
        if kind != "SELECT_NODE":
            raise Unsure(f"it has a form this rule does not follow ({kind.lower().replace('_', ' ')})")
        scope, limits, moving, scans = self.table(node["from_table"], ctes)
        limits = list(limits)
        if node.get("sample"):
            raise Unsure("it takes a sample")
        if node.get("where_clause"):
            self.expr(node["where_clause"], scope)
        out, windows, grouped = {}, [], False
        aliases: dict = {}
        for it in node["select_list"]:
            if it.get("class") == "STAR":
                for c, e in self.star(it, scope).items():
                    out[c] = e
                continue
            windows += [w for w in _walk(it) if w.get("class") == "WINDOW"]
            name = it.get("alias") or (it["column_names"][-1] if it.get("class") == "COLUMN_REF" else _key(_bare(it))[:80])
            out[name] = self.expr(it, scope, aliases)
            aliases[name] = out[name]
        plain = [it for it in [*node["select_list"], node.get("having"), node.get("qualify")] if it]
        aggregated = any(n.get("class") == "FUNCTION" and str(n.get("function_name")).lower() in self.aggregates
                         and str(n.get("function_name")).lower() not in self.fixed
                         for it in plain for n in _outside_windows(it))
        groups = node.get("group_expressions") or []
        if len(node.get("group_sets") or []) > 1:
            raise Unsure("it groups in several ways at once")
        if node.get("aggregate_handling") == "FORCE_AGGREGATES":
            raise Unsure("it groups by whatever is not summed")
        if groups or aggregated:
            grouped = True
            if moving:
                keys = [self._group(g, node, scope, aliases) for g in groups]
                keys = {_key(k) for k in keys if k is not None and sources_of(k)}
                if not keys:
                    raise Unsure(AGGREGATES_NEED_GROUP)
                limits.append(keys)
        for w in windows + [w for it in (node.get("qualify"),) if it for w in _walk(it) if w.get("class") == "WINDOW"]:
            if not moving:
                continue
            parts = [self.expr(p, scope, aliases) for p in w.get("partitions") or []]
            parts = {_key(p) for p in parts if p is not None and sources_of(p)}
            if not parts:
                raise Unsure("it ranks or adds up rows over the whole table")
            limits.append(parts)
        for it in (node.get("having"), node.get("qualify")):
            if it:
                self.expr(it, scope, aliases)
        if grouped:                                          # a column of a grouped query is one of its keys, or worked out
            keep = {_key(k) for k in (self._group(g, node, scope, aliases) for g in groups) if k is not None}
            out = {c: e if e is not None and (_key(e) in keep or not sources_of(e)) else None for c, e in out.items()}
        return self._modified(node, Relation(out, limits, moving, scans))

    def _group(self, g, node, scope, aliases):
        if g.get("class") == "CONSTANT":                     # GROUP BY 1
            try:
                it = node["select_list"][int(g["literal"]["text"]) - 1]
            except (KeyError, TypeError, ValueError, IndexError):
                raise Unsure("it groups by something this rule does not follow") from None
            return self.expr(it, scope, aliases)
        return self.expr(g, scope, aliases)

    def star(self, it, scope) -> dict:
        if it.get("columns") or it.get("expr"):
            raise Unsure("it picks its columns by a pattern")
        if it.get("rename_list"):
            raise Unsure("it renames columns inside a star")
        out = {}
        want = str(it.get("relation_name") or "").lower()
        gone = {str(x).lower() for x in it.get("exclude_list") or []}
        for x in it.get("qualified_exclude_list") or []:
            gone.add(str(x.get("column") if isinstance(x, dict) else x).lower())
        if it.get("replace_list"):
            raise Unsure("it replaces columns inside a star")
        for n, rel in scope:
            if want and n.lower() != want:
                continue
            for c, e in rel.columns.items():
                if c.lower() not in gone:
                    out[c if c not in out else f"{c}_{len(out)}"] = e
        return out

    def union(self, node, ctes) -> Relation:
        if node.get("setop_type") != "UNION":
            raise Unsure("it keeps what two queries share, or what only one of them has")
        kids = [k for k in (node.get("children") or [node.get("left"), node.get("right")]) if k]
        rels = [self.query(k, ctes) for k in kids]
        width = {len(r.columns) for r in rels}
        if len(width) != 1:
            raise Unsure("it combines two queries with different columns")
        out = {}
        for i, name in enumerate(rels[0].columns):
            es = [list(r.columns.values())[i] for r in rels]
            if any(e is None for e in es) or not all(sources_of(e) for e in es):
                out[name] = None
                continue
            if any(_key(e) != _key(es[0]) for e in es):
                if not all(r.moving for r in rels):
                    out[name] = None
                    continue
                for e in es[1:]:
                    self.same.join(es[0], e)
            out[name] = es[0]
        limits = [x for r in rels for x in r.limits]
        moving = [r.moving for r in rels]
        if any(moving) and not all(moving):                  # the other part's rows would come again with every load
            raise Unsure("it puts rows of a table without new rows beside the new ones")
        scans: dict = {}
        for r in rels:
            for k, v in r.scans.items():
                scans[k] = max(scans.get(k, 0), v)           # each part of a union reads the new rows for itself
        got = Relation(out, limits, any(moving), scans)
        return got if node.get("setop_all") else self._distinct(got)

    def _distinct(self, rel: Relation) -> Relation:
        if not rel.moving:
            return rel
        keys = {_key(e) for e in rel.columns.values() if e is not None and sources_of(e)}
        if not keys:
            raise Unsure("it drops repeated rows over the whole table")
        return Relation(rel.columns, [*rel.limits, keys], rel.moving, rel.scans)

    def _modified(self, node, rel: Relation) -> Relation:
        for m in node.get("modifiers") or []:
            t = m.get("type")
            if t == "ORDER_MODIFIER":
                continue
            if t == "DISTINCT_MODIFIER":
                on = m.get("distinct_on_targets") or []
                if on:
                    raise Unsure("it keeps the first row of a group in a way this rule does not follow")
                rel = self._distinct(rel)
                continue
            raise Unsure("it keeps only a number of rows (limit)")
        return rel


LOST = object()


def _ands(node) -> list:
    if node is None:
        return []
    if node.get("class") == "CONJUNCTION" and node.get("type") == "CONJUNCTION_AND":
        return [p for c in node["children"] for p in _ands(c)]
    return [node]


def _outside_windows(node):
    if isinstance(node, dict):
        if node.get("class") == "WINDOW":
            return
        yield node
        for v in node.values():
            yield from _outside_windows(v)
    elif isinstance(node, list):
        for v in node:
            yield from _outside_windows(v)


# ------------------------------------------------------------------------------- the answer
def judge(ast: dict, tables: dict, moving: set, fixed: set, aggregates: set, types: dict | None = None) -> dict:
    """{"how": append | keys | rebuild, "why": words, "keys": [{"column": the table's column,
    "from": {source: expression over its columns}}]} for a load in which only ``moving`` sources
    have new rows. ``types``: {(source, column): declared type}."""
    reader = Reader(tables, moving, fixed)
    reader.aggregates = aggregates
    try:
        rel = reader.query(ast, {})
        if not rel.moving:
            return {"how": APPEND, "why": "none of what it reads has new rows", "keys": [], "idle": True}
        if not rel.limits:
            return {"how": APPEND, "why": "each of its rows comes from rows of one delivery alone", "keys": []}
        common = None
        for lim in rel.limits:
            roots = {reader.same.root(json.loads(k)) for k in lim}
            common = roots if common is None else common & roots
        if not common:
            return _no("its sums, rankings and matches do not all stay inside the same column")
        keys = []
        used = set()
        for name, e in rel.columns.items():
            if e is None or not sources_of(e):
                continue
            root = reader.same.root(e)
            if root not in common or root in used:
                continue
            members = [m for m in reader.same.members(root)]
            by = {}
            for m in members:
                src = sources_of(m)
                if len(src) != 1:
                    return _no("a column its rows meet on is worked out from two tables")
                s = next(iter(src))
                if s in by and _key(by[s]) != _key(m):
                    return _no("its rows meet on two different columns of one table")
                by[s] = m
            if not set(moving) & set(rel.scans) <= set(by):
                continue
            kinds = {(types or {}).get((n["source"], n["column"])) for m in by.values() for n in _walk(m)
                     if m.get("class") == "BASE" and n.get("class") == "BASE"}
            if len(by) > 1 and len(kinds) > 1:
                return _no("the columns its rows meet on have different types")
            used.add(root)
            keys.append({"column": name, "from": {s: by[s] for s in sorted(by)}})
        if not keys:
            return _no("the column its rows meet on is not a column of the table")
        return {"how": KEYS, "why": "", "keys": keys}
    except Unsure as e:
        return _no(str(e))
    except (KeyError, TypeError, IndexError, AttributeError) as e:
        return _no(f"the query could not be followed ({type(e).__name__})")


def _no(why: str) -> dict:
    return {"how": REBUILD, "why": why, "keys": []}


def ast_of_key(expr: dict) -> dict:
    """The key expression as the parser writes it, over the plain column names of its cleaned table."""
    if isinstance(expr, dict):
        if expr.get("class") == "BASE":
            return {"class": "COLUMN_REF", "type": "COLUMN_REF", "alias": "", "query_location": 0,
                    "query_location_length": 0, "column_names": [expr["column"]]}
        out = {k: ast_of_key(v) for k, v in expr.items()}
        if "class" in out:
            out.setdefault("alias", "")
            out.setdefault("query_location", 0)
            out.setdefault("query_location_length", 0)
        return out
    if isinstance(expr, list):
        return [ast_of_key(v) for v in expr]
    return expr


def plain_column(expr: dict) -> str | None:
    """The column the key is, when it is a delivered column as it is."""
    return expr["column"] if expr.get("class") == "BASE" else None


def words(table: str, got: dict) -> str:
    """The rule in one sentence for a person."""
    if got["how"] == APPEND:
        return f"Only the new rows are added: {got['why']}."
    if got["how"] == KEYS:
        cols = " and ".join(k["column"] for k in got["keys"])
        return (f"Only what the new rows touch is worked out again: every sum, count and match stays inside one "
                f"value of {cols}.")
    return f"The whole table is worked out again inside the storage at every load: {got['why']}."
