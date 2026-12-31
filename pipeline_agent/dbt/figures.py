"""What kind of figure each column of a ready table is, read from the table's own query (brief AC2, stage 2): so that a
fixed rule can say which of them may be added up or averaged once more, and which may not.

    row        a value of one delivered row, or worked out from one row
    total      a sum or a count of rows: totals add up to a total
    least      the smallest or largest of several
    different  a number of different things: the same thing may be counted in two rows of the table
    average, middle, rate
               stand for a group of rows: the average of two averages is no average of the rows
    several    worked out from several rows in some other way

``made`` gives {column: {"how", "of": [source, its column] or absent}}. A column whose way this does not follow is left
out, and nothing is said about it: never a guess. "of" is there when the figure is made of one delivered column alone."""
from __future__ import annotations

from . import onlynew as ON

ROW, TOTAL, LEAST, DIFFERENT, AVERAGE, MIDDLE, RATE, SEVERAL = ("row", "total", "least", "different", "average", "middle", "rate", "several")
OF_A_GROUP = (AVERAGE, MIDDLE, RATE, SEVERAL)        # no sum and no average of these says anything about the rows
PLACE = "place"                                       # a rank among rows: what a middle value written by hand is picked by
ORDER = (ROW, TOTAL, LEAST, DIFFERENT, RATE, AVERAGE, MIDDLE, SEVERAL)
AVERAGES = ("avg", "mean", "favg", "fmean")
MIDDLES = ("median", "quantile", "quantile_cont", "quantile_disc", "percentile_cont", "percentile_disc", "approx_quantile", "approx_quantiles", "mode")
TOTALS = ("sum", "fsum", "sum_no_overflow", "count", "count_star", "count_if", "countif")
ENDS = ("min", "max")
ONE_OF = ("any_value", "arbitrary", "first", "last", "arg_max", "arg_min", "max_by", "min_by")
RANKS = ("row_number", "rank", "dense_rank", "ntile", "percent_rank", "cume_dist")
PERIOD = ("_period", "_source_file")


class Unknown(Exception):
    pass


def _bases(*got) -> frozenset:
    return frozenset().union(*[g[1] for g in got if g])


def _kids(node: dict) -> list:
    return [k.get("expression") if isinstance(k.get("expression"), dict) else k for k in node.get("arguments") or node.get("children") or []]


class _Open(dict):
    """The columns of a cleaned table; one its declaration does not name is a delivered column too."""

    def __init__(self, sid: str, columns: dict):
        super().__init__({n.lower(): (ROW, frozenset({(sid, c)})) for n, c in columns.items()})
        self.sid = sid


class _Reader:
    def __init__(self, tables: dict, aggregates: set, label):
        self.tables, self.aggregates, self.label = tables, aggregates, label

    # ---- one expression: (how, the delivered columns in it); None for what is written in the query itself
    def expr(self, x: dict, scope: list, own: dict):
        cls = x.get("class")
        if cls in ("CONSTANT", "PARAMETER"):
            return None
        if cls == "COLUMN_REF":
            return self.column(x["column_names"], scope, own)
        if cls == "CAST":
            return self.expr(x["child"], scope, own)
        if cls == "CASE":
            return self.together([self.expr(v, scope, own) for c in x.get("case_checks") or [] for v in [c["then_expr"]]]
                                 + ([self.expr(x["else_expr"], scope, own)] if x.get("else_expr") else []))
        if cls == "WINDOW":
            return self.window(x, scope, own)
        if cls == "FUNCTION":
            return self.function(x, scope, own)
        if cls in ("COMPARISON", "CONJUNCTION", "BETWEEN"):
            return self.together([self.expr(v, scope, own) for v in x.values() if isinstance(v, dict) and v.get("class")]
                                 + [self.expr(v, scope, own) for v in x.get("children") or []])
        if cls == "OPERATOR":
            return self.together([self.expr(v, scope, own) for v in _kids(x)])
        raise Unknown(cls)

    def together(self, got: list):
        got = [g for g in got if g]
        if not got:
            return None
        hows = {g[0] for g in got} - {ROW, PLACE}
        if not hows:
            return PLACE if any(g[0] == PLACE for g in got) else ROW, _bases(*got)
        if len(hows) > 1 and hows & set(OF_A_GROUP):
            return SEVERAL, _bases(*got)
        return max(hows, key=ORDER.index), _bases(*got)

    def function(self, x, scope, own):
        name, kids = str(x.get("function_name") or "").lower(), _kids(x)
        args = [self.expr(k, scope, own) for k in kids]
        if name in ("/", "divide", "//") and len(args) == 2:
            a, b = args
            if b is None or a and a[0] == ROW and b[0] == ROW:
                return self.together(args)
            return RATE, _bases(*args)
        if name == "*" and len(args) == 2 and all(args) and {a[0] for a in args} & set(OF_A_GROUP):
            raise Unknown("a figure of a group times another")
        if name not in self.aggregates:
            return self.together(args)
        inner = self.together(args)
        first, of = (args[0] if args and args[0] else (ROW, frozenset())), _bases(*args)
        if name.startswith("count") and x.get("distinct"):
            return DIFFERENT, of
        if name in ("approx_count_distinct",):
            return DIFFERENT, of
        if name in TOTALS:
            return (SEVERAL if inner and inner[0] in OF_A_GROUP and not name.startswith("count") else TOTAL), of
        if name in AVERAGES:                                   # of the rows picked by their rank: a middle value written by hand
            return MIDDLE if any(self.place(n, scope) for k in kids for n in _refs(k)) else AVERAGE, of
        if name in MIDDLES:
            return MIDDLE, of
        if name in ENDS:                                       # also how a figure is carried through a grouping
            return (LEAST if first[0] in (ROW, PLACE) else first[0]), of
        if name in ONE_OF:
            return first[0], first[1]
        if name in ("string_agg", "list", "array_agg", "bool_or", "bool_and", "logical_or", "logical_and", "group_concat"):
            return ROW, of
        return SEVERAL, of

    def window(self, x, scope, own):
        name = str(x.get("function_name") or "").lower()
        if name in RANKS:
            return PLACE, frozenset()
        got = [self.expr(k, scope, own) for k in _kids(x)]
        of = _bases(*got)
        if name in AVERAGES:
            return AVERAGE, of
        if name in MIDDLES:
            return MIDDLE, of
        if name in ("lag", "lead", "first_value", "last_value", "nth_value", "first", "last"):
            return got[0] if got and got[0] else None
        raise Unknown("a figure of other rows beside each row")

    def column(self, names: list, scope: list, own: dict):
        last = str(names[-1]).lower()
        if len(names) > 1:
            rel = next((r for n, r in scope if n.lower() == str(names[-2]).lower()), None)
            if rel is None:
                raise Unknown(".".join(names))
            return self.of(rel, last)
        for _n, rel in scope:
            if last in rel:
                return self.of(rel, last)
        if last in own:
            return own[last]
        wide = [r for _n, r in scope if isinstance(r, _Open)]
        if len(wide) == 1:
            return self.of(wide[0], last)
        raise Unknown(last)

    @staticmethod
    def of(rel: dict, name: str):
        if name not in rel and isinstance(rel, _Open):
            return ROW, frozenset({(rel.sid, name)})
        got = rel.get(name, Unknown)
        if got is Unknown:
            raise Unknown(name)
        return got

    # ---- what a query reads, and what it gives
    def table(self, ref: dict, ctes: dict) -> list:
        kind = ref.get("type")
        if kind == "BASE_TABLE":
            name = str(ref["table_name"])
            known = ref.get("alias") or name
            if not ref.get("schema_name") and name.lower() in ctes:
                return [(known, ctes[name.lower()])]
            sid = self.label(str(ref.get("schema_name") or ""), name).lower()
            if sid not in self.tables:
                return [(known, {})]
            return [(known, _Open(*self.tables[sid]))]
        if kind == "SUBQUERY":
            return [(ref.get("alias") or "", self.query(ref["subquery"]["node"], ctes))]
        if kind == "JOIN":
            return self.table(ref["left"], ctes) + self.table(ref["right"], ctes)
        return []

    def query(self, node: dict, ctes: dict) -> dict:
        ctes = dict(ctes)
        for c in (node.get("cte_map") or {}).get("map") or []:
            ctes[str(c["key"]).lower()] = self.query(c["value"].get("query_node") or c["value"]["query"]["node"], ctes)
        if node.get("type") == "SET_OPERATION_NODE":
            parts = [self.query(k, ctes) for k in (node.get("children") or [node.get("left"), node.get("right")]) if k]
            out = {}
            for i, name in enumerate(parts[0]):
                same = [list(p.values())[i] if i < len(p) else Unknown for p in parts]
                out[name] = Unknown if Unknown in same else self.together(same)
            return out
        if node.get("type") != "SELECT_NODE":
            return {}
        scope = self.table(node.get("from_table") or {}, ctes)
        out: dict = {}
        by_place = any(self.place(n, scope) for n in _refs([node.get("where_clause"), node.get("qualify")]))
        for it in node.get("select_list") or []:
            if it.get("class") == "STAR":
                want = str(it.get("relation_name") or "").lower()
                gone = {str(x).lower() for x in it.get("exclude_list") or []}
                for n, rel in scope:
                    if not want or n.lower() == want:
                        out.update({c: f for c, f in rel.items() if c not in gone and c not in out})
                continue
            name = str(it.get("alias") or (it["column_names"][-1] if it.get("class") == "COLUMN_REF" else "")).lower()
            try:
                got = self.expr(it, scope, {k: v for k, v in out.items() if v is not Unknown})
                out[name] = (MIDDLE, got[1]) if by_place and got and got[0] == AVERAGE else got
            except Unknown:
                out[name] = Unknown
        return out

    def place(self, names, scope) -> bool:
        try:
            got = self.column(names, scope, {})
        except Unknown:
            return False
        return bool(got) and got[0] == PLACE


def _refs(node):
    if isinstance(node, dict):
        if node.get("class") == "COLUMN_REF":
            yield node["column_names"]
        for v in node.values():
            yield from _refs(v)
    elif isinstance(node, list):
        for v in node:
            yield from _refs(v)


def made(sql: str, raw: dict, columns: list, parse, label=lambda _s, t: t) -> dict:
    """What every column of a table is (the module's text). ``label``: the source a table the query reads is."""
    got = parse({"q": sql})
    doc = got["queries"]["q"]
    if doc.get("error"):
        return {}
    tables = {str(s["id"]).lower(): (str(s["id"]), {**{n: c for c, n in ON.stored(s).items()}, **{p: p for p in (*PERIOD, "_row")}})
              for s in raw["sources"]}
    try:
        by = _Reader(tables, {str(a).lower() for a in got["aggregates"]}, label).query(doc["statements"][0]["node"], {})
    except (KeyError, IndexError, TypeError, AttributeError):     # a form of query this does not know: nothing is said
        return {}
    out = {}
    for c, _k in columns:
        f = by.get(c.lower(), Unknown)
        if f is Unknown or f is None:
            continue
        out[c] = {"how": ROW if f[0] == PLACE else f[0], **({"of": list(next(iter(f[1])))} if len(f[1]) == 1 else {})}
    return out
