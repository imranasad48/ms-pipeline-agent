"""May this figure be added up, averaged or counted once more? (brief AC2, stage 2.) A fixed rule, asked after every load and
not only when a chart is drafted: a chart can be right with the first file and wrong with the second.

    a sum       of figures that each stand for a group of rows (an average, a middle value, a rate, a number of different
                things, a smallest or largest) is no total of anything
    an average  or middle value of averages, middles or rates is not the average or the middle of the rows
    a number    of different things: where what is counted is only a part of what names a row (a number that starts again
    of things   with every delivery), the same number in another part is another thing

What a column is, comes from the table's own query (dbt/figures.py); what names a record, from the keys the contracts
declare. No name is read and no AI is asked. A single figure per group is only shown, so nothing is wrong with it. What is
not known is not judged."""
from __future__ import annotations

from ..dbt import figures as FG

HINT = " How to draw it right: "                       # what follows is for whoever draws the chart, not for its reader
NO_SUM = (*FG.OF_A_GROUP, FG.DIFFERENT, FG.LEAST)
WORDS = {FG.AVERAGE: "an average", FG.MIDDLE: "a middle value", FG.RATE: "a rate", FG.SEVERAL: "worked out from several rows",
         FG.DIFFERENT: "a number of different things", FG.LEAST: "the smallest or largest of its rows"}


def _info(ref: str, chart: dict, catalog: dict) -> tuple:
    t, c = ref.split(".", 1) if "." in str(ref) else (chart.get("table"), str(ref or ""))
    return t, c, (((catalog["tables"].get(t) or {}).get("columns") or {}).get(c) or {})


def from_the_rows(of, catalog: dict) -> tuple | None:
    """(table, column) of a ready table that holds the delivered values a figure is made of, one by one."""
    for t, info in catalog["tables"].items():
        for c, i in info["columns"].items():
            if of and i.get("made") == FG.ROW and i.get("of") == of and i["kind"] == "number":
                return t, c
    return None


def judge(chart: dict, catalog: dict, total_row: list, groups: list | None) -> tuple:
    """(passed, why not). ``total_row``: [value, n] of all rows; ``groups``: checks.reconcile's row, or None."""
    m = chart.get("measure") or {}
    kind = m.get("kind")
    if kind == "count_distinct":
        return _things(chart, catalog)
    if kind not in ("sum", "avg", "median"):
        return True, ""
    t, c, info = _info(m.get("column"), chart, catalog)
    how = info.get("made")
    bad = NO_SUM if kind == "sum" else FG.OF_A_GROUP
    if how not in bad:
        return True, ""
    if m.get("times") and how in (FG.AVERAGE, FG.RATE) and _info(m["times"], chart, catalog)[2].get("made") in (FG.TOTAL, FG.ROW):
        return True, ""                                       # an average times the number of rows it stands for is their total again
    n = float((total_row[1] if groups is None else groups[5]) or 0)
    if n <= float(1 if groups is None else groups[0] or 0):
        return True, ""                                       # one figure in each: shown as it is
    name = f"“{info.get('name') or c}”"
    there = from_the_rows(info.get("of"), catalog)
    said = {"sum": "it adds up", "avg": "it averages", "median": "it takes the middle of"}[kind]
    return False, (f"{said} {name}, and every {name} is {WORDS[how]} already, each of a group of rows of its own: "
                   + ("added up they are no total" if kind == "sum" else "together they do not give that of all the rows")
                   + HINT + (f"the rows themselves are in {there[0]!r}, column {there[1]!r}: measure them there. Otherwise " if there else "")
                   + "show one figure at a time (grouped and filtered down to one row each), or the smallest or largest")


def _things(chart: dict, catalog: dict) -> tuple:
    m = chart["measure"]
    t, c, info = _info(m.get("column"), chart, catalog)
    pre = f"{t}." if "." in str(m.get("column")) else ""
    g = chart.get("group") or {}
    settled = {str(w) for w in m.get("with") or []} | {f.get("column") for f in chart.get("filters") or [] if f.get("op") == "="}
    if g and (g.get("by") != "time" or (g.get("grain") or "day") == "day"):
        settled.add(g.get("column"))
    left = [p for p in info.get("within") or [] if f"{pre}{p}" not in settled]
    if not left:
        return True, ""
    cols = catalog["tables"][t]["columns"]
    name, parts = f"“{info.get('name') or c}”", " and ".join(f"“{cols[p].get('name') or p}”" for p in left)
    return False, (f"it counts different {name}, and {name} names a row only together with {parts}: the same number in another {parts} is another "
                   f"row, counted here as one" + HINT + f"count them together, \"with\": {[pre + p for p in left]} in the measure")


def for_reader(why: str) -> str:
    """The reason without what only the one who draws the chart needs."""
    said = str(why or "").split(HINT, 1)[0].rstrip(" .")
    return said[:1].upper() + said[1:] + "." if said else ""


def parts_of(keys: list, columns: dict, specs: dict, same=frozenset()) -> dict:
    """{column: [the columns it names a row together with]}: a column that is a source's own key within each of its
    deliveries only, beside the part of the table's key that says which delivery. ``columns``: the table's, with "made"
    and "of"; ``same``: the (source, column) pairs a reference between sources names: such a number is the same thing everywhere."""
    out: dict = {}
    for key in keys:
        for c in key if len(key) > 1 else []:
            i = columns.get(c) or {}
            sid, col = i.get("of") or (None, None)
            s = specs.get(sid)
            if s is None or i.get("made") != FG.ROW or s.delivery == "snapshot" or not s.dated or (col,) not in {tuple(k) for k in s.unique_keys} \
                    or (sid, col) in same:
                continue
            say_when = [p for p in key if p != c and (o := (columns.get(p) or {}).get("of")) and o[0] == sid
                        and (o[1] in FG.PERIOD or columns[p].get("kind") == "time")]
            if say_when:
                out.setdefault(c, say_when)
    return out
