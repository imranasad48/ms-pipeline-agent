"""The local build engine's hands: move tables into and out of a DuckDB file.

Run as a program by the Python that has DuckDB (the one dbt is installed in); it imports nothing
of this package, so the system's own environment never needs DuckDB:

    python duck.py <spec.json>

    {"file": "<build.duckdb>", "op": "in",  "tables": [{"schema", "name", "columns": [[name, type]], "rows": "<file>"}]}
    {"file": "<build.duckdb>", "op": "out", "tables": [{"schema", "name", "rows": "<file>"}], "result": "<file>"}
    {"file": "<build.duckdb>", "op": "count", "tables": [{"schema", "name"}], "result": "<file>"}
    {"file": "<build.duckdb>", "op": "query", "sql": "...", "limit": 5, "result": "<file>"}

    {"file": "<build.duckdb>", "op": "do", "steps": [...], "settings": {name: value}, "result": "<file>"}

"do" takes its steps in order on one connection: {"sql"} runs it; {"ask": name, "sql", "limit"} keeps its
rows under that name; {"into": [schema, name], "columns", "rows": file, "add": bool} puts JSON lines in a
table (made anew unless ``add``); {"rows": file, "sql"} writes what the query gives, one list per row;
{"parse": {name: query}} reads the queries' structure. A failed step undoes everything since "begin".

Rows go in as JSON lines, one object per row, and come out one list per row. "out" writes to ``result`` what each table is:
{"<schema>.<name>": {"columns": [[name, DuckDB type]], "rows": n}}.
"""
import datetime
import decimal
import json
import sys

import duckdb

BATCH = 5000


def plain(v):
    if v is None or isinstance(v, (str, int, float, bool)):
        return v
    if isinstance(v, datetime.datetime):
        return v.isoformat(sep=" ")
    if isinstance(v, (datetime.date, datetime.time)):
        return v.isoformat()
    if isinstance(v, decimal.Decimal):
        return float(v)
    return str(v)


def ident(name: str) -> str:
    return '"' + str(name).replace('"', '""') + '"'


def put_in(con, schema, name, columns, rows, add=False) -> None:
    full = f"{ident(schema)}.{ident(name)}"
    con.execute(f"create schema if not exists {ident(schema)}")
    cols = ", ".join(f"{ident(c)} {typ}" for c, typ in columns)
    if not add:
        con.execute(f"create or replace table {full} ({cols})")
    if rows:
        shape = ", ".join(f"{ident(c)}: '{typ}'" for c, typ in columns)
        names = ", ".join(ident(c) for c, _ in columns)
        con.execute(f"insert into {full} ({names}) select {names} from read_json(?, format='newline_delimited', "
                    f"columns={{{shape}}})", [rows])


def write_out(con, sql, path) -> dict:
    cur = con.execute(sql)
    cols, n = [[d[0], str(d[1])] for d in cur.description], 0
    with open(path, "w") as fh:
        while True:
            rows = cur.fetchmany(BATCH)
            if not rows:
                break
            for r in rows:
                fh.write(json.dumps([plain(v) for v in r]) + "\n")
            n += len(rows)
    return {"columns": cols, "rows": n}


def _fixed_macros(con, fixed: set) -> set:
    """The macros that always give the same answer for the same values. The engine marks no macro: one is as steady
    as the functions its definition is made of. One without an argument tells of the session, not of values."""
    parts: dict = {}
    for name, params, text in con.execute("select lower(function_name), parameters, macro_definition from duckdb_functions() "
                                          "where function_type='macro'").fetchall():
        try:
            tree = json.loads(con.execute("select json_serialize_sql(?)", [f"select {text}"]).fetchone()[0])
        except Exception:                                    # noqa: BLE001  (one that cannot be read is not known)
            tree = {"error": True}
        used, todo = set(), [tree]
        while todo:
            x = todo.pop()
            if isinstance(x, list):
                todo += x
            elif isinstance(x, dict):
                todo += x.values()
                if x.get("class") == "FUNCTION":
                    used.add(str(x.get("function_name")).lower())
                elif x.get("class") in ("SUBQUERY", "WINDOW"):
                    used.add("")                             # it reads more than its arguments
        parts.setdefault(name, []).append({""} if tree.get("error") or not params else used)
    out: set = set()
    while more := {n for n, all_ in parts.items() if n not in out and all(u <= fixed | out for u in all_)}:
        out |= more
    return out


def parsed(con, queries) -> dict:
    """The structure of each query as the engine's own parser reads it, and which functions always give the
    same answer for the same values."""
    ask = lambda how: {str(r[0]).lower() for r in con.execute(                                    # noqa: E731
        f"select distinct function_name from duckdb_functions() where {how}").fetchall()}
    never = ask("function_type='scalar' and stability='VOLATILE'")
    fixed = ask("function_type='scalar' and stability='CONSISTENT'") - never
    return {"queries": {k: json.loads(con.execute("select json_serialize_sql(?)", [q]).fetchone()[0])
                        for k, q in queries.items()},
            "fixed": sorted(fixed | (_fixed_macros(con, fixed) - never)),
            "aggregates": sorted(ask("function_type='aggregate'"))}


def do(con, steps) -> dict:
    out = {}
    for s in steps:
        if "into" in s:
            put_in(con, *s["into"], s["columns"], s.get("rows"), bool(s.get("add")))
        elif "ask" in s:
            cur = con.execute(s["sql"])
            out[s["ask"]] = {"columns": [d[0] for d in cur.description], "types": [str(d[1]) for d in cur.description],
                             "rows": [[plain(v) for v in r] for r in cur.fetchmany(int(s.get("limit") or 1000))]}
        elif "rows" in s:
            out[s["rows"]] = write_out(con, s["sql"], s["rows"])
        elif "parse" in s:
            out["parse"] = parsed(con, s["parse"])
        elif "write" in s:                                   # a parsed expression as SQL text again
            doc = {"error": False, "statements": [{"node": s["node"]}]}
            out[s["write"]] = con.execute("select json_deserialize_sql(?)", [json.dumps(doc)]).fetchone()[0]
        else:
            con.execute(s["sql"])
    return out


def main(spec_file: str) -> int:
    with open(spec_file) as fh:
        spec = json.load(fh)
    con = duckdb.connect(spec["file"])
    out = {}
    try:
        for name, value in (spec.get("settings") or {}).items():
            con.execute(f"set {name}='{value}'")
        if spec["op"] == "do":
            out = do(con, spec["steps"])
        elif spec["op"] == "in":
            for t in spec["tables"]:
                full = f"{ident(t['schema'])}.{ident(t['name'])}"
                con.execute(f"create schema if not exists {ident(t['schema'])}")
                cols = ", ".join(f"{ident(c)} {typ}" for c, typ in t["columns"])
                con.execute(f"create or replace table {full} ({cols})")
                spec_cols = ", ".join(f"{ident(c)}: '{typ}'" for c, typ in t["columns"])
                con.execute(f"insert into {full} select * from read_json(?, format='newline_delimited', "
                            f"columns={{{spec_cols}}})", [t["rows"]])
        elif spec["op"] == "out":
            for t in spec["tables"]:
                full = f"{ident(t['schema'])}.{ident(t['name'])}"
                cur = con.execute(f"select * from {full}")
                cols = [[d[0], str(d[1])] for d in cur.description]
                n = 0
                with open(t["rows"], "w") as fh:
                    while True:
                        rows = cur.fetchmany(BATCH)
                        if not rows:
                            break
                        for r in rows:
                            fh.write(json.dumps([plain(v) for v in r]) + "\n")
                        n += len(rows)
                out[f"{t['schema']}.{t['name']}"] = {"columns": cols, "rows": n}
        elif spec["op"] == "count":
            for t in spec["tables"]:
                full = f"{ident(t['schema'])}.{ident(t['name'])}"
                out[f"{t['schema']}.{t['name']}"] = {"rows": con.execute(f"select count(*) from {full}").fetchone()[0]}
        elif spec["op"] == "query":
            cur = con.execute(spec["sql"])
            cols = [d[0] for d in cur.description]
            out = {"columns": cols, "rows": [[plain(v) for v in r] for r in cur.fetchmany(int(spec.get("limit") or 5))]}
        else:
            raise ValueError(f"unknown op {spec['op']!r}")
    finally:
        con.close()
    if spec.get("result"):
        with open(spec["result"], "w") as fh:
            json.dump(out, fh)
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1]))
