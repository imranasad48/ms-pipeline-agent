"""The local build engine's hands: move tables into and out of a DuckDB file.

Run as a program by the Python that has DuckDB (the one dbt is installed in); it imports nothing
of this package, so the system's own environment never needs DuckDB:

    python duck.py <spec.json>

    {"file": "<build.duckdb>", "op": "in",  "tables": [{"schema", "name", "columns": [[name, type]], "rows": "<file>"}]}
    {"file": "<build.duckdb>", "op": "out", "tables": [{"schema", "name", "rows": "<file>"}], "result": "<file>"}
    {"file": "<build.duckdb>", "op": "count", "tables": [{"schema", "name"}], "result": "<file>"}
    {"file": "<build.duckdb>", "op": "query", "sql": "...", "limit": 5, "result": "<file>"}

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


def main(spec_file: str) -> int:
    with open(spec_file) as fh:
        spec = json.load(fh)
    con = duckdb.connect(spec["file"])
    out = {}
    try:
        if spec["op"] == "in":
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
