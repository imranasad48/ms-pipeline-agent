"""How many alerts a proposed rule would raise on the files that are there, counted before the person takes it.

A rule of a limit whose columns all come as they are from ONE source is asked of that source's files: the same
query that will run on the table (business.build_sql), on the same values. What a build works out first (a flag, a
difference of two times, a sum) does not exist yet, so nothing is said of it here; it is counted in the loaded table,
and a rule that would raise many is then offered with its number instead of switched on (decisions.apply)."""
from __future__ import annotations

import datetime as dt
import sqlite3
from pathlib import Path

from .. import business as B

NUMBERS = ("int64", "float64")


def limits() -> dict:
    from ..detection.config import load_config
    return load_config(workspace=False)["alert_rules"]


def _origin(rule: dict, table: dict) -> dict | None:
    """{column id: source column} when every column the rule reads is one source's own; else None."""
    from .agent import _rule_columns
    by, out, sources = {c["id"]: c.get("from") for c in table["columns"]}, {}, set()
    for c in _rule_columns(rule):
        frm = by.get(c)
        if not frm:
            return None
        out[c] = frm["column"]
        sources.add(frm["source"])
    return {"source": sources.pop(), "columns": out} if len(sources) == 1 else None


def countable(rule: dict, table: dict, sources: dict) -> dict | None:
    if rule["kind"] != "limit" or (rule.get("limit") or {}).get("table"):
        return None
    got = _origin(rule, table)
    s = sources.get(got["source"]) if got else None
    if not s or not (s.get("facts") or {}).get("pattern"):
        return None
    kind = {c["name"]: c.get("type") for c in s["facts"].get("columns") or []}
    numbers = [rule["column"], *([rule["limit"]["column"]] if "column" in rule["limit"] else [])]
    return got if all(kind.get(got["columns"][c]) in NUMBERS for c in numbers) else None


def count(rules: list, source: dict, root, restricted=(), as_of: dt.datetime | None = None) -> dict:
    """{rule id: {"alerts", "rows", "of", "files", "all_files"}} of the rules of one source, read in one pass.
    ``rules``: [(rule, {column id: source column})]."""
    from ..profiling import profile as PR
    f, tokens, most = source["facts"], PR._tokens(), limits()["count_rows"]
    need = sorted({c for _, cols in rules for c in cols.values()})
    kind = {c["name"]: c.get("type") or "string" for c in f.get("columns") or []}
    spec = PR._spec(source["format"], f["pattern"], {c: "string" for c in kind}, f.get("reader") or {}, f.get("parts"))
    files, read, rows = source.get("files_there") or [], 0, 0
    con = sqlite3.connect("")                                  # a file of its own that goes with the connection
    try:
        con.execute("CREATE TABLE seen (" + ", ".join(f"c{i}" for i in range(len(need))) + ")")
        for rel in sorted(files, reverse=True):                # the newest first: what a stop leaves out is the oldest
            if rows >= most:
                break
            got = PR._read(spec, Path(root), rel, tokens)
            if not got.readable:
                continue
            con.executemany("INSERT INTO seen VALUES (" + ",".join("?" * len(need)) + ")",
                            ([_value(r.get(c), kind.get(c), tokens) for c in need] for r in got.records or []))
            read, rows = read + 1, rows + len(got.records or [])
        out = {}
        for rule, cols in rules:
            t = rule["table"]
            con.execute(f'CREATE TEMP VIEW "{t}" AS SELECT ' + ", ".join(f'c{need.index(src)} AS "{c}"' for c, src in cols.items()) + " FROM seen")
            try:
                found = B.evaluate_rule(con, rule, as_of or dt.datetime.now(), {t: list(cols)})
                out[rule["id"]] = {"alerts": found.total, "rows": int(found.all_rows), "of": rows, "files": read, "all_files": len(files)}
            except (B.RuleError, sqlite3.Error):
                pass                                           # it is counted in the loaded table
            finally:
                con.execute(f'DROP VIEW "{t}"')
        return out
    finally:
        con.close()


def _value(v, kind, tokens):
    from ..profiling.profile import _null
    if _null(v, tokens):
        return None
    if kind in NUMBERS:
        try:
            return float(v)
        except (TypeError, ValueError):
            return None
    return str(v)


def add(plan: dict, sources: dict, data_root, restricted=(), log=lambda *_: None) -> None:
    """Each alert of the plan with ``would``: what it would raise, or nothing when that is not known yet."""
    tables, by_source = {t["id"]: t for t in plan.get("tables") or []}, {}
    for a in plan.get("alerts") or []:
        a.pop("would", None)
        t = tables.get(a["rule"]["table"])
        got = countable(a["rule"], t, sources) if t else None
        if got:
            by_source.setdefault(got["source"], []).append((a["rule"], got["columns"]))
    for key, rules in by_source.items():
        try:
            s = sources[key]
            found = count(rules, {**s, "files_there": files_of(s, data_root, restricted)}, data_root, restricted)
        except Exception as ex:                                # noqa: BLE001  (a number less; the plan stands)
            log(f"setup: the alerts of {key} could not be counted: {type(ex).__name__}: {ex}")
            continue
        for a in plan["alerts"]:
            if a["rule"]["id"] in found:
                a["would"] = found[a["rule"]["id"]]


def files_of(source: dict, data_root, restricted=()) -> list:
    """The files of a source that are there now, by its pattern."""
    from ..profiling import profile as PR
    from ..runtime.sources import list_files
    f = source["facts"]
    spec = PR._spec(source["format"], f["pattern"], {}, f.get("reader") or {}, f.get("parts"))
    return [x[0] for x in list_files(spec, Path(data_root), restricted)]


def in_words(would: dict | None, treatment: str = "record") -> str:
    """What the page says beside the alert, before it is taken."""
    if not would:
        return ("How many it would raise is counted once its table is built: if they are many I ask you before I switch it on.")
    n, r, of = would["alerts"], would["rows"], would["of"]
    where = ("the files that are there" if would["files"] >= would["all_files"] else
             f"the newest {would['files']:,} of the {would['all_files']:,} files that are there")
    if not n:
        return f"In {where} it would raise none."
    return (f"In {where} it would raise {n:,} alert{'s' if n != 1 else ''} ({r:,} of {of:,} rows).")
