"""Counterfactual reads for test runs: the same pipeline on the same files, with one deviation undone.

Triage and healing validation (healing/triage.py, healing/heal.py) need to know what a pipeline
would have produced WITHOUT a deviation, and there is no clean copy of the data to ask. The runner
therefore accepts a rewrite plan (``--rewrite plan.json``, never used by a scheduled run): a list
of operations applied to the files as read, between reading and everything else.

    {"op": "counterfactual", "source": id, "files": [rel, ...], "rule": {row rule}}
        the row rule's counterfactual (contracts/rowrules.py) on each listed file
    {"op": "drop_rows", "source": id, "rows": {rel: [record index, ...]}}
        the listed records (and, with "lines": true, the unparseable lines) of those files removed
    {"op": "drop_column", "source": id, "column": name}
        the column removed from every file of the source
    {"op": "fill_column", "source": id, "column": name, "value": v}
        the column present in every file of the source, holding v in every record
    {"op": "add_rows", "source": id, "rows": {rel: [record, ...]}}
        these records added at the end of those files (a probe: does the table keep them?)

An operation that cannot be carried out (no counterfactual exists) fails the extract with
``NoCounterfactual``: the caller reads that as "cannot tell", never as "equal".
"""
from __future__ import annotations

import json
from pathlib import Path

from ..contracts import rowrules as RR


class NoCounterfactual(RuntimeError):
    pass


def _date(period) -> str:
    """The date (or week) a period belongs to: the hours of one day are one date."""
    return str(period or "").split("T", 1)[0]


def apply(plan_path, files: dict, tokens=(), specs: dict | None = None) -> None:
    from ..detection.readers import by_declared_names
    for op in json.loads(Path(plan_path).read_text()):
        fl = files.get(op["source"], [])
        aliases = getattr((specs or {}).get(op["source"]), "aliases", None)
        for f in fl if aliases else []:              # an operation names a column as the contract declares it
            f.columns, f.records = by_declared_names(f.columns, f.records, aliases)
        kind = op["op"]
        if kind == "drop_column":
            for f in fl:
                f.columns = [c for c in f.columns if c != op["column"]]
                f.records = [{k: v for k, v in r.items() if k != op["column"]} for r in f.records]
        elif kind == "fill_column":
            for f in fl:
                if op["column"] not in f.columns:
                    f.columns = [*f.columns, op["column"]]
                f.records = [{**r, op["column"]: op["value"]} for r in f.records]
        elif kind == "add_rows":
            for f in fl:
                more = op.get("rows", {}).get(f.rel) or []
                if more:
                    f.records = [*f.records, *more]
                    f.rows = len(f.records)
        elif kind == "drop_rows":
            for f in fl:
                idx = set(op.get("rows", {}).get(f.rel, []))
                if idx:
                    f.records = [r for i, r in enumerate(f.records) if i not in idx]
                    f.rows = len(f.records)
                if op.get("lines") and f.rel in op.get("rows", {}):
                    f.corrupt = []
        elif kind == "counterfactual":
            rule, names = op["rule"], set(op.get("files") or [])
            if rule.get("rule") == "misfiled":
                if not RR.refile(rule["column"], fl):
                    raise NoCounterfactual(f"{op['source']}: a record's period has no file to move it to")
                for f in fl:
                    f.rows = len(f.records)
                continue
            seen: dict = {}
            dates = {_date(f.period) for f in fl if f.rel in names}   # a key is unique within one date's files
            for f in fl:
                if rule.get("rule") == "repeat" and f.rel not in names:
                    if _date(f.period) not in dates:
                        continue
                    RR.counterfactual(rule, f.records, f.columns, tokens, seen)   # earlier files' keys count
                    continue
                if f.rel not in names:
                    continue
                got = RR.counterfactual(rule, f.records, f.columns, tokens, seen)
                if got is None:
                    raise NoCounterfactual(f"{op['source']}: no counterfactual for {rule.get('rule')} in {f.rel}")
                f.records, f.columns = got
                f.rows = len(f.records)
        else:
            raise ValueError(f"unknown rewrite operation {kind!r}")
