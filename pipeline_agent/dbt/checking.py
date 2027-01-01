"""Every test of a run in one query (docs/dbt.md: "What a run asks of the warehouse").

dbt writes each test as a query that selects the offending rows. Run one by one, a warehouse that
bills each query at least a fixed amount (BigQuery: 10 MiB) bills a run for its number of tests,
however small its tables. So dbt only COMPILES the tests (no query), and the run asks the warehouse
once: one select per test, side by side, each giving its name, its count of offending rows and up
to ``SAMPLE`` of those rows. Every check keeps its own result, count and sample rows.

When that one query cannot run (one test's query is wrong), each test is asked alone, so a check
that could not run says so with the warehouse's own words and every other check still has its
result. Nothing here judges: the pipeline turns the answers into check results.
"""
from __future__ import annotations

import json
from pathlib import Path

from . import engine as E

SAMPLE = 8
WHOLE = 20_000                                 # the rows of the question that is no check (dbt/values.py): all it gives
# A warehouse takes a query of a certain length only (BigQuery: 1 MB of text); the checks of a very wide source are asked in
# as many queries as they need to stay under it. Half of it, because a name can take more bytes than letters.
QUERY_MAX = 500_000
# Neither command builds or replaces a table, so dbt need not list every table of the build's
# datasets before it starts (about two seconds on BigQuery, brief T3). Compiling asks the warehouse
# nothing, but dbt opens a connection for each test, a second each, four at a time by the profile:
# compiled sixteen at a time, twenty tests take two rounds and not five.
QUIET_START = ("--no-populate-cache",)
COMPILE_THREADS = 16


class Answer(dict):
    """{"status": pass | fail | error, "failures": n, "sample": [rows], "message": str}"""


def _most(name: str) -> int:
    """The rows kept of an answer: a sample of a check's, all of what the books on values ask."""
    from .project import values_name
    a, b = values_name("X").split("X")
    return WHOLE if name.startswith(a) and name.endswith(b) else SAMPLE


def summary(dialect: str, name: str, sql: str, sample: int = SAMPLE) -> str:
    """One test as one select: its name, how many rows its query selects, the first few as JSON."""
    body = sql.strip().rstrip(";")
    if dialect == "bigquery":
        rows = f"to_json_string(array_agg(t limit {sample}))"
    else:
        rows = f"cast(to_json(list(t)[1:{sample}]) as varchar)"
    return f"select '{name}' as pa_check, count(*) as pa_failures, {rows} as pa_sample from (\n{body}\n) t"


def combined(dialect: str, parts: dict) -> str:
    """Every test of ``parts`` ({name: compiled query}) in one query."""
    return "\nunion all\n".join(summary(dialect, n, q, _most(n)) for n, q in sorted(parts.items()))


def together(dialect: str, parts: dict, most: int | None = None) -> list:
    """``parts`` in groups, each short enough to be one query; one that is longer by itself is a group of its own."""
    most = QUERY_MAX if most is None else most
    out: list = []
    for n in sorted(parts, key=lambda n: (_most(n) != SAMPLE, n)):      # the books on values last: into whichever has room
        long = len(summary(dialect, n, parts[n], _most(n))) + 12
        into = next((g for g in (out[-1:] if _most(n) == SAMPLE else out) if g[0] + long <= most), None)
        if into is None:
            out.append(into := [0, {}])
        into[0] += long
        into[1][n] = parts[n]
    return [g for _size, g in out]


def compiled(project: Path, names: list) -> dict:
    """{test name: its compiled query} for the tests dbt compiled into ``project``/target."""
    out = {}
    root = Path(project) / "target" / "compiled"
    for name in names:
        hit = next(iter(sorted(root.rglob(f"{name}.sql"))), None) if root.is_dir() else None
        if hit is not None:
            out[name] = hit.read_text()
    return out


def _show(project: Path, sql: str, eng, log) -> tuple:
    """(rows or None, dbt's words, run results) of one query asked through dbt."""
    got = E.run_dbt(project, ["show", *QUIET_START, "--inline", "{% raw %}" + sql + "{% endraw %}", "--limit",
                              "100000", "--output", "json", "--quiet"], eng.env(), eng.variables(), log, timeout=1800)
    text = got.get("printed") or got["output"]
    try:
        doc = json.loads(text[text.index("{"):text.rindex("}") + 1])
        return list(doc.get("show") or []), "", got["results"]
    except ValueError:
        return None, _words(got["output"]), got["results"]


def _words(text: str) -> str:
    lines = [ln.strip() for ln in str(text).splitlines() if ln.strip()]
    first = next((i for i, ln in enumerate(lines) if "rror" in ln or "not found" in ln.lower()), None)
    # from there on: what the warehouse itself says stands on the lines after "Database Error in ..."
    keep = [ln for ln in lines[first:] if not ln.lower().startswith("compiled code at")] if first is not None else lines[-4:]
    return " ".join(keep)[:800] or "dbt printed nothing"


def _answer(row: dict, most: int = SAMPLE) -> Answer:
    n = int(row.get("pa_failures") or 0)
    sample = []
    raw = row.get("pa_sample")
    if raw not in (None, "", "null"):
        try:
            got = json.loads(raw) if isinstance(raw, str) else raw
            sample = [{str(k): (v if isinstance(v, (int, float, bool)) or v is None else str(v)[:80])
                       for k, v in (r or {}).items()} for r in (got or [])][:most]
        except (ValueError, AttributeError):
            sample = []
    return Answer(status="pass" if n == 0 else "fail", failures=n, sample=sample, message="")


def run(project: Path, names: list, eng, log=print) -> tuple:
    """Ask the warehouse for every test of ``names`` in as few queries as it allows. Returns
    ({name: Answer}, [run results of every query asked], queries asked)."""
    project = Path(project)
    if not names:
        return {}, [], 0
    got = E.run_dbt(project, ["compile", *QUIET_START, "--threads", str(COMPILE_THREADS), "--select",
                              *sorted(names)], eng.env(), eng.variables(), log)
    parts = compiled(project, names)
    out = {n: Answer(status="error", failures=0, sample=[],
                     message="dbt could not compile this test: " + _words(got["output"]))
           for n in names if n not in parts}
    if not parts:
        return out, [], 0
    asked, results = 0, []
    for group in together(eng.dialect, parts):
        rows, words, res = _show(project, combined(eng.dialect, group), eng, log)
        asked += 1
        results += res or []
        if rows is not None:
            by = {str(r.get("pa_check")): r for r in rows}
            for n in group:
                out[n] = _answer(by[n], _most(n)) if n in by else Answer(status="error", failures=0, sample=[],
                                                              message="the warehouse gave no answer for this test")
            continue
        log(f"[validate] the tests could not run together ({words[:300]}); asking each alone")
        for n, q in sorted(group.items()):
            rows, words, res = _show(project, summary(eng.dialect, n, q, _most(n)), eng, log)
            asked += 1
            results += res or []
            out[n] = _answer(rows[0], _most(n)) if rows else Answer(status="error", failures=0, sample=[], message=words)
    return out, results, asked
