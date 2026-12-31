"""What the files of a staged dbt pipeline must look like before anything is built from them
(docs/dbt-models.md): the file set, and the rules for a model or a custom check's query.

A model is one `select`. It reads cleaned tables of the contract's own sources and helper models
of its own pipeline through `ref`, and uses the platform's macros (`pa_...`); it has no other
template code, names no place (schema, dataset, file) and makes no statement that changes
anything. The rules are checked on the text; what a query does is then proven by the test run."""
from __future__ import annotations

import re
from pathlib import Path

from ..contracts import shared as SH
from ..dbt import ownclock as OC
from ..dbt import project as P

IGNORED_TOP = {"context", "scratch", "agent_out", ".claude", "case"}
STATEMENTS = ("create", "insert", "update", "delete", "merge", "drop", "alter", "truncate", "grant", "revoke",
              "call", "execute", "declare", "export", "load", "copy", "attach", "install", "pragma", "set")
ENGINE_ONLY = {            # what one engine has and the other does not, and what to write instead
    r"::": "`::` casts: write cast(x as {{ pa_type('...') }})",
    r"\bsafe_cast\s*\(": "safe_cast: write {{ pa_try('x', 'kind') }}",
    r"\btry_cast\s*\(": "try_cast: write {{ pa_try('x', 'kind') }}",
    r"\bregexp_[a-z_]+\s*\(": "regexp functions: write {{ pa_matches(...) }} or {{ pa_regex_replace(...) }}",
    r"\b(strftime|strptime|format_date|format_timestamp|parse_date|parse_timestamp|to_char)\s*\(":
        "date formatting functions: dates in cleaned are ISO text; use {{ pa_date(...) }} or {{ pa_instant('x', '<source id>') }}",
    r"\b(date_trunc|datetime_trunc|timestamp_trunc|datediff|date_diff|timestamp_diff|date_add|date_sub|dateadd)\s*\(":
        "date arithmetic functions: write {{ pa_days_between(...) }} or {{ pa_seconds_between(...) }}",
    r"\b(string_agg|listagg|group_concat|array_agg)\s*\(": "write {{ pa_string_agg(...) }}",
    r"\bqualify\b": "qualify: filter a window function in an outer select",
    r"\bilike\b": "ilike: compare lower(x) with like",
    r"//": "`//`: write {{ pa_div('a', 'b') }}",
    r"\b[lr]?trim\s*\(": "trim: each engine removes different characters (one leaves tabs and line ends, the "
                         "other removes them); write {{ pa_strip('x') }}",
    r"\b(exclude|except)\s*\(": "select * except/exclude: name the columns",
}
TAG = re.compile(r"\{\{(.*?)\}\}", re.S)
REF = re.compile(r"^\s*ref\(\s*(['\"])([A-Za-z0-9_]+)\1\s*\)\s*$")
MACRO = re.compile(r"^\s*(pa_[a-z_]+)\s*\(.*\)\s*$", re.S)
NOT_FOR_MODELS = {"pa_cleaned", "pa_misfits", "pa_space"}              # the platform's own, for the tables it writes


def macros() -> set:
    """The names of the platform's macros a model may call."""
    out = set()
    for f in sorted((P.LIB / "macros").glob("*.sql")):
        out |= set(re.findall(r"\{%-?\s*macro\s+(pa_[a-z_]+)\s*\(", f.read_text()))
    return out - NOT_FOR_MODELS


def _strip_comments(sql: str) -> str:
    sql = re.sub(r"/\*.*?\*/", " ", sql, flags=re.S)
    return re.sub(r"--[^\n]*", " ", sql)


def _strip_literals(sql: str) -> str:
    return re.sub(r"'(?:[^'\\]|\\.|'')*'", "''", sql)


def query_problems(name: str, sql: str, may_ref: set, allowed_macros: set) -> list:
    """Why this text is not a model (or a custom check's query) the platform builds ([] = it is)."""
    out = []
    body = _strip_comments(sql)
    if "{%" in body or "{#" in body:
        out.append(f"{name}: template blocks ({{% ... %}}, {{# ... #}}) are not allowed; only "
                   "{{ ref('...') }} and the platform's {{ pa_...(...) }} macros")
    refs = []
    for m in TAG.finditer(body):
        inner = m.group(1)
        r = REF.match(inner)
        if r:
            refs.append(r.group(2))
            if r.group(2) not in may_ref:
                out.append(f"{name}: ref('{r.group(2)}') is not a table this pipeline may read (it may read: "
                           + ", ".join(sorted(may_ref)) + ")")
            continue
        k = MACRO.match(inner)
        if k and k.group(1) in allowed_macros:
            continue
        out.append(f"{name}: {{{{ {inner.strip()[:60]} }}}} is not allowed; only ref('...') and the platform's "
                   "pa_ macros (docs/dbt-models.md)")
    plain = _strip_literals(TAG.sub(" x ", body)).lower()
    if not re.match(r"^\s*(with|select)\b", plain):
        out.append(f"{name}: a model is one select (it starts with `select` or `with`)")
    if ";" in plain:
        out.append(f"{name}: no `;`: a model is one select")
    for w in STATEMENTS:
        if re.search(rf"(^|[\s(]){w}\s+(table|into|from|view|schema|database|or\s+replace|function|extension)\b", plain):
            out.append(f"{name}: a model only selects; `{w}` statements are not allowed")
    for pat, say in ENGINE_ONLY.items():
        if re.search(pat, plain):
            out.append(f"{name}: not available in every engine: {say}")
    for fn in OC.calls(sql):
        out.append(f"{name}: {fn} is the warehouse's own clock, not this workspace's day: write {{{{ pa_today() }}}} "
                   "(the day as ISO text); how late or how old something is at an instant comes from the data")
    if re.search(r"\b(from|join)\s+[`\"]?[a-z_][a-z0-9_\-]*[`\"]?\.[`\"]?[a-z_]", plain):
        out.append(f"{name}: a model names no schema or dataset: read tables through ref('...')")
    if not refs:
        out.append(f"{name}: it reads no table (use {{{{ ref('cleaned_<source id>') }}}})")
    return out


WORD = r"'((?:[^'\\]|\\.|'')*)'"
TO_NOTHING = (re.compile(r"\bnullif\s*\((?P<of>[^']*?),\s*" + WORD + r"\s*\)", re.I | re.S),
              re.compile(r"\bwhen\b(?P<of>(?:(?!\bthen\b|\bwhen\b)[^'])*?)(?:=|\bin\s*\()\s*(?P<words>" + WORD + r"(?:\s*,\s*" + WORD
                         + r")*)\s*\)?\s*then\s+null\b", re.I | re.S))


def emptied_words(sql: str) -> set:
    """The words a query itself turns into nothing: nullif(x, 'word'), case when x = 'word' then null."""
    body = _strip_comments(sql)
    out = {m.group(2) for m in TO_NOTHING[0].finditer(body)}
    for m in TO_NOTHING[1].finditer(body):
        out |= {w.group(1) for w in re.finditer(WORD, m.group("words"))}
    return {w.strip() for w in out if w.strip()}


def word_problems(folder: Path, before: Path | None) -> list:
    """A word means the same in every table (brief AC2, stage 2), so a model does not decide on its own that one means
    nothing. What the version in use (``before``) already did stays as it is: a table made earlier can still be changed."""
    had = set()
    for p in P.model_files(before) if before is not None and Path(before).is_dir() else []:
        had |= emptied_words(p.read_text())
    out = []
    for p in P.model_files(folder):
        for w in sorted(emptied_words(p.read_text()) - had):
            out.append(f"models/{p.name}: it turns the text '{w}' into nothing by itself, so another table of the same source would still show "
                       "it. A text that stands for \"no value\" is declared where the source is declared (missing_values: {<column>: ['"
                       f"{w}']}}). Where the declaration is shared and in use already, keep the text as it is and say it in notes.json: its owner "
                       "answers it for every table on the page of the source")
    return out


def file_set(staging: Path, pid: str) -> tuple:
    """(errors, files found) for the staged files of a dbt pipeline."""
    staging = Path(staging)
    found, errors = [], []
    for p in sorted(staging.rglob("*")):
        rel = p.relative_to(staging).as_posix()
        if p.is_dir() or rel.split("/")[0] in IGNORED_TOP or "__pycache__" in rel.split("/") or p.name == ".DS_Store":
            continue
        found.append(rel)
    base = f"pipelines/{pid}/"
    for rel in (f"contracts/{pid}.yaml", base + "pipeline.py"):
        if rel not in found:
            errors.append(f"missing {rel}")
    if not any(re.fullmatch(re.escape(base) + r"models/[A-Za-z0-9_]+\.sql", r) for r in found):
        errors.append(f"missing {base}models/<table>.sql (the model of the destination table)")
    for rel in found:
        if rel in (f"contracts/{pid}.yaml", base + "pipeline.py", f"contracts/{SH.DIR}/{SH.FILE}", "names.json", "notes.json"):
            continue
        if re.fullmatch(re.escape(base) + r"(models|tests)/[A-Za-z0-9_]+\.sql", rel):
            continue
        if rel == f"pipelines/{pid}_dag.py":
            errors.append(f"{rel}: the platform writes the DAG file; remove it")
            continue
        errors.append(f"unexpected file {rel} (a dbt pipeline is contracts/{pid}.yaml, {base}models/*.sql and "
                      f"{base}tests/<custom check id>.sql)")
    f = staging / base / "pipeline.py"
    if f.is_file() and f.read_text() != P.pipeline_file_text(pid):
        errors.append(f"{base}pipeline.py is written by the platform and must not be changed")
    return errors, found


def rules(staging: Path, pid: str, raw: dict, before: Path | None | bool = None) -> list:
    """The rules for the staged models and custom checks of a dbt pipeline, given its contract. ``before``: the folder
    of the version in use, when there is one; False: a conversion, whose words are those of the pipeline it takes over."""
    folder = Path(staging) / "pipelines" / pid
    out = list(P.problems(raw, folder)) + (word_problems(folder, before) if before is not False else [])
    sources = [str(s["id"]) for s in raw.get("sources") or []]
    models = {p.stem: p for p in P.model_files(folder)}
    helpers = {n for n in models if n.startswith(f"{pid}__")}
    cleaned = {P.cleaned_name(s) for s in sources}
    allowed = macros()
    for name, p in sorted(models.items()):
        out += query_problems(f"models/{name}.sql", p.read_text(), cleaned | (helpers - {name}), allowed)
    kept = set(P.ready_tables(raw))
    for p in P.test_files(folder):
        out += query_problems(f"tests/{p.stem}.sql", p.read_text(), cleaned | helpers | kept, allowed)
    return out
