"""The dbt project of a workspace: written by the system from the contracts and the pipelines'
models, never by hand (docs/dbt.md).

    <project>/dbt_project.yml, profiles.yml      fixed text (no name of a place, no secret: where a
                                                 run builds and who it is come from its environment)
    <project>/macros/                            the system's macros (pipeline_agent/dbt/lib)
    <project>/models/raw/sources.yml             one raw table per source, as landed
    <project>/models/cleaned/cleaned_<source>.sql, cleaned.yml
                                                 one typed table per source, from its declaration
    <project>/models/ready/<pipeline>/           the pipeline's own models (pipelines/<id>/models),
                                                 and <pipeline>.yml: its contract's checks as tests
    <project>/tests/<pipeline>__<check>.sql      the pipeline's custom checks (pipelines/<id>/tests)
    <project>/pa_checks.json                     which check of which contract each test is

``assemble`` writes all of it for the pipelines named; the same contracts and models always give
the same files, byte for byte. A run assembles the project of its one pipeline in its scratch
folder; ``pa dbt sync`` keeps the project of every dbt pipeline in <workspace>/dbt.
"""
from __future__ import annotations

import hashlib
import json
import re
import shutil
from pathlib import Path

import yaml

LIB = Path(__file__).resolve().parent / "lib"
PROJECT = "pa_workspace"
RAW_SOURCE = "pa_raw"
VERSION = "1"                                  # of what is generated: a change rebuilds every dbt pipeline
NAME_RE = re.compile(r"^[A-Za-z][A-Za-z0-9_]*$")
GENERIC = {"row_count": "pa_row_count", "unique": "pa_unique", "not_null": "pa_not_null", "columns": "pa_columns",
           "accepted_values": "pa_accepted_values", "range": "pa_range", "format": "pa_format",
           "foreign_key": "pa_foreign_key", "reconcile": "pa_reconcile"}
RAW_TEST, CLEANED_TEST = "lines_parsed", "types_hold"

PROJECT_YML = f"""# Written by the system (pipeline_agent/dbt/project.py). Do not edit: it is written again.
name: {PROJECT}
version: "1.0"
config-version: 2
profile: pa
model-paths: [models]
macro-paths: [macros]
test-paths: [tests]
target-path: target
clean-targets: [target]
flags:
  send_anonymous_usage_stats: false
  require_generic_test_arguments_property: true
models:
  {PROJECT}:
    +materialized: table
    cleaned:
      +meta: {{pa_layer: cleaned}}
    ready:
      +meta: {{pa_layer: ready}}
      +materialized: ephemeral
"""

PROFILES_YML = """# Written by the system (pipeline_agent/dbt/project.py). It names no place and holds no secret:
# a run states where it builds, and the short-lived token it was given, in its environment.
pa:
  target: "{{ env_var('PA_DBT_TARGET', 'local') }}"
  outputs:
    local:
      type: duckdb
      path: "{{ env_var('PA_DBT_PATH', 'build.duckdb') }}"
      schema: main
      threads: 1
      settings:
        TimeZone: UTC
    bigquery:
      type: bigquery
      method: oauth-secrets
      token: "{{ env_var('PA_DBT_TOKEN', '') }}"
      project: "{{ env_var('PA_DBT_PROJECT', '') }}"
      dataset: "{{ env_var('PA_DBT_DATASET', '') }}"
      location: "{{ env_var('PA_DBT_LOCATION', '') }}"
      threads: 4
      priority: interactive
      job_execution_timeout_seconds: 900
      job_retries: 1
      maximum_bytes_billed: "{{ env_var('PA_DBT_MAX_BYTES', '10737418240') | int }}"
"""


class ProjectError(ValueError):
    """The contracts and models cannot be made into a dbt project (the message says why)."""


def pipeline_file_text(pipeline_id: str) -> str:
    """The one Python file of a dbt pipeline: it only says that the folder beside it is one."""
    return (f'"""Pipeline {pipeline_id}: built by dbt from the models beside this file, under '
            f'contracts/{pipeline_id}.yaml (docs/dbt.md)."""\n'
            "from pipeline_agent.dbt import DbtPipeline\n\n"
            f'pipeline = DbtPipeline("{pipeline_id}", __file__)\n')


def cleaned_name(source_id: str) -> str:
    """The dbt model of a source's cleaned table (the table itself is named after the source)."""
    return f"cleaned_{source_id}"


def _cleaned_name(source_id: str) -> str:
    return cleaned_name(source_id)


def kept_name(pipeline_id: str, source_id: str) -> str:
    """The model of the rows of a source a pipeline keeps after its quarantine rules (docs/dbt.md):
    its own models read this instead of the shared cleaned table."""
    return f"{pipeline_id}__kept__{source_id}"


def setaside_sources(raw: dict) -> list:
    """The sources whose rows this contract's quarantine rules may set aside (not unparseable lines,
    which never reach the cleaned table)."""
    return sorted({str(r["source"]) for r in raw.get("quarantine") or []
                   if isinstance(r, dict) and r.get("rule") != "unparseable" and r.get("source")})


def kept_sql(pipeline_id: str, source_id: str) -> str:
    """The kept-rows model: the cleaned table without the rows the rules set aside. Which ones is data and not part
    of the model: a table of row numbers beside the build (dbt/aside.py)."""
    return (f"{{{{#- Written by the system: the rows of {source_id} that {pipeline_id} keeps after its quarantine "
            "rules. Do not edit. -#}}\n"
            "{{ config(materialized='view') }}\n" + f"select c.* from {{{{ ref('{cleaned_name(source_id)}') }}}} c\n"
            f"where not exists (select 1 from {{{{ pa_aside({json.dumps(source_id)}) }}}} a\n"
            "                  where a.source_file = c._source_file and a.pa_row = c._row)\n").replace("{{#-", "{#-").replace("-#}}", "-#}")


_REF = re.compile(r"""ref\(\s*['"]cleaned_([A-Za-z0-9_]+)['"]\s*\)""")


def read_kept(pipeline_id: str, text: str, sources: list) -> str:
    """A pipeline model with its reads of a source that has quarantine rules turned to the kept rows."""
    return _REF.sub(lambda m: f"ref('{kept_name(pipeline_id, m.group(1))}')" if m.group(1) in sources else m.group(0),
                    text)


_ROUND = re.compile(r"\bround\s*\(", re.I)


def one_rounding(sql: str) -> str:
    """``round(x, n)`` written so that a table and its check round the same value to the same result
    (brief X8). A sum of floats carries noise in its last digits that depends on the order of the rows:
    where the true value is half a cent, the table came out at 0.01 and its check at 0.02. The noise is
    rounded away first (four digits further than asked), then the value. Text in quotes and comments
    are left as they are, and so is a ``round`` without a plain number of digits."""
    out, i = [], 0
    while i < len(sql):
        skip = re.compile(r"'(?:[^'\\]|\\.|'')*'|--[^\n]*|/\*.*?\*/", re.S).match(sql, i)
        if skip:
            out.append(skip.group(0))
            i = skip.end()
            continue
        m = _ROUND.match(sql, i)
        if not m or (i and (sql[i - 1].isalnum() or sql[i - 1] in "_.")):
            out.append(sql[i])
            i += 1
            continue
        depth, j, comma, quote = 1, m.end(), None, None
        while j < len(sql) and depth:                       # to its closing bracket; the last comma of its own level
            c = sql[j]
            if quote:
                quote = None if c == quote else quote
            elif c in "'\"":
                quote = c
            elif c in "([{":
                depth += 1
            elif c in ")]}":
                depth -= 1
            elif c == "," and depth == 1:
                comma = j
            j += 1
        digits = sql[comma + 1:j - 1].strip() if comma is not None and not depth else ""
        if depth or not re.fullmatch(r"\d{1,2}", digits):
            out.append(m.group(0))
            i = m.end()
            continue
        out.append(f"round(round({one_rounding(sql[m.end():comma])}, {int(digits) + 4}), {digits})")
        i = j
    return "".join(out)


def test_name(owner: str, check_id: str) -> str:
    return re.sub(r"[^A-Za-z0-9_]", "_", f"{owner}__{check_id}")


def values_name(source_id: str) -> str:
    """The question what typing does to the values of a source (dbt/values.py), under the name dbt keeps it."""
    return test_name(f"cleaned__{source_id}", "values_read")


def ready_tables(raw: dict) -> list:
    from ..contracts import kinds as K
    return K.tables(raw)[K.READY]


def model_files(folder: Path) -> list:
    d = Path(folder) / "models"
    return sorted(p for p in d.glob("*.sql")) if d.is_dir() else []


def test_files(folder: Path) -> list:
    d = Path(folder) / "tests"
    return sorted(p for p in d.glob("*.sql")) if d.is_dir() else []


def problems(raw: dict, folder: Path) -> list:
    """Why this contract and this pipeline folder do not make a dbt pipeline ([] = they do)."""
    pid = str(raw.get("pipeline_id"))
    out = []
    ready = ready_tables(raw)
    have = {p.stem for p in model_files(folder)}
    for t in ready:
        if t not in have:
            out.append(f"the contract keeps the table {t!r} but pipelines/{pid}/models/{t}.sql is not there")
    for name in sorted(have - set(ready)):
        if not name.startswith(f"{pid}__"):
            out.append(f"models/{name}.sql is not a table the contract keeps: a helper model is named "
                       f"{pid}__<something> (it is built inside the tables that use it, not kept)")
    sources = {str(s["id"]) for s in raw.get("sources") or []}
    for name in sorted(have):
        if name.startswith("cleaned_") or name in sources and name not in ready:
            out.append(f"models/{name}.sql has a name the system keeps for a source's table")
    custom = {str(c["id"]) for c in raw.get("validation_checks") or [] if c.get("type") == "custom"}
    tests = {p.stem for p in test_files(folder)}
    for cid in sorted(custom - tests):
        out.append(f"the custom check {cid!r} has no pipelines/{pid}/tests/{cid}.sql (a query that selects the "
                   "offending rows)")
    for name in sorted(tests - custom):
        out.append(f"tests/{name}.sql is not a custom check of the contract: it would never run")
    for c in raw.get("validation_checks") or []:
        p = c.get("params") or {}
        for sid in filter(None, [p.get("equals_rows_of"), (p.get("equals_distinct_of") or {}).get("source"),
                                 p.get("source") if c.get("type") in ("foreign_key", "reconcile") else None,
                                 (p.get("times") or {}).get("of")]):
            if sid not in sources:
                out.append(f"check {c.get('id')!r} reads the source {sid!r}, which this contract does not declare")
    return out


def _check_test(pid: str, check: dict, aside=(), sources: dict | None = None) -> dict:
    """A contract check as a generic dbt test; a source the contract's quarantine rules set rows
    aside from is read as the rows kept, as the Python runtime counts the rows read."""
    p = dict(check.get("params") or {})
    typ = check["type"]
    cleaned_name = lambda sid: kept_name(pid, sid) if sid in aside else _cleaned_name(sid)   # noqa: E731
    if typ == "row_count":
        if p.get("equals_rows_of"):
            p["equals_rows_of"] = cleaned_name(p["equals_rows_of"])
        if p.get("equals_distinct_of"):
            from ..contracts.kinds import one_row_per_record
            eq = p["equals_distinct_of"]
            p["equals_distinct_of"] = {"source": cleaned_name(eq["source"]), "columns": list(eq["columns"])}
            if one_row_per_record((sources or {}).get(str(eq["source"])), eq["columns"]):
                p["equals_distinct_of"]["one_per_record"] = True
    if typ == "reconcile":                                # the check's words may name the source by its id, wherever it is kept
        p["named"] = str(p["source"])
        if p.get("where"):                                # dbt keeps the word "where" for itself: it would filter the finished table
            p["only"] = p.pop("where")
        if (p.get("times") or {}).get("of"):
            p["times"] = {**p["times"], "of": cleaned_name(p["times"]["of"])}
    if typ in ("foreign_key", "reconcile"):
        p["source"] = cleaned_name(p["source"])
    body = {"name": test_name(pid, check["id"])}
    if p:
        body["arguments"] = p
    return {GENERIC[typ]: body}


def _dump(doc) -> str:
    return ("# Written by the system (pipeline_agent/dbt/project.py). Do not edit: it is written again.\n"
            + yaml.safe_dump(json.loads(json.dumps(doc, default=str)), sort_keys=False, allow_unicode=True, width=110))


from .. import columns as COL  # noqa: E402
from .. import moments as MO  # noqa: E402


def zone_vars(contracts: dict, sources: dict) -> dict:
    """What ``pa_instant`` must know: whose clock each source's moments are, and which pipelines' contracts
    state it for every source that needs one (for those no wall clock may be kept as an instant)."""
    zones = {sid: s["time_zone"] for sid, s in sorted(sources.items()) if s.get("time_zone")}
    stated = [pid for pid, raw in sorted(contracts.items()) if raw.get("zones") == "stated"
              or any(s.get("time_zone") for s in raw.get("sources") or [])]
    return {**({"pa_zones": zones} if zones else {}), **({"pa_zones_stated": stated} if stated else {})}


def how_read(s: dict, names: dict, known: dict | None) -> dict:
    """What the cleaned table of a source is told beyond names and types (macro ``pa_cleaned``: ``how``)."""
    how = {k: v for k, v in COL.reading(s, known).items() if v}
    said = {"missing": {names[c]: [str(x).strip() for x in v] for c, v in (s.get("missing_values") or {}).items() if c in names},
            "values": {names[c]: [str(x).strip() for x in v] for c, v in (s.get("read_as_values") or {}).items() if c in names},
            "written": {names[c]: [MO.for_sql(p) for p in ps] for c, ps in (s.get("written_as") or {}).items() if c in names},
            "units": {r: list(u) for d, u in COL.units(s).items() for r in {(known or {}).get(d) or COL.plain(d)}},
            "zone": s.get("time_zone") if s.get("time_zone") != MO.UNKNOWN else None}
    return {**how, **{k: v for k, v in said.items() if v}}


def assemble(project: Path, contracts: dict, folders: dict, known: dict | None = None) -> dict:
    """Write the dbt project of these pipelines into ``project`` (emptied first, except dbt's own
    target and logs). ``contracts``: {pipeline id: contract as read, shared sources resolved};
    ``folders``: {pipeline id: its folder (models/, tests/)}. Returns what was written:
    {"checks": {test name: {"pipeline_id", "check_id", "type", "layer", "table", "description"}},
     "tables": {pipeline id: {"raw": [...], "cleaned": [...], "ready": [...]}}, "fingerprint"}."""
    from ..contracts import kinds as K
    project = Path(project)
    bad = []
    for pid, raw in sorted(contracts.items()):
        if not K.is_dbt(raw):
            bad.append(f"{pid} is not a dbt pipeline")
        bad += [f"{pid}: {m}" for m in problems(raw, folders[pid])]
    if bad:
        raise ProjectError("; ".join(bad))
    for sub in ("models", "macros", "tests"):
        shutil.rmtree(project / sub, ignore_errors=True)
    for sub in ("models/raw", "models/cleaned", "models/ready", "macros", "tests"):
        (project / sub).mkdir(parents=True, exist_ok=True)
    (project / "dbt_project.yml").write_text(PROJECT_YML)
    (project / "profiles.yml").write_text(PROFILES_YML)
    for m in sorted((LIB / "macros").glob("*.sql")):
        (project / "macros" / m.name).write_text(m.read_text())

    sources: dict = {}                                    # source id -> its declaration (the first by pipeline id)
    for pid, raw in sorted(contracts.items()):
        for s in raw.get("sources") or []:
            sources.setdefault(str(s["id"]), s)
    if told := zone_vars(contracts, sources):
        (project / "dbt_project.yml").write_text(PROJECT_YML + "vars: " + json.dumps(told, sort_keys=True) + "\n")
    checks: dict = {}
    src_doc = {"version": 2, "sources": [{"name": RAW_SOURCE, "schema": "{{ var('pa_raw_schema', 'raw') }}",
                                          "tables": []}]}
    cleaned_doc = {"version": 2, "models": []}
    for sid, s in sorted(sources.items()):
        # a column is known in cleaned by its stored name (an identifier in every engine: columns.py)
        names = COL.stored(s)
        schema = {names[c]: str(t) for c, t in (s.get("expected_schema") or {}).items()}
        aliases = {names[c]: more for c, ns in COL.other_delivered(s).items() if c in names
                   for more in [[r for r in dict.fromkeys(COL.plain(n) for n in ns) if r.lower() != names[c].lower()]] if more}
        how = how_read(s, names, (known or {}).get(sid))
        more = "".join(f", {json.dumps(x)}" for x in ([aliases, how] if how else [aliases] if aliases else []))
        raw_test, cl_test = test_name(f"raw__{sid}", RAW_TEST), test_name(f"cleaned__{sid}", CLEANED_TEST)
        src_doc["sources"][0]["tables"].append({
            "name": sid, "identifier": "{{ var('pa_raw_prefix', '') }}" + sid,
            "data_tests": [{"pa_lines_parsed": {"name": raw_test}}]})
        (project / "models" / "cleaned" / f"{cleaned_name(sid)}.sql").write_text(
            f"{{#- Written by the system from the declaration of the source {sid}. Do not edit. -#}}\n"
            f"{{{{ config(alias={json.dumps(sid)}) }}}}\n"
            + f"{{{{ pa_cleaned({json.dumps(sid)}, {json.dumps(schema)}{more}) }}}}\n")
        cleaned_doc["models"].append({"name": cleaned_name(sid), "data_tests": [
            {"pa_types_hold": {"name": cl_test, "arguments": {"source_id": sid, "declared": schema,
                                                              **({"aliases": aliases} if aliases else {}),
                                                              **({"how": how} if how else {})}}},
            # not a check: the books on what typing does to the values, asked together with them (dbt/values.py)
            {"pa_values_read": {"name": values_name(sid), "arguments": {"source_id": sid, "declared": schema,
                                                                        **({"aliases": aliases} if aliases else {}),
                                                                        **({"how": how} if how else {})}}}]})
        checks[raw_test] = {"pipeline_id": None, "check_id": f"raw.{sid}.{RAW_TEST}", "type": RAW_TEST, "layer": K.RAW,
                            "table": sid, "description": f"every delivered line of {sid} could be parsed"}
        checks[cl_test] = {"pipeline_id": None, "check_id": f"cleaned.{sid}.{CLEANED_TEST}", "type": CLEANED_TEST,
                           "layer": K.CLEANED, "table": sid,
                           "description": f"every delivered value of {sid} fits the type its column is declared with"}
    (project / "models" / "raw" / "sources.yml").write_text(_dump(src_doc))
    (project / "models" / "cleaned" / "cleaned.yml").write_text(_dump(cleaned_doc))

    tables = {}
    for pid, raw in sorted(contracts.items()):
        folder, dest = Path(folders[pid]), str(raw["destination"]["table"])
        out = project / "models" / "ready" / pid
        out.mkdir(parents=True, exist_ok=True)
        ready = ready_tables(raw)
        aside = setaside_sources(raw)
        for p in model_files(folder):
            (out / p.name).write_text(one_rounding(read_kept(pid, p.read_text(), aside)))
        for sid in aside:                             # the rows kept after the quarantine rules (the run fills it in)
            (out / f"{kept_name(pid, sid)}.sql").write_text(kept_sql(pid, sid))
        doc = {"version": 2, "models": []}
        for t in ready:
            entry = {"name": t, "config": {"materialized": "table"}}
            if t == dest:
                tests = [_check_test(pid, c, aside, {str(s["id"]): s for s in raw.get("sources") or []}) for c in raw.get("validation_checks") or [] if c["type"] in GENERIC]
                if tests:
                    entry["data_tests"] = tests
            doc["models"].append(entry)
        (out / f"{pid}.yml").write_text(_dump(doc))
        for c in raw.get("validation_checks") or []:
            name = test_name(pid, c["id"])
            if name in checks:
                raise ProjectError(f"{pid}: two checks would both be the dbt test {name!r}")
            checks[name] = {"pipeline_id": pid, "check_id": str(c["id"]), "type": str(c["type"]), "layer": K.READY,
                            "table": dest, "description": str(c.get("description") or "")}
            if c["type"] == "custom":
                (project / "tests" / f"{name}.sql").write_text(
                    one_rounding(read_kept(pid, (folder / "tests" / f"{c['id']}.sql").read_text(), aside)))
        tables[pid] = K.tables(raw)
    (project / "pa_checks.json").write_text(json.dumps(checks, indent=1, sort_keys=True))
    # the rows a rule sets aside are written into the project only when it runs: the rules themselves are part of
    # what a build depends on (brief X9, E2: a second rule for a source was no change, and nothing was built)
    rules = {pid: raw["quarantine"] for pid, raw in sorted(contracts.items()) if raw.get("quarantine")}
    fp = fingerprint(project)
    if rules:
        fp = hashlib.sha1((fp + json.dumps(rules, sort_keys=True, default=str)).encode()).hexdigest()
    return {"checks": checks, "tables": tables, "fingerprint": fp}


def fingerprint(project: Path) -> str:
    """What a build of this project depends on besides the data: every file the system wrote."""
    h = hashlib.sha1(VERSION.encode())
    for sub in ("dbt_project.yml", "macros", "models", "tests"):
        p = Path(project) / sub
        for f in ([p] if p.is_file() else sorted(p.rglob("*")) if p.is_dir() else []):
            if f.is_file():
                h.update(str(f.relative_to(project)).encode())
                h.update(f.read_bytes())
    return h.hexdigest()
