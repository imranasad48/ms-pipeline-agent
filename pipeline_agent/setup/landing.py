"""Every connected source is landed and watched, whether or not a ready-to-use table reads it (brief
X6, stage 2).

A source a table reads is landed (raw and cleaned) by that table's pipeline. The others are landed
together by ONE pipeline the system writes itself, by fixed rules from what was measured on the
files: no agent, no choices. Its contract says ``landing: true``; the one small table it keeps in
the ready layer lists the files that were read and their rows, is nobody's ready-to-use table, and
is left out of every list of those (contracts/kinds.py ``is_landing``). Everything else is as for
any other pipeline: the same generation job validates it in the test area, installs it and loads it
through Airflow, detection watches its sources, and a table made later from one of them references
the declaration that is here (contracts/shared.py).

    unused(...)        the connected sources no contract declares yet
    declaration(...)   a source's declaration for a contract, from the facts measured on its files;
                       the type of every column is the one ALL its values fit, over ALL its files
    write(...)         the contract and the model, into a job's staging folder
"""
from __future__ import annotations

import json
import re
import sys
from pathlib import Path

import yaml

from ..contracts import kinds as K
from ..contracts import periods as P
from ..contracts import shared as SH
from ..profiling import profile as PR
from .. import moments as MO
from . import session as S

PIPELINE = "other_sources"
NAME = "Sources without a table"
MEANING = "The files of every connected source that no ready-to-use table is built from yet."
ROW = "One row is one file that was read."
COLUMNS = ("source", "file", "rows_read")
DAYS = ("Monday", "Tuesday", "Wednesday", "Thursday", "Friday", "Saturday", "Sunday")
# hours after the period starts (weekly: after the due day starts), where no arrival was measured
ARRIVES_AFTER = {"hourly": 2, "daily": 30, "weekly": 24}


def pipeline_id(contracts_dir) -> str:
    """The id of the workspace's landing pipeline: the one it has, or the first free name."""
    n, pid = 1, PIPELINE
    while True:
        p = Path(contracts_dir) / f"{pid}.yaml"
        if not p.is_file() or K.is_landing(_read(p)):
            return pid
        n += 1
        pid = f"{PIPELINE}_{n}"


def _read(p: Path) -> dict:
    try:
        raw = yaml.safe_load(p.read_text())
    except (OSError, yaml.YAMLError):
        return {}
    return raw if isinstance(raw, dict) else {}


def unused(doc: dict, ids: dict) -> list:
    """The keys of the session's sources that no installed contract declares (``ids``: build.source_ids)."""
    return [k for k in doc.get("sources") or {} if k not in ids and (doc["sources"][k].get("facts") or {}).get("columns")]


# ------------------------------------------------------------------ one source
def _files(root: Path, pattern: str, restricted) -> list:
    from ..workspace import is_restricted
    rel = P.relative(pattern)
    if not P.tokens_of(rel) and not P.parts_of(rel):
        return [rel]
    rx = P.compile_pattern(pattern)                       # parts too: every folder of the source
    found = [p.relative_to(root).as_posix() for p in sorted(root.rglob("*")) if p.is_file()]
    return [r for r in found if rx.fullmatch(r) and not is_restricted(r, restricted)]


def types(data_root, source: dict, restricted=()) -> dict:
    """{"columns": {name: type}, "optional": [columns some file lacks], "read", "unread"}: every value of
    every file looked at, so that a type is one the whole history fits."""
    f, root, tokens = source["facts"], Path(data_root), PR._tokens()
    names = [c["name"] for c in f["columns"]]
    spec = PR._spec(source["format"], f["pattern"], {c: "string" for c in names}, f.get("reader") or {}, f.get("parts"))
    values: dict = {c: {} for c in names}
    lacking, read, unread = set(), 0, 0
    for rel in _files(root, f["pattern"], restricted):
        got = PR._read(spec, root, rel, tokens)
        if got.status != "ok":
            unread += 1
            continue
        read += 1
        have = set(got.columns or [])
        if got.records:
            lacking |= {c for c in names if c not in have}
        for rec in got.records or []:
            for c in names:
                v = rec.get(c)
                if not PR._null(v, tokens):
                    values[c].setdefault((type(v).__name__, str(v)), v)
    native = source["format"] != "csv"
    kinds, missing, written, no_zone = {}, {}, {}, []
    for c, v in values.items():
        every = list(v.values())
        kinds[c], _, _, how = PR.kind_of(every, native)
        if kinds[c] == "string" and (marks := PR.missing_marks(every, native)):
            missing[c] = marks
            every = [x for x in every if not (isinstance(x, str) and x.strip() in marks)]
            kinds[c], _, _, how = PR.kind_of(every, native)
        if how:
            written[c] = [how]
        if MO.without_zone(every, kinds[c]):
            no_zone.append(c)
    if marks := {w for v in missing.values() for w in v}:
        missing.update(PR.same_words({c: {str(x) for x in v.values()} for c, v in values.items() if kinds[c] == "string"}, marks))
    return {"columns": kinds, "missing": missing, "written": written, "no_zone": no_zone,
            "optional": sorted(lacking), "read": read, "unread": unread}


def schedule(facts: dict) -> dict:
    cad = facts.get("cadence") or "static"
    if cad == "static":
        return {"cadence": "static", "period": "none"}
    out = {"cadence": cad, "period": "filename"}
    if cad == "weekly":
        out["weekday"] = next((i for i, d in enumerate(DAYS) if d in str(facts.get("arrives") or "")), 0)
    if cad in ARRIVES_AFTER:
        h = facts.get("arrival_hours")
        out["available_after_hours"] = h if isinstance(h, (int, float)) and h >= 0 else ARRIVES_AFTER[cad]
    return out


def declaration(source: dict, measured: dict) -> dict:
    """The contract's declaration of one source. Only what was measured, and the identifier only
    when it is settled (identity.py)."""
    from .identity import settled
    f = source["facts"]
    own = (lambda c: PR._snake(c)) if source["format"] == "xlsx" else (lambda c: c)   # as the reader delivers it
    out = {"id": source["id"], "format": source["format"], "path_pattern": f["pattern"]}
    if f.get("reader"):
        out["reader"] = dict(f["reader"])
    if f.get("parts"):
        out["parts"] = {k: list(v) for k, v in f["parts"].items()}
    out["schedule"] = schedule(f)
    zone = (source.get("understanding") or {}).get("time_zone")
    if zone or measured.get("no_zone"):                  # whose clock its moments are: as the person said, or not known
        out["time_zone"] = zone or MO.UNKNOWN
    out["expected_schema"] = {own(c): t for c, t in measured["columns"].items()}
    if "snapshot" in str(f.get("delivery") or ""):
        out["delivery"], out["max_unchanged_periods"] = "snapshot", "learned"
    st = settled(source)
    key = st["key"] or (st["together"] if st["repeats"] == "report" else [])
    if key:
        out["unique"] = [[own(c) for c in key]]
        out["critical_columns"] = [own(c) for c in key]
    if measured.get("missing"):
        out["missing_values"] = {own(c): v for c, v in measured["missing"].items()}
    if measured.get("written"):
        out["written_as"] = {own(c): v for c, v in measured["written"].items()}
    if measured["optional"]:
        out["optional_columns"] = [own(c) for c in measured["optional"]]
    return out


# ------------------------------------------------------------------ the pipeline's files
def contract(pid: str, decls: list, start_date: str) -> dict:
    return {"contract_version": 2, "pipeline_id": pid, "kind": "dbt", "landing": True, "version": 1, "zones": "stated",
            "brief": MEANING + " They are loaded and watched like every other source.",
            "sources": decls,
            "orchestration": {"schedule": "@daily", "start_date": start_date, "retries": 1, "retry_delay_minutes": 5},
            "destination": {"table": pid, "load_time_column": "loaded_at"},
            "validation_checks": [
                {"id": f"{pid}_columns", "type": "columns", "description": "the list of files has its columns",
                 "params": {"columns": list(COLUMNS), "ordered": True}},
                {"id": "one_row_per_file", "type": "unique", "description": "every file of a source is listed once",
                 "params": {"columns": ["source", "file"]}}]}


def model(sids: list) -> str:
    return "\nunion all\n".join(
        f"select '{sid}' as source, _source_file as file, count(*) as rows_read\n"
        f"from {{{{ ref('cleaned_{sid}') }}}}\ngroup by _source_file" for sid in sids) + "\n"


def write(staging: Path, pid: str, decls: list, start_date: str) -> None:
    staging = Path(staging)
    sids = [str(d.get("shared") or d.get("id")) for d in decls]
    (staging / "contracts" / f"{pid}.yaml").write_text(
        "# Written by the system (pipeline_agent/setup/landing.py): the connected sources no table is built from.\n"
        + yaml.safe_dump(contract(pid, decls, start_date), sort_keys=False, allow_unicode=True, width=110))
    (staging / "pipelines" / pid / "models").mkdir(parents=True, exist_ok=True)
    (staging / "pipelines" / pid / "models" / f"{pid}.sql").write_text(model(sids))


def cmd_landing(a) -> int:
    """What the generation job starts in the place of an agent (python -m pipeline_agent.setup
    landing --from SPEC --job-dir JOB)."""
    from ..generation.job import staging_dir
    jd, spec = Path(a.job_dir).resolve(), json.loads(Path(a.source).read_text())
    st = staging_dir(jd)
    job = json.loads((st / "context" / "job.json").read_text())
    decls, left = list(spec.get("keep") or []), []
    for key, s in spec["sources"].items():
        m = types(job["data_root"], s, tuple(job.get("restricted") or ()))
        if not m["read"]:
            left.append(key)
            print(f"{key}: left out, none of its files can be read", flush=True)
            continue
        decls.append(declaration(s, m))
        print(f"{key}: {m['read']} file(s) read, {len(m['columns'])} columns"
              + (f", {m['unread']} file(s) not readable" if m["unread"] else ""), flush=True)
    if not decls:
        print("FINAL STATUS: FAILED: none of the sources can be read", flush=True)
        return 1
    write(st, job["pipeline_id"], decls, spec["start_date"])
    print("FINAL STATUS: SUCCESS", flush=True)
    return 0


# ------------------------------------------------------------------ from the setup conversation
def form(ws, doc: dict, keys: list) -> tuple[dict, str]:
    """(the generation job's form, its kind) that lands these sources of the session. What the
    landing pipeline lands already stays in it."""
    from ..clock import load as clock
    pid = pipeline_id(ws.contracts)
    old = _read(Path(ws.contracts) / f"{pid}.yaml")
    try:
        day = clock(ws.root).now().date().isoformat()
    except Exception:                                     # noqa: BLE001
        import datetime as dt
        day = dt.date.today().isoformat()
    spec = {"keep": old.get("sources") or [], "start_date": (old.get("orchestration") or {}).get("start_date") or day,
            "sources": {k: {x: doc["sources"][k].get(x) for x in ("id", "format", "facts", "understanding")}
                        for k in keys}}
    at = S.folder(ws) / "landing.json"
    at.write_text(json.dumps(spec, indent=1, default=str, ensure_ascii=False))
    names = [(doc["sources"][k].get("understanding") or {}).get("name") or doc["sources"][k]["id"] for k in keys]
    return ({"pipeline_id": [pid], "source": list(keys), "pipeline_kind": ["dbt"], "landing": [str(at)],
             "prompt": ["Load and watch the connected sources no table is built from: " + ", ".join(names) + "."]},
            "replace" if old else "generate")


def argv(python: str, spec: str, job_dir) -> list:
    return [python or sys.executable, "-m", "pipeline_agent.setup", "landing", "--from", spec,
            "--job-dir", str(Path(job_dir).resolve())]


def landed_only(contracts_dir) -> set:
    """The ids of the sources only the landing pipeline reads: a table can still be made from them."""
    alone, used = set(), set()
    for p in sorted(Path(contracts_dir).glob("*.yaml")) if Path(contracts_dir).is_dir() else []:
        try:
            raw = SH.load(p)
        except (OSError, yaml.YAMLError):
            continue
        (alone if K.is_landing(raw) else used).update(K.source_ids(raw) if isinstance(raw, dict) else [])
    return alone - used


def in_words(names: list) -> str:
    return re.sub(r", ([^,]*)$", r" and \1", ", ".join(names))
