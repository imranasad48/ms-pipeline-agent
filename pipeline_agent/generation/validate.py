"""What a staged pipeline must pass before it is installed (the generation job, `pa pipelines
generate/replace`, healing's apply and the agent's own self-test all run this one function).

  1. the file set: exactly contracts/<id>.yaml and pipelines/<id>/pipeline.py (an empty
     pipelines/<id>/__init__.py is tolerated); context/, scratch/ and caches are ignored;
  2. the contract: valid v2 and a runtime contract (`orchestration`), pipeline_id = <id>, valid as a
     set with the workspace's other contracts (shared sources identical, references resolve), and
     valid against the data root (patterns match, files readable with the declared options);
     the destination table belongs to no other pipeline;
  3. the code rules (docs/runtime.md): imports only the runtime, pandas, numpy and pure standard
     modules; no open/eval/exec, no os/sys/subprocess, no paths; exactly one Pipeline("<id>"), one
     @pipeline.transform, and a @pipeline.check for exactly the custom checks;
  4. a run through the runtime into a scratch warehouse (python -m pipeline_agent.runtime run):
     every phase passes, every declared check is reported on its own and passes, rows > 0;
  5. generation only (``source_names``): no table column carries a source field's name with values
     that are not that field's (a derived value gets its own name).

An identifier (a key, the child of a reference, a column nearly unique within a file) is never a
closed set: rejected in step 2. Another contract that no longer validates on its own is
*superseded*: the staged contract is not asked to copy its declarations, and a warning says it has
to be replaced next.
"""
from __future__ import annotations

import ast
import json
import os
import shutil
import subprocess
import sys
from dataclasses import dataclass, field
from pathlib import Path

import yaml

from .. import columns as COL
from ..contracts import shared as SH
from .. import assumed as ASM
from ..dbt import unfit as UF

REPO = Path(__file__).resolve().parents[2]
IGNORED_TOP = {"context", "scratch", "agent_out", ".claude", "case"}   # case/: a healing proposal's evidence
ALLOWED_IMPORTS = {"pandas", "numpy", "datetime", "re", "math", "json", "decimal", "collections",
                   "itertools", "functools", "statistics", "typing", "dataclasses", "string", "hashlib",
                   "unicodedata", "__future__", "operator", "enum", "fractions", "textwrap"}
FORBIDDEN_CALLS = {"open", "eval", "exec", "compile", "__import__", "input", "breakpoint", "globals"}
OWN_CLOCK = {"today", "now", "utcnow"}                 # date.today(), datetime.now(), pd.Timestamp.now(), ...
PATH_HINTS = ("/opt/", "/tmp/", "/Users/", "/home/", "${DATA_ROOT}", "${WAREHOUSE_DB}", "DATA_ROOT",
              "WAREHOUSE_DB", "C:\\")


@dataclass
class Report:
    pipeline_id: str
    errors: list = field(default_factory=list)
    warnings: list = field(default_factory=list)
    checks: list = field(default_factory=list)        # [{check_id, passed, failing_rows, message}]
    run: dict | None = None
    table: str | None = None
    lines: list = field(default_factory=list)
    compare: dict | None = None                        # the test table beside live (storage/workspace.py compare)
    conversion: dict | None = None                     # a conversion: is the table the Python pipeline's (dbt/convert.py)

    @property
    def ok(self) -> bool:
        return not self.errors

    def text(self) -> str:
        out = list(self.lines)
        out += [f"WARNING {w}" for w in self.warnings]
        out += [f"ERROR   {e}" for e in self.errors]
        out.append(f"\n{'PASSED' if self.ok else 'FAILED'}: {len(self.errors)} error(s), "
                   f"{len(self.warnings)} warning(s)")
        return "\n".join(out)

    def to_dict(self) -> dict:
        return {"pipeline_id": self.pipeline_id, "ok": self.ok, "errors": self.errors,
                "warnings": self.warnings, "checks": self.checks, "run": self.run, "table": self.table,
                "conversion": self.conversion}


def file_set(staging: Path, pid: str) -> tuple[list, list]:
    """(errors, files found) for the staged file set."""
    need = {f"contracts/{pid}.yaml", f"pipelines/{pid}/pipeline.py"}
    tolerated = {f"pipelines/{pid}/__init__.py"}
    found, errors = [], []
    for p in sorted(Path(staging).rglob("*")):
        rel = p.relative_to(staging).as_posix()
        if p.is_dir() or rel.split("/")[0] in IGNORED_TOP or "__pycache__" in rel.split("/") \
                or p.name == ".DS_Store":
            continue
        found.append(rel)
    for rel in sorted(need - set(found)):
        errors.append(f"missing {rel}")
    for rel in found:
        if rel in need or rel in (f"contracts/{SH.DIR}/{SH.FILE}", "names.json", "notes.json"):     # the shared declarations: checked in validate_staged
            continue
        if rel in tolerated:
            if (Path(staging) / rel).read_text().strip():
                errors.append(f"{rel} must be empty")
            continue
        if rel == f"pipelines/{pid}_dag.py":
            errors.append(f"{rel}: the platform writes the DAG file; remove it")
            continue
        errors.append(f"unexpected file {rel} (write only contracts/{pid}.yaml and pipelines/{pid}/pipeline.py)")
    return errors, found


def code_rules(source: str, pid: str, custom_ids: set) -> list:
    """The rules of docs/runtime.md, checked on the module's syntax tree."""
    try:
        tree = ast.parse(source)
    except SyntaxError as e:
        return [f"pipeline.py does not parse: {e}"]
    errors, pipelines, transforms, checks = [], [], 0, []
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for a in node.names:
                if a.name.split(".")[0] not in ALLOWED_IMPORTS:
                    errors.append(f"line {node.lineno}: import {a.name} is not allowed")
        elif isinstance(node, ast.ImportFrom):
            mod = node.module or ""
            if mod == "pipeline_agent.runtime":
                bad = [a.name for a in node.names if a.name != "Pipeline"]
                if bad:
                    errors.append(f"line {node.lineno}: import only Pipeline from pipeline_agent.runtime")
            elif mod.split(".")[0] not in ALLOWED_IMPORTS or node.level:
                errors.append(f"line {node.lineno}: from {'.' * node.level}{mod} import ... is not allowed")
        elif isinstance(node, ast.Call):
            fn = node.func
            name = fn.id if isinstance(fn, ast.Name) else fn.attr if isinstance(fn, ast.Attribute) else None
            if isinstance(fn, ast.Attribute) and fn.attr in OWN_CLOCK:
                errors.append(f"line {node.lineno}: .{fn.attr}() reads the computer's own clock; the workspace's day is "
                              "sources.today (ISO text)")
            if isinstance(fn, ast.Name) and name in FORBIDDEN_CALLS:
                errors.append(f"line {node.lineno}: {name}() is not allowed")
            if isinstance(fn, ast.Attribute) and fn.attr in ("read_csv", "read_json", "read_excel",
                                                              "read_sql", "read_sql_query", "to_sql",
                                                              "to_csv", "read_parquet", "to_pickle",
                                                              "read_pickle"):
                errors.append(f"line {node.lineno}: .{fn.attr}() reads or writes files; use sources.read()")
            if name == "Pipeline":
                arg = node.args[0].value if node.args and isinstance(node.args[0], ast.Constant) else None
                pipelines.append(arg)
        elif isinstance(node, ast.Constant) and isinstance(node.value, str):
            if any(h in node.value for h in PATH_HINTS):
                errors.append(f"line {getattr(node, 'lineno', '?')}: {node.value[:40]!r} looks like a path or "
                              "an environment variable; the runtime resolves locations")
        elif isinstance(node, ast.Attribute) and isinstance(node.value, ast.Name) and node.value.id == "os":
            errors.append(f"line {node.lineno}: os.{node.attr} is not allowed")
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
            for d in node.decorator_list:
                if isinstance(d, ast.Attribute) and d.attr == "transform":
                    transforms += 1
                if isinstance(d, ast.Call) and isinstance(d.func, ast.Attribute) and d.func.attr == "check":
                    checks.append(d.args[0].value if d.args and isinstance(d.args[0], ast.Constant) else None)
    if pipelines != [pid]:
        errors.append(f"define exactly one Pipeline({pid!r}) (found {pipelines or 'none'})")
    if transforms != 1:
        errors.append(f"register exactly one @pipeline.transform function (found {transforms})")
    if None in checks:
        errors.append("@pipeline.check needs the check id as a string literal")
    got = {c for c in checks if c}
    for cid in sorted(custom_ids - got):
        errors.append(f"custom check {cid!r} is declared in the contract but no @pipeline.check({cid!r}) exists")
    for cid in sorted(got - custom_ids):
        errors.append(f"@pipeline.check({cid!r}) has no custom check with that id in the contract")
    if len(checks) != len(got):
        errors.append("a check id is registered twice")
    return errors


def contract_problems(raw, pid: str, others: dict, data_root: Path, restricted=(),
                      warehouse_tables: set = frozenset(), replacing_table: str | None = None) -> tuple[list, list, list]:
    """(errors, warnings, lines) for the staged contract (others: name -> raw of the other contracts)."""
    from ..contracts.datacheck import check_source
    from ..contracts.schema import validate_contract, validate_set
    from ..detection.manifest import compile_source
    errors, warnings, lines = [], [], []
    if not isinstance(raw, dict):
        return ["the contract is not a YAML mapping"], warnings, lines
    errs = validate_contract(raw)
    if errs:
        return [f"contract: {e}" for e in errs], warnings, lines
    if raw.get("pipeline_id") != pid:
        errors.append(f"contract: pipeline_id is {raw.get('pipeline_id')!r}, expected {pid!r}")
    if "orchestration" not in raw:
        errors.append("contract: a generated pipeline needs `orchestration` (a runtime contract, docs/runtime.md)")
    from ..contracts.schema import stale_contracts
    stale = stale_contracts(others)
    set_errs = validate_set({**others, f"{pid}.yaml": raw}, superseded=stale)
    errors += [f"contract set: {e}" for e in set_errs]
    mine = {s["id"] for s in raw["sources"]}
    for name in sorted(stale):
        if mine & {s["id"] for s in others[name].get("sources") or []}:
            warnings.append(f"contract set: {name} shares a source with this contract and no longer validates "
                            "on its own; its declaration was not copied. Replace that pipeline next "
                            "(until then the workspace's contracts do not validate as a set)")
    table = raw["destination"]["table"]
    owner = next((n for n, r in others.items() if (r.get("destination") or {}).get("table") == table), None)
    if owner:
        errors.append(f"destination table {table!r} belongs to {owner}")
    elif table in warehouse_tables and table != replacing_table:
        errors.append(f"destination table {table!r} already exists in the warehouse and belongs to no pipeline; "
                      "choose another name")
    for s in raw["sources"]:
        e, w = check_source(compile_source(s), data_root, restricted)
        errors += [f"data: {x}" for x in e]
        warnings += [f"data: {x}" for x in w]
        lines.append(f"  source {s['id']:<32} {s['format']:<6} {s['schedule']['cadence']:<9} "
                     + ("ok" if not e else f"{len(e)} error(s)"))
    return errors, warnings, lines


def _run_until(argv: list, env: dict, cwd: str, timeout: float, stop):
    """The child process run to its end, or ended when ``stop`` is set (returns None then) or when
    it takes longer than ``timeout`` (raises as subprocess.run does)."""
    import time
    proc = subprocess.Popen(argv, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, env=env, cwd=cwd)
    deadline = time.monotonic() + timeout
    while True:
        try:
            out, err = proc.communicate(timeout=1.0)
            return subprocess.CompletedProcess(argv, proc.returncode, out, err)
        except subprocess.TimeoutExpired:
            late = time.monotonic() > deadline
            if not late and not stop.is_set():
                continue
            subprocess.run(["pkill", "-P", str(proc.pid)], capture_output=True)   # what it started (dbt) first
            proc.kill()
            proc.communicate()
            if late:
                raise subprocess.TimeoutExpired(argv, timeout) from None
            return None


def run_staged(staging: Path, pid: str, data_root: Path, restricted=(), python: str | None = None,
               timeout: int = 1800, source_names: bool = False, trial=None, files: Path | None = None,
               sub: str = "scratch", stop=None, keep: bool = False, cache: Path | None = None) -> dict:
    """A full run through the runtime (a child process) into ``trial``: the address of a scope of
    the workspace's test area. Without one (no workspace), into staging/scratch/warehouse.db.
    ``stop``: an event; when it is set the run is ended and reported as stopped. ``cache``: the run adds to
    what the run before it left, as a live load does; ``keep``: that is there (onemore.py)."""
    from ..runtime.storage import address_text, open_storage
    scratch = Path(staging) / sub                      # ``files``: the folder holding pipelines/ and contracts/
    files = Path(files) if files is not None else Path(staging)
    shutil.rmtree(scratch, ignore_errors=True)
    scratch.mkdir(parents=True)
    out = scratch / "result.json"
    trial = trial if trial is not None else scratch / "warehouse.db"
    from .. import timeline as TL
    if not keep:
        with TL.span("test area: emptied", tag=sub):
            open_storage(trial).destroy()              # a test load starts from nothing
    argv = [python or sys.executable, "-m", "pipeline_agent.runtime", "run",
            "--pipelines", str(files / "pipelines"), "--pid", pid,
            "--contracts", str(files / "contracts"), "--data-root", str(data_root),
            "--warehouse", address_text(trial), "--scratch", str(scratch / "run"),
            "--out", str(out)]
    if cache is not None:
        argv += ["--cache", str(cache), "--as-live"]
    for r in restricted:
        argv += ["--restricted", r]
    env = {**os.environ, "PYTHONDONTWRITEBYTECODE": "1",
           "PYTHONPATH": str(REPO) + (os.pathsep + os.environ["PYTHONPATH"] if os.environ.get("PYTHONPATH") else "")}
    for k in ("PA_RT_CONTRACTS", "PA_RT_SOURCE_NAMES"):
        env.pop(k, None)
    if source_names:
        env["PA_RT_SOURCE_NAMES"] = "1"
    try:
        with TL.span("test load", tag=f"all files ({sub})", pipeline=pid):
            if stop is None:
                proc = subprocess.run(argv, capture_output=True, text=True,
                                      env=TL.env_for(f"all files ({sub})", env), timeout=timeout, cwd=str(staging))
            else:
                proc = _run_until(argv, TL.env_for(f"all files ({sub})", env), str(staging), timeout, stop)
                if proc is None:
                    return {"results": {}, "errors": {"runner": "the test run was stopped: its result is not needed"},
                            "checks": [], "output": ""}
    except subprocess.TimeoutExpired:
        return {"results": {}, "errors": {"runner": f"the test run took longer than {timeout}s"}, "checks": [],
                "output": ""}
    res = json.loads(out.read_text()) if out.exists() else {
        "results": {}, "errors": {"runner": (proc.stderr or proc.stdout)[-1500:]}, "checks": []}
    res["output"] = proc.stdout[-6000:]
    return res


def _first_and_one_more(rep: Report, staging: Path, pid: str, raw: dict, data_root: Path, restricted, python, source_names,
                        trial, stop) -> dict | None:
    """The table loaded without its newest delivery, and that delivery then added to it. The result of the second
    load, which holds everything. None: load everything at once instead (there is no second delivery, or the
    history without the newest one does not load); what was learnt is said in the report."""
    from . import onemore as OM
    try:
        held = OM.newest(Path(staging) / "contracts" / f"{pid}.yaml", data_root, _defaults(), restricted)
    except Exception as ex:                              # noqa: BLE001  (the ordinary load says what is wrong)
        rep.lines.append(f"one more delivery: not tried ({type(ex).__name__}: {str(ex)[:200]})")
        return None
    if not held:
        rep.lines.append("one more delivery: not tried (no source has two deliveries that follow each other yet)")
        return None
    area = trial if trial is not None else Path(staging) / "scratch" / "warehouse.db"
    work = Path(staging) / "scratch" / "one_more"
    shutil.rmtree(work, ignore_errors=True)
    work.mkdir(parents=True)

    def run(files, pid, root, area, sub, keep):
        return run_staged(staging, pid, root, restricted, python, source_names=source_names, trial=area, sub=f"scratch/{sub}_load",
                          stop=stop, keep=keep, cache=work / "cache")
    run.restricted = tuple(restricted)
    got = OM.load_twice(Path(staging), pid, data_root, held, area, work, run)
    shutil.rmtree(work, ignore_errors=True)
    what = f"{len(held)} file(s), e.g. {held[-1]}"
    if stop is not None and stop.is_set():
        return got["more"] or got["first"]
    if got["more"] is None:
        rep.lines.append(f"one more delivery: not tried, because without its newest delivery ({what}) the history does not load: "
                         + OM.why(got["first"])[:300])
        return None
    if OM.passed(got["more"]):
        rep.lines.append(f"one more delivery: the table was loaded without its newest delivery ({what}), then that was added to it")
        return got["more"]
    rep.lines.append(f"one more delivery: the first load passes; with the newest delivery ({what}) added to it the load fails")
    whole = run_staged(staging, pid, data_root, restricted, python, source_names=source_names, trial=trial, stop=stop)
    if OM.passed(whole):
        rep.errors.append(f"one more delivery: the table loads once and not again. Loaded from everything at once it passes; with a "
                          f"new delivery ({what}) added to the table that is there, the load fails: {OM.why(got['more'])}")
    return whole


def _defaults() -> dict:
    from ..detection import config as DC
    return DC.load_config(workspace=False)


def _live_sources(live_dir, pid: str, replacing: str | None) -> list:
    """The sources of the live contract a staged one takes the place of ([] for a new pipeline)."""
    for name in dict.fromkeys(filter(None, (replacing, pid))):
        try:
            return [s for s in (SH.load(Path(live_dir) / f"{name}.yaml") or {}).get("sources") or []
                    if isinstance(s, dict) and isinstance(s.get("expected_schema"), dict)]
        except (OSError, TypeError, ValueError, yaml.YAMLError):
            continue
    return []


def _in_use(live_dir, pid: str, previous) -> Path | None | bool:
    """The folder of the version in use a staged pipeline takes the place of; False for a conversion, which has to give
    exactly the table of before and may not change the contract."""
    if previous is not None:
        return False
    return Path(live_dir).parent / "pipelines" / pid if live_dir else None


def validate_staged(staging: Path, pid: str, other_contracts: Path, data_root: Path, restricted=(),
                    warehouse: Path | None = None, replacing: str | None = None, run: bool = True,
                    python: str | None = None, source_names: bool = False, trial=None,
                    kind: str | None = None, previous: Path | None = None, shared_proven=(),
                    back: bool = False, stop=None, messy_trial=None, one_more: bool = False) -> Report:
    """Everything a staged pipeline must pass (module doc). ``other_contracts`` is the folder of the
    workspace's contracts; the contract of ``replacing`` (the pipeline being replaced) is left out.
    The test run loads into ``trial`` (a scope of the test area), never into ``warehouse`` (live),
    and the report states how the table it built compares with the one in live. ``shared_proven``:
    shared sources whose changed declaration an approved proposal proved for every pipeline that
    reads them (healing/heal.py `shared_proof`); every other shared declaration must be unchanged. ``one_more``:
    the table is loaded without its newest delivery first, and that delivery is then added (onemore.py)."""
    staging = Path(staging)
    rep = Report(pid)
    cpath = staging / "contracts" / f"{pid}.yaml"
    ppath = staging / "pipelines" / pid / "pipeline.py"
    raw = None
    if other_contracts and Path(other_contracts).is_dir() and cpath.parent.is_dir():
        SH.copy_into(other_contracts, cpath.parent)          # staged without it: the workspace's, unchanged
    if cpath.is_file():
        try:
            raw = SH.load(cpath)
        except yaml.YAMLError as e:
            rep.errors.append(f"contract: not valid YAML: {e}")
        except SH.SharedError as e:
            rep.errors += [f"contract: {x}" for x in e.errors]
    from ..contracts import kinds as K
    from ..contracts.schema import validate_contract
    from . import dbt_rules as DR
    is_dbt = kind == "dbt" or (kind is None and isinstance(raw, dict) and K.is_dbt(raw))
    errs, _ = (DR.file_set if is_dbt else file_set)(staging, pid)
    rep.errors[:0] = [f"files: {e}" for e in errs]
    if isinstance(raw, dict) and kind and K.is_dbt(raw) != (kind == "dbt"):
        rep.errors.append("contract: this job makes a " + ("dbt pipeline: the contract needs `kind: dbt`" if kind == "dbt"
                          else "Python pipeline: the contract must not say `kind: dbt`"))
    old_raw = None
    if previous is not None and back:                    # the way back: the Python contract the dbt one was made from
        from ..dbt import convert as DC
        try:
            old_raw = SH.resolve(yaml.safe_load((Path(previous) / "contract.yaml").read_text()),
                                 SH.declarations(cpath.parent))
            made = yaml.safe_load(DC.contract_text(cpath.read_text())) if cpath.is_file() else None
            if made != yaml.safe_load((Path(previous) / "contract.yaml").read_text()):
                rep.errors.append(f"contract: contracts/{pid}.yaml is not the Python contract the dbt pipeline was "
                                  "made from (converted, it must give the dbt contract exactly)")
        except (OSError, ValueError, yaml.YAMLError, SH.SharedError) as e:
            rep.errors.append(f"contract: the way back cannot be checked: {e}")
    elif previous is not None:                           # a conversion: the contract is the old one, as dbt
        from ..dbt import convert as DC
        try:
            want = yaml.safe_load(DC.contract_text((Path(previous) / "contract.yaml").read_text()))
            old_raw = SH.resolve(yaml.safe_load((Path(previous) / "contract.yaml").read_text()),
                                 SH.declarations(cpath.parent))
            if cpath.is_file() and yaml.safe_load(cpath.read_text()) != want:
                rep.errors.append(f"contract: contracts/{pid}.yaml was written by the platform from the Python "
                                  "pipeline's contract and must not be changed (every source and every check stays)")
        except (OSError, ValueError, yaml.YAMLError, SH.SharedError) as e:
            rep.errors.append(f"contract: the pipeline to convert cannot be read: {e}")
    others = {}
    live_dir = Path(other_contracts) if other_contracts and Path(other_contracts).is_dir() else None
    promoted: dict = {}
    try:
        staged_shared = SH.declarations(cpath.parent)
        live_shared = SH.declarations(live_dir) if live_dir else {}
    except SH.SharedError as e:
        rep.errors += [f"contract: {x}" for x in e.errors]
        staged_shared = live_shared = {}
    for sid, decl in live_shared.items():
        if sid in shared_proven and sid in staged_shared:
            rep.errors += [f"contract: {x}" for x in SH.validate_declarations({sid: staged_shared[sid]})]
            continue
        if sid not in staged_shared or SH.comparable(staged_shared[sid]) != SH.comparable(decl):
            rep.errors.append(f"contract: {SH.DIR}/{SH.FILE}: the declaration of {sid} "
                              + ("is missing" if sid not in staged_shared else "differs from the workspace's")
                              + ": a shared source is read by other pipelines and is not changed by one "
                                "pipeline's job or proposal")
    promoted = {sid: d for sid, d in staged_shared.items() if sid not in live_shared}
    rep.errors += [f"contract: {x}" for x in SH.validate_declarations(promoted)]
    was = {str(s["id"]): s for s in _live_sources(live_dir, pid, replacing)}
    for s in (raw or {}).get("sources") or [] if isinstance(raw, dict) else []:
        if isinstance(s, dict) and str(s.get("id")) in was and isinstance(s.get("expected_schema"), dict):
            for c, before, now in COL.moved(s, was[str(s["id"])]):
                rep.errors.append(f"contract: {s['id']}: the column {c!r} is kept as {before} and would become {now}. A "
                                  f"column keeps its stored name: state it in the source's declaration, stored_names: "
                                  f"{{{json.dumps(c)}: {before}}}")
    declared_elsewhere = set()
    for p in sorted(live_dir.glob("*.yaml")) if live_dir else []:
        if p.stem in (pid, replacing):
            continue
        try:
            other = SH.load(p)
        except (yaml.YAMLError, SH.SharedError):
            other = None
        if isinstance(other, dict) and isinstance(other.get("sources"), list):
            # a declaration the install will replace by a reference to the staged shared one
            other = {**other, "sources": [
                SH.SharedDecl(s) if isinstance(s, dict) and s.get("id") in promoted
                and SH.comparable(s) == SH.comparable(promoted[s["id"]]) else s for s in other["sources"]]}
            declared_elsewhere |= {s["id"] for s in other["sources"] if isinstance(s, SH.SharedDecl)}
        if isinstance(other, dict) and not validate_contract(other):
            others[p.name] = other
        else:
            rep.warnings.append(f"contracts/{p.name} is not a valid contract; not compared with this one")
    for sid in sorted(set(promoted) - declared_elsewhere):
        rep.errors.append(f"contract: {SH.DIR}/{SH.FILE}: {sid} is new there, but no other contract declares it: a "
                          f"source only this pipeline reads is declared in contracts/{pid}.yaml")
    replacing_table = None
    if replacing:
        old = Path(other_contracts) / f"{replacing}.yaml"
        try:
            replacing_table = (yaml.safe_load(old.read_text()).get("destination") or {}).get("table")
        except (OSError, yaml.YAMLError, AttributeError):
            replacing_table = None
    if raw is not None:
        tables = _tables(warehouse) if warehouse else set()
        e, w, lines = contract_problems(raw, pid, others, data_root, restricted, tables, replacing_table)
        rep.errors += e
        rep.warnings += w
        rep.lines += [f"contract {pid}: " + ("ok" if not e else f"{len(e)} error(s)")] + lines
        if isinstance(raw, dict) and isinstance(raw.get("destination"), dict):
            rep.table = raw["destination"].get("table")
    custom = {c.get("id") for c in (raw or {}).get("validation_checks") or [] if isinstance(c, dict)
              and c.get("type") == "custom"} if isinstance(raw, dict) else set()
    if is_dbt:
        if isinstance(raw, dict) and not validate_contract(raw):
            rep.errors += [f"models: {e}" for e in DR.rules(staging, pid, raw, _in_use(live_dir, replacing or pid, previous))]
    elif ppath.is_file():
        rep.errors += [f"code: {e}" for e in code_rules(ppath.read_text(), pid, custom)]
    if not run or rep.errors:
        if rep.errors and run:
            rep.lines.append("test run: not started (fix the errors above first)")
        return rep
    if is_dbt and trial is not None:                     # the warehouse reads the SQL before it is made to build (X8, E1)
        from ..dbt import dryrun as DY
        bad, said = DY.problems(staging, pid, raw, trial)
        rep.lines += [said] if said else []
        rep.errors += [f"models: {b}" for b in bad]
        if bad:
            rep.lines.append("test run: not started (the warehouse refuses the SQL)")
            return rep
    res = _first_and_one_more(rep, staging, pid, raw, data_root, restricted, python, source_names and not is_dbt, trial, stop) \
        if one_more else None
    if res is None:
        res = run_staged(staging, pid, data_root, restricted, python, source_names=source_names and not is_dbt,
                         trial=trial, stop=stop)
    rep.run = res.get("run")
    for k, v in (res.get("results") or {}).items():
        if k.startswith("step:") and v != "pass":
            rep.errors.append(f"run: {k} {v}" + (f": {res['errors'][k]}" if k in res.get("errors", {}) else ""))
    if res.get("errors", {}).get("runner"):
        rep.errors.append(f"run: {res['errors']['runner']}")
    rep.checks = [{"check_id": c["check_id"], "type": c["check_type"], "passed": bool(c["passed"]),
                   "rows_checked": c["rows_checked"], "failing_rows": c["failing_rows"],
                   "message": c["message"]} for c in res.get("checks") or []]
    rep.lines.append("test run (runtime, in the test area; live is not touched):")
    for k, v in (res.get("results") or {}).items():
        rep.lines.append(f"  {k:<48} {v}")
    for c in rep.checks:
        if c["passed"]:
            continue
        if UF.is_unfit(c["check_id"]) and UF.source_of(c["check_id"]) in live_shared:
            rep.warnings.append(f"{c['message']}. How this source is read was approved before and is not this table's to change")
        elif ASM.told(c):
            rep.warnings.append(f"check {c['check_id']}: {c['message']}, and the owner is told and asked. Leave the limit as you believe it is right; "
                                "never fit it to the data")
        else:
            rep.errors.append(f"check {c['check_id']} failed: {c['message']}")
    if rep.run and not rep.run.get("rows_written"):
        rep.errors.append("run: the table has no rows")
    if rep.run:
        rep.lines.append(f"  rows read {rep.run.get('rows_read')}, built {rep.run.get('rows_built')}, "
                         f"written {rep.run.get('rows_written')}")
    for ln in (res.get("output") or "").splitlines():
        if ln.startswith("[source-names] "):
            rep.errors.append("derived value under a source field's name: " + ln[len("[source-names] "):]
                              + ". Keep the source's values under its name and give the derived value "
                                "its own column name")
    tail = [ln for ln in (res.get("output") or "").splitlines() if ln.startswith(("[extract]", "[transform]"))]
    rep.lines += ["  " + ln for ln in tail[:20]]
    if is_dbt and rep.errors:                            # what dbt said, where a model or a test failed
        said = [ln for ln in (res.get("output") or "").splitlines() if ln.startswith(("[dbt]", "[validate]"))]
        rep.lines += ["  " + ln[:400] for ln in said[-40:]]
    if is_dbt and source_names and previous is None and not K.is_landing(raw or {}):       # what it assumed, it says
        from . import notes as NT
        folder = staging / "pipelines" / pid
        rep.errors += [*ASM.unsaid(raw or {}, folder), *NT.unsaid(folder, NT.of_file(staging / NT.FILE))]
    if is_dbt and source_names and previous is None and not rep.errors and not K.is_landing(raw or {}):
        _repeats_kept(rep, staging, pid, raw or {}, data_root, restricted, python,
                      trial if trial is not None else staging / "scratch" / "warehouse.db")
    if previous is not None and old_raw is not None and (res.get("results") or {}).get("step:load") == "pass":
        _converted(rep, staging, pid, raw or {}, old_raw, Path(previous), data_root, restricted, python, trial, back,
                   warehouse, messy_trial)
    if warehouse is not None and rep.table and (res.get("results") or {}).get("step:load") == "pass":
        from .. import timeline as TL
        with TL.span("compare: test table beside live"):
            rep.compare = beside_live(trial if trial is not None else Path(staging) / "scratch" / "warehouse.db",
                                      warehouse, raw or {})
        if rep.compare:
            rep.lines.append("beside live: " + rep.compare["text"])
    return rep


def _converted(rep: Report, staging: Path, pid: str, raw: dict, old_raw: dict, previous: Path, data_root: Path,
               restricted, python, trial, back, warehouse, messy_trial=None) -> None:
    """A conversion's two conditions: every old check has a passing counterpart, and the table is
    the table the Python pipeline keeps. Compared with live when there is a live storage (the
    platform's validation); else with a run of the Python pipeline on the same files (the
    self-test, which has no access to live)."""
    from ..dbt import convert as DC
    from ..runtime.storage import open_storage
    rep.errors += [f"conversion: {e}" for e in DC.checks_kept(old_raw, rep.checks)]
    dest = raw.get("destination") or {}
    table, ignore = dest.get("table"), tuple(c for c in [dest.get("load_time_column")] if c)
    new = open_storage(trial if trial is not None else Path(staging) / "scratch" / "warehouse.db")
    if warehouse is not None:
        old, where = open_storage(warehouse), "the live table"
        if table not in set(old.tables()):
            rep.errors.append(f"conversion: {table} is not loaded in live, so there is nothing to compare the "
                              "converted pipeline's table with: load the Python pipeline first")
            return
    elif back:
        # the dbt pipeline cannot be run here (its models are not in the staging folder): the way back is
        # compared with live by the platform's validation, which has the live storage
        rep.lines.append("conversion: the way back is compared with the live table by the platform's validation")
        return
    else:
        files = Path(staging) / "scratch" / "previous" / "files"
        shutil.rmtree(files.parent, ignore_errors=True)
        (files / "pipelines" / pid).mkdir(parents=True)
        (files / "contracts").mkdir()
        shutil.copy2(previous / "pipeline.py", files / "pipelines" / pid / "pipeline.py")
        shutil.copy2(previous / "contract.yaml", files / "contracts" / f"{pid}.yaml")
        SH.copy_into(Path(staging) / "contracts", files / "contracts")
        res = run_staged(staging, pid, data_root, restricted, python, files=files, sub="scratch/previous/run")
        if (res.get("results") or {}).get("step:load") != "pass":
            rep.errors.append("conversion: the Python pipeline could not be run for the comparison: "
                              + json.dumps(res.get("errors") or {})[:600])
            return
        old, where = open_storage(Path(staging) / "scratch" / "previous" / "run" / "warehouse.db"), \
            "the Python pipeline's table (built now from the same files)"
    try:
        same = DC.same_table(new, old, table, ignore)
    except Exception as e:                             # noqa: BLE001
        rep.errors.append(f"conversion: the tables could not be compared ({type(e).__name__}: {str(e)[:200]})")
        return
    rep.conversion = {"equal": same["equal"], "rows": same["rows_new"], "rows_existing": same["rows_old"],
                      "compared_with": where, "differences": same["differences"],
                      "checks": len(old_raw.get("validation_checks") or [])}
    if same["equal"]:
        rep.lines.append(f"conversion: the table equals {where}: {same['rows_new']:,} row(s), the same columns "
                         f"in the same order, the same types, the same rows (floats to {DC.FLOAT_DIGITS} digits)")
        if not rep.errors:
            _on_messy_data(rep, staging, pid, raw, previous, data_root, restricted, python, back, messy_trial)
    else:
        rep.errors.append(f"conversion: the table is not {where}: " + same["differences"][0])
        rep.lines += [f"conversion: differs from {where}:"] + ["  " + d for d in same["differences"]]


_TOTALS = r"\b(?:sum|avg)\s*\(|\bcount\s*\(\s*(?!distinct\b)"


def adds_up(folder: Path) -> bool:
    """Do these models count or add up rows (count(distinct x) does not: a repeat changes nothing there)?"""
    import re

    from ..dbt import ownclock as OC
    from ..dbt import project as P
    return any(re.search(_TOTALS, OC.without_comments(f.read_text()), re.I) for f in P.model_files(folder))


def _repeats_kept(rep: Report, staging: Path, pid: str, raw: dict, data_root: Path, restricted, python, trial) -> None:
    """No model may leave out rows because they repeat (brief X8): the models are run once more on the same files
    with rows delivered twice. A table that counts or adds up rows and comes out the same has left them
    out. Deterministic, and before a person is offered anything; at every load the contract's
    ``reconcile`` checks compare the totals with the cleaned table."""
    from ..dbt import convert as DC
    from ..dbt import messy as MS
    from ..runtime.storage import open_storage
    folder = Path(staging) / "pipelines" / pid
    if not adds_up(folder):
        rep.lines.append("repeated rows: the table counts and adds up nothing, so a repeat changes nothing in it")
        return
    # a source that only says how often a row of another one counts (a check's ``times``) is looked up by its key: its rows
    # delivered twice would say nothing about the rows that are counted
    snapshots = {str(s["id"]) for s in raw.get("sources") or [] if s.get("delivery") == "snapshot"} | {
        str(c["params"]["times"]["of"]) for c in raw.get("validation_checks") or [] if ((c.get("params") or {}).get("times") or {}).get("of")}
    if not [c for c in raw.get("validation_checks") or [] if c.get("type") == "reconcile"] and \
            {str(s["id"]) for s in raw.get("sources") or []} - snapshots:
        rep.errors.append("repeated rows: the table counts or adds up delivered rows and no `reconcile` check says what its "
                          "totals are the totals of (docs/dbt-models.md, Checks): declare one for every such column")
        return
    dest = raw.get("destination") or {}
    work = Path(staging) / "scratch" / "repeats"
    try:
        info = MS.write("repeated", [s for s in raw.get("sources") or [] if str(s["id"]) not in snapshots] or [],
                        data_root, work / "data", restricted)
        for s in raw.get("sources") or []:                       # a snapshot source is read as it was delivered
            if str(s["id"]) in snapshots:
                MS.write(None, [s], data_root, work / "snap", restricted)
                shutil.copytree(work / "snap", work / "data", dirs_exist_ok=True)
        if not info["rows_changed"]:
            rep.lines.append("repeated rows: no file could be written with a row repeated; not tried")
            return
        db = work / "warehouse.db"
        res = run_staged(staging, pid, work / "data", restricted, python, trial=db, sub="scratch/repeats_run")
        lost = [c for c in res.get("checks") or [] if c.get("check_type") == "reconcile" and not c.get("passed")]
        if lost:                                                 # its own totals say that the repeated rows are gone
            rep.errors.append(f"repeated rows: with {info['rows_changed']} row(s) of the files delivered twice the totals are no longer "
                              f"those of the delivered rows ({lost[0]['check_id']}: {str(lost[0].get('message') or '')[:200]}), so the "
                              "models leave repeated rows out. Every delivered row counts; only a person decides that "
                              "repeats are mistakes (docs/dbt-models.md, Repeated rows)")
            return
        if (res.get("results") or {}).get("step:load") != "pass":
            rep.lines.append(f"repeated rows: with {info['rows_changed']} row(s) delivered twice the table's checks stop "
                             "the load, so a repeat is seen")
            return
        same = DC.same_table(open_storage(db), open_storage(trial), str(dest.get("table")),
                             tuple(c for c in [dest.get("load_time_column")] if c))
    except Exception as e:                                       # noqa: BLE001  (a proof that cannot be made is not a pass)
        rep.errors.append(f"repeated rows: whether the models keep them could not be tried ({type(e).__name__}: {str(e)[:300]})")
        return
    if same["equal"]:
        rep.errors.append(f"repeated rows: with {info['rows_changed']} row(s) of the files delivered twice the table comes out "
                          "exactly the same, so its models leave repeated rows out. Every delivered row counts; only a "
                          "person decides that repeats are mistakes (docs/dbt-models.md, Repeated rows)")
    else:
        rep.lines.append(f"repeated rows: kept (with {info['rows_changed']} row(s) delivered twice the table changes)")


def _on_messy_data(rep: Report, staging: Path, pid: str, raw: dict, previous: Path, data_root: Path, restricted,
                   python, back, messy_trial) -> None:
    """A conversion's third condition (dbt/messy.py): on messy variants of the real deliveries the
    two pipelines load the same table or both refuse the files. A disagreement is an error that
    carries the rows that differ."""
    from ..dbt import messy as MS
    if back or not (Path(previous) / "pipeline.py").is_file():
        rep.lines.append("conversion: not compared on messy data (the pipeline it goes back to is the one the "
                         "switch replaced, kept as it was)")
        return
    dest = raw.get("destination") or {}
    try:
        got = MS.compare(staging, pid, previous, list(raw.get("sources") or []), dest.get("table"),
                         tuple(c for c in [dest.get("load_time_column")] if c), data_root, restricted, python,
                         trial=messy_trial)
    except Exception as e:                             # noqa: BLE001  (a comparison that cannot be made is not a pass)
        rep.errors.append(f"conversion: the comparison on messy data could not be made ({type(e).__name__}: "
                          f"{str(e)[:300]})")
        return
    rep.lines += ["conversion: " + ln for ln in got.lines()]
    rep.errors += ["conversion: " + e for e in got.errors()]
    rep.conversion["messy"] = [{"kind": r["kind"], "agree": r["agree"], "text": r["text"],
                                "rows_changed": r["rows_changed"]} for r in got.rows]


def row_key(raw: dict) -> list:
    """The columns that name a row of the destination, if the contract says so (a `unique` check)."""
    for c in raw.get("validation_checks") or []:
        if isinstance(c, dict) and c.get("type") == "unique":
            p = c.get("params") or {}
            cols = p.get("columns") or ([p["column"]] if p.get("column") else [])
            if cols:
                return [str(x) for x in cols]
    return []


def beside_live(trial, live, raw: dict) -> dict | None:
    """How the table a test load built compares with the same table in live (None if it cannot be read)."""
    from ..runtime.storage import open_storage
    from ..runtime.storage import workspace as SW
    dest = raw.get("destination") or {}
    try:
        return SW.compare(open_storage(trial), open_storage(live), dest.get("table"),
                          ignore=tuple(c for c in [dest.get("load_time_column")] if c), key=row_key(raw))
    except Exception as e:                             # noqa: BLE001  (the comparison is evidence, not a gate)
        return {"identical": False, "text": f"The test table could not be compared with live ({type(e).__name__}: "
                                            f"{str(e)[:200]})."}


def _tables(db: Path | None) -> set:
    if not db:
        return set()
    from ..runtime.storage import open_storage
    try:
        return set(open_storage(db).tables())
    except Exception:                                  # noqa: BLE001 (an unreadable warehouse: no clash known)
        return set()
