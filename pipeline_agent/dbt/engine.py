"""Where dbt builds, and how dbt is started (docs/dbt.md).

dbt never writes a live table. A run builds its tables in a BUILD AREA, tests them there, and
only then are they published into the live layers by the storage's own atomic load. There are two
build areas, and which one a run uses is the storage's answer (``Storage.sql_target``), never a
caller's guess:

    WarehouseEngine   the warehouse runs the SQL itself (BigQuery): dbt reads the raw tables where
                      they are and builds under a prefix of the layer's test area;
    DuckEngine        the storage does not run SQL (the local file; any stand-in): the raw tables
                      are copied into a DuckDB file in the run's scratch folder and dbt builds
                      there. DuckDB is a build engine only: nothing is kept in it.

Both give the built tables back as typed frames (``frame``), so publishing is the same code for
every storage. dbt is a program this system starts (``run_dbt``), never a library it imports: it
lives in its own environment (requirements-dbt.txt).
"""
from __future__ import annotations

import json
import os
import shutil
import subprocess
import sys
from pathlib import Path

import pandas as pd

from ..contracts import kinds as K
from ..runtime.storage import types as T

HELPER = Path(__file__).resolve().parent / "duck.py"
DUCK_TYPES = {"string": "VARCHAR", "int64": "BIGINT", "float64": "DOUBLE", "bool": "BOOLEAN", "date": "DATE",
              "datetime": "TIMESTAMP", "timestamp": "TIMESTAMPTZ"}
SECRET_ENV = "PA_DBT_TOKEN"


def kind_of_duck(type_name: str) -> str:
    """The contract type of one of the local engine's column types."""
    t = str(type_name).upper()
    kind = {v: k for k, v in DUCK_TYPES.items()}.get(t) or (
        "int64" if "INT" in t else "float64" if t in ("FLOAT", "REAL") or t.startswith("DECIMAL") else "string")
    return "string" if kind == "timestamp" else kind


class DbtMissing(RuntimeError):
    """dbt is not installed where this system looks for it."""


class DbtFailed(RuntimeError):
    """dbt stopped without a result this system can read (the message is dbt's own last lines)."""


class Stopped(RuntimeError):
    """A program of the build was stopped from outside (it could not say so itself)."""


def stopped_words(what: str, code: int) -> str:
    return (f"{what} was killed by the operating system (return code {code})"
            + (": that is what happens when the computer runs out of memory" if code == -9 else ""))


# ---------------------------------------------------------------------------------- starting dbt
def dbt_home() -> Path:
    """The environment dbt is installed in: $PA_DBT_HOME, the one inside the Airflow image, or the
    one beside this repository (requirements-dbt.txt says what it holds)."""
    named = os.environ.get("PA_DBT_HOME")
    places = [Path(named)] if named else []
    places += [Path("/opt/pa-dbt"), Path(__file__).resolve().parents[2].parent / ".venv-dbt"]
    for p in places:
        if (p / "bin" / "dbt").exists():
            return p
    raise DbtMissing("dbt is not installed for this system: make the environment requirements-dbt.txt describes "
                     f"(looked in {', '.join(str(p) for p in places)})")


def scrub(text: str, env: dict) -> str:
    secret = env.get(SECRET_ENV)
    return text.replace(secret, "<token>") if secret else text


def run_dbt(project: Path, command: list, env: dict, variables: dict, log=print, timeout: float = 3600) -> dict:
    """Start dbt on the project. Returns {"code", "results": run_results.json's results or None,
    "output": the last lines dbt printed}. Nothing dbt prints or writes holds the token: it reaches
    dbt in its environment only, and what is logged is scrubbed all the same."""
    home = dbt_home()
    project = Path(project)
    target = project / "target"
    results = target / "run_results.json"
    results.unlink(missing_ok=True)
    full_env = {k: v for k, v in os.environ.items() if not k.startswith("PA_DBT_")}
    full_env.update({"DBT_SEND_ANONYMOUS_USAGE_STATS": "false", "DO_NOT_TRACK": "1", "PYTHONDONTWRITEBYTECODE": "1",
                     "PATH": f"{home / 'bin'}{os.pathsep}{os.environ.get('PATH', '')}"})
    full_env.pop("PYTHONPATH", None)                       # dbt's environment is its own
    full_env.update({k: str(v) for k, v in env.items()})
    cmd = [str(home / "bin" / "dbt"), "--no-version-check", "--no-use-colors", *command,
           "--project-dir", str(project), "--profiles-dir", str(project), "--target-path", str(target),
           "--log-path", str(project / "logs"), "--vars", json.dumps(variables, sort_keys=True)]
    from .. import timeline as TL
    with TL.span(f"dbt: {command[0]}", args=" ".join(map(str, command[1:]))[:120]) as note:
        try:
            p = subprocess.run(cmd, cwd=str(project), env=full_env, stdin=subprocess.DEVNULL, capture_output=True,
                               text=True, timeout=timeout)
        except subprocess.TimeoutExpired:
            raise DbtFailed(f"dbt {command[0]} did not finish in {timeout:.0f} seconds") from None
        if p.returncode < 0:                   # it cannot say this itself
            raise Stopped(stopped_words(f"dbt ({command[0]})", p.returncode))
        out = scrub((p.stdout or "") + (p.stderr or ""), full_env)
        doc = None
        if results.exists():
            try:
                doc = json.loads(results.read_text()).get("results")
            except ValueError:
                doc = None
        if TL.on() and doc:                    # what dbt itself says each node took, and what it built
            note["nodes"] = {str(r.get("unique_id", "")).split(".")[-1]: round(float(r.get("execution_time") or 0), 1)
                             for r in doc}
            note["in_nodes"] = round(sum(note["nodes"].values()), 1)
            if command[0] == "run":
                note["built"] = sorted(n for n, r in zip(note["nodes"], doc) if r.get("status") == "success")
    return {"code": p.returncode, "results": doc, "output": out[-6000:]}


def cost_of(results: list) -> dict:
    """What dbt's results say the warehouse was asked: {"queries", "bytes_processed", "bytes_billed"}."""
    out = {"queries": 0, "bytes_processed": 0, "bytes_billed": 0}
    for r in results or []:
        a = r.get("adapter_response") or {}
        if a.get("job_id") or a.get("bytes_processed") is not None:
            out["queries"] += 1
            out["bytes_processed"] += int(a.get("bytes_processed") or 0)
            out["bytes_billed"] += int(a.get("bytes_billed") or 0)
    return out


def frame_of(columns: list, kinds: list, rows: list) -> pd.DataFrame:
    """Canonical rows (storage/types.py) as a frame whose columns have the types a load keeps."""
    data = {}
    for i, (c, k) in enumerate(zip(columns, kinds)):
        vals = [r[i] for r in rows]
        if k == "int64":
            data[c] = pd.array(vals, dtype="Int64")
        elif k == "float64":
            data[c] = pd.array([None if v is None else float(v) for v in vals], dtype="Float64").astype("float64")
        elif k == "bool":
            data[c] = pd.array([None if v is None else bool(v) for v in vals], dtype="boolean")
        elif k == "datetime":
            data[c] = pd.to_datetime(pd.Series(vals, dtype="object"))
        elif k == "date":
            import datetime as dt
            data[c] = pd.Series([None if v is None else dt.date.fromisoformat(str(v)[:10]) for v in vals], dtype="object")
        else:
            data[c] = pd.Series([None if v is None else str(v) for v in vals], dtype="object")
    return pd.DataFrame(data, columns=list(columns))


# ---------------------------------------------------------------------------------- the engines
class Engine:
    """One run's build area. ``stores``: {layer: the storage of the area the run loads};
    ``kept``: the sources whose cleaned table is up to date where it is kept, so the build reads it
    there instead of building it again (dbt/cleaned.py)."""
    dialect = ""

    def __init__(self, stores: dict, pipeline_id: str, scratch: Path, kept=()):
        self.stores, self.pid, self.scratch = stores, pipeline_id, Path(scratch)
        self.kept = sorted(kept)
        self.day = ""                            # the workspace's day of the run (macro pa_today)
        self.extra: dict = {}                    # what else dbt is told (where a load of new rows reads: dbt/areas.py)

    def start(self, sources: dict, log=print) -> None:
        """Make the raw tables of these sources ({id: declaration}), and the kept cleaned tables,
        readable by the build."""
        raise NotImplementedError

    def env(self) -> dict:
        raise NotImplementedError

    def variables(self) -> dict:
        raise NotImplementedError

    def rows(self, layer: str, table: str) -> int | None:
        raise NotImplementedError

    def frame(self, layer: str, table: str) -> pd.DataFrame:
        raise NotImplementedError

    def account(self, cost: dict) -> None:
        """Count what the build asked of the warehouse (nothing where building costs nothing)."""

    def finish(self) -> None:
        """Remove the build area."""


class DuckEngine(Engine):
    name = "DuckDB on this machine"
    dialect = "duckdb"

    @property
    def file(self) -> Path:
        return self.scratch / "build.duckdb"

    def _helper(self, spec: dict) -> dict:
        self.scratch.mkdir(parents=True, exist_ok=True)
        spec_file, result = self.scratch / "duck_spec.json", self.scratch / "duck_result.json"
        result.unlink(missing_ok=True)
        spec_file.write_text(json.dumps({**spec, "file": str(self.file), "result": str(result)}))
        p = subprocess.run([str(dbt_home() / "bin" / "python"), "-I", str(HELPER), str(spec_file)],
                           stdin=subprocess.DEVNULL, capture_output=True, text=True, timeout=3600)
        if p.returncode < 0:
            raise Stopped(stopped_words("the local build engine", p.returncode))
        if p.returncode != 0:
            raise DbtFailed(f"the local build engine failed: {(p.stderr or p.stdout).strip()[-800:]}")
        return json.loads(result.read_text()) if result.exists() else {}

    def start(self, sources: dict, log=print) -> None:
        from ..runtime import sources as S
        self.scratch.mkdir(parents=True, exist_ok=True)
        for f in (self.file, Path(str(self.file) + ".wal")):
            f.unlink(missing_ok=True)
        raw = self.stores[K.RAW]
        tables = []
        for sid, decl in sorted(sources.items()):
            got = raw.fetch(sid) if raw.exists() else None
            if got is None:                                 # nothing was ever delivered: an empty raw table
                cols = [S.raw_name(c) for c in decl.get("expected_schema") or {}] + list(S.RAW_META)
                rows = []
            else:
                cols, rows = got
            types = [[c, "BIGINT" if c == S.ROW else "VARCHAR"] for c in cols]
            path = self.scratch / f"raw_{sid}.jsonl"
            with open(path, "w") as fh:
                for r in rows:
                    fh.write(json.dumps(dict(zip(cols, r)), ensure_ascii=False) + "\n")
            tables.append({"schema": "raw", "name": sid, "columns": types, "rows": str(path)})
        cleaned = self.stores[K.CLEANED]
        for sid in self.kept:                               # read where it is kept: copied in as it is
            info, got = cleaned.info(sid), cleaned.fetch(sid)
            if info is None or got is None:
                raise DbtFailed(f"the cleaned table {sid} is not in {cleaned.name}")
            cols, rows = got
            types = [[c, DUCK_TYPES.get(cleaned.kind_of_type(t), "VARCHAR")] for c, t in info["columns"]]
            path = self.scratch / f"cleaned_{sid}.jsonl"
            with open(path, "w") as fh:
                for r in rows:
                    fh.write(json.dumps(dict(zip(cols, r)), ensure_ascii=False, default=str) + "\n")
            tables.append({"schema": "cleaned", "name": sid, "columns": types, "rows": str(path)})
        self._helper({"op": "in", "tables": tables})
        for t in tables:
            Path(t["rows"]).unlink(missing_ok=True)

    def env(self) -> dict:
        return {"PA_DBT_TARGET": "local", "PA_DBT_PATH": str(self.file)}

    def variables(self) -> dict:
        return {"pa_raw_schema": "raw", "pa_raw_prefix": "", "pa_cleaned_schema": "cleaned", "pa_cleaned_prefix": "",
                "pa_ready_schema": "ready", "pa_ready_prefix": "", "pa_today": self.day, **self.extra}

    def rows(self, layer: str, table: str) -> int | None:
        return self._helper({"op": "count", "tables": [{"schema": layer, "name": table}]})[f"{layer}.{table}"]["rows"]

    def frame(self, layer: str, table: str) -> pd.DataFrame:
        path = self.scratch / f"out_{layer}_{table}.jsonl"
        info = self._helper({"op": "out", "tables": [{"schema": layer, "name": table, "rows": str(path)}]})
        cols = info[f"{layer}.{table}"]["columns"]
        back = {v: k for k, v in DUCK_TYPES.items()}
        kinds = []
        for _c, t in cols:
            t = str(t).upper()
            kinds.append(back.get(t) or ("int64" if "INT" in t else "float64" if t in ("FLOAT", "REAL") or
                                         t.startswith("DECIMAL") else "timestamp" if "TIME ZONE" in t else "string"))
        with open(path) as fh:
            rows = [json.loads(line) for line in fh]
        path.unlink(missing_ok=True)
        rows = [[T.from_warehouse(v, k) if k in ("datetime", "date") and v is not None else v
                 for v, k in zip(r, kinds)] for r in rows]
        return frame_of([c for c, _ in cols], ["string" if k == "timestamp" else k for k in kinds], rows)

    def finish(self) -> None:
        for f in (self.file, Path(str(self.file) + ".wal")):
            f.unlink(missing_ok=True)


class WarehouseEngine(Engine):
    """The warehouse builds: under a prefix of each layer's test area, beside nothing live."""

    def __init__(self, stores, pipeline_id, scratch, target: dict, kept=()):
        super().__init__(stores, pipeline_id, scratch, kept)
        self.target = target
        self.name = str(target.get("name") or "the warehouse")
        self.dialect = str(target["env"].get("PA_DBT_TARGET") or "bigquery")
        self.builds = {layer: stores[layer].build_area(pipeline_id, self.scratch) for layer in (K.CLEANED, K.READY)}

    def start(self, sources: dict, log=print) -> None:
        raw = self.stores[K.RAW]
        raw.ensure()
        missing = [sid for sid in sorted(sources) if raw.info(sid) is None]
        if missing:
            raise DbtFailed(f"the raw table(s) {', '.join(missing)} are not in {raw.name}: nothing was landed")
        for st in self.builds.values():
            st.ensure()
            st.clear()

    def env(self) -> dict:
        return dict(self.target["env"])

    def variables(self) -> dict:
        raw = self.stores[K.RAW].place()
        out = {"pa_raw_schema": raw["schema"], "pa_raw_prefix": raw["prefix"], "pa_today": self.day}
        for layer, st in self.builds.items():
            p = st.place()
            out[f"pa_{layer}_schema"], out[f"pa_{layer}_prefix"] = p["schema"], p["prefix"]
        if self.kept:                                       # an up-to-date cleaned table is read where it is kept
            from .project import cleaned_name
            live = self.stores[K.CLEANED].place()
            out["pa_places"] = {cleaned_name(sid): {"schema": live["schema"], "prefix": live["prefix"]}
                                for sid in self.kept}
        return {**out, **self.extra}

    def rows(self, layer: str, table: str) -> int | None:
        info = self.builds[layer].info(table)
        return None if info is None else int(info["rows"])

    def frame(self, layer: str, table: str) -> pd.DataFrame:
        st = self.builds[layer]
        info = st.info(table)
        if info is None:
            raise DbtFailed(f"dbt reported {layer}.{table} built, but it is not in the build area")
        cols, rows = st.fetch(table)
        kinds = [st.kind_of_type(t) for _c, t in info["columns"]]
        return frame_of(cols, ["string" if k == "timestamp" else k for k in kinds], rows)

    def account(self, cost: dict) -> None:
        if cost.get("queries"):
            self.stores[K.READY].count_queries(int(cost["queries"]), int(cost["bytes_billed"]))

    def finish(self) -> None:
        for st in self.builds.values():
            try:
                st.clear()
            except Exception:                                 # noqa: BLE001  (the next run of the pipeline clears it)
                pass


def engine_for(stores: dict, pipeline_id: str, scratch: Path, kept=()) -> Engine:
    target = stores[K.READY].sql_target()
    if target:
        return WarehouseEngine(stores, pipeline_id, scratch, target, kept)
    return DuckEngine(stores, pipeline_id, scratch, kept)
