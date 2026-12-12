"""A dbt pipeline: Python lands the sources as delivered, dbt builds everything after.

The second kind of pipeline (docs/dbt.md). It is run by the same four phases, the same DAG
factory and the same runner as a Python pipeline (runtime/pipeline.py), and writes the same run
record, so holds, incidents, the Quality page and healing's test runs see one kind of run:

  extract    stop here, recorded as held, if the pipeline's load is held; land every source of the
             contract in the RAW layer exactly as delivered (runtime/landing.py: only what is new,
             period by period); refuse a file that lacks a declared column; decide whether
             anything has to be built (new raw rows, a changed model or contract, a table that is
             not as its last load left it, a reload a person asked for)
  transform  write the pipeline's dbt project into the run's scratch folder (dbt/project.py) and
             let dbt build the cleaned and ready tables in a BUILD AREA (dbt/engine.py)
  validate   let dbt run every test there: the contract's checks on the ready table, the types on
             the cleaned tables, unparseable lines on raw; record each as a check result; fail the
             run if any failed (nothing live was touched)
  load       publish: each built table replaces its live table in one atomic load, cleaned
             first, the pipeline's destination last with the load state; record what the build
             asked of the warehouse; remove the build area

Models are built as whole tables: a storage without row-level statements cannot merge, and a
whole table is what the warehouse checks compare a table with.
"""
from __future__ import annotations

import dataclasses
import json
import pickle
import shutil
from pathlib import Path

from ..contracts import kinds as K
from ..runtime import checks as CK
from ..runtime import context as C
from ..runtime import incremental as INC
from ..runtime import metadata as M
from ..runtime.landing import Landing
from ..runtime.pipeline import Pipeline, ValidationFailed
from ..runtime.sources import NOT_READY, SourceError
from ..runtime.storage import Changed
from . import engine as E
from . import project as P

COST_DDL = """
CREATE TABLE IF NOT EXISTS _pa_run_cost (
  pipeline_id TEXT NOT NULL, run_id TEXT NOT NULL, engine TEXT, queries INTEGER, bytes_processed INTEGER,
  bytes_billed INTEGER, seconds REAL, recorded_at TEXT, PRIMARY KEY (pipeline_id, run_id));
CREATE TABLE IF NOT EXISTS _pa_dbt_lineage (
  pipeline_id TEXT PRIMARY KEY, run_id TEXT, recorded_at TEXT, doc_json TEXT);
"""
LAND_TRIES = 3
SAMPLED = 8                                    # failed tests whose offending rows are fetched (each asks dbt once more)


class BuildFailed(RuntimeError):
    """dbt could not build a model (the message is the model and dbt's own words)."""


class DbtPipeline(Pipeline):
    def __init__(self, pipeline_id: str, file):
        super().__init__(pipeline_id)
        self.folder = Path(file).resolve().parent

    # ------------------------------------------------------------ declarations a dbt pipeline has none of
    def transform(self, fn):
        raise TypeError(f"pipeline {self.id} is built by dbt: its models are the .sql files in models/")

    def check(self, check_id: str):
        raise TypeError(f"pipeline {self.id} is built by dbt: a custom check is tests/{check_id}.sql")

    def contract(self, loc) -> dict:
        raw = super().contract(loc)
        if not K.is_dbt(raw):
            raise ValueError(f"contracts/{self.id}.yaml does not say `kind: dbt`, but pipelines/{self.id} is a dbt "
                             "pipeline")
        return raw

    # ------------------------------------------------------------ places
    @staticmethod
    def stores(loc) -> dict:
        """{layer: the storage of the area this run loads}; raw and cleaned are found from ready."""
        ready = M.storage(loc.warehouse)
        return {K.READY: ready, K.RAW: ready.sibling(K.RAW), K.CLEANED: ready.sibling(K.CLEANED)}

    def _project(self, loc, raw, run_id) -> tuple:
        d = self._scratch(loc, run_id) / "dbt"
        return d, P.assemble(d, {self.id: raw}, {self.id: self.folder})

    def _engine(self, loc, run_id) -> E.Engine:
        return E.engine_for(self.stores(loc), self.id, self._scratch(loc, run_id) / "build")

    def _fingerprint(self, loc) -> str:
        return self._fp

    def prove(self, locations=None, log=print) -> dict:
        return {"ok": False, "message": "a dbt pipeline builds whole tables: there is no load by period to prove",
                "periods": [], "n_periods": 0, "rows": 0, "blocked": ["a dbt pipeline builds whole tables"]}

    # ------------------------------------------------------------ extract: land raw, plan
    def _extract(self, loc, raw, run_id, log) -> dict:
        stores = self.stores(loc)
        _, made = self._project(loc, raw, run_id)             # refuses a pipeline that is not whole, before any load
        self._fp = made["fingerprint"]
        stores[K.RAW].ensure()
        request = self._request(loc)
        state = INC.read_state(loc.warehouse, self.id)
        meta = state["meta"]
        asked = request if request and (meta is None or meta.get("request_id") != request["id"]) else None
        optional = {k: set(v) for k, v in (raw.get("optional_columns") or {}).items()}
        files, landed = {}, {}
        for s in raw["sources"]:
            sid = str(s["id"])
            got = self._land(s, asked, run_id, loc, stores[K.RAW], log)
            files[sid], landed[sid] = got["files"], got
            for rel, cols in got["columns"]:
                gone = [c for c in s.get("expected_schema") or {} if c not in cols and c not in optional.get(sid, ())]
                if gone:
                    raise SourceError(f"{sid}: {rel} has no column {gone[0]!r} (columns: {', '.join(map(str, cols))})")
            bad = [f for f in got["files"] if f.status not in ("ok", "empty", INC.REMOVED) and f.status not in NOT_READY]
            left = [f for f in got["files"] if f.status in NOT_READY]
            if left:
                log(f"[extract] {sid}: {len(left)} file(s) not ready, left out: "
                    + ", ".join(f"{f.rel} ({f.detail})" for f in left[:5]))
            log(f"[extract] {sid}: {len(got['files'])} file(s), {got['rows']} row(s) in raw as delivered "
                f"({got['plan']['reason']})"
                + (f", {len(bad)} not readable: " + ", ".join(f"{f.rel} ({f.status})" for f in bad[:5]) if bad else ""))
        changed = INC.changed_files(files, state)
        plan = INC.Plan(INC.FULL, "full", fingerprint=self._fp,
                        new_files=[(sid, f.rel) for sid, f in changed if f.status not in NOT_READY])
        plan.request_id = asked["id"] if asked else None
        tables = made["tables"][self.id]
        if meta is None:
            plan.reason = "first load"
        elif meta.get("fingerprint") != self._fp:
            plan.reason = "the pipeline's models or contract changed"
        elif asked:
            plan.reason = "a reload was requested"
        elif changed:
            sid, f = changed[0]
            plan.reason = f"{len(changed)} file(s) new or changed since the last load (e.g. {f.rel})"
        elif meta.get("table_check") != INC.current_check(loc.warehouse, raw["destination"]["table"]):
            plan.reason = "the destination table is not as the last load left it"
        else:
            gone = [f"{layer}.{t}" for layer in (K.CLEANED, K.READY) for t in tables[layer]
                    if stores[layer].info(t) is None]
            if gone:
                plan.reason = f"{gone[0]} is not in the warehouse"
            else:
                plan.kind, plan.reason = "none", "no file is new or changed since the last load"
        d = self._scratch(loc, run_id)
        with open(d / "extract.pkl", "wb") as fh:
            pickle.dump(files, fh, protocol=pickle.HIGHEST_PROTOCOL)
        with open(d / "plan.pkl", "wb") as fh:
            pickle.dump({"plan": plan, "state": state}, fh, protocol=pickle.HIGHEST_PROTOCOL)
        total = M.record_reads(loc.warehouse, self.id, run_id, files)
        INC.record_plan(loc.warehouse, self.id, run_id, plan, files, None)
        log(f"[extract] {'nothing to build' if plan.kind == 'none' else 'the tables are built'}: {plan.reason}")
        return {"rows_read": total, "sources": {s: sum(f.rows for f in fl) for s, fl in files.items()}}

    def _land(self, source: dict, asked, run_id, loc, raw_store, log) -> dict:
        """Land one source in raw. Another pipeline that reads the same source may land it at the
        same moment: the storage refuses the second load of a period (``Changed``), and the
        landing then looks again and finds it done."""
        rawloc = dataclasses.replace(loc, warehouse=raw_store.address, scratch=Path(loc.scratch) / "_raw",
                                     holds=None, requests=None)
        for attempt in range(LAND_TRIES):
            try:
                return Landing(source, asked).land(run_id if attempt == 0 else f"{run_id}~{attempt}", rawloc,
                                                   log=lambda *_: None)
            except Changed:
                if attempt == LAND_TRIES - 1:
                    raise
                log(f"[extract] {source['id']}: another load of this source landed first; looking again")

    # ------------------------------------------------------------ transform: dbt builds in the build area
    def _transform_phase(self, loc, raw, run_id, log) -> dict:
        plan, state = self._load_plan(loc, run_id)
        if plan.kind == "none":
            log(f"[transform] nothing to build: {plan.reason}")
            M.update_run(loc.warehouse, self.id, run_id, rows_built=0, load_time=M.utc_now())
            return {"rows_built": 0}
        project, made = self._project(loc, raw, run_id)
        eng = self._engine(loc, run_id)
        eng.start({str(s["id"]): s for s in raw["sources"]}, log)
        log(f"[transform] dbt builds {self.id} in {eng.name}")
        out = E.run_dbt(project, ["run"], eng.env(), eng.variables(), log)
        results = out["results"]
        self._note_cost(loc, run_id, eng, results, "run")
        if results is None:
            raise BuildFailed("dbt did not run: " + _last_words(out["output"]))
        failed = [r for r in results if r.get("status") != "success"]
        for r in results:
            name = str(r.get("unique_id", "")).split(".")[-1]
            a = r.get("adapter_response") or {}
            log(f"[transform] {'built ' if r.get('status') == 'success' else 'FAILED'} {name}"
                + (f" ({a['rows_affected']} row(s))" if a.get("rows_affected") is not None else "")
                + (f", {a['bytes_billed']:,} bytes billed" if a.get("bytes_billed") else ""))
        if failed:
            r = next((x for x in failed if x.get("status") == "error"), failed[0])
            name = str(r.get("unique_id", "")).split(".")[-1]
            raise BuildFailed(f"dbt could not build {name}: {str(r.get('message') or '').strip()[:1500]}")
        self._keep_lineage(loc, run_id, project)
        n = eng.rows(K.READY, raw["destination"]["table"]) or 0
        stamp = M.utc_now()
        with open(self._scratch(loc, run_id) / "built.json", "w") as fh:
            json.dump({"load_time": stamp, "rows": n, "tables": made["tables"][self.id]}, fh)
        M.update_run(loc.warehouse, self.id, run_id, rows_built=n, load_time=stamp)
        log(f"[transform] {n} row(s) in {raw['destination']['table']}")
        return {"rows_built": n}

    def _note_cost(self, loc, run_id, eng, results, step: str) -> None:
        cost = E.cost_of(results)
        p = self._scratch(loc, run_id) / "cost.json"
        try:
            doc = json.loads(p.read_text())
        except (OSError, ValueError):
            doc = {"engine": eng.name, "queries": 0, "bytes_processed": 0, "bytes_billed": 0, "seconds": 0.0}
        for k in ("queries", "bytes_processed", "bytes_billed"):
            doc[k] += cost[k]
        doc["seconds"] += sum(float(r.get("execution_time") or 0) for r in results or [])
        p.write_text(json.dumps(doc))
        eng.account(cost)                                     # counted when asked, whether or not the run loads
        M.storage(loc.warehouse).execute([[
            "INSERT OR REPLACE INTO _pa_run_cost VALUES (?,?,?,?,?,?,?,?)",
            [self.id, run_id, doc["engine"], doc["queries"], doc["bytes_processed"], doc["bytes_billed"],
             round(doc["seconds"], 2), M.utc_now()]]], ddl=M.DDL + COST_DDL)

    def _keep_lineage(self, loc, run_id, project: Path) -> None:
        """What depends on what, as dbt itself describes it, kept for the dashboard."""
        try:
            doc = lineage(json.loads((project / "target" / "manifest.json").read_text()))
        except (OSError, ValueError):
            return
        M.storage(loc.warehouse).execute([["INSERT OR REPLACE INTO _pa_dbt_lineage VALUES (?,?,?,?)",
                                           [self.id, run_id, M.utc_now(), json.dumps(doc)]]], ddl=M.DDL + COST_DDL)

    # ------------------------------------------------------------ validate: dbt tests in the build area
    def _validate(self, loc, raw, run_id, log) -> list:
        plan, _state = self._load_plan(loc, run_id)
        if plan.kind == "none":
            log(f"[validate] nothing was built ({plan.reason}): the tables stay as they were validated")
            M.record_checks(loc.warehouse, self.id, run_id, [])
            return []
        project = self._scratch(loc, run_id) / "dbt"
        checks = json.loads((project / "pa_checks.json").read_text())
        eng = self._engine(loc, run_id)
        out = E.run_dbt(project, ["test"], eng.env(), eng.variables(), log)
        results = out["results"]
        self._note_cost(loc, run_id, eng, results, "test")
        if results is None:
            raise BuildFailed("dbt did not run the tests: " + _last_words(out["output"]))
        rows = {}
        by_name = {str(r.get("unique_id", "")).split(".")[2] if str(r.get("unique_id", "")).count(".") >= 2 else "": r
                   for r in results}
        found = []
        for name, c in checks.items():
            r = by_name.get(name)
            key = (c["layer"], c["table"])
            if key not in rows:
                try:
                    rows[key] = (eng.rows(*key) if c["layer"] != K.RAW else
                                 (self.stores(loc)[K.RAW].info(c["table"]) or {}).get("rows"))
                except Exception:                             # noqa: BLE001  (a count is not worth failing a check)
                    rows[key] = None
            n = int(rows[key] or 0)
            if r is None:
                found.append(CK.CheckResult(c["check_id"], c["type"], False, n, 0, [],
                                            "dbt did not run this test", c["description"]))
                continue
            status = str(r.get("status"))
            failing = int(r.get("failures") or 0)
            passed = status == "pass"
            msg = "" if passed else (f"{failing} offending row(s)" if status == "fail" else
                                     f"the test could not run: {str(r.get('message') or '').strip()[:600]}")
            found.append(CK.CheckResult(c["check_id"], c["type"], passed, n, 0 if passed else failing, [], msg,
                                        c["description"]))
        failed_names = [n for n, c in checks.items() if (by_name.get(n) or {}).get("status") == "fail"]
        # a check on the table as a whole says what is wrong in the one row it selects: those first
        failed_names.sort(key=lambda n: (checks[n]["type"] not in ("row_count", "columns"), n))
        if failed_names:
            samples = self._samples(project, eng, failed_names, log)
            for name in failed_names:
                res = next(x for x in found if x.id == checks[name]["check_id"])
                res.sample = samples.get(name) or []
                problem = next((s.get("problem") for s in res.sample if isinstance(s, dict) and s.get("problem")), None)
                if problem:
                    res.message = str(problem) + (
                        f" (found {res.sample[0].get('found')}, expected {res.sample[0].get('expected')})"
                        if res.sample[0].get("found") is not None else "")
        for r in found:
            log(CK.format_line(r))
        M.record_checks(loc.warehouse, self.id, run_id, found)
        bad = [r.id for r in found if not r.passed]
        log(f"[validate] {len(found) - len(bad)}/{len(found)} checks passed (dbt tests, in the build area)")
        if bad:
            eng.finish()
            raise ValidationFailed(f"{len(bad)} of {len(found)} checks failed: {', '.join(bad)}")
        return found

    def _samples(self, project: Path, eng, names: list, log) -> dict:
        """Up to SAMPLE offending rows of each failed test: the test's own query, asked again."""
        out = {}
        for name in names[:SAMPLED]:
            sql = next(iter(sorted((project / "target" / "compiled").rglob(f"{name}.sql"))), None)
            if sql is None:
                continue
            try:
                got = E.run_dbt(project, ["show", "--inline", sql.read_text(), "--limit", str(CK.SAMPLE),
                                          "--output", "json", "--quiet"], eng.env(), eng.variables(), log, timeout=600)
                text = got["output"]
                doc = json.loads(text[text.index("{"):text.rindex("}") + 1])
                out[name] = [{str(k): (v if isinstance(v, (int, float, bool)) or v is None else str(v)[:80])
                              for k, v in row.items()} for row in doc.get("show") or []][:CK.SAMPLE]
            except Exception:                                 # noqa: BLE001  (a sample is evidence, not the verdict)
                continue
        return out

    # ------------------------------------------------------------ load: publish, table by table
    def _load(self, loc, raw, run_id, log) -> dict:
        d = self._scratch(loc, run_id)
        plan, state = self._load_plan(loc, run_id)
        files = self._load_extract(loc, run_id)
        dest = raw["destination"]
        table, ltc = dest["table"], dest.get("load_time_column")
        stores = self.stores(loc)
        if plan.kind == "none":
            INC.note_load(loc.warehouse, self.id, run_id, plan)
            n = int((stores[K.READY].info(table) or {}).get("rows") or 0)
            log(f"[load] nothing to load; {n} row(s) stay in {table}")
        else:
            built = json.loads((d / "built.json").read_text())
            eng = self._engine(loc, run_id)
            if True:      # a load that fails keeps the build area: Airflow tries the load again, and
                          # the next run of the pipeline clears the area before it builds
                frames = [(layer, t, eng.frame(layer, t)) for layer in (K.CLEANED, K.READY)
                          for t in built["tables"][layer]]
                for layer, t, frame in frames:                # every built table read back before any is published
                    if (layer, t) == (K.READY, table):
                        continue
                    stores[layer].ensure()
                    rows = stores[layer].replace_table(t, frame)
                    log(f"[load] {layer}.{t}: {rows} row(s)")
                stores[K.READY].ensure()
                frame = next(f for layer, t, f in frames if (layer, t) == (K.READY, table))
                frame = self._stamped(frame, ltc, built["load_time"])
                n = INC.load_full(loc.warehouse, self.id, run_id, table, frame, None, {}, plan, files, [],
                                  built["load_time"], ltc)
                log(f"[load] {n} row(s) now in {table}")
            eng.finish()
            M.record_table_state(loc.warehouse, self.id, run_id, table, raw.get("version"))
        INC.record_done(loc.warehouse, self.id, run_id, plan, files, self._specs(raw), {})
        M.update_run(loc.warehouse, self.id, run_id, rows_written=n, status="succeeded", phase="done",
                     finished_at=M.utc_now(), error=None)
        shutil.rmtree(d, ignore_errors=True)
        return {"rows_written": n}


def _last_words(output: str) -> str:
    lines = [ln.strip() for ln in str(output).splitlines() if ln.strip()]
    return " ".join(lines[-6:])[:1500] or "it printed nothing"


def lineage(manifest: dict) -> dict:
    """dbt's own description of what is built from what, cut down to names:
    {"nodes": [{"name", "kind", "layer", "table", "depends_on": [names]}]}."""
    nodes, names = [], {}
    for uid, n in {**(manifest.get("sources") or {}), **(manifest.get("nodes") or {})}.items():
        if n.get("resource_type") not in ("source", "model"):
            continue
        names[uid] = n.get("name")
    for uid, n in sorted({**(manifest.get("sources") or {}), **(manifest.get("nodes") or {})}.items()):
        if uid not in names:
            continue
        kind = n.get("resource_type")
        layer = K.RAW if kind == "source" else ((n.get("config") or {}).get("meta") or {}).get("pa_layer") or K.READY
        kept = kind == "source" or (n.get("config") or {}).get("materialized") == "table"
        nodes.append({"name": n.get("name"), "kind": kind, "layer": layer,
                      "table": (n.get("alias") or n.get("identifier") or n.get("name")) if kept else None,
                      "depends_on": sorted(names[d] for d in (n.get("depends_on") or {}).get("nodes") or [] if d in names)})
    return {"nodes": nodes}
