"""The Pipeline object a generated pipeline module creates, and the four phases the runtime runs.

A pipeline module (``pipelines/<id>/pipeline.py``) contains only the part that needs judgement:

    from pipeline_agent.runtime import Pipeline

    pipeline = Pipeline("<id>")                  # its contract is contracts/<id>.yaml

    @pipeline.transform
    def build(sources):                          # -> the destination table as a DataFrame
        rides = sources.read("rides")
        ...
        return table

    @pipeline.check("fares_match_minutes")       # only for validation checks of type custom
    def fares_match_minutes(table, sources):
        return table[table.fare < 0]              # offending rows; empty = pass

The runtime runs, in order (each an Airflow task, see runtime/dag.py):
  extract    stop here, recorded as held, if the pipeline's load is held (runtime/holds.py);
             read every source of the contract through the shared readers (all files: full
             refresh); set aside the rows the contract's quarantine rules select
             (runtime/quarantine.py); record rows per source and per file
  transform  call the transform; add the destination's load-time column (UTC)
  validate   run EVERY declared check, print one line per check, record each result; fail the run
             if any check failed (the live table is left as it was)
  load       swap the table in atomically (runtime/load.py), record rows written and replace the
             pipeline's quarantine rows
Phases hand over through files in the run's scratch folder. Every phase records its progress in
the warehouse's run metadata (runtime/metadata.py), including its failure.
"""
from __future__ import annotations

import os
import pickle
import re
import shutil
import traceback
from dataclasses import dataclass, field
from pathlib import Path

import pandas as pd

from . import checks as CK
from . import context as C
from . import holds as H
from . import metadata as M
from . import quarantine as Q
from .load import drop_build_table, replace_table
from .sources import NOT_READY, SourceError, Sources, null_tokens, read_source

PHASES, LOAD_MODES = C.PHASES, C.LOAD_MODES


class ValidationFailed(AssertionError):
    """At least one declared validation check failed."""


@dataclass
class CheckContext:
    sources: Sources
    files: dict
    load_time_column: str | None
    custom: dict = field(default_factory=dict)

    def rows_read(self, source_id: str) -> int:
        """Rows of the source the transform can see (rows a quarantine rule set aside are not)."""
        if source_id not in self.files:
            raise SourceError(f"unknown source {source_id!r}")
        return sum(f.rows for f in self.files[source_id])


def run_key(run_id: str) -> str:
    return re.sub(r"[^A-Za-z0-9_.-]+", "_", run_id)[:120] or "run"


class Pipeline:
    def __init__(self, pipeline_id: str):
        if not re.match(r"^[A-Za-z][A-Za-z0-9_]*$", pipeline_id or ""):
            raise ValueError(f"not a pipeline id: {pipeline_id!r}")
        self.id = pipeline_id
        self._transform_fn = None
        self.custom_checks: dict = {}

    # ------------------------------------------------------------ declarations
    def transform(self, fn):
        if self._transform_fn is not None:
            raise ValueError(f"pipeline {self.id}: a second @pipeline.transform ({fn.__name__})")
        self._transform_fn = fn
        return fn

    def check(self, check_id: str):
        def deco(fn):
            if check_id in self.custom_checks:
                raise ValueError(f"pipeline {self.id}: check {check_id!r} registered twice")
            self.custom_checks[check_id] = fn
            return fn
        return deco

    # ------------------------------------------------------------ contract
    def contract(self, loc: C.RunLocations) -> dict:
        from ..detection.manifest import read_contract
        raw = read_contract(Path(loc.contracts) / f"{self.id}.yaml")
        if raw.get("pipeline_id") != self.id:
            raise ValueError(f"contracts/{self.id}.yaml declares pipeline_id {raw.get('pipeline_id')!r}")
        if not raw.get("orchestration"):
            raise ValueError(f"contracts/{self.id}.yaml has no `orchestration`: not a runtime contract")
        return raw

    def _specs(self, raw: dict) -> dict:
        from ..detection.manifest import compile_source
        return {s["id"]: compile_source(s) for s in raw["sources"]}

    def _scratch(self, loc: C.RunLocations, run_id: str) -> Path:
        d = Path(loc.scratch) / self.id / run_key(run_id)
        d.mkdir(parents=True, exist_ok=True)
        return d

    # ------------------------------------------------------------ phases
    def run_phase(self, phase: str, run_id: str, locations: C.RunLocations | None = None,
                  origin: str = "airflow", log=print):
        if phase not in PHASES:
            raise ValueError(f"unknown phase {phase!r}")
        loc = C.resolve(locations)
        raw = self.contract(loc)
        table = raw["destination"]["table"]
        if phase == "extract":
            M.start_run(loc.warehouse, self.id, run_id, contract_version=raw.get("version"),
                        origin=origin, table=table,
                        load_mode=raw["destination"].get("mode", "full_refresh"))
            held = H.of(loc.holds, self.id)
            if held:
                why = H.reason(held)
                M.update_run(loc.warehouse, self.id, run_id, status="held", phase="extract",
                             finished_at=M.utc_now(), error=why[:2000])
                log(f"[extract] {why}; nothing is read, {table} keeps its last good state")
                raise H.Held(why)
        elif (M.run_status(loc.warehouse, self.id, run_id) or "") == "held":
            raise H.Held("the run is held")
        else:
            M.update_run(loc.warehouse, self.id, run_id, phase=phase)
        try:
            step = {"extract": self._extract, "transform": self._transform_phase,
                    "validate": self._validate, "load": self._load}[phase]
            return step(loc, raw, run_id, log)
        except H.Held:
            raise
        except Exception as e:
            M.update_run(loc.warehouse, self.id, run_id, status="failed", phase=phase,
                         finished_at=M.utc_now(), error=f"{type(e).__name__}: {e}"[:2000])
            if phase == "load":
                drop_build_table(loc.warehouse, table)
            raise

    @staticmethod
    def _gate(loc):
        """The readiness rule of the workspace the run belongs to (none outside a workspace)."""
        from .. import clock as CK
        from .. import readiness as R
        from .. import workspace as W
        if loc.rewrite:
            return None                                               # a counterfactual test run reads what it is given
        try:
            ws = W.load(loc.workspace) if loc.workspace else W.resolve_or_none()
        except Exception:                                             # noqa: BLE001  (no workspace: a bare run)
            ws = None
        if ws is None or Path(ws.data_root).resolve() != Path(loc.data_root).resolve():
            return None                                               # a run outside a workspace, or on other data
        return R.Gate.for_workspace(ws, clock_now=CK.load(ws.root).now())

    def _extract(self, loc, raw, run_id, log) -> dict:
        specs = self._specs(raw)
        tokens = null_tokens()
        gate = self._gate(loc)
        files = {sid: read_source(spec, loc.data_root, loc.restricted, tokens, gate) for sid, spec in specs.items()}
        if loc.rewrite:
            from . import rewrite as RW
            RW.apply(loc.rewrite, files, tokens)
        Q.apply(raw, specs, files, tokens)
        with open(self._scratch(loc, run_id) / "extract.pkl", "wb") as fh:
            pickle.dump(files, fh, protocol=pickle.HIGHEST_PROTOCOL)
        total = M.record_reads(loc.warehouse, self.id, run_id, files)
        outcomes = Q.outcomes(raw, files)
        M.record_quarantine(loc.warehouse, self.id, run_id, outcomes)
        for o in outcomes:
            if o["rows"]:
                log(f"[extract] quarantine {o['rule_id']} ({o['rule']}): {o['rows']} row(s) of {o['source_id']} "
                    f"set aside in {o['files']} file(s)")
        for sid, fl in files.items():
            left = [f for f in fl if f.status in NOT_READY]
            bad = [f for f in fl if f.status not in ("ok", "empty") and f not in left]
            if left:
                log(f"[extract] {sid}: {len(left)} file(s) not ready, left out: "
                    + ", ".join(f"{f.rel} ({f.detail})" for f in left[:5]))
            log(f"[extract] {sid}: {len(fl)} file(s), {sum(f.rows for f in fl)} row(s)"
                + (f", {len(bad)} not readable: " + ", ".join(f"{f.rel} ({f.status})" for f in bad[:5])
                   if bad else ""))
        return {"rows_read": total, "sources": {s: sum(f.rows for f in fl) for s, fl in files.items()}}

    def _load_extract(self, loc, run_id) -> dict:
        p = self._scratch(loc, run_id) / "extract.pkl"
        if not p.exists():
            raise RuntimeError(f"no extract for run {run_id}: run the extract phase first")
        with open(p, "rb") as fh:
            return pickle.load(fh)

    def _transform_phase(self, loc, raw, run_id, log) -> dict:
        if self._transform_fn is None:
            raise RuntimeError(f"pipeline {self.id} has no @pipeline.transform function")
        files = self._load_extract(loc, run_id)
        sources = Sources(self._specs(raw), files, null_tokens(), optional=raw.get("optional_columns"))
        table = self._transform_fn(sources)
        if not isinstance(table, pd.DataFrame):
            raise TypeError(f"the transform must return a pandas DataFrame, not {type(table).__name__}")
        table = table.reset_index(drop=True)
        ltc = raw["destination"].get("load_time_column")
        stamp = M.utc_now()
        if ltc:
            if ltc in table.columns:
                raise ValueError(f"the transform returned the load-time column {ltc!r}; the runtime adds it")
            table[ltc] = stamp
        with open(self._scratch(loc, run_id) / "table.pkl", "wb") as fh:
            pickle.dump(table, fh, protocol=pickle.HIGHEST_PROTOCOL)
        with open(self._scratch(loc, run_id) / "read_options.pkl", "wb") as fh:
            pickle.dump(sources.as_read, fh, protocol=pickle.HIGHEST_PROTOCOL)
        M.update_run(loc.warehouse, self.id, run_id, rows_built=len(table), load_time=stamp)
        log(f"[transform] {len(table)} row(s), {len(table.columns)} column(s)")
        return {"rows_built": len(table)}

    def _validate(self, loc, raw, run_id, log) -> list:
        with open(self._scratch(loc, run_id) / "table.pkl", "rb") as fh:
            table = pickle.load(fh)
        files = self._load_extract(loc, run_id)
        opts = self._scratch(loc, run_id) / "read_options.pkl"
        as_read = {}
        if opts.exists():
            with open(opts, "rb") as fh:
                as_read = pickle.load(fh)
        ctx = CheckContext(Sources(self._specs(raw), files, null_tokens(), as_read,
                                   optional=raw.get("optional_columns")), files,
                           raw["destination"].get("load_time_column"), self.custom_checks)
        declared = list(raw.get("validation_checks") or [])
        results = CK.run_all(declared, table, ctx) + Q.check_results(raw, files)
        undeclared = sorted(set(self.custom_checks) - {c["id"] for c in declared})
        for r in results:
            log(CK.format_line(r))
        for cid in undeclared:
            log(f"[validate] WARNING {cid}: registered with @pipeline.check but not declared in the "
                "contract; it does not run")
        if os.environ.get("PA_RT_SOURCE_NAMES") == "1":      # asked for by the generation test run
            for d in CK.derived_under_source_names(table, ctx.sources, raw["destination"].get("load_time_column")):
                log(f"[source-names] {d['column']}: {d['differing']} of {d['distinct']} distinct value(s) are "
                    f"not in {', '.join(d['sources'])}.{d['column']} (e.g. {', '.join(map(str, d['examples']))})")
        M.record_checks(loc.warehouse, self.id, run_id, results)
        failed = [r.id for r in results if not r.passed]
        log(f"[validate] {len(results) - len(failed)}/{len(results)} checks passed")
        if failed:
            raise ValidationFailed(f"{len(failed)} of {len(results)} checks failed: {', '.join(failed)}")
        return results

    def _load(self, loc, raw, run_id, log) -> dict:
        d = self._scratch(loc, run_id)
        with open(d / "table.pkl", "rb") as fh:
            table = pickle.load(fh)
        dest = raw["destination"]
        if dest.get("mode", "full_refresh") not in LOAD_MODES:
            raise ValueError(f"load mode {dest.get('mode')!r} is not supported (supported: {LOAD_MODES})")
        n = replace_table(loc.warehouse, dest["table"], table)
        M.replace_quarantine(loc.warehouse, self.id, run_id, Q.entries(self._load_extract(loc, run_id)))
        M.record_table_state(loc.warehouse, self.id, run_id, dest["table"], raw.get("version"))
        M.update_run(loc.warehouse, self.id, run_id, rows_written=n, status="succeeded", phase="done",
                     finished_at=M.utc_now(), error=None)
        shutil.rmtree(d, ignore_errors=True)
        log(f"[load] {n} row(s) now in {dest['table']}")
        return {"rows_written": n}

    def run(self, run_id: str, locations: C.RunLocations | None = None, origin: str = "runner",
            log=print) -> dict:
        """All four phases in order (stops at the first failure); returns per-phase outcomes."""
        out = {"run_id": run_id, "phases": {}, "errors": {}}
        failed = False
        for ph in PHASES:
            if failed:
                out["phases"][ph] = "skipped"
                continue
            try:
                self.run_phase(ph, run_id, locations, origin, log)
                out["phases"][ph] = "pass"
            except H.Held as e:
                out["phases"][ph] = "held"
                out["held"] = str(e)
                failed = True
            except Exception as e:
                out["phases"][ph] = "fail"
                tb = traceback.extract_tb(e.__traceback__)
                where = next((f"{Path(t.filename).name}:{t.lineno}" for t in reversed(tb)
                              if "pipeline_agent" not in t.filename), None)
                out["errors"][ph] = f"{type(e).__name__}: {e}" + (f"  (at {where})" if where else "")
                failed = True
        return out
