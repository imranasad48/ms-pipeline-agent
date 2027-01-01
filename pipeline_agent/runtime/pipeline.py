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

from ..contracts import kinds as K
from . import checks as CK
from . import context as C
from . import holds as H
from . import incremental as INC
from . import metadata as M
from . import quarantine as Q
from .load import drop_build_table
from .sources import NOT_READY, SourceError, Sources, list_source, null_tokens, parse_file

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
    _day = None                                             # the workspace's day of the run in hand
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

    # A task Airflow runs again after this pipeline's run succeeded ends with "nothing new" (brief X4, 5.2).
    # Not for a landing (runtime/landing.py): it runs inside a pipeline's task under the same run id, with
    # its own record in the raw layer, and a landing run again (the pipeline's task retried after a later
    # step failed) lands again, finding nothing new to load, as it always has
    SUCCEEDED_RUN_ENDS_QUIETLY = True

    # ------------------------------------------------------------ phases
    def run_phase(self, phase: str, run_id: str, locations: C.RunLocations | None = None,
                  origin: str = "airflow", log=print):
        if phase not in PHASES:
            raise ValueError(f"unknown phase {phase!r}")
        loc = C.for_run(C.resolve(locations), run_id)
        raw = self.contract(loc)
        table = raw["destination"]["table"]
        if self.SUCCEEDED_RUN_ENDS_QUIETLY and (M.run_status(loc.warehouse, self.id, run_id) or "") == "succeeded":
            # brief X4, 5.2: Airflow runs a task a second time after the run already succeeded (it lost
            # the task's heartbeat, e.g. while the computer slept). The run is done: its work folder is
            # gone and its plan used, and doing it again would fail and mark a good load failed.
            # Nothing is read or written; the task ends successfully.
            log(f"[{phase}] nothing new: run {run_id} of {self.id} already finished successfully; "
                "nothing is read or written again")
            return {"nothing_new": True, "already_succeeded": run_id}
        if phase == "extract":
            from .storage import owner
            owner.look_before_load(M.storage(loc.warehouse), table, log=log)   # before this run is in flight
            M.start_run(loc.warehouse, self.id, run_id, contract_version=raw.get("version"),
                        origin=origin, table=table,
                        load_mode=raw["destination"].get("mode", "full_refresh"))
            held = H.of(loc.holds, self.id)
            trial = H.on_trial(loc.holds, self.id)
            if held or trial:
                why = H.reason(held) if held else H.trial_reason(trial)
                M.update_run(loc.warehouse, self.id, run_id, status="held", phase="extract",
                             finished_at=M.utc_now(), error=why[:2000])
                log(f"[extract] {why}; nothing is read, {table} keeps its last good state")
                raise H.Held(why)
        elif (M.run_status(loc.warehouse, self.id, run_id) or "") == "held":
            raise H.Held("the run is held")
        else:
            M.next_try(loc.warehouse, self.id, run_id, phase)
        try:
            from ..clock import day_of_run
            self._day = day_of_run(loc)                     # what sources.today says; not known: this run's own failure
            step = {"extract": self._extract, "transform": self._transform_phase,
                    "validate": self._validate, "load": self._load}[phase]
            from .. import timeline as TL
            with TL.span(f"phase: {phase}", pipeline=self.id):
                return step(loc, raw, run_id, log)
        except H.Held:
            raise
        except Exception as e:
            M.update_run(loc.warehouse, self.id, run_id, status="failed", phase=phase,
                         finished_at=M.utc_now(), error=f"{type(e).__name__}: {e}"[:2000])
            if phase == "load":
                drop_build_table(loc.warehouse, table)
            raise

    # what a run plans from and adds to its checks; a landing (runtime/landing.py) states its own
    def _fingerprint(self, loc) -> str:
        return INC.fingerprint(self, loc)

    def _request(self, loc):
        return INC.request_of(loc, self.id)

    def _replan(self, plan, files, state, loc):
        """The plan as this kind of load means it (a landing states its own)."""
        return plan

    def _file_checks(self, raw, files) -> list:
        return Q.check_results(raw, files)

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

    @staticmethod
    def _cache(loc):
        from . import cache as PC
        return PC.ParseCache(Path(loc.cache) / "parsed") if loc.cache else None

    def _extract(self, loc, raw, run_id, log) -> dict:
        specs = self._specs(raw)
        tokens = null_tokens()
        gate = self._gate(loc)
        cache = self._cache(loc)
        # every file listed and fingerprinted; what is new since the last successful load decides
        # what this run reads (runtime/incremental.py)
        files = {sid: list_source(spec, loc.data_root, loc.restricted, gate) for sid, spec in specs.items()}
        state = INC.read_state(loc.warehouse, self.id)
        plan = INC.make_plan(raw, specs, files, state, self._fingerprint(loc), self._request(loc),
                             INC.current_check(loc.warehouse, raw["destination"]["table"]), bool(loc.rewrite))
        plan = self._replan(plan, files, state, loc)
        for sid, fl in files.items():
            spec = specs[sid]
            for i, f in enumerate(fl):
                if f.status in NOT_READY:
                    continue
                if plan.kind in ("full", "together") or (plan.kind == "periods" and (
                        not spec.dated or f.period in plan.periods)):
                    got = parse_file(spec, loc.data_root, f.rel.split("#", 1)[0], f.period, tokens, cache, f.digest)
                    got.ready_at = f.ready_at
                    fl[i] = got
                else:
                    fl[i] = INC.defer(sid, f, state)
        if plan.kind in ("periods", "none"):
            for sid, gone in INC.removed_files(specs, files, state, plan).items():
                files[sid].extend(gone)
                log(f"[extract] {sid}: {len(gone)} loaded file(s) no longer in the data root; their rows stay "
                    f"loaded ({', '.join(f.rel for f in gone[:3])}{' ...' if len(gone) > 3 else ''})")
        if loc.rewrite:
            from . import rewrite as RW
            RW.apply(loc.rewrite, files, tokens, specs)
        Q.apply(raw, specs, files, tokens)
        d = self._scratch(loc, run_id)
        with open(d / "extract.pkl", "wb") as fh:
            pickle.dump(files, fh, protocol=pickle.HIGHEST_PROTOCOL)
        with open(d / "plan.pkl", "wb") as fh:
            pickle.dump({"plan": plan, "state": state}, fh, protocol=pickle.HIGHEST_PROTOCOL)
        total = M.record_reads(loc.warehouse, self.id, run_id, files)
        INC.record_plan(loc.warehouse, self.id, run_id, plan, files, cache)
        if cache is not None:
            cache.prune()
        outcomes = Q.outcomes(raw, files)
        M.record_quarantine(loc.warehouse, self.id, run_id, outcomes)
        for o in outcomes:
            if o["rows"]:
                log(f"[extract] quarantine {o['rule_id']} ({o['rule']}): {o['rows']} row(s) of {o['source_id']} "
                    f"set aside in {o['files']} file(s)")
        for sid, fl in files.items():
            left = [f for f in fl if f.status in NOT_READY]
            bad = [f for f in fl if f.status not in ("ok", "empty", INC.REMOVED) and f not in left]
            if left:
                log(f"[extract] {sid}: {len(left)} file(s) not ready, left out: "
                    + ", ".join(f"{f.rel} ({f.detail})" for f in left[:5]))
            log(f"[extract] {sid}: {len(fl)} file(s), {sum(f.rows for f in fl)} row(s)"
                + (f", {len(bad)} not readable: " + ", ".join(f"{f.rel} ({f.status})" for f in bad[:5])
                   if bad else ""))
        if plan.mode == INC.INCREMENTAL:
            log(f"[extract] incremental load: {plan.reason}"
                + (f"; processing {', '.join(plan.periods[:8])}{' ...' if len(plan.periods) > 8 else ''}, "
                   f"{plan.skipped} period(s) left as loaded" if plan.kind == "periods" else ""))
        if cache is not None:
            log(f"[extract] {cache.misses} file(s) parsed, {cache.hits} taken from the parse cache")
        return {"rows_read": total, "sources": {s: sum(f.rows for f in fl) for s, fl in files.items()}}

    def _load_extract(self, loc, run_id) -> dict:
        p = self._scratch(loc, run_id) / "extract.pkl"
        if not p.exists():
            raise RuntimeError(f"no extract for run {run_id}: run the extract phase first")
        with open(p, "rb") as fh:
            return pickle.load(fh)

    def _load_plan(self, loc, run_id) -> tuple:
        with open(self._scratch(loc, run_id) / "plan.pkl", "rb") as fh:
            d = pickle.load(fh)
        return d["plan"], d["state"]

    def _build(self, raw, files, as_read=None, loader=None) -> tuple:
        """Call the transform on these files: (the table, the read options it used)."""
        sources = Sources(self._specs(raw), files, null_tokens(), as_read, optional=K.optional_columns(raw),
                          loader=loader, today=self._day)
        table = self._transform_fn(sources)
        if not isinstance(table, pd.DataFrame):
            raise TypeError(f"the transform must return a pandas DataFrame, not {type(table).__name__}")
        table = table.reset_index(drop=True)
        ltc = raw["destination"].get("load_time_column")
        if ltc and ltc in table.columns:
            raise ValueError(f"the transform returned the load-time column {ltc!r}; the runtime adds it")
        return table, sources.as_read

    def _alone(self, raw, files, period) -> dict:
        """The files one period is built from: its own of every dated source, every undated source whole."""
        specs = self._specs(raw)
        return {sid: ([f for f in fl if f.period == period] if specs[sid].dated else fl) for sid, fl in files.items()}

    def _build_all(self, raw, files, plan, log) -> tuple:
        """Build from all files together; in a full rebuild of an incremental pipeline also period by
        period, and compare the two (the independence proof on the data as it is now).
        (the table, its periods or None, the read options)"""
        specs = self._specs(raw)
        table, as_read = self._build(raw, files)
        parts = None
        if plan.kind == "full" and plan.mode == INC.INCREMENTAL:
            parts, broken = {}, {}
            for p in plan.periods:
                try:
                    parts[p], _ = self._build(raw, self._alone(raw, files, p))
                except Exception as e:                        # noqa: BLE001  (a period that cannot stand alone)
                    broken[p] = f"{type(e).__name__}: {e}"
            if broken:
                first = sorted(broken)[0]
                res = {"ok": False, "periods": sorted(broken)[:INC.NAMED],
                       "message": f"{len(broken)} period(s) cannot be built alone (e.g. {first}: {broken[first][:200]})"}
            else:
                res = INC.compare(table, parts)
            if not res["ok"]:
                named = res["periods"] or INC.differing_periods(
                    lambda fs: self._build(raw, fs), files, specs, table, parts)
                plan.proof = res["message"] + (f"; periods that differ: {', '.join(named)}" if named else "")
                log(f"[transform] periods are NOT independent: {plan.proof}")
                log("[transform] the table built from all files together is loaded; the pipeline rebuilds "
                    "in full until its code or contract changes")
                parts = None
            else:
                log(f"[transform] independence proven on the current data: {res['message']}")
        return table, parts, as_read

    def _load_everything(self, loc, raw, run_id, files) -> None:
        """Load the files an incremental run left alone (the run turns into a full rebuild)."""
        specs, tokens, cache = self._specs(raw), null_tokens(), self._cache(loc)
        for sid in files:
            INC.materialise(raw, specs, files, sid, loc, tokens, cache, drop_removed=True)
        with open(self._scratch(loc, run_id) / "extract.pkl", "wb") as fh:
            pickle.dump(files, fh, protocol=pickle.HIGHEST_PROTOCOL)

    def _save_built(self, loc, raw, run_id, files, plan, state, table, parts, as_read) -> int:
        specs = self._specs(raw)
        d = self._scratch(loc, run_id)
        ltc = raw["destination"].get("load_time_column")
        stamp = M.utc_now()
        if table is not None:
            table = self._stamped(table, ltc, stamp)
        sigs = {}
        if parts is not None:
            parts = {p: self._stamped(fr, ltc, stamp) for p, fr in parts.items()}
            sigs = {p: INC.signature(plan.fingerprint, p, files, specs) for p in parts}
            for p, fr in parts.items():
                INC.save_part(loc, self.id, sigs[p], stamp, fr)
        with open(d / "table.pkl", "wb") as fh:
            pickle.dump({"table": table, "parts": parts, "sigs": sigs, "load_time": stamp}, fh,
                        protocol=pickle.HIGHEST_PROTOCOL)
        with open(d / "plan.pkl", "wb") as fh:
            pickle.dump({"plan": plan, "state": state}, fh, protocol=pickle.HIGHEST_PROTOCOL)
        with open(d / "read_options.pkl", "wb") as fh:
            pickle.dump(as_read, fh, protocol=pickle.HIGHEST_PROTOCOL)
        n = 0 if table is None else len(table)
        M.update_run(loc.warehouse, self.id, run_id, rows_built=n, load_time=stamp)
        return n

    def _transform_phase(self, loc, raw, run_id, log) -> dict:
        if self._transform_fn is None:
            raise RuntimeError(f"pipeline {self.id} has no @pipeline.transform function")
        files = self._load_extract(loc, run_id)
        plan, state = self._load_plan(loc, run_id)
        specs = self._specs(raw)
        ltc = raw["destination"].get("load_time_column")
        table, parts, as_read = None, None, {}
        if plan.kind == "periods":
            parts = {}
            for p in plan.periods:
                parts[p], as_read = self._build(raw, self._alone(raw, files, p))
            cols = (state["meta"] or {}).get("columns_json")
            why = next((w for w in (INC.fits(self._stamped(fr, ltc, M.utc_now()), cols, loc.warehouse, ltc)
                                    for fr in parts.values()) if w), "")
            if why:                                       # cannot be added to the table as loaded: rebuild it
                log(f"[transform] {why}: rebuilding in full")
                self._load_everything(loc, raw, run_id, files)
                plan.kind, plan.reason, plan.periods = "full", why, INC.periods_of(files, specs)
            else:
                table = pd.concat([parts[p] for p in plan.periods], ignore_index=True)
        if plan.kind in ("full", "together"):
            table, parts, as_read = self._build_all(raw, files, plan, log)
        n = self._save_built(loc, raw, run_id, files, plan, state, table, parts, as_read)
        if plan.kind == "none":
            log(f"[transform] nothing to build: {plan.reason}")
        elif plan.kind == "periods":
            log(f"[transform] {n} row(s) in {len(parts)} period(s), {len(table.columns)} column(s)")
        else:
            log(f"[transform] {n} row(s), {len(table.columns)} column(s)")
        return {"rows_built": n}

    @staticmethod
    def _stamped(frame: pd.DataFrame, ltc, stamp) -> pd.DataFrame:
        if ltc and ltc not in frame.columns:
            frame = frame.copy()
            frame[ltc] = stamp
        return frame

    def _load_table(self, loc, run_id) -> dict:
        with open(self._scratch(loc, run_id) / "table.pkl", "rb") as fh:
            return pickle.load(fh)

    def _whole(self, loc, raw, files, built, state, loader):
        """The table as it will be after an incremental load: the periods left alone as they were
        built (kept beside the parse cache; else built again from the same files; else read back
        from the destination, found there by their content) and the periods this run built."""
        specs = self._specs(raw)
        ltc = raw["destination"].get("load_time_column")
        fp = (state["meta"] or {}).get("fingerprint") or ""
        frames = []
        for p in sorted(set(state["periods"]) | set(built["parts"])):
            if p in built["parts"]:
                frames.append(built["parts"][p])
                continue
            was = state["periods"][p]
            fr = INC.load_part(loc, self.id, was["signature"], was["load_time"])
            if fr is None and INC.signature(fp, p, files, specs) == was["signature"]:
                for sid in files:
                    if specs[sid].dated and any(f.deferred and f.period == p for f in files[sid]):
                        loader(sid)
                fr = self._stamped(self._build(raw, self._alone(raw, files, p))[0], ltc, was["load_time"])
                INC.save_part(loc, self.id, was["signature"], was["load_time"], fr)
            if fr is None:                                    # the rows it holds, found by their content
                fr = M.storage(loc.warehouse).period_rows(raw["destination"]["table"], p)
            if fr is not None:
                frames.append(fr)
        return pd.concat(frames, ignore_index=True) if frames else built["table"]

    def _validate(self, loc, raw, run_id, log) -> list:
        built = self._load_table(loc, run_id)
        plan, state = self._load_plan(loc, run_id)
        table = built["table"]
        if plan.kind == "none":
            rid, carried = M.carried_checks(loc.warehouse, self.id)
            log(f"[validate] nothing was built ({plan.reason}): the table stays as it was validated"
                + (f"; the {len(carried)} check(s) of run {rid}, which built it, are carried" if carried else ""))
            M.record_checks(loc.warehouse, self.id, run_id, carried)
            return carried
        files = self._load_extract(loc, run_id)
        opts = self._scratch(loc, run_id) / "read_options.pkl"
        as_read = {}
        if opts.exists():
            with open(opts, "rb") as fh:
                as_read = pickle.load(fh)
        specs, tokens = self._specs(raw), null_tokens()
        loader, whole = None, None
        if plan.kind == "periods":
            cache = self._cache(loc)

            def loader(sid):
                INC.materialise(raw, specs, files, sid, loc, tokens, cache)
            memo = []

            def whole():
                if not memo:
                    memo.append(self._whole(loc, raw, files, built, state, loader))
                return memo[0]
        ctx = CheckContext(Sources(specs, files, tokens, as_read, optional=K.optional_columns(raw),
                                   loader=loader, today=self._day), files,
                           raw["destination"].get("load_time_column"), self.custom_checks)
        declared = list(raw.get("validation_checks") or [])
        results = CK.run_all(declared, table, ctx, whole, INC.WHOLE_TABLE) + self._file_checks(raw, files)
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
        from .. import assumed as ASM
        told = ASM.mark(results, raw)                         # broken, told, and loaded all the same (assumed.py)
        table_failed = [r.id for r in results if not r.passed and r.type in INC.WHOLE_TABLE and r not in told]
        if plan.kind == "periods" and table_failed and INC.has_removed(files):
            log("[validate] not rebuilt in full to rule out dependent periods: a loaded file is no longer in the "
                "data root and a rebuild would drop its rows (`pa pipelines backfill` decides that)")
        elif plan.kind == "periods" and table_failed:
            # a table check failed on the incremental result. Before the run gives up, rule out that
            # periods depend on each other in the new data: rebuild in full (which proves it again)
            log(f"[validate] {', '.join(table_failed)} failed on the incremental result: rebuilding in full to "
                "rule out periods that depend on each other")
            self._load_everything(loc, raw, run_id, files)
            plan.kind, plan.periods = "full", INC.periods_of(files, specs)
            plan.reason = f"a table check ({table_failed[0]}) failed on the incremental result"
            table, parts, as_read = self._build_all(raw, files, plan, log)
            self._save_built(loc, raw, run_id, files, plan, state, table, parts, as_read)
            return self._validate(loc, raw, run_id, log)
        M.record_checks(loc.warehouse, self.id, run_id, results)
        failed = [r.id for r in results if not r.passed and r not in told]
        log(f"[validate] {len(results) - len(failed)}/{len(results)} checks passed"
            + (" (row checks on the processed periods, table checks on the whole table)"
               if plan.kind == "periods" else ""))
        if failed:
            raise ValidationFailed(f"{len(failed)} of {len(results)} checks failed: {', '.join(failed)}")
        return results

    def _load(self, loc, raw, run_id, log) -> dict:
        d = self._scratch(loc, run_id)
        built = self._load_table(loc, run_id)
        plan, state = self._load_plan(loc, run_id)
        files = self._load_extract(loc, run_id)
        specs = self._specs(raw)
        dest = raw["destination"]
        table = dest["table"]
        if dest.get("mode", "full_refresh") not in LOAD_MODES:
            raise ValueError(f"load mode {dest.get('mode')!r} is not supported (supported: {LOAD_MODES})")
        if plan.kind == "none":
            INC.note_load(loc.warehouse, self.id, run_id, plan)
            n = int((M.storage(loc.warehouse).info(table) or {}).get("rows") or 0)
            rows = {}
            log(f"[load] nothing to load; {n} row(s) stay in {table}")
        elif plan.kind == "periods":
            n = INC.load_periods(loc.warehouse, self.id, run_id, table, built["parts"], built["sigs"], plan, files,
                                 specs, Q.entries(files), built["load_time"], (state["meta"] or {}).get("table_check"),
                                 dest.get("load_time_column"))
            rows = {p: len(fr) for p, fr in built["parts"].items()}
            how = ("replaced" if M.storage(loc.warehouse).capabilities.row_level else
                   "loaded (a new period is appended; a changed one replaces the table as a whole)")
            log(f"[load] {sum(rows.values())} row(s) of {len(rows)} period(s) {how}; {n} row(s) now in {table}")
        else:
            n = INC.load_full(loc.warehouse, self.id, run_id, table, built["table"], built["parts"], built["sigs"],
                              plan, files, Q.entries(files), built["load_time"], dest.get("load_time_column"))
            rows = {p: len(fr) for p, fr in (built["parts"] or {}).items()}
            log(f"[load] {n} row(s) now in {table}")
        if plan.kind != "none":
            M.record_table_state(loc.warehouse, self.id, run_id, table, raw.get("version"))
        INC.record_done(loc.warehouse, self.id, run_id, plan, files, specs, rows)
        M.update_run(loc.warehouse, self.id, run_id, rows_written=n, status="succeeded", phase="done",
                     finished_at=M.utc_now(), error=None)
        shutil.rmtree(d, ignore_errors=True)
        return {"rows_written": n}

    def prove(self, locations: C.RunLocations | None = None, log=print) -> dict:
        """The independence test, loading nothing: is the table built from all ready files together
        the union of the tables built period by period? Deterministic; reads through the parse cache.
        {"ok", "message", "periods": [periods that differ], "n_periods", "rows", "blocked": [...]}"""
        loc = C.resolve(locations)
        raw = self.contract(loc)
        specs, tokens = self._specs(raw), null_tokens()
        blocked = INC.eligibility(raw, specs)
        if blocked:
            return {"ok": False, "message": blocked[0], "periods": [], "n_periods": 0, "rows": 0, "blocked": blocked}
        if self._transform_fn is None:
            raise RuntimeError(f"pipeline {self.id} has no @pipeline.transform function")
        gate, cache = self._gate(loc), self._cache(loc)
        files = {}
        for sid, spec in specs.items():
            files[sid] = [f if f.status in NOT_READY else
                          parse_file(spec, loc.data_root, f.rel.split("#", 1)[0], f.period, tokens, cache, f.digest)
                          for f in list_source(spec, loc.data_root, loc.restricted, gate)]
        Q.apply(raw, specs, files, tokens)
        together, _ = self._build(raw, files)
        periods = INC.periods_of(files, specs)
        log(f"[independence] {len(together)} row(s) from all files together; building {len(periods)} period(s) alone")
        parts, broken = {}, {}
        for p in periods:
            try:
                parts[p], _ = self._build(raw, self._alone(raw, files, p))
            except Exception as e:                            # noqa: BLE001  (a period that cannot stand alone)
                broken[p] = f"{type(e).__name__}: {e}"
        if broken:
            first = sorted(broken)[0]
            return {"ok": False, "periods": sorted(broken)[:INC.NAMED], "n_periods": len(periods), "rows": len(together),
                    "blocked": [], "message": f"{len(broken)} period(s) cannot be built alone (e.g. {first}: "
                                              f"{broken[first][:200]})"}
        res = INC.compare(together, parts)
        named = res["periods"]
        if not res["ok"] and not named:
            named = INC.differing_periods(lambda fs: self._build(raw, fs), files, specs, together, parts)
        return {"ok": res["ok"], "message": res["message"], "periods": named, "n_periods": len(periods),
                "rows": len(together), "blocked": [], "only_alone": res["only_alone"],
                "only_together": res["only_together"]}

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
