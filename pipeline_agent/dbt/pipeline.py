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

from .. import columns as COL
from ..contracts import kinds as K
from ..runtime import checks as CK
from ..runtime import context as C
from ..runtime import incremental as INC
from ..runtime import metadata as M
from ..runtime import quarantine as Q
from ..runtime import turns as TN
from ..runtime.landing import Landing, columns_of
from ..runtime.pipeline import Pipeline, ValidationFailed
from ..runtime.sources import NOT_READY, SourceError
from ..runtime.storage import Changed
from . import checking as CHK
from . import cleaned as CL
from . import engine as E
from . import ownclock as OC
from . import project as P
from .. import timeline as TL

COST_DDL = """
CREATE TABLE IF NOT EXISTS _pa_run_cost (
  pipeline_id TEXT NOT NULL, run_id TEXT NOT NULL, engine TEXT, queries INTEGER, bytes_processed INTEGER,
  bytes_billed INTEGER, seconds REAL, recorded_at TEXT, PRIMARY KEY (pipeline_id, run_id));
CREATE TABLE IF NOT EXISTS _pa_dbt_lineage (
  pipeline_id TEXT PRIMARY KEY, run_id TEXT, recorded_at TEXT, doc_json TEXT);
"""
LAND_TRIES = 3


class BuildFailed(RuntimeError):
    """dbt could not build a model (the message is the model and dbt's own words)."""


from . import areas as A  # noqa: E402
from . import onlynew as ON  # noqa: E402
from .additions import WORK, Additions  # noqa: E402


DAY_MARK = "@"              # in a fingerprint: the day a table that counts from today was built for


class DbtPipeline(Additions, Pipeline):
    BuildFailed = BuildFailed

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
        with TL.span("project: written", pipeline=self.id):
            return d, P.assemble(d, {self.id: raw}, {self.id: self.folder}, self._known(loc, raw))

    def _known(self, loc, raw) -> dict:
        """{source: {delivered column: the name raw keeps it in}} as the landings recorded it."""
        store = self.stores(loc)[K.RAW]
        return {str(s["id"]): COL.register(store, str(s["id"])) for s in raw["sources"]}

    def _engine(self, loc, run_id, kept=()) -> E.Engine:
        eng = E.engine_for(self.stores(loc), self.id, self._scratch(loc, run_id) / "build", kept)
        eng.day = self._today(loc, run_id)
        return eng

    def _today(self, loc, run_id) -> str:
        """The workspace's day of this run: read once, so every phase of a run counts from the same day."""
        p = self._scratch(loc, run_id) / "today.txt"
        try:
            return p.read_text().strip()
        except OSError:
            from ..clock import day_of_run
            day = day_of_run(loc)
            p.write_text(day)
            return day

    def run_phase(self, phase, run_id, locations=None, origin="airflow", log=print):
        try:
            return super().run_phase(phase, run_id, locations, origin, log)
        except BaseException:
            self.give_up(run_id, locations)
            raise

    def give_up(self, run_id, locations=None) -> None:
        """What a step that ended badly held is free at once: its claim on a cleaned table (other loads wait
        for it). Also called by the one that watched a step that was killed (runtime/child.py)."""
        try:
            CL.release(self.stores(C.for_run(C.resolve(locations), run_id))[K.CLEANED], CL.owner(self.id, run_id))
        except Exception:                                     # noqa: BLE001  (an old claim expires by itself)
            pass

    def _fingerprint(self, loc) -> str:
        return self._fp

    def prove(self, locations=None, log=print) -> dict:
        return {"ok": False, "message": "a dbt pipeline builds whole tables: there is no load by period to prove",
                "periods": [], "n_periods": 0, "rows": 0, "blocked": ["a dbt pipeline builds whole tables"]}

    # ------------------------------------------------------------ extract: land raw, plan
    def _extract(self, loc, raw, run_id, log) -> dict:
        stores = self.stores(loc)
        self._project(loc, raw, run_id)                       # refuses a pipeline that is not whole, before any load
        day = ""
        if OC.reads_today(self.folder):                       # the table is another one each day
            (self._scratch(loc, run_id) / "today.txt").unlink(missing_ok=True)
            day = self._today(loc, run_id)
        stores[K.RAW].ensure()
        request = self._request(loc)
        state = INC.read_state(loc.warehouse, self.id)
        meta = state["meta"]
        asked = request if request and (meta is None or meta.get("request_id") != request["id"]) else None
        optional = {k: set(v) for k, v in K.optional_columns(raw).items()}
        files, landed = {}, {}
        for s in raw["sources"]:
            sid = str(s["id"])
            with TL.span("landing: raw", source=sid) as note:
                got = self._land(s, asked, run_id, loc, stores[K.RAW], log)
                note.update(files=len(got["files"]), rows=got["rows"], plan=got["plan"]["kind"])
            files[sid], landed[sid] = got["files"], got
            other = {c: [n] if isinstance(n, str) else list(n) for c, n in (s.get("aliases") or {}).items()}
            # the columns of the files this landing read, and of those another table's load landed that
            # this table was not loaded from yet: who landed a file says nothing about who can read it
            landed_by_others = columns_of(stores[K.RAW], sid)
            named = dict(got["columns"])
            for _sid, f in INC.changed_files({sid: got["files"]}, state):
                if f.rel not in named and (f.rel, f.digest) in landed_by_others:
                    named[f.rel] = landed_by_others[(f.rel, f.digest)]
            for rel, cols in named.items():
                gone = [c for c in s.get("expected_schema") or {} if c not in cols and c not in optional.get(sid, ())
                        and not any(n in cols for n in other.get(c, []))]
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
        project, made = self._project(loc, raw, run_id)       # again: the landings settle what each column is called
        self._fp = made["fingerprint"] + (DAY_MARK + day if day else "")
        with TL.span("cleaned: planned") as note:
            build, kept, why = CL.plan(stores[K.RAW], stores[K.CLEANED], sorted(files), project,
                                       CL.owner(self.id, run_id), log)
            note.update(build=sorted(build), kept=sorted(kept))
        for sid in sorted(build):
            log(f"[extract] cleaned.{sid} is built by this run: {why[sid]}")
        if kept:
            log(f"[extract] read as kept (up to date with raw): {', '.join('cleaned.' + s for s in kept)}")
        changed = INC.changed_files(files, state)
        plan = INC.Plan(INC.FULL, "full", fingerprint=self._fp,
                        new_files=[(sid, f.rel) for sid, f in changed if f.status not in NOT_READY])
        plan.request_id = asked["id"] if asked else None
        tables = made["tables"][self.id]
        if meta is None:
            plan.reason = "first load"
        elif meta.get("fingerprint") != self._fp:
            same = str(meta.get("fingerprint") or "").split(DAY_MARK)[0] == self._fp.split(DAY_MARK)[0]
            plan.reason = (f"the day changed: the table counts from today ({day})" if same and day else
                           "the pipeline's models or contract changed")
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
            elif build:
                plan.reason = f"cleaned.{sorted(build)[0]} is not up to date with its raw table"
            else:
                plan.kind, plan.reason = "none", "no file is new or changed since the last load"
        if plan.kind == "none" and build:
            CL.release(stores[K.CLEANED], CL.owner(self.id, run_id))
            build = {}
        if plan.kind != "none":
            self._decide(loc, raw, run_id, stores, project, build, state, plan, log)
        d = self._scratch(loc, run_id)
        (d / "cleaned.json").write_text(json.dumps({"build": build, "kept": kept}))
        with open(d / "extract.pkl", "wb") as fh:
            pickle.dump(files, fh, protocol=pickle.HIGHEST_PROTOCOL)
        with open(d / "plan.pkl", "wb") as fh:
            pickle.dump({"plan": plan, "state": state}, fh, protocol=pickle.HIGHEST_PROTOCOL)
        total = M.record_reads(loc.warehouse, self.id, run_id, files)
        INC.record_plan(loc.warehouse, self.id, run_id, plan, files, None)
        log(f"[extract] {'nothing to build' if plan.kind == 'none' else 'the tables are built'}: {plan.reason}")
        return {"rows_read": total, "sources": {s: sum(f.rows for f in fl) for s, fl in files.items()}}

    def _land(self, source: dict, asked, run_id, loc, raw_store, log) -> dict:
        """Land one source in raw. The tables that read it start together when a file of it arrives: they
        take turns (runtime/turns.py), and the first one's landing is the only one that adds anything.
        A landing's work folder and record are its own: they are named by the run AND the table it runs
        for, since one delivery starts every table's load under the same run id."""
        rawloc = dataclasses.replace(loc, warehouse=raw_store.address, scratch=Path(loc.scratch) / "_raw",
                                     holds=None, requests=None)
        mine = f"{run_id}~{self.id}"
        for attempt in range(LAND_TRIES):
            try:
                with TN.Turn(raw_store, f"landing:{source['id']}", f"the load of {self.id}", log) as turn:
                    return Landing(source, asked).land(mine if attempt == 0 else f"{mine}~{attempt}", rawloc,
                                                       log=lambda *_: None, before_write=turn.still_mine)
            except (Changed, TN.Lost):
                if attempt == LAND_TRIES - 1:
                    raise
                log(f"[extract] {source['id']}: the raw table is not as this load saw it; looking again")

    # ------------------------------------------------------------ transform: dbt builds in the build area
    def _transform_phase(self, loc, raw, run_id, log) -> dict:
        plan, state = self._load_plan(loc, run_id)
        if plan.kind == "none":
            log(f"[transform] nothing to build: {plan.reason}")
            M.update_run(loc.warehouse, self.id, run_id, rows_built=0, load_time=M.utc_now())
            return {"rows_built": 0}
        self._verdict(loc, run_id).unlink(missing_ok=True)     # what is built now is judged anew
        work = self._work(loc, run_id)
        if work:
            try:
                return self._build_new(loc, raw, run_id, work, log)
            except A.Misfit as ex:
                (self._scratch(loc, run_id) / WORK).unlink()
                log(f"[transform] {ex}: this load reads every row again")
        project, made = self._project(loc, raw, run_id)
        cl = self._cleaned(loc, run_id)
        eng = self._engine(loc, run_id, cl["kept"])
        with TL.span("build area: made ready", engine=eng.name):
            eng.start({str(s["id"]): s for s in raw["sources"]}, log)
        log(f"[transform] dbt builds {self.id} in {eng.name}"
            + (f"; it reads {', '.join('cleaned.' + s for s in cl['kept'])} where kept" if cl["kept"] else ""))
        skip = [P.cleaned_name(s) for s in cl["kept"]]
        if Q.rules_of(raw):
            # rows set aside by rule: the cleaned tables first, then the rules on the rows as delivered,
            # then the pipeline's models, which read the kept rows of those sources
            results = []
            if cl["build"]:
                out = E.run_dbt(project, ["run", "--select", *[P.cleaned_name(s) for s in sorted(cl["build"])]],
                                eng.env(), eng.variables(), log)
                self._note_cost(loc, run_id, eng, out["results"], "run")
                if out["results"] is None:
                    raise BuildFailed("dbt did not run: " + _last_words(out["output"]))
                results += out["results"]
            if not [r for r in results if r.get("status") != "success"]:
                with TL.span("set aside: rules applied to the delivered rows"):
                    self._set_aside(loc, raw, run_id, project, log)
                out = E.run_dbt(project, ["run", "--exclude", "path:models/cleaned"], eng.env(), eng.variables(), log)
                self._note_cost(loc, run_id, eng, out["results"], "run")
                if out["results"] is None:
                    raise BuildFailed("dbt did not run: " + _last_words(out["output"]))
                results += out["results"]
        else:
            out = E.run_dbt(project, ["run", *(["--exclude", *skip] if skip else [])], eng.env(), eng.variables(), log)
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
        self._count_whole(loc, raw, run_id, project, eng, log)
        n = eng.rows(K.READY, raw["destination"]["table"]) or 0
        stamp = M.utc_now()
        tables = dict(made["tables"][self.id])
        tables[K.CLEANED] = sorted(cl["build"])            # only what this run built is published by it
        with open(self._scratch(loc, run_id) / "built.json", "w") as fh:
            json.dump({"load_time": stamp, "rows": n, "tables": tables}, fh)
        M.update_run(loc.warehouse, self.id, run_id, rows_built=n, load_time=stamp)
        log(f"[transform] {n} row(s) in {raw['destination']['table']}")
        return {"rows_built": n}

    def _set_aside(self, loc, raw, run_id, project: Path, log) -> None:
        """The contract's quarantine rules on the rows of each source as delivered (the raw table),
        by the same code as a Python pipeline's (runtime/quarantine.py): the rows they select are
        left out of the kept-rows model of their source, and kept with their reason and original
        values for the load; unparseable lines are contained only by a rule that says so."""
        from types import SimpleNamespace

        from ..runtime.sources import RAW_META, UNPARSED, null_tokens, parse_file
        rules = Q.rules_of(raw)
        specs, tokens = self._specs(raw), null_tokens()

        def as_read(sid, rel, period, good, at):
            """The rows of one delivered file as a Python pipeline reads them (the shared reader, so
            values have the types the reader gives), matched in order to the raw rows; the raw text
            when the file is no longer there or no longer what was landed."""
            try:
                fr = parse_file(specs[sid], loc.data_root, rel, period, tokens)
                if fr.status in ("ok", "truncated") and len(fr.records) == len(good):
                    return [dict(r) for r in fr.records]
            except Exception:                                   # noqa: BLE001  (the raw rows still say it)
                pass
            return [record(sid, r, at) for r in good]
        named, also = {}, {}                                    # raw column -> the declared name a rule uses
        known = self._known(loc, raw)
        for s in raw["sources"]:
            sid = str(s["id"])
            where = COL.of_raw(s, known[sid])
            named[sid], also[sid] = where["own"], where["also"]  # also: a column delivered under another name

        def record(sid, r, at):
            rec = {named.get(sid, {}).get(c, c): r[i] for c, i in at.items() if c not in RAW_META and c != UNPARSED}
            for c, names in also.get(sid, {}).items():
                if rec.get(c) in (None, ""):
                    rec[c] = next((rec[n] for n in names if rec.get(n) not in (None, "")), rec.get(c))
            return rec
        unparseable = {r["source"] for r in rules if r["rule"] == Q.UNPARSEABLE}
        wanted = set(P.setaside_sources(raw)) | unparseable
        for r in rules:                                         # an orphan rule reads its parents' keys
            wanted |= {p["source"] for p in r.get("parent") or []}
        rawst = self.stores(loc)[K.RAW]
        files: dict = {}
        for sid in sorted(wanted):
            got = rawst.fetch(sid)
            cols, rows = got if got is not None else ([], [])
            at = {c: i for i, c in enumerate(cols)}
            by: dict = {}
            for r in rows:
                by.setdefault((r[at["_source_file"]], r[at["_period"]]), []).append(r)
            fl = []
            for (rel, period), rs in sorted(by.items(), key=lambda kv: str(kv[0])):
                rs.sort(key=lambda r: int(r[at["_row"]] or 0))
                good = [r for r in rs if UNPARSED not in at or r[at[UNPARSED]] is None]
                bad = [r for r in rs if UNPARSED in at and r[at[UNPARSED]] is not None]
                fl.append(SimpleNamespace(
                    rel=rel, period=period, status="ok", rows=len(good), quarantined=[],
                    records=as_read(sid, rel, period, good, at),
                    raw_rows=[int(r[at["_row"]]) for r in good],
                    corrupt=[(int(r[at["_row"]]), r[at[UNPARSED]]) for r in bad] if sid in unparseable else []))
            files[sid] = fl
        Q.apply(raw, self._specs(raw), files, null_tokens())
        aside: dict = {}
        for sid in P.setaside_sources(raw):
            rows = {}
            for f in files.get(sid, []):
                picked = [f.raw_rows[q["row"]] for q in f.quarantined if q["rule"] != Q.UNPARSEABLE]
                if picked:
                    rows[f.rel] = picked
            aside[sid] = rows
            (project / "models" / "ready" / self.id / f"{P.kept_name(self.id, sid)}.sql").write_text(
                P.kept_sql(self.id, sid, rows))
        outcomes = Q.outcomes(raw, files)
        M.record_quarantine(loc.warehouse, self.id, run_id, outcomes)
        for o in outcomes:
            if o["rows"]:
                log(f"[transform] quarantine {o['rule_id']} ({o['rule']}): {o['rows']} row(s) of {o['source_id']} "
                    f"set aside (worst file {o['worst_fraction']:.1%}, bound {o['max_fraction'] or 0:.1%})")
        with open(self._scratch(loc, run_id) / "quarantine.pkl", "wb") as fh:
            pickle.dump({"entries": Q.entries(files), "checks": Q.check_results(raw, files),
                         "contained": sorted(unparseable)}, fh, protocol=pickle.HIGHEST_PROTOCOL)

    def _quarantine(self, loc, run_id) -> dict:
        try:
            with open(self._scratch(loc, run_id) / "quarantine.pkl", "rb") as fh:
                return pickle.load(fh)
        except OSError:
            return {"entries": [], "checks": [], "contained": []}

    def _verdict(self, loc, run_id) -> Path:
        return self._scratch(loc, run_id) / "verdict.json"

    def _cleaned(self, loc, run_id) -> dict:
        try:
            return json.loads((self._scratch(loc, run_id) / "cleaned.json").read_text())
        except (OSError, ValueError):
            return {"build": {}, "kept": []}

    def _note_cost(self, loc, run_id, eng, results, step: str, queries: int | None = None) -> None:
        cost = E.cost_of(results)
        if queries is not None and isinstance(eng, E.WarehouseEngine):
            cost["queries"] = max(cost["queries"], queries)       # a warehouse was asked (a local engine is not)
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
            rid, carried = M.carried_checks(loc.warehouse, self.id)
            log(f"[validate] nothing was built ({plan.reason}): the tables stay as they were validated"
                + (f"; the {len(carried)} check(s) of run {rid}, which built them, are carried" if carried else ""))
            M.record_checks(loc.warehouse, self.id, run_id, carried)
            return carried
        if self._verdict(loc, run_id).exists():
            # Airflow tries a failed task again. The checks have spoken about what this run built, and
            # their answer is the same however often they are asked; the build they judged is gone
            # (brief X6, fault 10: the second try found no tables and called every check failed)
            said = json.loads(self._verdict(loc, run_id).read_text())
            log(f"[validate] these tables were judged already: {said['text']}")
            raise ValidationFailed(said["text"])
        project = self._scratch(loc, run_id) / "dbt"
        checks = json.loads((project / "pa_checks.json").read_text())
        cl = self._cleaned(loc, run_id)
        # the tests of what this run built: the pipeline's table, and the raw and cleaned tables of
        # the sources whose cleaned table it built; a table read as kept is not tested again
        names = sorted(n for n, c in checks.items()
                       if c["pipeline_id"] == self.id or (c["pipeline_id"] is None and c["table"] in cl["build"]))
        work = self._work(loc, run_id)
        eng = self._engine(loc, run_id, () if work else cl["kept"])
        area = self._area(loc, raw, run_id, work, eng) if work else None
        if work:
            eng.extra = {**(area.raw_place() if isinstance(eng, E.WarehouseEngine) else {}), "pa_places": area.places(tests=True)}
        with TL.span("tests: asked", tests=len(names)) as note:
            answers, results, asked = CHK.run(project, names, eng, log)
            note["queries"] = asked
        self._note_cost(loc, run_id, eng, results, "test", asked)
        rows, found = {}, []
        for name in names:
            c, a = checks[name], answers.get(name) or CHK.Answer(status="error", failures=0, sample=[],
                                                                  message="dbt did not run this test")
            key = (c["layer"], c["table"])
            if key not in rows:
                try:
                    rows[key] = (work["done"]["rows"] if work and c["layer"] == K.READY else
                                 eng.rows(*key) if c["layer"] != K.RAW else
                                 (self.stores(loc)[K.RAW].info(c["table"]) or {}).get("rows"))
                except Exception:                             # noqa: BLE001  (a count is not worth failing a check)
                    rows[key] = None
            n = int(rows[key] or 0)
            passed = a["status"] == "pass"
            msg = ("" if passed else f"{a['failures']} offending row(s)" if a["status"] == "fail" else
                   f"could not run: {a['message']}"[:700])
            res = CK.CheckResult(c["check_id"], c["type"], passed, n, 0 if passed else a["failures"],
                                 list(a["sample"]), msg, c["description"])
            problem = next((x.get("problem") for x in res.sample if isinstance(x, dict) and x.get("problem")), None)
            if problem and a["status"] == "fail":
                res.message = str(problem) + (f" (found {res.sample[0].get('found')}, expected "
                                              f"{res.sample[0].get('expected')})"
                                              if res.sample[0].get("found") is not None else "")
            found.append(res)
        qa = self._quarantine(loc, run_id)
        by_id = {c["check_id"]: c for c in checks.values()}
        layered = {r.id: r.__dict__.copy() for r in found if (by_id.get(r.id) or {}).get("pipeline_id") is None}
        with open(self._scratch(loc, run_id) / "layer_checks.json", "w") as fh:
            json.dump(layered, fh, default=str)               # kept with each cleaned table this run publishes
        cleaned_store = self.stores(loc)[K.CLEANED]
        for sid in cl["kept"]:                                # a kept table's tests are not run again: their result is
            for rid, t in sorted(CL.tests_of(cleaned_store, sid).items()):   # the one found when it was built
                found.append(CK.CheckResult(t["id"], t["type"], bool(t["passed"]), t.get("rows_checked") or 0,
                                            t.get("failing_rows") or 0, list(t.get("sample") or []),
                                            (t.get("message") or "") + (f" (found when cleaned.{sid} was built)"
                                                                        if not t["passed"] else ""),
                                            t.get("description") or ""))
        for r in found:                                       # unparseable lines a rule of this contract contains
            src = r.id.split(".")[1] if r.id.startswith("raw.") and r.id.count(".") >= 2 else None
            if src in qa["contained"] and not r.passed and not str(r.message).startswith("could not run"):
                r.passed = True
                r.message = (f"{r.failing_rows} line(s) that cannot be parsed are set aside by this contract's "
                             f"quarantine rule (its bound is checked as quarantine_bound)")
        found += list(qa["checks"])
        for r in found:
            log(CK.format_line(r))
        M.record_checks(loc.warehouse, self.id, run_id, found)
        broken = [r for r in found if not r.passed and str(r.message).startswith("could not run")]
        failed = [r for r in found if not r.passed and r not in broken]
        log(f"[validate] {len(found) - len(failed) - len(broken)}/{len(found)} checks passed "
            f"(dbt tests, in the build area, {asked} quer{'y' if asked == 1 else 'ies'})")
        if failed or broken:
            text = failure_text(failed, broken, len(found))
            if not broken:                # a check that could not run is asked again: what it reads stays, and
                self._verdict(loc, run_id).write_text(json.dumps({"text": text}))   # the next run clears it
                eng.finish()
            raise ValidationFailed(text)
        return found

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
            cl = self._cleaned(loc, run_id)
            eng = self._engine(loc, run_id, cl["kept"])
            work = self._work(loc, run_id)
            if work:
                n = self._publish_new(loc, raw, run_id, work, plan, files, log)
            else:         # a load that fails keeps the build area: Airflow tries the load again, and
                          # the next run of the pipeline clears the area before it builds
                stores[K.READY].execute([["DELETE FROM _pa_table_rule WHERE pipeline_id=?", [self.id]]], ddl=ON.DDL)
                with TL.span("publish: built tables read back", tables=sum(len(built["tables"][x]) for x in (K.CLEANED, K.READY))):
                    frames = [(layer, t, eng.frame(layer, t)) for layer in (K.CLEANED, K.READY)
                              for t in built["tables"][layer]]
                for layer, t, frame in frames:                # every built table read back before any is published
                    if (layer, t) == (K.READY, table):
                        continue
                    stores[layer].ensure()
                    if layer == K.CLEANED and t in cl["build"] and not CL.may_publish(
                            stores[K.RAW], stores[K.CLEANED], t, cl["build"][t], CL.owner(self.id, run_id), d / "dbt"):
                        log(f"[load] cleaned.{t}: another load has taken it over with newer rows; left to it")
                        continue
                    with TL.span("publish: table loaded", table=f"{layer}.{t}", rows=len(frame)):
                        rows = stores[layer].replace_table(t, frame)
                    if layer == K.CLEANED and t in cl["build"]:
                        CL.record(stores[K.CLEANED], t, cl["build"][t], CL.owner(self.id, run_id), layer_tests(d, t))
                    log(f"[load] {layer}.{t}: {rows} row(s)")
                stores[K.READY].ensure()
                frame = next(f for layer, t, f in frames if (layer, t) == (K.READY, table))
                frame = self._stamped(frame, ltc, built["load_time"])
                with TL.span("publish: table loaded", table=f"{K.READY}.{table}", rows=len(frame)):
                    n = INC.load_full(loc.warehouse, self.id, run_id, table, frame, None, {}, plan, files,
                                      self._quarantine(loc, run_id)["entries"], built["load_time"], ltc)
                why = ON.allowed(loc, raw, run_id) or "what an earlier load kept is not what its record says"
                stores[K.READY].execute(ON.whole_record(self.id, table, run_id, why, n, M.utc_now()), ddl=ON.DDL)
                log(f"[load] {n} row(s) now in {table}")
            eng.finish()
            M.record_table_state(loc.warehouse, self.id, run_id, table, raw.get("version"))
        INC.record_done(loc.warehouse, self.id, run_id, plan, files, self._specs(raw), {})
        M.update_run(loc.warehouse, self.id, run_id, rows_written=n, status="succeeded", phase="done",
                     finished_at=M.utc_now(), error=None)
        shutil.rmtree(d, ignore_errors=True)
        return {"rows_written": n}


def failure_text(failed: list, broken: list, total: int) -> str:
    """Which checks failed and which could not run, apart (a check that could not run is not a
    finding about the data: it says what stopped it)."""
    parts = []
    if failed:
        parts.append(f"{len(failed)} of {total} check(s) failed: {', '.join(r.id for r in failed)}")
    if broken:
        first = str(broken[0].message)[len("could not run: "):][:300]
        parts.append(f"{len(broken)} could not run: {', '.join(r.id for r in broken)}" + (f" ({first})" if first else ""))
    return "; ".join(parts)


def layer_tests(scratch: Path, source_id: str) -> dict:
    """The raw and cleaned tests of one source as this run found them ({check id: result})."""
    try:
        doc = json.loads((Path(scratch) / "layer_checks.json").read_text())
    except (OSError, ValueError):
        return {}
    return {k: v for k, v in doc.items() if k in (f"raw.{source_id}.{P.RAW_TEST}", f"cleaned.{source_id}.{P.CLEANED_TEST}")}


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
