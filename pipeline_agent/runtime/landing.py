"""Landing a source in the raw layer: every row as it was delivered, nothing cleaned or dropped.

A landing is a pipeline whose contract is the source's own declaration. What the runtime does for a
pipeline before it reads holds for raw too: readiness (a file that is not ready is left out), the plan
(only deliveries with a new or changed file), the parse cache, one writer of the record file, and the
record the warehouse checks compare with.

    table            the source's id, in the raw layer of the area the run loads
    columns          every delivered column as text under its stored name (pipeline_agent/columns.py;
                     the register in the raw layer's record says which is which), and _source_file, _period, _row,
                     _delivery (and _unparsed for a format read line by line). A column that comes later is added
                     to the table as it stands, after the others
    load state       in the raw layer's own record, under the source's id

The rows do not pass through this computer's memory as a table. Files are read one after the other; the
rows of each are written to a file of their delivery and let go; then the deliveries are put in place
together (storage ``take_deliveries``). What has to fit in memory is one delivered file.

Nothing is judged here. A value of the wrong type, a missing value, a duplicate: raw keeps them,
and the tests on the layers above say so. Two things do stop a landing, as they stop a Python
pipeline's read: a file the reader cannot use at all, and a hold.
"""
from __future__ import annotations

import dataclasses
import hashlib
import json
import pickle
import shutil
from pathlib import Path

from .. import columns as COL
from . import context as C
from . import incremental as INC
from .pipeline import Pipeline
from .sources import DELIVERY, NOT_READY, PERIOD, RAW_META, ROW, SOURCE_FILE, UNPARSED, SourceError, null_tokens, parse_file, raw_text

COLUMNS_DDL = """
CREATE TABLE IF NOT EXISTS _pa_file_columns (
  source_id TEXT NOT NULL, file TEXT NOT NULL, digest TEXT, columns_json TEXT NOT NULL,
  PRIMARY KEY (source_id, file));
"""
VERSION = "2"                                  # a change to what a raw row is reloads every raw table


def raw_contract(source: dict) -> dict:
    """The contract a landing runs under: the source, and its raw table loaded by period when the
    source is delivered by period."""
    from ..detection.manifest import compile_source
    dated = compile_source(source).dated
    return {"contract_version": 2, "pipeline_id": source["id"], "version": 1,
            "brief": f"{source['id']} as delivered", "sources": [source],
            "orchestration": {"schedule": "@daily", "start_date": "2000-01-01"},
            "destination": {"table": source["id"], "mode": INC.INCREMENTAL if dated else INC.FULL},
            "validation_checks": []}


class Rows:
    """The rows of the files a landing reads, one file of JSON lists per delivery. The values of a line stand
    for ``order``: what every raw row has, then the delivered columns in the order they were first seen."""

    def __init__(self, folder: Path, spec, names: dict):
        self.folder, self.spec, self.names = folder, spec, names
        self.lines = spec.format == "jsonl"
        self.order = [*RAW_META, UNPARSED]
        self.seen: list = []                     # delivered columns, as first seen
        self.parts: dict = {}                    # {period or "": [path, rows]}
        self.said: dict = {}                     # {stored name: [the delivered names it is read from]}
        shutil.rmtree(folder, ignore_errors=True)
        folder.mkdir(parents=True)

    def _know(self, columns) -> None:
        new = [c for c in columns if c not in self.seen]
        if not new:
            return
        self.seen += new
        self.names.update(COL.assign(new, self.names))
        for c in new:
            name = self.names[c]
            if name in RAW_META or name == UNPARSED:
                raise SourceError(f"{self.spec.source_id}: delivered column(s) {[name]} have a name the raw table keeps for itself")
            self.said.setdefault(name, []).append(c)
            if name not in self.order:
                self.order.append(name)

    def add(self, f) -> None:
        """The rows of one file as it was delivered: a value is its text (``raw_text``); a line the reader could
        not parse is a row too, with its text in ``_unparsed`` and every other column empty."""
        self._know(f.columns)
        part = self.parts.setdefault(f.period or "", [self.folder / f"{len(self.parts):06d}.jsonl", 0])
        with open(part[0], "a", encoding="utf-8") as fh:
            for i, rec in enumerate(f.records):
                fh.write(json.dumps([f.rel, f.period, i, f.digest, None,
                                     *[raw_text(next((rec[c] for c in self.said[n] if c in rec), None)) for n in self.order[5:]]],
                                    ensure_ascii=False) + "\n")
            broken = f.corrupt if self.lines else []
            for n, text in broken:
                fh.write(json.dumps([f.rel, f.period, int(n), f.digest, text], ensure_ascii=False) + "\n")
        part[1] += len(f.records) + len(broken)

    def columns(self, have: list) -> list:
        """[[name, contract type]] of the table: the columns it has, then what is new, declared ones first."""
        declared = [self.names[c] for c in self.spec.expected_schema if c in self.seen]
        every = [*declared, *self.order[5:], *RAW_META, *([UNPARSED] if self.lines else [])]
        return [[c, "int64" if c == ROW else "string"] for c in dict.fromkeys([*have, *every])]


class Landing(Pipeline):
    """The landing of one source. ``request``: a reload a person asked for of the pipeline this
    landing runs for ({"id", "periods"}), passed on as the landing's own. ``whole``: why everything is
    to be read again ("" = only what the plan says). ``hand``: where files are handed to the process that
    writes the record."""

    SUCCEEDED_RUN_ENDS_QUIETLY = False      # see Pipeline: a landing in a retried task lands again

    def __init__(self, source: dict, request: dict | None = None, whole: str = "", hand: Path | None = None):
        super().__init__(str(source["id"]))
        self.source = dict(source)
        self.request, self.whole, self.hand = request, whole, hand
        self.names: dict = {}                    # {delivered column: its stored name}: read and added to in land()

    def _names(self, store) -> dict:
        """The stored names given so far, with one for every column the declaration has: a declared column has
        its place from the start, before a file delivers another that would take it."""
        known = COL.register(store, self.id)
        if not known and store.info(self.id) is not None:
            known = COL.before_the_register(self.source, list(columns_of(store, self.id).values()))
        for c, name in COL.stored(self.source).items():
            if c not in known:
                known[c] = name if name.lower() not in {n.lower() for n in known.values()} else \
                    COL.unique(c, known.values())
        return known

    def contract(self, loc) -> dict:
        return raw_contract(self.source)

    def _fingerprint(self, loc) -> str:
        """What decides the rows a file gives, besides the file. What the columns are called or declared as, how
        the files are named and when they come does not: those change no row that is there."""
        s = self.source
        what = [INC.ENGINE, VERSION, s.get("format"), s.get("reader") or {}, s.get("table"), s.get("sheet"), s.get("parts") or {}]
        return hashlib.sha1(json.dumps(what, sort_keys=True, default=str).encode()).hexdigest()

    def _request(self, loc):
        return self.request

    # ------------------------------------------------------------------ what is read
    def _replan(self, plan, files, state, loc):
        """The plan of a table whose rows are the files' rows and nothing else: its deliveries are independent by
        what they are, a source that is not delivered by period is read again only when a file of it changed, and
        a file that belongs to another delivery now, or to none, takes its rows along."""
        meta = state["meta"]
        plan.proof = "ok"
        here = {f.rel: f for f in files[self.id]}
        dated = plan.mode == INC.INCREMENTAL
        if plan.kind == "together":
            plan.kind, plan.reason, plan.periods = "full", "every delivery is read again", INC.periods_of(files, self._specs(self.contract(loc)))
        if self.whole:
            plan.kind, plan.reason = "full", self.whole
        elif (not dated and meta and not loc.rewrite and not plan.request_id and not plan.new_files
                and not INC.changed_files(files, state) and meta.get("fingerprint") == plan.fingerprint
                and set(here) == {f for _s, f in state["files"]}
                and meta.get("table_check") == INC.current_check(loc.warehouse, self.id)):
            plan.kind, plan.reason = "none", "no file is new or changed since the last load"
        elif dated and plan.kind in ("periods", "none"):
            why = {}
            for (_s, rel), was in state["files"].items():
                f = here.get(rel)
                if f is not None and f.period != was["period"]:
                    why.update({p: f"{rel} is read as a delivery of {f.period} now" for p in (was["period"], f.period)})
                elif f is None and was["period"] is not None and (Path(loc.data_root) / rel.split("#", 1)[0]).exists():
                    why[was["period"]] = f"{rel} is no longer a file of this source"
            if why:
                plan.kind, plan.why = "periods", {**why, **plan.why}
                plan.periods = sorted(plan.why)
                plan.reason = f"{len(plan.periods)} period(s) with new or changed files"
        return plan

    def _extract(self, loc, raw, run_id, log) -> dict:
        spec = self._specs(raw)[self.id]
        tokens, cache = null_tokens(), self._cache(loc)
        files = {self.id: self._listed(spec, loc)}
        state = INC.read_state(loc.warehouse, self.id)
        plan = INC.make_plan(raw, {self.id: spec}, files, state, self._fingerprint(loc), self._request(loc),
                             INC.current_check(loc.warehouse, self.id), bool(loc.rewrite))
        plan = self._replan(plan, files, state, loc)
        wanted = [f for f in files[self.id] if f.status not in NOT_READY and (
            plan.kind == "full" or plan.kind == "periods" and f.period in plan.periods)]
        rows = Rows(self._scratch(loc, run_id) / "rows", spec, self.names)
        first, columns, broken = {}, [], ""
        for group in self._groups(loc, wanted):
            got = [parse_file(spec, loc.data_root, f.rel.split("#", 1)[0], f.period, tokens, cache, f.digest) for f in group]
            if loc.rewrite:
                from . import rewrite as RW
                RW.apply(loc.rewrite, {self.id: got}, tokens, {self.id: spec})
            for f, r in zip(group, got):
                if r.status in ("ok", "empty"):
                    rows.add(r)
                    if r.status == "ok" and r.records:
                        columns.append((r.rel, list(r.columns)))
                        for c in r.columns:
                            first.setdefault(str(c), r.rel)
                elif not broken:
                    broken = (f"{self.id}: {r.rel} is {r.status}" + (f" ({r.detail})" if r.detail else "")
                              + "; nothing of it can be landed as delivered")
                for k in ("status", "detail", "rows", "size", "columns", "rows_as_read", "digest"):
                    setattr(f, k, getattr(r, k))
                f.deferred = False
            del got
        read = {f.rel for f in wanted}
        files[self.id] = [f if f.status in NOT_READY or f.rel in read else INC.defer(self.id, f, state) for f in files[self.id]]
        if plan.kind in ("periods", "none"):
            for sid, gone in INC.removed_files({self.id: spec}, files, state, plan).items():
                files[sid].extend(gone)
        d = self._scratch(loc, run_id)
        for name, what in (("extract.pkl", files), ("plan.pkl", {"plan": plan, "state": state}),
                           ("rows.pkl", {"order": rows.order, "parts": rows.parts, "seen": rows.seen, "columns": columns,
                                         "first": first, "broken": broken})):
            with open(d / name, "wb") as fh:
                pickle.dump(what, fh, protocol=pickle.HIGHEST_PROTOCOL)
        total = INC.M.record_reads(loc.warehouse, self.id, run_id, files)
        INC.record_plan(loc.warehouse, self.id, run_id, plan, files, cache)
        if cache is not None:
            cache.prune()
        return {"rows_read": total, "sources": {self.id: total}}

    def _listed(self, spec, loc) -> list:
        from .sources import list_source
        return list_source(spec, loc.data_root, loc.restricted, self._gate(loc))

    @staticmethod
    def _groups(loc, files: list) -> list:
        """The files that are read together: one at a time. A trial on rewritten data (runtime/rewrite.py) looks
        at the files of a date together, and at every file where a row may move to another one."""
        if not loc.rewrite:
            return [[f] for f in files]
        ops = json.loads(Path(loc.rewrite).read_text())
        if any((op.get("rule") or {}).get("rule") == "misfiled" for op in ops):
            return [files]
        out: dict = {}
        for f in files:
            out.setdefault(str(f.period or "").split("T", 1)[0], []).append(f)
        return list(out.values())

    def _read(self, loc, run_id) -> dict:
        with open(self._scratch(loc, run_id) / "rows.pkl", "rb") as fh:
            return pickle.load(fh)

    def _transform_phase(self, loc, raw, run_id, log) -> dict:
        got = self._read(loc, run_id)
        if got["broken"]:
            raise SourceError(got["broken"])
        n = sum(r for _p, r in got["parts"].values())
        INC.M.update_run(loc.warehouse, self.id, run_id, rows_built=n, load_time=INC.M.utc_now())
        return {"rows_built": n}

    def _validate(self, loc, raw, run_id, log) -> list:
        INC.M.record_checks(loc.warehouse, self.id, run_id, [])
        return []                                # nothing is judged here; a line that cannot be parsed is landed as a row

    # ------------------------------------------------------------------ what is written
    def _load(self, loc, raw, run_id, log) -> dict:
        got, files = self._read(loc, run_id), self._load_extract(loc, run_id)
        plan, state = self._load_plan(loc, run_id)
        store, spec = INC.M.storage(loc.warehouse), self._specs(raw)
        now = store.info(self.id)
        rows = {}
        if plan.kind == "none":
            INC.note_load(loc.warehouse, self.id, run_id, plan)
            n = int((now or {}).get("rows") or 0)
        else:
            whole = plan.kind == "full"
            shaped = Rows.__new__(Rows)
            shaped.spec, shaped.names, shaped.seen, shaped.order = spec[self.id], self.names, got["seen"], got["order"]
            shaped.lines = shaped.spec.format == "jsonl"
            columns = shaped.columns([] if whole else [c for c, _ in now["columns"]])
            dated = shaped.spec.dated
            marks = self._marks(files, plan, bool(loc.rewrite), got["parts"])
            parts = [[p, *got["parts"].get(p, [None, 0])] for p in
                     (sorted(marks) if whole else [p for p in plan.periods])]
            rows = {p: n for p, _f, n in parts if p in marks}
            sized = {p: range(n) for p, n in rows.items()} if dated else {}
            sigs = {p: INC.signature(plan.fingerprint, p, files, spec) for p in sized}
            stored = [[c, store.mapping[k]] for c, k in columns]
            at = INC.M.utc_now()
            record = (INC.full_record(self.id, run_id, self.id, stored, sized, sigs, plan, files, [], at) if whole else
                      INC.periods_record(self.id, run_id, self.id, sized, sigs, plan, files, spec, [], at, plan.periods,
                                         json.dumps(stored)))
            store.execute([], ddl=INC.M.DDL + INC.DDL)
            n = store.take_deliveries(self.id, columns, got["order"], parts, marks, record=record, hand=self.hand,
                                      expect=None if whole else (state["meta"] or {}).get("table_check"))
            INC.M.record_table_state(loc.warehouse, self.id, run_id, self.id, raw.get("version"))
        INC.record_done(loc.warehouse, self.id, run_id, plan, files, spec, rows)
        INC.M.update_run(loc.warehouse, self.id, run_id, rows_written=n, status="succeeded", phase="done",
                         finished_at=INC.M.utc_now(), error=None)
        shutil.rmtree(self._scratch(loc, run_id), ignore_errors=True)
        return {"rows_written": n}

    @staticmethod
    def _marks(files: dict, plan, rewritten: bool, parts: dict) -> dict:
        """{delivery: what its rows were made from}: its files by name and content (and, in a trial, the rows)."""
        of: dict = {}
        for fl in files.values():
            for f in fl:
                p = f.period or ""
                if f.status in ("ok", "empty") and (plan.kind == "full" or p in plan.periods):
                    of.setdefault(p, []).append([f.rel, f.digest])
        out = {}
        for p, what in of.items():
            h = hashlib.sha1(json.dumps([plan.fingerprint, sorted(what)]).encode())
            if rewritten and p in parts:
                with open(parts[p][0], "rb") as fh:
                    for block in iter(lambda: fh.read(1 << 20), b""):
                        h.update(block)
            out[p] = h.hexdigest()
        return out

    def land(self, run_id: str, locations: C.RunLocations, log=print, before_write=None) -> dict:
        """All four phases into ``locations.warehouse`` (a raw layer). Returns {"files": the
        source's files as this run listed and read them (without their rows), "rows": rows now in
        the raw table, "plan": what was loaded and why, "columns": [(file, columns)]}. ``before_write``
        is called right before the load phase (it raises when this landing may not write any more)."""
        loc = dataclasses.replace(locations, holds=None, requests=None)
        raw_store = INC.M.storage(loc.warehouse)
        self.names = self._names(raw_store)
        self.run_phase("extract", run_id, loc, "airflow", log)
        mine = C.for_run(loc, run_id)
        files, got = self._load_extract(mine, run_id), self._read(mine, run_id)
        plan, _ = self._load_plan(mine, run_id)
        for phase in ("transform", "validate"):
            self.run_phase(phase, run_id, loc, "airflow", log)
        if before_write is not None:
            before_write()
        COL.note(raw_store, self.id, self.names, got["first"])     # before the rows: what a column is called is settled once
        out = self.run_phase("load", run_id, loc, "airflow", log)
        digest = {f.rel: f.digest for f in files[self.id]}
        if got["columns"]:                       # every load that reads this source judges them, not only the one that landed
            raw_store.execute(
                [["INSERT OR REPLACE INTO _pa_file_columns VALUES (?,?,?,?)",
                  [[self.id, rel, digest.get(rel), json.dumps(list(map(str, cols)))] for rel, cols in got["columns"]], "many"]],
                ddl=COLUMNS_DDL)
        return {"files": files[self.id], "rows": out["rows_written"], "columns": got["columns"],
                "plan": {"kind": plan.kind, "reason": plan.reason, "periods": list(plan.periods),
                         "new_files": list(plan.new_files)}}


def columns_of(store, source_id: str) -> dict:
    """{(file, digest): [columns]} as the landings of this source read them (nothing for a file landed
    before this was recorded)."""
    def q(con):
        if not con.execute("SELECT 1 FROM sqlite_master WHERE name='_pa_file_columns'").fetchone():
            return {}
        return {(r[0], r[1]): json.loads(r[2]) for r in con.execute(
            "SELECT file, digest, columns_json FROM _pa_file_columns WHERE source_id=?", (source_id,))}
    try:
        return store.read(q, timeout_s=30)
    except FileNotFoundError:
        return {}
