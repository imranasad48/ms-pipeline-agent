"""Landing a source in the raw layer: every row as it was delivered, nothing cleaned or dropped.

A landing is a pipeline whose transform is fixed (``Sources.as_delivered``) and whose contract is
the source's own declaration, so everything the runtime does for a pipeline holds for raw without
being written twice: readiness (a file that is not ready is left out), load by period (a dated
source is loaded period by period, proven on every full reload), the parse cache, one writer of
the record file, rows found by their content, and the record the warehouse checks compare with.

    table            the source's id, in the raw layer of the area the run loads
    columns          every delivered column as text under its stored name (pipeline_agent/columns.py;
                     the register in the raw layer's record says which is which), then _source_file, _period, _row, _delivery
                     (and _unparsed for a format read line by line)
    load state       in the raw layer's own record, under the source's id

Nothing is judged here. A value of the wrong type, a missing value, a duplicate: raw keeps them,
and the tests on the layers above say so. Two things do stop a landing, as they stop a Python
pipeline's read: a file the reader cannot use at all, and a hold.
"""
from __future__ import annotations

import dataclasses
import hashlib
import json

from .. import columns as COL
from . import context as C
from . import incremental as INC
from .pipeline import Pipeline

COLUMNS_DDL = """
CREATE TABLE IF NOT EXISTS _pa_file_columns (
  source_id TEXT NOT NULL, file TEXT NOT NULL, digest TEXT, columns_json TEXT NOT NULL,
  PRIMARY KEY (source_id, file));
"""
VERSION = "1"                                  # a change to what a raw row is reloads every raw table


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


class Landing(Pipeline):
    """The landing of one source. ``request``: a reload a person asked for of the pipeline this
    landing runs for ({"id", "periods"}), passed on as the landing's own."""

    SUCCEEDED_RUN_ENDS_QUIETLY = False      # see Pipeline: a landing in a retried task lands again

    def __init__(self, source: dict, request: dict | None = None):
        super().__init__(str(source["id"]))
        self.source = dict(source)
        self.request = request
        self.names: dict = {}                    # {delivered column: its stored name}: read and added to in land()
        self._transform_fn = self._as_delivered

    def _as_delivered(self, sources):
        return sources.as_delivered(self.id, self.names)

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
        s = self.source
        what = [INC.ENGINE, VERSION, s.get("format"), s.get("path_pattern"), s.get("reader") or {},
                list(s.get("expected_schema") or {})]
        return hashlib.sha1(json.dumps(what, sort_keys=True, default=str).encode()).hexdigest()

    def _request(self, loc):
        return self.request

    def _replan(self, plan, files, state, loc):
        """A source that is not delivered by period is read again only when a file of it changed: what raw
        holds of it is what the files hold, so there is nothing to take in."""
        meta = state["meta"]
        if (plan.mode == INC.FULL and meta and not loc.rewrite and not plan.request_id and not plan.new_files
                and not INC.changed_files(files, state) and meta.get("fingerprint") == plan.fingerprint
                and {f.rel for fl in files.values() for f in fl} == {f for _s, f in state["files"]}
                and meta.get("table_check") == INC.current_check(loc.warehouse, self.id)):
            plan.kind, plan.reason = "none", "no file is new or changed since the last load"
        return plan

    def _file_checks(self, raw, files) -> list:
        return []                                # a line that cannot be parsed is landed as a row, not refused

    def land(self, run_id: str, locations: C.RunLocations, log=print, before_write=None) -> dict:
        """All four phases into ``locations.warehouse`` (a raw layer). Returns {"files": the
        source's files as this run listed and read them (without their rows), "rows": rows now in
        the raw table, "plan": what was loaded and why, "columns": [(file, columns)]}. ``before_write``
        is called right before the load phase (it raises when this landing may not write any more)."""
        loc = dataclasses.replace(locations, holds=None, requests=None)
        raw_store = INC.M.storage(loc.warehouse)
        self.names = self._names(raw_store)
        self.run_phase("extract", run_id, loc, "airflow", log)
        files = self._load_extract(C.for_run(loc, run_id), run_id)
        plan, _ = self._load_plan(C.for_run(loc, run_id), run_id)
        seen = [dataclasses.replace(f, records=[], corrupt=[], quarantined=[]) for f in files[self.id]]
        columns = [(f.rel, list(f.columns)) for f in files[self.id] if f.status == "ok" and f.records]
        del files                                # every row of the source: not held while the phases run
        import gc
        gc.collect()
        for phase in ("transform", "validate"):
            self.run_phase(phase, run_id, loc, "airflow", log)
        if before_write is not None:
            before_write()
        first: dict = {}
        for rel, cols in columns:
            for c in cols:
                first.setdefault(str(c), rel)
        COL.note(raw_store, self.id, self.names, first)     # before the rows: what a column is called is settled once
        out = self.run_phase("load", run_id, loc, "airflow", log)
        digest = {f.rel: f.digest for f in seen}
        if columns:                              # every load that reads this source judges them, not only the one that landed
            raw_store.execute(
                [["INSERT OR REPLACE INTO _pa_file_columns VALUES (?,?,?,?)",
                  [[self.id, rel, digest.get(rel), json.dumps(list(map(str, cols)))] for rel, cols in columns], "many"]],
                ddl=COLUMNS_DDL)
        return {"files": seen, "rows": out["rows_written"], "columns": columns,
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
