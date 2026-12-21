"""Landing a source in the raw layer: every row as it was delivered, nothing cleaned or dropped.

A landing is a pipeline whose transform is fixed (``Sources.as_delivered``) and whose contract is
the source's own declaration, so everything the runtime does for a pipeline holds for raw without
being written twice: readiness (a file that is not ready is left out), load by period (a dated
source is loaded period by period, proven on every full reload), the parse cache, one writer of
the record file, rows found by their content, and the record the warehouse checks compare with.

    table            the source's id, in the raw layer of the area the run loads
    columns          every delivered column as text, then _source_file, _period, _row, _delivery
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

from . import context as C
from . import incremental as INC
from .pipeline import Pipeline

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
        self._transform_fn = self._as_delivered

    def _as_delivered(self, sources):
        return sources.as_delivered(self.id)

    def contract(self, loc) -> dict:
        return raw_contract(self.source)

    def _fingerprint(self, loc) -> str:
        s = self.source
        what = [INC.ENGINE, VERSION, s.get("format"), s.get("path_pattern"), s.get("reader") or {},
                list(s.get("expected_schema") or {})]
        return hashlib.sha1(json.dumps(what, sort_keys=True, default=str).encode()).hexdigest()

    def _request(self, loc):
        return self.request

    def _file_checks(self, raw, files) -> list:
        return []                                # a line that cannot be parsed is landed as a row, not refused

    def land(self, run_id: str, locations: C.RunLocations, log=print) -> dict:
        """All four phases into ``locations.warehouse`` (a raw layer). Returns {"files": the
        source's files as this run listed and read them (without their rows), "rows": rows now in
        the raw table, "plan": what was loaded and why, "columns": [(file, columns)]}."""
        loc = dataclasses.replace(locations, holds=None, requests=None)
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
        out = self.run_phase("load", run_id, loc, "airflow", log)
        return {"files": seen, "rows": out["rows_written"], "columns": columns,
                "plan": {"kind": plan.kind, "reason": plan.reason, "periods": list(plan.periods),
                         "new_files": list(plan.new_files)}}
