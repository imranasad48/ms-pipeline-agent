"""Nothing but the storage layer opens a warehouse.

Every file of the package that opens a SQLite database, or uses the low-level safe reader, is listed
here with what it opens. A new file that does either fails this test until someone has decided that
what it opens is not a warehouse (a destination table, the quarantine or the run record), which may
only be reached through pipeline_agent/runtime/storage."""
from __future__ import annotations

import re
from pathlib import Path

PKG = Path(__file__).parents[2] / "pipeline_agent"
OPENS = re.compile(r"sqlite3\.connect\(|sqlite_read\.read\(")

NOT_A_WAREHOUSE = {
    "runtime/storage/local.py": "the storage layer itself: the local backend",
    "sqlite_read.py": "the safe reader the local backend reads through",
    "state.py": "the workspace state store (incidents, jobs, decisions)",
    "alerts/ledger.py": "the alert ledger",
    "detection/incidents.py": "the incident store of an offline detection run or replay",
    "detection/readers.py": "a SOURCE that is a SQLite file in the data root",
    "profiling/catalog.py": "a SOURCE that is a SQLite file in the data root",
    "readiness.py": "a SOURCE that is a SQLite file in the data root (is it being written?)",
    "dbt/messy.py": "a COPY of a source that is a SQLite file, rewritten as a messy variant for a conversion's check",
    "dashboard/query.py": "the query page's own log of statements people ran",
    "dashboard/data.py": "the incident store",
    "dashboard/health_data.py": "the incident store",
    "dashboard/ui/model.py": "the incident store, read-only: what the pages show, to know when their cache is stale",
    "evaluation/faults.py": "a SOURCE that is a SQLite file in the data root: read, and a copy with the fault written beside it",
    "evaluation/scorer.py": "the incident store of an evaluation replay",
    "setup/howmany.py": "a scratch file that goes with its connection: the files' own rows, to count what a proposed alert would raise",
    "evaluation/healing_arm.py": "the incident stores of an evaluation replay",
}


def test_only_the_storage_layer_opens_a_warehouse():
    found = {}
    for p in sorted(PKG.rglob("*.py")):
        n = len(OPENS.findall(p.read_text()))
        if n:
            found[p.relative_to(PKG).as_posix()] = n
    assert set(found) == set(NOT_A_WAREHOUSE), (
        "a file opens a database directly that is not on the list (route a warehouse through "
        f"pipeline_agent/runtime/storage): {sorted(set(found) ^ set(NOT_A_WAREHOUSE))}")


def test_no_caller_asks_a_backend_for_its_name():
    """Callers adapt to what a storage says it can do; none branches on which backend it is."""
    names = re.compile(r"isinstance\([^)]*(LocalStorage|BigQueryStorage)|\.label\s*==|facts\(\)\[.kind.\]\s*==|"
                       r"backend\s*==\s*[\"'](local|bigquery)")
    allowed = {"runtime/storage/workspace.py", "runtime/storage/__init__.py", "runtime/storage/connect.py"}
    hits = [p.relative_to(PKG).as_posix() for p in sorted(PKG.rglob("*.py"))
            if p.relative_to(PKG).as_posix() not in allowed and names.search(p.read_text())]
    assert hits == []
