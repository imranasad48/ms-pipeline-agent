"""The runtime library (pipeline_agent/runtime): a runtime pipeline on the bike-share fixture
(tests/bikeshare/world.py), which shares nothing with the supply-chain data.

Reading goes through detection's readers, every declared check runs and is recorded on its own,
the load is atomic, run metadata is complete, and the DAG comes from the contract."""
from __future__ import annotations

import json
import shutil
import sqlite3
import sys
import types
from pathlib import Path

import pandas as pd
import pytest
import yaml

from pipeline_agent.contracts.schema import validate_contract
from pipeline_agent.runtime import metadata as M
from pipeline_agent.runtime.__main__ import run as run_pipeline
from pipeline_agent.runtime.context import RunLocations
from pipeline_agent.runtime.load import replace_table
from pipeline_agent.runtime.sources import SourceError, Sources, read_source
from tests.bikeshare.world import CONTRACTS, HISTORY_DAYS, Bikeshare, D

FIX = Path(__file__).parents[1] / "fixtures" / "bikeshare" / "runtime"


@pytest.fixture
def rt(tmp_path):
    """Bike-share data, the fixture's contracts with trips replaced by its runtime contract, and a
    copy of the runtime pipeline."""
    w = Bikeshare(tmp_path / "data").build()
    contracts = tmp_path / "contracts"
    shutil.copytree(CONTRACTS, contracts)
    shutil.copy(FIX / "trips.yaml", contracts / "trips.yaml")
    pipes = tmp_path / "pipelines"
    shutil.copytree(FIX / "pipelines", pipes)
    loc = RunLocations(w.root, contracts, tmp_path / "wh.db", tmp_path / "scratch", ("answer_key.*",))
    sys.modules.pop("trips.pipeline", None)
    sys.modules.pop("trips", None)
    yield types.SimpleNamespace(world=w, contracts=contracts, pipes=pipes, loc=loc, tmp=tmp_path)
    sys.modules.pop("trips.pipeline", None)
    sys.modules.pop("trips", None)
    if str(pipes) in sys.path:
        sys.path.remove(str(pipes))


def _run(rt, run_id="r1"):
    return run_pipeline(rt.pipes, "trips", rt.loc, run_id, log=lambda t: None)


def _rides_total(w) -> int:
    n = 0
    for p in sorted((w.root / "ledger").glob("rides_*.csv")):
        n += len(p.read_text().splitlines()) - 1
    return n


def test_runtime_contract_validates():
    raw = yaml.safe_load((FIX / "trips.yaml").read_text())
    assert validate_contract(raw) == []


def test_runtime_contract_errors_are_specific():
    raw = yaml.safe_load((FIX / "trips.yaml").read_text())
    raw["validation_checks"][0]["type"] = "row_cnt"
    raw["validation_checks"][1]["params"] = {"columns": [], "extra": 1}
    raw["validation_checks"].append({"id": "ride_ref_unique", "type": "unique", "params": {"columns": ["x"]}})
    raw["steps"] = [{"id": "x", "file": "f", "function": "x", "description": "d"}]
    raw["orchestration"]["schedule"] = "every day"
    raw["destination"]["mode"] = "append"               # not a load mode (incremental is one now)
    errs = "\n".join(validate_contract(raw))
    for needle in ("unknown check type 'row_cnt'", "unknown parameter 'extra'", "columns: must be a non-empty list",
                   "duplicate check id 'ride_ref_unique'", "a runtime contract has no steps",
                   "orchestration.schedule", "destination.mode"):
        assert needle in errs, needle


def test_full_run_reads_every_file_runs_every_check_and_records_it(rt):
    res = _run(rt)
    assert res["results"]["step:load"] == "pass", res["errors"]
    declared = [c["id"] for c in yaml.safe_load((FIX / "trips.yaml").read_text())["validation_checks"]]
    assert [k[len("validate:"):] for k in res["results"] if k.startswith("validate:")] == declared
    assert all(res["results"][f"validate:{c}"] == "pass" for c in declared)
    con = sqlite3.connect(rt.loc.warehouse)
    n = con.execute("SELECT COUNT(*) FROM trips").fetchone()[0]
    assert n == _rides_total(rt.world)
    cols = [r[1] for r in con.execute("PRAGMA table_info(trips)")]
    assert cols[-1] == "ingested_at"                       # the contract's load-time column, added by the runtime
    stamps = {r[0] for r in con.execute("SELECT DISTINCT ingested_at FROM trips")}
    assert len(stamps) == 1 and next(iter(stamps)).endswith("+00:00")
    run = M.latest_run(rt.loc.warehouse, "trips")
    assert run["status"] == "succeeded" and run["rows_written"] == n == run["rows_built"]
    files = [f for f in run["files"] if f["source_id"] == "rides"]
    assert len(files) == HISTORY_DAYS + 1 and sum(f["rows"] for f in files) == n
    assert {f["period"] for f in files} >= {D(0).isoformat(), D(HISTORY_DAYS).isoformat()}
    assert {s["source_id"] for s in run["sources"]} == {"rides", "dock_feed"}
    assert run["rows_read"] == sum(s["rows"] for s in run["sources"])
    assert len(run["checks"]) == len(declared) and run["checks_failed"] == 0
    assert not (rt.loc.scratch / "trips" / "r1").exists()       # hand-over files cleaned after load


def test_failing_checks_all_run_and_the_live_table_survives(rt):
    assert _run(rt, "good")["results"]["step:load"] == "pass"
    before = sqlite3.connect(rt.loc.warehouse).execute("SELECT COUNT(*), MAX(ingested_at) FROM trips").fetchone()
    p = rt.world.path("rides", D(3))
    lines = p.read_text().splitlines(keepends=True)
    p.write_text("".join(lines + lines[1:4]))               # exact duplicate rows appended
    res = _run(rt, "dup")
    assert res["results"]["step:validate"] == "fail" and res["results"]["step:load"] == "skipped"
    assert res["results"]["validate:ride_ref_unique"] == "fail"
    assert res["results"]["validate:minutes_not_negative"] == "pass"     # no short-circuit
    run = M.latest_run(rt.loc.warehouse, "trips")
    assert run["run_id"] == "dup" and run["status"] == "failed" and run["phase"] == "validate"
    assert len(run["checks"]) == len(res["checks"]) and run["checks_failed"] == 1
    bad = next(c for c in run["checks"] if c["check_id"] == "ride_ref_unique")
    assert bad["failing_rows"] == 6 and len(json.loads(bad["sample_json"])) == 5
    after = sqlite3.connect(rt.loc.warehouse).execute("SELECT COUNT(*), MAX(ingested_at) FROM trips").fetchone()
    assert after == before                                  # nothing swapped in


def test_reads_go_through_detections_reader(rt):
    from pipeline_agent.detection.manifest import load_manifest
    spec = next(s for s in load_manifest(rt.contracts / "trips.yaml").sources if s.source_id == "dock_feed")
    files = read_source(spec, rt.world.root)
    assert len(files) == HISTORY_DAYS + 1 and all(f.status == "ok" for f in files)
    assert files[0].rows == 48                              # payload.docks, per the contract's records_path
    rides = next(s for s in load_manifest(rt.contracts / "trips.yaml").sources if s.source_id == "rides")
    frame = Sources({"rides": rides}, {"rides": read_source(rides, rt.world.root)}, ("",)).read("rides")
    assert str(frame["minutes"].dtype) == "Int64" and str(frame["fare_eur"].dtype) == "Float64"
    assert frame["started_at"].iloc[0].startswith(D(0).isoformat())


def test_type_change_names_file_and_column(rt):
    p = rt.world.path("rides", D(5))
    lines = p.read_text().splitlines()
    cells = lines[1].split(";")
    cells[5] = "twelve"
    lines[1] = ";".join(cells)
    p.write_text("\n".join(lines) + "\n")
    res = _run(rt)
    assert res["results"]["step:transform"] == "fail"
    assert "'minutes' declared int64 holds 'twelve'" in res["errors"]["step:transform"]
    assert all(res["results"][k] == "skipped" for k in res["results"] if k.startswith("validate:"))


def test_renamed_column_fails_unless_aliased(rt, tmp_path):
    from pipeline_agent.detection.manifest import load_manifest
    p = rt.world.path("rides", D(7))
    p.write_text(p.read_text().replace("fare_eur", "fare", 1))
    rides = next(s for s in load_manifest(rt.contracts / "trips.yaml").sources if s.source_id == "rides")
    src = Sources({"rides": rides}, {"rides": read_source(rides, rt.world.root)}, ("",))
    with pytest.raises(SourceError, match=r"rides_\d{8}\.csv has no column 'fare_eur'"):
        src.read("rides")
    frame = src.read("rides", aliases={"fare_eur": ["fare"]})
    assert frame["fare_eur"].notna().all() and "fare" not in frame.columns   # read under its declared name
    # a built-in check that re-reads the source reads it as the transform did (same aliases)
    again = src.read_as_transform("rides")
    assert "fare_eur" in again.columns and len(again) == len(frame)
    from pipeline_agent.runtime.checks import run_check
    ctx = type("Ctx", (), {"sources": src})()
    chk = {"id": "fares_known", "type": "row_count",
           "params": {"equals_distinct_of": {"source": "rides", "columns": ["fare_eur"]}}}
    res = run_check(chk, frame[["fare_eur"]].drop_duplicates(), ctx)
    assert res.passed, res.message


def test_validate_phase_reads_sources_as_the_transform_did(rt):
    """The transform reads a renamed column through an alias; a check that re-reads the source in the
    validate phase (a separate step with its own Sources) reads it the same way."""
    p = rt.world.path("rides", D(7))
    p.write_text(p.read_text().replace("fare_eur", "fare", 1))
    mod = rt.pipes / "trips" / "pipeline.py"
    src = mod.read_text()
    assert 'sources.read("rides", with_file=True)' in src
    mod.write_text(src.replace('sources.read("rides", with_file=True)',
                               'sources.read("rides", with_file=True, aliases={"fare_eur": ["fare"]})'))
    c = rt.contracts / "trips.yaml"
    c.write_text(c.read_text().replace(
        "validation_checks:\n",
        "validation_checks:\n  - {id: one_row_per_ref, type: row_count,"
        " params: {equals_distinct_of: {source: rides, columns: [ride_ref]}}}\n", 1))
    res = _run(rt)
    assert res["results"]["validate:one_row_per_ref"] == "pass", res["errors"]
    assert res["results"]["step:load"] == "pass"


def test_restricted_files_are_never_opened(rt):
    from pipeline_agent.detection.manifest import load_manifest
    (rt.world.root / "ledger" / "answer_key.csv").write_text("secret")
    rides = next(s for s in load_manifest(rt.contracts / "trips.yaml").sources if s.source_id == "rides")
    rides_spec = rides.__class__(**{**rides.__dict__, "path_pattern": "${DATA_ROOT}/ledger/answer_key.csv",
                                    "cadence": "static", "period": "none", "available_after_hours": None,
                                    "lateness_tolerance_hours": None})
    with pytest.raises(SourceError, match="restricted"):
        read_source(rides_spec, rt.world.root, ("answer_key.*",))


def test_atomic_swap_keeps_the_old_table_when_a_load_fails(tmp_path):
    db = tmp_path / "w.db"
    assert replace_table(db, "t", pd.DataFrame({"a": [1, 2, 3]})) == 3
    with pytest.raises(ValueError):
        replace_table(db, "t", pd.DataFrame({"a": [1], "bad name": [2]}))
    con = sqlite3.connect(db)
    assert con.execute("SELECT COUNT(*) FROM t").fetchone()[0] == 3
    # nothing else is left: no half-built table (the record of which rows the load wrote is the
    # storage's own _pa_period_rows, and it still describes the 3 rows that stayed)
    assert [r[0] for r in con.execute("SELECT name FROM sqlite_master WHERE type='table'")] == ["_pa_period_rows", "_pa_table_expect", "_pa_deliveries", "t"]
    assert con.execute("SELECT period, rows FROM _pa_period_rows WHERE table_name='t'").fetchall() == [("", 3)]
    assert con.execute("SELECT rows FROM _pa_table_expect WHERE table_name='t'").fetchall() == [(3,)]


def test_reader_never_sees_a_half_loaded_table(tmp_path):
    """A second connection reading while the build table fills still sees the old rows; it sees
    the new rows only after the swap transaction."""
    import threading
    db = tmp_path / "w.db"
    replace_table(db, "t", pd.DataFrame({"a": range(10)}))
    seen, stop = set(), threading.Event()

    def reader():
        con = sqlite3.connect(db, timeout=30)
        while not stop.is_set():
            try:
                seen.add(con.execute("SELECT COUNT(*) FROM t").fetchone()[0])
            except sqlite3.OperationalError:
                pass
        con.close()
    t = threading.Thread(target=reader)
    t.start()
    for _ in range(5):
        replace_table(db, "t", pd.DataFrame({"a": range(50_000)}))
        replace_table(db, "t", pd.DataFrame({"a": range(10)}))
    stop.set()
    t.join()
    assert seen <= {10, 50_000}


def test_dag_factory_reads_schedule_from_the_contract(rt, monkeypatch):
    """make_dag with a stand-in airflow module (Airflow is not installed in the test venv)."""
    made = {}

    class DAG:
        def __init__(self, **kw):
            made.update(kw)
            self.tasks = []

        def __enter__(self):
            return self

        def __exit__(self, *a):
            return False

    class Op:
        def __init__(self, task_id, python_callable, op_kwargs):
            self.task_id, self.kw, self.down = task_id, op_kwargs, []
            made.setdefault("ops", []).append(self)

        def __rshift__(self, other):
            self.down.append(other.task_id)
            return other
    af = types.ModuleType("airflow")
    af.DAG = DAG
    ops = types.ModuleType("airflow.operators")
    py = types.ModuleType("airflow.operators.python")
    py.PythonOperator = Op
    monkeypatch.setitem(sys.modules, "airflow", af)
    monkeypatch.setitem(sys.modules, "airflow.operators", ops)
    monkeypatch.setitem(sys.modules, "airflow.operators.python", py)
    from pipeline_agent.runtime import dag as dag_module
    from pipeline_agent.runtime.dag import dag_file_text, make_dag
    import datetime as _dt
    # the real clock is past the contract's start date, as it is for a pipeline in use (a start
    # date still ahead of the real clock is given to Airflow as yesterday: tests/runtime/test_dag_start.py)
    monkeypatch.setattr(dag_module, "real_now", lambda: _dt.datetime(2027, 4, 1, tzinfo=_dt.timezone.utc))
    make_dag("trips", rt.contracts)
    assert made["schedule"] == "@daily" and made["catchup"] is False and made["dag_id"] == "trips"
    assert str(made["start_date"].date()) == "2027-03-01" and made["default_args"]["retries"] == 1
    assert [o.task_id for o in made["ops"]] == ["extract", "transform", "validate", "load"]
    assert [o.down for o in made["ops"]] == [["transform"], ["validate"], ["load"], []]
    text = dag_file_text("trips")
    assert 'make_dag("trips")' in text and "airflow" in text.lower() and len(text.splitlines()) <= 4
