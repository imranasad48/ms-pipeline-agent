"""Loading what arrived: the parse cache, the independence test and the incremental load mode
(pipeline_agent/runtime/cache.py, incremental.py), on the bike-share fixture.

The rule every incremental test checks: after whatever happened, the table equals, row for row,
the table a full rebuild produces from the same files (the load-time column aside)."""
from __future__ import annotations

import json
import re
import shutil
import sqlite3
import sys
import types
from pathlib import Path

import pytest
import yaml

from pipeline_agent import loadmode as LM
from pipeline_agent import workspace as W
from pipeline_agent.contracts.schema import validate_contract
from pipeline_agent.detection import readers
from pipeline_agent.runtime import holds as H
from pipeline_agent.runtime import incremental as INC
from pipeline_agent.runtime.__main__ import run as run_pipeline
from pipeline_agent.runtime.context import RunLocations
from pipeline_agent.runtime.dag import pipeline_object
from tests.bikeshare.world import CONTRACTS, HISTORY_DAYS, Bikeshare, D

FIX = Path(__file__).parents[1] / "fixtures" / "bikeshare" / "runtime"
LTC = "ingested_at"
PIDS = ("trips", "rides_plain", "rides_other_days", "rides_first_seen", "bikes_latest", "rides_once")

HEAD = 'from pipeline_agent.runtime import Pipeline\n\npipeline = Pipeline("{pid}")\n\n\n@pipeline.transform\n'
CODE = {
    # one row per ride, nothing but the ride's own file: row-wise, single source
    "rides_plain": HEAD + '''def build(sources):
    rides = sources.read("rides", with_file=True)
    return rides.rename(columns={{"_period": "ride_date"}}).drop(columns=["_source_file"])
''',
    # a join across periods: each ride with how often its bike rode on ALL days
    "rides_other_days": HEAD + '''def build(sources):
    rides = sources.read("rides", with_file=True)
    per_bike = rides.groupby("bike_ref").size().rename("rides_of_bike").reset_index()
    return rides.merge(per_bike, on="bike_ref", how="left").drop(columns=["_source_file", "_period"])
''',
    # a deduplication across periods: the first ride of every bike from every dock, over all days
    "rides_first_seen": HEAD + '''def build(sources):
    rides = sources.read("rides", with_file=True).sort_values("started_at")
    return rides.drop_duplicates(["bike_ref", "dock_from"], keep="first").drop(columns=["_source_file", "_period"])
''',
    # latest state: one row per bike, its last ride
    "bikes_latest": HEAD + '''def build(sources):
    rides = sources.read("rides").sort_values("started_at")
    return rides.drop_duplicates(["bike_ref"], keep="last")[["bike_ref", "dock_to", "started_at"]]
''',
    # a deduplication that the history never needed: a ride reference is kept once
    "rides_once": HEAD + '''def build(sources):
    rides = sources.read("rides").sort_values("started_at", kind="stable")
    return rides.drop_duplicates(["ride_ref"], keep="first")
''',
}


def _contract(pid: str, mode: str, checks: list | None = None) -> dict:
    raw = yaml.safe_load((FIX / "trips.yaml").read_text())
    if pid != "trips":
        raw["pipeline_id"], raw["destination"]["table"] = pid, pid
        raw["sources"] = [s for s in raw["sources"] if s["id"] == "rides"]
        raw.pop("references", None)
        raw["validation_checks"] = checks if checks is not None else [
            {"id": "has_rows", "type": "row_count", "params": {"min": 1}}]
    raw["destination"]["mode"] = mode
    assert validate_contract(raw) == [], validate_contract(raw)
    return raw


class Rig:
    """A data root that fills up over time, one pipeline in two warehouses: `wh` in the mode under
    test, `ref` rebuilt in full from the same files whenever a comparison is made."""

    def __init__(self, tmp: Path, pid: str = "trips", mode: str = "incremental", days: int = HISTORY_DAYS + 1,
                 checks: list | None = None):
        for m in list(sys.modules):
            if m.split(".")[0] in PIDS:
                del sys.modules[m]
        self.tmp, self.pid, self.mode = tmp, pid, mode
        self.source = Bikeshare(tmp / "all").build()          # every file there will ever be
        self.root = tmp / "data"
        for sub in ("ledger", "stations"):
            (self.root / sub).mkdir(parents=True)
        for n in range(days):
            self.arrive(D(n))
        self.world = types.SimpleNamespace(root=self.root)
        self.pipes = tmp / "pipelines"
        if pid == "trips":
            shutil.copytree(FIX / "pipelines", self.pipes)
        else:
            (self.pipes / pid).mkdir(parents=True)
            (self.pipes / pid / "pipeline.py").write_text(CODE[pid].format(pid=pid))
        self.contracts, self.ref_contracts = tmp / "contracts", tmp / "ref_contracts"
        for folder, m in ((self.contracts, mode), (self.ref_contracts, "full_refresh")):
            shutil.copytree(CONTRACTS, folder)
            (folder / "trips.yaml").unlink()
            (folder / f"{pid}.yaml").write_text(yaml.safe_dump(_contract(pid, m, checks), sort_keys=False))
        self.holds = tmp / "holds.json"
        self.loc = RunLocations(self.root, self.contracts, tmp / "wh.db", tmp / "scratch", ("answer_key.*",),
                                holds=self.holds, cache=tmp / "cache", requests=tmp / "requests")
        self.ref = RunLocations(self.root, self.ref_contracts, tmp / "ref.db", tmp / "ref_scratch", ("answer_key.*",))
        self.n = 0

    # ---- files
    def path(self, source: str, day) -> Path:
        return self.root / self.source.path(source, day).relative_to(self.source.root)

    def arrive(self, day, sources=("rides", "dock_feed")) -> None:
        for s in sources:
            shutil.copy2(self.source.path(s, day), self.path(s, day))

    def rewrite_rides(self, day, edit) -> None:
        """Write the day's rides file again with `edit(rows)` applied (a corrected or broken file)."""
        rows = self.source.ride_rows(day)
        edit(rows)
        self.source.write_rides(day, rows)
        self.arrive(day, ("rides",))

    def edit_contract(self, fn) -> None:
        for folder in (self.contracts, self.ref_contracts):
            p = folder / f"{self.pid}.yaml"
            raw = yaml.safe_load(p.read_text())
            fn(raw)
            assert validate_contract(raw) == [], validate_contract(raw)
            p.write_text(yaml.safe_dump(raw, sort_keys=False))

    # ---- runs
    def run(self, loc=None, pipes=None) -> dict:
        self.n += 1
        self.log = []
        res = run_pipeline(pipes or self.pipes, self.pid, loc or self.loc, f"r{self.n:03d}", log=self.log.append)
        res["ok"] = all(v == "pass" for k, v in res["results"].items() if k.startswith("step:"))
        return res

    def q(self, sql, *args, db=None):
        con = sqlite3.connect(db or self.loc.warehouse)
        try:
            return con.execute(sql, args).fetchall()
        finally:
            con.close()

    def plan(self) -> tuple:
        """(kind, periods processed, periods left as loaded) of the latest run."""
        return self.q("SELECT kind, periods_processed, periods_skipped FROM _pa_run_plans ORDER BY rowid DESC LIMIT 1")[0]

    def processed(self) -> list:
        run = self.q("SELECT run_id FROM _pa_run_plans ORDER BY rowid DESC LIMIT 1")[0][0]
        return [r[0] for r in self.q("SELECT period FROM _pa_run_periods WHERE run_id=? ORDER BY period", run)]

    def rows(self, db=None) -> list:
        db = db or self.loc.warehouse
        cols = [r[1] for r in self.q(f'PRAGMA table_info("{self.pid}")', db=db) if r[1] != LTC]
        got = self.q(f'SELECT {", ".join(cols)} FROM "{self.pid}"', db=db)
        return [cols] + sorted(got, key=repr)

    def equals_full_rebuild(self) -> bool:
        """The table under test against a full rebuild of the same files into a fresh warehouse."""
        Path(self.ref.warehouse).unlink(missing_ok=True)
        res = self.run(self.ref)
        assert res["ok"], res["errors"]
        mine, full = self.rows(), self.rows(self.ref.warehouse)
        assert len(full) > 1
        assert [r[1:] for r in self.q(f'PRAGMA table_info("{self.pid}")')] == [
            r[1:] for r in self.q(f'PRAGMA table_info("{self.pid}")', db=self.ref.warehouse)]       # names and types
        return mine == full


@pytest.fixture
def rig(tmp_path):
    made = []

    def make(pid="trips", **kw) -> Rig:
        made.append(Rig(tmp_path / f"rig{len(made)}", pid, **kw))
        return made[-1]
    yield make
    for r in made:
        if str(r.pipes) in sys.path:
            sys.path.remove(str(r.pipes))
    for m in list(sys.modules):
        if m.split(".")[0] in PIDS:
            del sys.modules[m]


@pytest.fixture
def parses(monkeypatch):
    """The files the shared reader actually parsed."""
    seen = []
    real = readers.profile_file

    def counted(slot, spec, tokens, **how):
        seen.append(slot.rel)
        return real(slot, spec, tokens, **how)
    monkeypatch.setattr(readers, "profile_file", counted)
    return seen


# ------------------------------------------------------------------ the parse cache
def test_an_unchanged_file_is_not_parsed_again_and_a_changed_one_is(rig, parses):
    r = rig(mode="full_refresh")
    assert r.run()["ok"]
    assert len(parses) == 2 * (HISTORY_DAYS + 1)                       # every file of both sources, once
    del parses[:]
    assert r.run()["ok"] and parses == []                             # a full rebuild that parsed nothing
    r.rewrite_rides(D(5), lambda rows: rows.pop())
    assert r.run()["ok"]
    assert parses == [f"ledger/rides_{D(5):%Y%m%d}.csv"]              # only the file whose bytes changed
    hits, misses = r.q("SELECT parse_hits, parse_misses FROM _pa_run_plans ORDER BY rowid DESC LIMIT 1")[0]
    assert (hits, misses) == (2 * (HISTORY_DAYS + 1) - 1, 1)
    del parses[:]
    shutil.copy2(r.path("rides", D(6)), r.tmp / "keep.csv")            # the same bytes under another time: not parsed
    shutil.copy(r.tmp / "keep.csv", r.path("rides", D(6)))
    assert r.run()["ok"] and parses == []


def test_a_reader_setting_change_parses_the_source_again(rig, parses):
    r = rig(mode="full_refresh")
    assert r.run()["ok"]
    del parses[:]

    def other_reader(raw):
        raw["sources"][0]["reader"] = {"delimiter": ";", "encoding": "latin-1"}
    r.edit_contract(other_reader)
    assert r.run()["ok"]
    assert len(parses) == HISTORY_DAYS + 1 and all(p.startswith("ledger/rides_") for p in parses)   # not the dock feed
    del parses[:]
    r.edit_contract(lambda raw: raw["sources"][0]["expected_schema"].update(minutes="float64"))     # typing is read too
    r.run()
    assert len(parses) == HISTORY_DAYS + 1


def test_results_are_identical_with_and_without_the_cache(rig):
    r = rig(mode="full_refresh")
    bare = RunLocations(r.root, r.contracts, r.tmp / "bare.db", r.tmp / "bare_scratch", ("answer_key.*",))
    r.rewrite_rides(D(7), lambda rows: rows[3].update(minutes=-4))    # a failing check must be identical too
    for attempt in range(2):                                           # cold cache, then warm
        cached, plain = r.run(), r.run(bare)
        assert cached["results"] == plain["results"] and not cached["ok"]
        stamp = re.compile(r'"ingested_at": "[^"]+"')                   # the two runs load at different seconds
        strip = lambda checks: [{k: stamp.sub("", v) if k == "sample_json" else v      # noqa: E731
                                 for k, v in c.items()} for c in checks]
        assert strip(cached["checks"]) == strip(plain["checks"])
        assert cached["run"]["sources"] == plain["run"]["sources"]
    r.arrive(D(7), ())
    r.rewrite_rides(D(7), lambda rows: None)
    assert r.run()["ok"] and r.run(bare)["ok"]
    assert r.rows() == r.rows(bare.warehouse)
    files = "SELECT source_id, file, period, status, rows, bytes FROM _pa_run_files WHERE run_id=? ORDER BY 1, 2"
    last = lambda db: r.q("SELECT run_id FROM _pa_runs ORDER BY started_at DESC, rowid DESC LIMIT 1", db=db)[0][0]  # noqa: E731
    assert r.q(files, last(None)) == r.q(files, last(bare.warehouse), db=bare.warehouse)
    for folder in (r.tmp / "cache" / "parsed").glob("*/*.pkl"):       # a damaged entry is a miss, never an error
        folder.write_bytes(b"not a pickle")
    assert r.run()["ok"] and r.rows() == r.rows(bare.warehouse)


# ------------------------------------------------------------------ the independence test
def _prove(r: Rig) -> dict:
    sys.path.insert(0, str(r.pipes))
    return pipeline_object(r.pid).prove(r.loc, log=lambda t: None)


def test_the_independence_test_accepts_a_row_wise_single_source_pipeline(rig):
    res = _prove(rig("rides_plain", mode="full_refresh"))
    assert res["ok"] and res["n_periods"] == HISTORY_DAYS + 1 and res["periods"] == []
    assert "every period processed alone gives exactly its rows" in res["message"]
    assert _prove(rig("trips", mode="full_refresh"))["ok"]            # a join WITHIN a period is independent too


@pytest.mark.parametrize("pid, only", [("rides_other_days", "together"), ("rides_first_seen", "alone"),
                                       ("bikes_latest", "alone")])
def test_the_independence_test_rejects_what_depends_on_other_periods(rig, pid, only):
    """A join across periods, a deduplication across periods, a latest-state table."""
    res = _prove(rig(pid, mode="full_refresh"))
    assert not res["ok"] and res["periods"], res
    assert all(p.startswith("2027-") for p in res["periods"])          # it says which periods differ
    assert f"only when a period is processed alone" in res["message"] if only == "alone" else (
        "only when all periods are processed together" in res["message"])


def test_a_contract_without_periods_or_with_a_cross_file_rule_is_ruled_out_beforehand(rig):
    r = rig("trips", mode="full_refresh")
    raw = yaml.safe_load((r.contracts / "fleet.yaml").read_text())
    from pipeline_agent.detection.manifest import compile_source
    undated = {s["id"]: compile_source(s) for s in raw["sources"] if "{" not in s["path_pattern"].replace("${", "")}
    assert undated and "no source is delivered by period" in INC.eligibility(raw, undated)[0]
    raw = _contract("trips", "incremental")
    raw["quarantine"] = [{"id": "unknown_dock", "source": "rides", "rule": "orphan", "column": "dock_from",
                          "parent": [{"source": "dock_feed", "column": "dock_id"}], "max_fraction": 0.5}]
    specs = {s["id"]: compile_source(s) for s in raw["sources"]}
    assert "judges a row by the rows of other files" in INC.eligibility(raw, specs)[0]


def test_load_mode_is_switched_only_when_the_test_passes(tmp_path):
    """`pa pipelines load-mode`: granted to an independent pipeline, refused to a dependent one."""
    world = Bikeshare(tmp_path / "data").build()
    ws = W.init(tmp_path / "ws", world.root, name="bike", timezone="UTC", git=False, restricted_files=["answer_key.*"],
                extra={"detection": {"settle_seconds": 0}})
    for pid in ("rides_plain", "bikes_latest"):
        (ws.pipelines / pid).mkdir(parents=True)
        (ws.pipelines / pid / "pipeline.py").write_text(CODE[pid].format(pid=pid))
        text = yaml.safe_dump(_contract(pid, "full_refresh"), sort_keys=False)
        (ws.contracts / f"{pid}.yaml").write_text(text.replace("mode: full_refresh", "mode: full_refresh   # as generated"))
    try:
        before = (ws.contracts / "bikes_latest.yaml").read_text()
        res = LM.switch(ws, "bikes_latest", "incremental", log=lambda t: None)
        assert not res["ok"] and not res["changed"] and res["periods"]
        assert (ws.contracts / "bikes_latest.yaml").read_text() == before        # refused: nothing was written
        was = (ws.contracts / "rides_plain.yaml").read_text()
        res = LM.switch(ws, "rides_plain", "incremental", log=lambda t: None)
        assert res["ok"] and res["changed"] and res["n_periods"] == HISTORY_DAYS + 1
        now = (ws.contracts / "rides_plain.yaml").read_text()
        assert now == was.replace("mode: full_refresh", "mode: incremental")      # only the mode value changed
        assert LM.switch(ws, "rides_plain", "incremental", log=lambda t: None)["changed"] is False
        assert LM.switch(ws, "rides_plain", "full", log=lambda t: None)["changed"] and (
            ws.contracts / "rides_plain.yaml").read_text() == was
    finally:
        for m in list(sys.modules):
            if m.split(".")[0] in PIDS:
                del sys.modules[m]
        if str(ws.pipelines.resolve()) in sys.path:
            sys.path.remove(str(ws.pipelines.resolve()))


def test_set_mode_text_handles_every_way_a_destination_is_written():
    inline = "a: 1\ndestination: {table: t, load_time_column: p}\nb: 2\n"
    assert "load_time_column: p, mode: incremental}" in LM.set_mode_text(inline, "incremental")
    block = "destination:\n  table: t\n  load_time_column: p\nb: 2\n"
    assert yaml.safe_load(LM.set_mode_text(block, "incremental")) == {
        "destination": {"table": "t", "load_time_column": "p", "mode": "incremental"}, "b": 2}
    assert yaml.safe_load(LM.set_mode_text(block.replace("load_time_column: p", "mode: full_refresh"), "incremental"))[
        "destination"]["mode"] == "incremental"


# ------------------------------------------------------------------ incremental equals a full rebuild
def test_loading_the_history_period_by_period_gives_the_table_of_a_full_rebuild(rig, parses):
    r = rig(days=20)
    assert r.run()["ok"] and r.plan() == ("full", 20, 0)               # the first load builds (and proves) everything
    assert any("independence proven on the current data" in ln for ln in r.log)
    first = r.q("SELECT DISTINCT ingested_at FROM trips")
    for n in range(20, HISTORY_DAYS + 1):
        del parses[:]
        r.arrive(D(n))
        assert r.run()["ok"], r.log
        assert r.plan() == ("periods", 1, n) and r.processed() == [D(n).isoformat()]
        assert len(parses) == 2                                        # the day's two files and nothing else
        assert any("row checks on the processed periods, table checks on the whole table" in ln for ln in r.log)
    assert r.q("SELECT COUNT(*), SUM(rows) FROM _pa_load_periods") == [
        (HISTORY_DAYS + 1, r.q("SELECT COUNT(*) FROM trips")[0][0])]
    assert r.equals_full_rebuild()
    assert r.run()["ok"] and r.plan() == ("none", 0, HISTORY_DAYS + 1)  # nothing new: nothing read, nothing changed
    assert r.q("SELECT DISTINCT ingested_at FROM trips WHERE ride_date<?", D(20).isoformat()) == first   # never rewritten


def test_a_corrected_old_period_is_reprocessed_alone(rig):
    r = rig()
    assert r.run()["ok"]
    before = dict(r.q("SELECT period, run_id FROM _pa_load_periods"))
    day = D(9)
    r.rewrite_rides(day, lambda rows: [rows.pop(), rows[0].update(minutes=61)])
    assert r.run()["ok"], r.log
    assert r.plan() == ("periods", 1, HISTORY_DAYS) and r.processed() == [day.isoformat()]
    after = dict(r.q("SELECT period, run_id FROM _pa_load_periods"))
    assert {p for p in after if after[p] != before[p]} == {day.isoformat()}     # every other period's rows untouched
    assert r.q("SELECT minutes FROM trips WHERE ride_ref=?", f"R{day:%y%m%d}-000") == [(61,)]
    assert r.equals_full_rebuild()


def test_a_late_period_arriving_out_of_order_is_loaded_where_it_belongs(rig):
    r = rig(days=30)
    late = D(12)
    for s in ("rides", "dock_feed"):
        r.path(s, late).unlink()
    assert r.run()["ok"] and r.plan()[1] == 29
    for n in (30, 31):
        r.arrive(D(n))
    assert r.run()["ok"] and r.processed() == [D(30).isoformat(), D(31).isoformat()]
    r.arrive(late)
    assert r.run()["ok"], r.log
    assert r.processed() == [late.isoformat()] and r.equals_full_rebuild()


def test_a_failed_run_changes_nothing_and_the_retry_loads_the_period(rig):
    r = rig(days=30)
    assert r.run()["ok"]
    good = r.rows()
    state = r.q("SELECT period, signature, rowid_lo, rowid_hi FROM _pa_load_periods ORDER BY 1")
    r.arrive(D(30))
    r.rewrite_rides(D(31), lambda rows: rows[2].update(minutes=-5))    # one bad row in one of two new periods
    res = r.run()
    assert res["results"]["validate:minutes_not_negative"] == "fail" and res["results"]["step:load"] == "skipped"
    assert r.rows() == good                                            # neither new period was loaded
    assert r.q("SELECT period, signature, rowid_lo, rowid_hi FROM _pa_load_periods ORDER BY 1") == state
    res = r.run()                                                      # the retry sees the same two periods as new
    assert not res["ok"] and r.plan()[:2] == ("periods", 2) and r.rows() == good
    r.rewrite_rides(D(31), lambda rows: None)                          # the file is corrected
    assert r.run()["ok"], r.log
    assert r.processed() == [D(30).isoformat(), D(31).isoformat()] and r.equals_full_rebuild()


def test_a_table_check_sees_the_whole_table_in_an_incremental_run(rig):
    """A key that is unique within the new period but exists in a period left alone must fail."""
    r = rig(days=30)
    assert r.run()["ok"]
    taken = f"R{D(3):%y%m%d}-001"
    r.arrive(D(30), ("dock_feed",))
    r.rewrite_rides(D(30), lambda rows: rows[4].update(ride_ref=taken))
    res = r.run()
    assert res["results"]["validate:ride_ref_unique"] == "fail" and res["results"]["step:load"] == "skipped"
    assert res["results"]["validate:one_row_per_ride"] == "pass"       # rows of the whole table = rows of every file


def test_a_quarantine_rule_sets_the_same_rows_aside_in_both_modes(rig):
    rule = {"id": "negative_minutes", "source": "rides", "rule": "out_of_range", "column": "minutes", "min": 0,
            "max_fraction": 0.2}
    r = rig(days=30)
    r.rewrite_rides(D(4), lambda rows: rows[1].update(minutes=-3))
    r.edit_contract(lambda raw: raw.update(quarantine=[rule]))
    assert r.run()["ok"], r.log
    assert r.q("SELECT period, row FROM _pa_quarantine") == [(D(4).isoformat(), 1)]
    r.arrive(D(30), ("dock_feed",))
    r.rewrite_rides(D(30), lambda rows: [rows[0].update(minutes=-1), rows[6].update(minutes=-9)])
    res = r.run()
    assert res["ok"] and r.plan()[:2] == ("periods", 1), r.log
    assert res["results"]["validate:quarantine_bound:negative_minutes"] == "pass"
    assert r.q("SELECT period, row FROM _pa_quarantine ORDER BY 1, 2") == [
        (D(4).isoformat(), 1), (D(30).isoformat(), 0), (D(30).isoformat(), 6)]       # the old period's row is kept
    assert r.equals_full_rebuild()
    assert r.q("SELECT period, row FROM _pa_quarantine ORDER BY 1, 2") == r.q(
        "SELECT period, row FROM _pa_quarantine ORDER BY 1, 2", db=r.ref.warehouse)
    r.rewrite_rides(D(30), lambda rows: None)                          # corrected: its quarantine rows go with it
    assert r.run()["ok"] and r.q("SELECT period FROM _pa_quarantine") == [(D(4).isoformat(),)]
    r.rewrite_rides(D(31), lambda rows: [x.update(minutes=-1) for x in rows[:20]])   # a flood is not contained
    r.arrive(D(31), ("dock_feed",))
    res = r.run()
    assert res["results"]["validate:quarantine_bound:negative_minutes"] == "fail" and not res["ok"]


def test_a_held_load_reads_nothing_and_loads_every_waiting_period_when_released(rig):
    r = rig(days=30)
    assert r.run()["ok"]
    good = r.rows()
    r.arrive(D(30))
    H.write(r.holds, {"trips": [{"incident_id": "inc_x", "source_id": "rides", "period": D(30).isoformat(),
                                 "check_id": "schema.missing_column", "since": "2027-04-01T00:00:00"}]}, "now")
    res = r.run()
    assert res["results"]["step:extract"] == "held" and r.rows() == good
    r.arrive(D(31))
    assert r.run()["results"]["step:extract"] == "held" and r.rows() == good
    H.write(r.holds, {}, "now")                                        # released
    assert r.run()["ok"], r.log
    assert r.processed() == [D(30).isoformat(), D(31).isoformat()] and r.equals_full_rebuild()


def test_an_optional_column_reads_the_same_in_both_modes(rig):
    r = rig(days=30)
    r.edit_contract(lambda raw: raw.update(optional_columns={"rides": ["dock_to"]}))
    assert r.run()["ok"]
    r.arrive(D(30), ("dock_feed",))
    rows = r.source.ride_rows(D(30))
    r.source.write_rides(D(30), [{k: v for k, v in x.items() if k != "dock_to"} for x in rows],
                         header=["ride_ref", "bike_ref", "dock_from", "started_at", "minutes", "fare_eur"])
    r.arrive(D(30), ("rides",))
    assert r.run()["ok"], r.log
    assert r.plan()[:2] == ("periods", 1)
    assert r.q("SELECT COUNT(*), COUNT(dock_to) FROM trips WHERE ride_date=?", D(30).isoformat()) == [(len(rows), 0)]
    assert r.equals_full_rebuild()


def test_a_removed_file_deletes_nothing_until_its_period_is_reprocessed(rig):
    r = rig(days=30)
    assert r.run()["ok"]
    good, day = r.rows(), D(8)
    for s in ("rides", "dock_feed"):
        r.path(s, day).unlink()
    assert r.run()["ok"] and r.plan()[0] == "none" and r.rows() == good            # by itself: nothing
    r.arrive(D(30))
    assert r.run()["ok"] and r.processed() == [D(30).isoformat()]
    assert r.q("SELECT COUNT(*) FROM trips WHERE ride_date=?", day.isoformat())[0][0] > 0      # still there
    INC.write_request(r.loc.requests, "trips", [day.isoformat()])      # pa pipelines backfill trips --periods <day>
    assert r.run()["ok"], r.log
    assert r.processed() == [day.isoformat()]
    assert r.q("SELECT COUNT(*) FROM trips WHERE ride_date=?", day.isoformat()) == [(0,)]
    assert r.equals_full_rebuild()
    assert r.run()["ok"] and r.plan()[0] == "none"                    # a request is answered once


def test_backfill_changed_code_and_a_touched_table_force_a_full_rebuild(rig):
    r = rig(days=30)
    assert r.run()["ok"]
    assert r.run()["ok"] and r.plan()[0] == "none"
    INC.write_request(r.loc.requests, "trips", None)                   # pa pipelines backfill trips
    assert r.run()["ok"] and r.plan() == ("full", 30, 0)
    assert r.run()["ok"] and r.plan()[0] == "none"
    code = r.pipes / "trips" / "pipeline.py"
    code.write_text(code.read_text().replace('"""Rides, one row', '"""Every ride, one row'))
    assert r.run()["ok"] and r.plan() == ("full", 30, 0)               # applying a change to the code
    assert "the pipeline's code or contract changed" in r.q("SELECT reason FROM _pa_run_plans ORDER BY rowid DESC")[0][0]
    r.edit_contract(lambda raw: raw.update(version=raw["version"] + 1))
    assert r.run()["ok"] and r.plan() == ("full", 30, 0)               # applying a change to the contract
    con = sqlite3.connect(r.loc.warehouse)
    with con:
        con.execute("DELETE FROM trips WHERE ride_date=?", (D(3).isoformat(),))    # someone else changed the table
    con.close()
    assert r.run()["ok"] and r.plan() == ("full", 30, 0)
    assert "not as the last load left it" in r.q("SELECT reason FROM _pa_run_plans ORDER BY rowid DESC")[0][0]
    assert r.equals_full_rebuild()


def test_a_change_of_what_every_period_reads_rebuilds_in_full(rig, tmp_path):
    """A source that is not delivered by period (here: one file read by every period) changes."""
    checks = [{"id": "has_rows", "type": "row_count", "params": {"min": 1}}]
    r = rig("rides_plain", days=20, checks=checks)

    def with_register(raw):
        raw["sources"].append({"id": "docks_list", "format": "csv", "path_pattern": "${DATA_ROOT}/docks.csv",
                               "schedule": {"cadence": "static", "period": "none"}, "expected_schema": {"dock": "string", "zone": "string"}})
    (r.root / "docks.csv").write_text("dock,zone\nDK-101,north\n")
    r.edit_contract(with_register)
    (r.pipes / "rides_plain" / "pipeline.py").write_text(HEAD.format(pid="rides_plain") + '''def build(sources):
    rides = sources.read("rides")
    return rides.merge(sources.read("docks_list").rename(columns={"dock": "dock_from"}), on="dock_from", how="left")
''')
    assert r.run()["ok"], r.log
    r.arrive(D(20), ("rides",))
    assert r.run()["ok"] and r.plan()[:2] == ("periods", 1)
    (r.root / "docks.csv").write_text("dock,zone\nDK-101,south\nDK-102,south\n")
    assert r.run()["ok"] and r.plan() == ("full", 21, 0)
    assert "every period reads it" in r.q("SELECT reason FROM _pa_run_plans ORDER BY rowid DESC")[0][0]
    assert r.equals_full_rebuild()


def test_periods_found_to_depend_on_each_other_later_stop_incremental_loading(rig):
    """The history never needed the deduplication, so the test passed. Then a file repeats an old
    reference: the incremental result fails its table check, the run rebuilds in full, the proof
    fails on the new data, the table of a full rebuild is loaded and the pipeline stays on that."""
    checks = [{"id": "ride_once", "type": "unique", "params": {"columns": ["ride_ref"]}},
              {"id": "has_rows", "type": "row_count", "params": {"min": 1}}]
    r = rig("rides_once", days=30, checks=checks)
    assert _prove(r)["ok"]
    assert r.run()["ok"] and r.plan()[0] == "full"
    r.arrive(D(30), ("rides",))
    assert r.run()["ok"] and r.plan()[:2] == ("periods", 1)
    repeated = f"R{D(2):%y%m%d}-000"
    r.rewrite_rides(D(31), lambda rows: rows[0].update(ride_ref=repeated))
    assert r.run()["ok"], r.log
    assert any("rebuilding in full to rule out periods that depend on each other" in ln for ln in r.log)
    assert any("periods are NOT independent" in ln for ln in r.log)
    assert r.q("SELECT COUNT(*) FROM rides_once WHERE ride_ref=?", repeated) == [(1,)]
    assert r.q("SELECT proof FROM _pa_load_state")[0][0] != "ok" and r.equals_full_rebuild()
    r.arrive(D(32), ("rides",))
    assert r.run()["ok"] and r.plan()[0] == "together"                 # every run now builds from all files
    assert r.equals_full_rebuild()
    r.arrive(D(33), ("rides",))                                        # and the run after it too (brief T2:
    assert r.run()["ok"] and r.plan()[0] == "together"                 # a together load used to write the
    assert r.equals_full_rebuild()                                     # proof back as "ok")


def test_a_period_is_never_loaded_alone_into_a_table_loaded_with_all_files_together(rig):
    """Brief T2: a table loaded with all files together holds no record of its periods' rows. A load
    of one period after it found nothing to take out and added the period's rows a second time. Here
    the load record is the one an earlier version left (proof "ok" after the together load): the next
    run rebuilds in full, and the table stays a full rebuild's."""
    r = rig("rides_plain", days=20)
    assert r.run()["ok"]
    r.rewrite_rides(D(20), lambda rows: None)
    good = r.path("rides", D(20)).read_text()
    text = good.replace("fare_eur", "fare_eur;promo_code", 1)
    r.path("rides", D(20)).write_text("\n".join(ln + (";X1" if i else "") for i, ln in enumerate(text.splitlines())) + "\n")
    assert r.run()["ok"], r.log                                        # the proof fails: one period has a column
    r.arrive(D(21), ("rides",))
    assert r.run()["ok"] and r.plan()[0] == "together"
    con = sqlite3.connect(r.loc.warehouse)                             # as an earlier version left it
    con.execute("UPDATE _pa_load_state SET proof='ok'")
    con.commit()
    con.close()
    r.path("rides", D(20)).write_text(good)                            # the period's file as it was
    assert r.run()["ok"], r.log
    assert r.plan()[0] == "full"
    assert "holds no record of the rows" in r.q("SELECT reason FROM _pa_run_plans ORDER BY rowid DESC")[0][0]
    assert r.equals_full_rebuild()


def test_a_frame_that_does_not_fit_the_table_as_loaded_rebuilds_it(rig):
    r = rig("rides_plain", days=20)
    assert r.run()["ok"]
    r.rewrite_rides(D(20), lambda rows: None)
    text = r.path("rides", D(20)).read_text().replace("fare_eur", "fare_eur;promo_code", 1)
    r.path("rides", D(20)).write_text("\n".join(ln + (";X1" if i else "") for i, ln in enumerate(text.splitlines())) + "\n")
    assert r.run()["ok"], r.log                                        # an undeclared column appears in one period
    assert any("rebuilding in full" in ln for ln in r.log)
    assert r.q("SELECT proof FROM _pa_load_state")[0][0] != "ok"      # alone it has a column the others lack
    assert r.equals_full_rebuild()


def test_the_periods_kept_between_runs_can_be_lost_without_changing_a_result(rig):
    r = rig(days=30)
    assert r.run()["ok"]
    shutil.rmtree(r.tmp / "cache")                                     # parse cache and built periods are gone
    r.arrive(D(30))
    assert r.run()["ok"], r.log                                        # table checks rebuild the periods they need
    assert r.plan()[:2] == ("periods", 1) and r.equals_full_rebuild()
    shutil.rmtree(r.tmp / "cache")
    for s in ("rides", "dock_feed"):
        r.path(s, D(6)).unlink()                                       # ... even one whose files are gone
    r.arrive(D(31))
    assert r.run()["ok"], r.log
    assert r.plan()[:2] == ("periods", 1)
    assert r.q("SELECT COUNT(*) FROM trips WHERE ride_date=?", D(6).isoformat())[0][0] > 0


def test_run_records_say_what_was_processed_and_when_it_arrived(rig):
    r = rig(days=30)
    assert r.run()["ok"]
    r.arrive(D(30))
    assert r.run()["ok"]
    kind, reason, done, left, new, after = r.q(
        "SELECT kind, reason, periods_processed, periods_skipped, files_new, seconds_after_ready FROM _pa_run_plans "
        "ORDER BY rowid DESC LIMIT 1")[0]
    assert (kind, done, left, new) == ("periods", 1, 30, 2) and "1 period(s) with new or changed files" in reason
    assert after is not None and after >= 0
    assert r.q("SELECT period, action, rows > 0, reason FROM _pa_run_periods ORDER BY rowid DESC LIMIT 1") == [
        (D(30).isoformat(), "processed", 1, f"ledger/rides_{D(30):%Y%m%d}.csv is new")]
    files = dict(r.q("SELECT file, status FROM _pa_run_files WHERE run_id=(SELECT run_id FROM _pa_run_plans "
                     "ORDER BY rowid DESC LIMIT 1)"))
    assert len(files) == 62 and set(files.values()) == {"ok"}         # every file is listed, read or not
    assert json.loads(r.q("SELECT table_check FROM _pa_load_state")[0][0])[0] == r.q("SELECT COUNT(*) FROM trips")[0][0]
