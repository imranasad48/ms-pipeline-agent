"""Load on arrival (service.load_arrivals): when a detection pass has evaluated newly ready files,
the pipelines that consume them are run through Airflow at once, one run per pipeline per batch,
never while their load is held. Bike-share fixture, fake Airflow, no docker."""
from __future__ import annotations

import os

import sqlite3
import sys

import pytest

from pipeline_agent.runtime import holds as H
from tests.bikeshare.world import TEST_DAY, D
from tests.lifecycle.test_bikeshare_lifecycle import Sys


@pytest.fixture
def system(tmp_path):
    for m in ("trips", "trips.pipeline"):
        sys.modules.pop(m, None)
    s = Sys(tmp_path, on_arrival=True)
    yield s
    s.stop()
    for m in ("trips", "trips.pipeline"):
        sys.modules.pop(m, None)


def _triggers(s) -> list:
    return [c for c in s.af.calls if c[0] == "trigger"]


def _rows(s, day=None) -> int:
    con = sqlite3.connect(s.ws.warehouse)
    try:
        if day is None:
            return con.execute("SELECT COUNT(*) FROM trips").fetchone()[0]
        return con.execute("SELECT COUNT(*) FROM trips WHERE ride_date=?", (day.isoformat(),)).fetchone()[0]
    finally:
        con.close()


def test_files_arriving_together_start_one_run_of_the_pipeline_that_reads_them(system):
    s = system
    s.detect()                                              # the first evaluation: nothing was ever loaded
    [(_, pid, run_id)] = _triggers(s)                       # every file is new, still ONE run of the pipeline
    assert pid == "trips" and run_id.startswith("arrival__") and _rows(s) > 0
    [rec] = [r for r in s.svc.loads if r["run_id"]]
    assert rec["sources"] == ["dock_feed", "rides"] and rec["accepted_at"] >= rec["requested_at"]
    s.detect()
    assert len(_triggers(s)) == 1                           # nothing new was evaluated: nothing is started

    day = TEST_DAY                                          # two files of two sources change in one batch
    rows = s.world.ride_rows(day)
    s.world.write_rides(day, rows[:-3])
    docks = s.world.dock_records(day)
    s.world.write_docks(day, docks[:-1])
    before = _rows(s, day)
    s.detect()
    assert len(_triggers(s)) == 2 and _rows(s, day) == before - 3
    assert s.svc.loads[-1]["sources"] == ["dock_feed", "rides"]
    assert s.svc.status()["detection"]["loads_started"][-1]["pipeline_id"] == "trips"
    assert (s.ws.state / "internal" / "loads.json").is_file()


def test_a_pipeline_already_loaded_from_these_files_is_not_run_again(system):
    s = system
    s.af.trigger("trips", "scheduled")                      # its own schedule loaded the table first
    n = len(_triggers(s))
    s.detect()                                              # the first evaluation of the very same files
    assert len(_triggers(s)) == n and s.svc.loads == []


def test_no_run_is_started_while_the_load_is_held(system):
    s = system
    s.detect()
    n, before = len(_triggers(s)), _rows(s)
    docks = s.world.path("dock_feed", TEST_DAY)
    whole = docks.read_bytes()
    docks.write_bytes(whole[:len(whole) // 2])              # a file cut off: its incident holds the load of trips
    rows = s.world.ride_rows(TEST_DAY)
    s.world.write_rides(TEST_DAY, rows[:-2])                # ... while a good file arrives in the same batch
    out = s.detect()
    assert out["raised"] >= 1 and H.read(s.svc.life.holds_path).get("trips")
    assert len(_triggers(s)) == n and _rows(s) == before    # the circuit breaker: no run, the table as it was
    assert s.svc.loads[-1]["run_id"] is None and s.svc.loads[-1]["skipped"].startswith("held:")
    docks.write_bytes(whole)                                # the file completes: the hold goes, the load starts
    s.detect()
    assert not H.read(s.svc.life.holds_path).get("trips")
    assert len(_triggers(s)) == n + 1 and _rows(s) == before - 2


def test_no_run_is_started_for_a_disabled_pipeline_a_queued_run_or_when_switched_off(system, tmp_path):
    s = system
    s.detect()
    n = len(_triggers(s))
    day = D(40)

    def change():
        rows = s.world.ride_rows(day)
        s.world.write_rides(day, rows[:len(rows) - 1 - change.n])
        change.n += 1
    change.n = 0
    s.af.active["trips"] = [{"run_id": "scheduled__x", "state": "queued"}]
    change()
    s.detect()
    assert len(_triggers(s)) == n and s.svc.loads[-1]["skipped"] == "a queued run will read these files"
    s.af.active["trips"] = [{"run_id": "scheduled__x", "state": "running"}]    # it listed its files already
    change()
    s.detect()
    assert len(_triggers(s)) == n + 1                       # the new file needs a run of its own
    # a run this service starts that is still executing (here: started, not yet finished) when the
    # same file is evaluated again, delivered once more with the same content: no second run
    real = s.af.trigger
    s.af.trigger = lambda pid, run_id, *a, **k: s.af.calls.append(("trigger", pid, run_id))
    s.af.active.clear()
    change()
    s.detect()
    mine = s.svc.loads[-1]["run_id"]
    assert len(_triggers(s)) == n + 2 and mine and s.svc.loads[-1]["files"]["rides"]
    s.af.active["trips"] = [{"run_id": mine, "state": "running"}]
    p = s.world.path("rides", day)
    st = p.stat()
    os.utime(p, ns=(st.st_atime_ns, st.st_mtime_ns + 5_000_000_000))
    s.detect()
    assert len(_triggers(s)) == n + 2
    assert s.svc.loads[-1]["skipped"] == f"run {mine} is already executing for these files"
    change()                                                # other content: that run cannot have read it
    s.detect()
    assert len(_triggers(s)) == n + 3 and s.svc.loads[-1]["run_id"] not in (None, mine)
    s.af.trigger = real
    n += 2
    s.af.active.clear()
    s.af.paused["trips"] = True
    change()
    s.detect()
    assert len(_triggers(s)) == n + 1 and s.svc.loads[-1]["skipped"] == "not enabled in Airflow"
    s.af.paused["trips"] = False
    s.ws.cfg.setdefault("loads", {})["on_arrival"] = False
    change()
    assert s.detect() is not None and len(_triggers(s)) == n + 1


@pytest.mark.parametrize("restarted", [False, True], ids=["", "the service restarted in between"])
def test_a_delivery_that_failed_to_load_and_was_then_corrected_is_loaded_again(system, restarted):
    """A faulty file arrives and its load fails; the file is put back as it was. The table already
    holds that content, yet the pipeline's latest run is the failed one: it is run again, so the
    failed load does not stay on record as the pipeline's state."""
    s = system
    s.detect()
    day = TEST_DAY
    good = s.world.path("rides", day).read_bytes()
    stat = s.world.path("rides", day).stat()
    rows_before = _rows(s)
    s.world.path("rides", day).write_text(good.decode().replace("fare_eur", "fare", 1))
    s.detect()
    assert len(_triggers(s)) == 2 and s.af.runs[_triggers(s)[-1][2]]["state"] == "failed" and _rows(s) == rows_before
    s.world.path("rides", day).write_bytes(good)            # corrected: byte for byte what the table was loaded from
    os.utime(s.world.path("rides", day), ns=(stat.st_atime_ns, stat.st_mtime_ns))
    if restarted:                                           # brief X6: corrected while no service ran
        s.stop()
        s.start()
    s.detect()
    assert len(_triggers(s)) == 3 and s.af.runs[_triggers(s)[-1][2]]["state"] == "success" and _rows(s) == rows_before
    s.detect()
    assert len(_triggers(s)) == 3                           # and only once
