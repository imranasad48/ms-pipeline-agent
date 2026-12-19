"""A file is read when it is ready, not when it appears: the one readiness rule
(pipeline_agent/readiness.py) in detection, in the runtime and in the service's watcher."""
from __future__ import annotations

import datetime as dt
import hashlib
import json
import os
import sqlite3
import sys
import time

import pytest
import yaml

from pipeline_agent import clock as CK
from pipeline_agent import readiness as R
from pipeline_agent.contracts.schema import validate_contract
from pipeline_agent.detection import config as C
from pipeline_agent.detection import watch
from pipeline_agent.detection.manifest import load_manifests, sources_by_id
from pipeline_agent.runtime import holds as H
from tests.bikeshare.world import TEST_DAY
from tests.lifecycle.test_bikeshare_lifecycle import Sys

NEXT = TEST_DAY + dt.timedelta(days=1)
# the rides file of TEST_DAY is due at 03:00 the next day and tolerated until 05:00
WAITING = dt.datetime.combine(NEXT, dt.time(3, 30))
PAST = dt.datetime.combine(NEXT, dt.time(5, 30))


@pytest.fixture
def system(tmp_path):
    for m in ("trips", "trips.pipeline"):
        sys.modules.pop(m, None)
    s = Sys(tmp_path)
    CK.set_time(s.ws.root, WAITING)
    registry = s.world.root / "ref" / "registry.sqlite"         # built with the world just now: long settled here
    os.utime(registry, (time.time() - 86400 * 30,) * 2)
    yield s
    s.stop()
    for m in ("trips", "trips.pipeline"):
        sys.modules.pop(m, None)


def specs_of(s) -> dict:
    return sources_by_id(load_manifests(s.ws.contracts, C.load_config(workspace=s.ws)))


def gate_of(s, clock=WAITING, wall=None, settle=None) -> R.Gate:
    g = R.Gate.for_workspace(s.ws, clock_now=clock, seen=None)
    g.wall = time.time() if wall is None else wall
    if settle is not None:
        g.settle_default = settle
    return g


def state(s, source, path, **kw):
    spec = specs_of(s)[source]
    rel = str(path.relative_to(s.world.root))
    per = next((per for r, per in R.source_files(spec, s.world.root) if r == rel), None)
    return gate_of(s, **kw).assess(spec, rel, R.available_at(spec, rel, per, s.world.root))


def declare(s, contract, source, ready) -> None:
    p = s.ws.contracts / contract
    raw = yaml.safe_load(p.read_text())
    next(x for x in raw["sources"] if x["id"] == source)["ready"] = ready
    assert validate_contract(raw) == []
    p.write_text(yaml.safe_dump(raw, sort_keys=False))


def rides_incidents(s, status="open") -> list:
    return [i for i in s.store.incidents("source_id=? AND period=?", ("rides", TEST_DAY.isoformat()))
            if (i["status"] != "resolved") == (status == "open")]


# ------------------------------------------------------------------ the rule, per format
@pytest.mark.parametrize("source, cut", [
    ("rides", lambda b: b[:len(b) // 2]),                       # delimited text: the final record is cut
    ("telemetry", lambda b: b[:len(b) // 2]),                   # line-delimited JSON: the last line does not parse
    ("dock_feed", lambda b: b[:len(b) // 2]),                   # a JSON document that does not parse
    ("repairs", lambda b: b[:len(b) // 2]),                     # a spreadsheet whose archive does not open
])
def test_a_half_written_file_is_not_ready_and_the_completed_file_is(system, source, cut):
    s = system
    path = s.world.path(source, TEST_DAY)
    whole = path.read_bytes()
    early = dt.datetime.combine(TEST_DAY, dt.time(1))           # before any source's tolerance has passed
    path.write_bytes(cut(whole))
    r = state(s, source, path, clock=early, settle=0)
    assert (r.state, r.settled) == (R.ARRIVING, True) and r.reason.startswith("not complete yet")
    path.write_bytes(whole)
    assert state(s, source, path, clock=early, settle=0).ready


def test_a_json_document_must_hold_its_declared_record_count(system):
    s = system
    early = dt.datetime.combine(TEST_DAY, dt.time(1))
    path = s.world.path("dock_feed", TEST_DAY)
    s.world.write_docks(TEST_DAY, count=999)
    r = state(s, "dock_feed", path, clock=early)
    assert r.state == R.ARRIVING and "declared record count 999" in r.reason
    s.world.write_docks(TEST_DAY)
    assert state(s, "dock_feed", path, clock=early).ready


def test_a_database_file_with_a_write_in_progress_is_not_ready(system):
    s = system
    path = s.world.root / "ref" / "registry.sqlite"
    now = time.time()
    os.utime(path, (now - 5, now - 5))                          # changed 5 s ago: inside its tolerance
    assert state(s, "fleet_register", path, settle=1).ready
    con = sqlite3.connect(path)
    con.execute("BEGIN IMMEDIATE")
    con.execute("UPDATE bikes SET rowid = rowid")               # an open write: the rollback journal is in use
    os.utime(path, (now - 5, now - 5))
    r = state(s, "fleet_register", path, settle=1)
    assert r.state == R.ARRIVING and "write is in progress" in r.reason
    con.commit()
    con.close()
    os.utime(path, (now - 5, now - 5))
    assert state(s, "fleet_register", path, settle=1).ready


# ------------------------------------------------------------------ the settle time
def test_a_file_that_keeps_changing_is_never_ready_and_is_once_it_stops(system):
    s = system
    path = s.rides()
    t0 = time.time() - 1000
    for step in range(6):                                       # rewritten every 4 s, settle time 10 s
        os.utime(path, (t0 + 4 * step, t0 + 4 * step))
        r = state(s, "rides", path, wall=t0 + 4 * step + 3, settle=10)
        assert r.state == R.ARRIVING and not r.settled and "still changing" in r.reason
    last = t0 + 20
    assert state(s, "rides", path, wall=last + 9.9, settle=10).state == R.ARRIVING
    r = state(s, "rides", path, wall=last + 10, settle=10)
    assert r.ready and r.ready_at == last + 10
    declare(s, "trips.yaml", "rides", {"settle_seconds": 60})   # the source's own settle time
    assert state(s, "rides", path, wall=last + 30).state == R.ARRIVING
    assert state(s, "rides", path, wall=last + 60).ready


def test_a_file_being_written_after_its_tolerance_is_arriving_not_incomplete(system):
    """A delivery that begins when its period is already overdue (a late file, a file put back) has
    not had its settle time yet: that is not an incident."""
    s = system
    path = s.rides()
    now = time.time()
    os.utime(path, (now - 2, now - 2))                          # written 2 s ago, long after its tolerance
    r = state(s, "rides", path, clock=PAST, wall=now, settle=10)
    assert r.state == R.ARRIVING and "still changing" in r.reason
    assert state(s, "rides", path, clock=PAST, wall=now + 8, settle=10).ready
    # with a watcher: incomplete only once this delivery has gone on changing for longer than the tolerance
    spec = specs_of(s)["rides"]
    rel = str(path.relative_to(s.world.root))
    per = next(per for r_, per in R.source_files(spec, s.world.root) if r_ == rel)
    st = path.stat()
    tol_s = 2 * 3600

    def with_watcher(began):
        g = R.Gate.for_workspace(s.ws, clock_now=PAST, seen={rel: {
            "size": st.st_size, "mtime_ns": st.st_mtime_ns, "changed_at": now - 2, "value": None,
            "unsettled_since": began}})
        g.wall, g.settle_default = now, 10
        return g.assess(spec, rel, R.available_at(spec, rel, per, s.world.root)).state
    assert g_tol(s, spec) * 3600 == tol_s
    assert with_watcher(now - 60) == R.ARRIVING and with_watcher(now - tol_s + 5) == R.ARRIVING
    assert with_watcher(now - tol_s - 5) == R.INCOMPLETE


def g_tol(s, spec) -> float:
    return R.Gate.for_workspace(s.ws, seen=None).tolerance_hours(spec)


def test_the_watcher_notes_when_a_delivery_began_and_forgets_it_once_the_file_settles(system):
    s = system
    s.ws.cfg["detection"] = {"settle_seconds": 10}
    clock = [time.time()]
    w = R.Watcher(s.ws, quiet_s=0, max_wait_s=100, now=lambda: clock[0])
    assert w.poll() == []
    path = s.rides()
    rel = str(path.relative_to(s.world.root))
    body = path.read_bytes()
    began = None
    for k in range(4):                                          # rewritten every 6 s: never settles
        clock[0] += 6
        path.write_bytes(body + b"\n" * (k + 1))
        os.utime(path, (clock[0], clock[0]))
        assert w.poll() == [] and rel in w.arriving
        began = began or clock[0]
        assert w.seen[rel]["unsettled_since"] == began == R.load_seen(s.ws.state)[rel]["unsettled_since"]
    clock[0] += 1
    path.write_bytes(body)
    os.utime(path, (clock[0], clock[0]))                        # the last write; then it is left alone
    clock[0] += 11
    assert w.poll() == [rel] and w.seen[rel]["unsettled_since"] is None


def test_a_missing_file_put_back_is_one_feed_entry_about_the_missing_file(system):
    """What the person was shown was a missing file; while the file put back is being written
    nothing else is raised, and the feed says the file arrived."""
    from pipeline_agent import feed as F
    s = system
    s.detect()
    s.ws.cfg["detection"] = {"settle_seconds": 10}
    whole = s.rides().read_bytes()
    s.rides().unlink()
    CK.set_time(s.ws.root, PAST)
    assert s.detect()["raised"] == 1
    [inc] = rides_incidents(s)
    assert inc["check_id"] == "freshness.missing_file" and "trips" in H.read(H.path(s.ws.state))
    s.rides().write_bytes(whole)                                # put back this instant: inside its settle time
    out = s.detect()
    assert out["raised"] == 0 and rides_incidents(s) == [] and H.read(H.path(s.ws.state)) == {}
    old = time.time() - 60
    os.utime(s.rides(), (old, old))                             # settled
    assert s.detect()["raised"] == 0
    assert [i["check_id"] for i in s.store.incidents("source_id=? AND period=?", ("rides", TEST_DAY.isoformat()))] \
        == ["freshness.missing_file"]
    [entry] = [x for x in F.entries(s.ws.incidents_db, s.ws.warehouse) if x["source_id"] == "rides"
               and x["period"] == TEST_DAY.isoformat()]
    assert entry["title"] == "A file did not arrive" and entry["kind"] == "went away by itself"
    assert entry["why"].startswith("The file arrived after all.")


def test_the_watcher_notices_a_change_of_content_that_leaves_size_and_time_alone(system):
    s = system
    clock = [time.time()]
    w = R.Watcher(s.ws, quiet_s=0, max_wait_s=100, now=lambda: clock[0])
    s.ws.cfg["detection"] = {"settle_seconds": 10}
    assert w.poll() == [] and w.arriving == {}                  # the first look only takes stock
    path = s.rides()
    rel = str(path.relative_to(s.world.root))
    body = path.read_bytes()
    stamp = path.stat().st_mtime
    for k in range(5):                                          # same size, same time, different bytes
        path.write_bytes(body.replace(b"B01", b"B0%d" % (k + 2)))
        os.utime(path, (stamp, stamp)) if k else None
        clock[0] += 6
        assert w.poll() == [] and rel in w.arriving
    seen = R.load_seen(s.ws.state)
    assert rel in seen and seen[rel]["changed_at"] == clock[0]  # published for detection and the runtime
    clock[0] += 6
    assert w.poll() == [] and rel in w.arriving                 # 6 s of quiet: not settled
    clock[0] += 6
    assert w.poll() == [rel] and w.arriving == {}               # 12 s of quiet: ready, once
    clock[0] += 6
    assert w.poll() == []


# ------------------------------------------------------------------ completion signals
def test_a_marker_file_decides_even_before_the_data_has_stopped_changing(system):
    s = system
    declare(s, "trips.yaml", "rides", {"signal": "marker", "marker": "{file}.done"})
    path = s.rides()
    now = time.time()
    os.utime(path, (now, now))                                  # written this instant
    r = state(s, "rides", path, settle=3600)
    assert r.state == R.ARRIVING and r.reason == f"waiting for its marker file {path.name}.done"
    assert state(s, "rides", path, clock=PAST, settle=3600).state == R.INCOMPLETE
    (path.parent / (path.name + ".done")).write_text("")
    assert state(s, "rides", path, settle=3600).ready           # the signal decides, not the settle time
    path.write_bytes(path.read_bytes()[:-40])                   # but the file must still be whole
    assert state(s, "rides", path, settle=3600).state == R.ARRIVING


def test_a_checksum_file_must_match_and_a_stated_record_count_must_be_met(system):
    s = system
    declare(s, "trips.yaml", "rides", {"signal": "checksum"})
    path = s.rides()
    side = path.parent / (path.name + ".sha256")
    assert "waiting for its checksum file" in state(s, "rides", path).reason
    side.write_text(hashlib.sha256(path.read_bytes()[:-10]).hexdigest() + "  " + path.name + "\n")
    assert "does not match the checksum" in state(s, "rides", path).reason
    side.write_text(hashlib.sha256(path.read_bytes()).hexdigest() + "\n")
    assert state(s, "rides", path).ready
    side.write_text(hashlib.md5(path.read_bytes()).hexdigest())  # the digest's length names its kind
    assert state(s, "rides", path).ready

    declare(s, "trips.yaml", "dock_feed", {"signal": "record_count"})
    docks = s.world.path("dock_feed", TEST_DAY)
    early = dt.datetime.combine(TEST_DAY, dt.time(1))
    s.world.write_docks(TEST_DAY, count=len(s.world.dock_records(TEST_DAY)) + 5)
    now = time.time()
    os.utime(docks, (now, now))
    r = state(s, "dock_feed", docks, clock=early, settle=3600)
    assert r.state == R.ARRIVING and "states" in r.reason and "holds" in r.reason
    s.world.write_docks(TEST_DAY)
    os.utime(docks, (now, now))
    assert state(s, "dock_feed", docks, clock=early, settle=3600).ready


def test_the_contract_validator_knows_the_ready_block(system):
    raw = yaml.safe_load((system.ws.contracts / "trips.yaml").read_text())
    src = next(x for x in raw["sources"] if x["id"] == "rides")

    def errors(ready):
        src["ready"] = ready
        return " | ".join(validate_contract(raw))
    assert errors({"settle_seconds": 30}) == "" and errors({"signal": "marker"}) == ""
    assert "settle_seconds" in errors({"settle_seconds": -1})
    assert "must be one of marker, checksum, record_count" in errors({"signal": "flag"})
    assert "declare one of them" in errors({"signal": "marker", "settle_seconds": 5})
    assert "only with signal: marker" in errors({"signal": "checksum", "marker": "{file}.ok"})
    assert "must be a file name beside the data file" in errors({"signal": "marker", "marker": "../{file}.ok"})
    assert "must be a file name beside the data file" in errors({"signal": "marker", "marker": "done"})
    assert "record_count needs format: json" in errors({"signal": "record_count"})
    assert "is for a table source" in errors({"change": {"kind": "row_count"}})
    assert "unknown" in errors({"when": "now"}) or "ready" in errors({"when": "now"})
    fleet = yaml.safe_load((system.ws.contracts / "fleet.yaml").read_text())
    table = next(x for x in fleet["sources"] if x["id"] == "fleet_register")
    table["ready"] = {"change": {"kind": "last_value", "column": "no_such_column"}}
    assert "is not in expected_schema" in " ".join(validate_contract(fleet))
    table["ready"] = {"change": {"kind": "row_count"}}
    assert validate_contract(fleet) == []


def test_a_table_source_is_watched_through_its_declared_change_signal(system):
    s = system
    declare(s, "fleet.yaml", "fleet_register", {"change": {"kind": "row_count"}})
    s.ws.cfg["detection"] = {"settle_seconds": 10}
    clock = [time.time()]
    w = R.Watcher(s.ws, quiet_s=0, max_wait_s=100, now=lambda: clock[0])
    path = s.world.root / "ref" / "registry.sqlite"
    rel = "ref/registry.sqlite"
    assert w.poll() == []
    con = sqlite3.connect(path)
    con.execute("UPDATE bikes SET rowid = rowid")               # the file changes, the row count does not
    con.commit()
    clock[0] += 2
    assert w.poll() == [] and rel not in w.arriving             # not a change of this source
    cols = [r[1] for r in con.execute("PRAGMA table_info(bikes)")]
    con.execute(f"INSERT INTO bikes SELECT {', '.join(cols)} FROM bikes LIMIT 1")
    con.commit()
    con.close()
    clock[0] += 2
    assert w.poll() == [] and rel in w.arriving                 # one more row: changed, settling
    clock[0] += 11
    assert w.poll() == [rel]


# ------------------------------------------------------------------ arriving is a state, not a problem
def test_arriving_raises_nothing_then_incomplete_holds_the_load_and_resolves_by_itself(system):
    s = system
    s.detect()                                                  # the history's own findings
    whole = s.rides().read_bytes()
    s.rides().write_bytes(whole[:len(whole) // 2])              # half a file, inside its tolerance
    out = s.detect()
    assert out["raised"] == 0 and rides_incidents(s) == [] and H.read(H.path(s.ws.state)) == {}
    from pipeline_agent.dashboard.data import Paths
    from pipeline_agent.dashboard import health_data as HD
    from pipeline_agent.dashboard.pages import route
    HD.clear_cache()
    page = route(Paths.from_workspace(s.ws), "/health/ingestion", {"source": ["rides"]})[1]
    assert "not complete yet" in page and "c-arriving" in page  # visible as arriving on the ingestion page
    # a run now reads every ready file, leaves this one out and says so
    s.af.trigger("trips", "while_arriving")
    con = sqlite3.connect(s.ws.warehouse)
    run_id = con.execute("SELECT run_id FROM _pa_runs ORDER BY started_at DESC LIMIT 1").fetchone()[0]
    left = con.execute("SELECT file, status, rows FROM _pa_run_files WHERE run_id=? AND status NOT IN ('ok','empty')",
                       (run_id,)).fetchall()
    loaded = con.execute("SELECT COUNT(*) FROM trips WHERE started_at LIKE ?", (TEST_DAY.isoformat() + "%",)).fetchone()[0]
    status = con.execute("SELECT status FROM _pa_runs ORDER BY started_at DESC LIMIT 1").fetchone()[0]
    con.close()
    assert left == [(str(s.rides().relative_to(s.world.root)), "arriving", 0)] and loaded == 0 and status == "succeeded"
    # its tolerance passes on the workspace clock: one incident says the file is incomplete; the load is held
    CK.set_time(s.ws.root, PAST)
    out = s.detect()
    [inc] = rides_incidents(s)
    assert out["raised"] == 1 and inc["check_id"] == "freshness.truncated_file"
    assert "trips" in H.read(H.path(s.ws.state))
    assert s.detect()["raised"] == 0
    # the file completes: the incident resolves by itself and the load is released
    s.world.write_rides(TEST_DAY)
    out = s.detect()
    assert out["resolved"] == 1 and rides_incidents(s) == [] and H.read(H.path(s.ws.state)) == {}


def test_a_file_whose_completion_signal_never_comes_is_incomplete_past_its_tolerance(system):
    s = system
    declare(s, "trips.yaml", "rides", {"signal": "marker"})
    for p in s.rides().parent.glob("rides_*.csv"):
        if p != s.rides():
            (p.parent / (p.name + ".done")).write_text("")
    s.detect()
    assert rides_incidents(s) == []                             # complete data, no marker: arriving, nothing raised
    CK.set_time(s.ws.root, PAST)
    out = s.detect()
    [inc] = rides_incidents(s)
    assert out["raised"] == 1 and inc["check_id"] == "freshness.incomplete_file"
    assert "waiting for its marker file" in json.dumps(inc) and "trips" in H.read(H.path(s.ws.state))
    (s.rides().parent / (s.rides().name + ".done")).write_text("")
    out = s.detect()
    assert out["resolved"] == 1 and rides_incidents(s) == [] and H.read(H.path(s.ws.state)) == {}


def test_a_ready_file_that_changes_again_goes_back_to_arriving(system):
    s = system
    path = s.rides()
    now = time.time()
    os.utime(path, (now - 60, now - 60))
    assert state(s, "rides", path, settle=10).ready
    path.write_bytes(path.read_bytes() + b"")                   # touched again just now
    os.utime(path, (now, now))
    assert state(s, "rides", path, settle=10).state == R.ARRIVING


# ------------------------------------------------------------------ negatives
def test_complete_unchanged_files_are_never_arriving_and_a_real_problem_is_still_raised(system):
    s = system
    assert R.assess_all(specs_of(s), gate_of(s, settle=10)) == {}          # the whole history, default settle time
    first = s.detect()
    assert first["raised"] == first["backlog"]                             # whatever the history holds is found as before
    # a structurally complete file with a renamed column, inside its tolerance: ready, and judged
    rows = s.world.ride_rows(TEST_DAY)
    s.world.write_rides(TEST_DAY, rows, header=["ride_ref", "bike_ref", "dock_from", "dock_to", "started_at",
                                                 "minutes", "fare"])
    assert state(s, "rides", s.rides()).ready
    out = s.detect()
    assert out["raised"] >= 1 and any(i["check_id"].startswith("schema.") for i in rides_incidents(s))


# ------------------------------------------------------------------ trigger on readiness
def test_files_that_become_ready_together_start_one_detection_run_with_its_latency(system, monkeypatch):
    s = system
    s.detect()
    s.ws.cfg["detection"] = {"settle_seconds": 5}
    clock = [time.time()]
    monkeypatch.setattr(R, "time", type("T", (), {"time": staticmethod(lambda: clock[0])}))   # one clock for all
    s.svc.watcher = R.Watcher(s.ws, quiet_s=3, max_wait_s=30)
    runs = []

    def airflow_runs_the_pass(run_id):
        runs.append(run_id)
        watch.run_and_report(s.ws, log=lambda *_: None, client=s.client, run_id=run_id)
    s.af.on_detection = airflow_runs_the_pass
    assert s.svc.watch_files() is None                          # the first look takes stock: nothing to run
    names = []
    for source, when in (("rides", 0), ("dock_feed", 1), ("telemetry", 2)):   # three files, a second apart
        p = s.world.path(source, TEST_DAY)
        p.write_bytes(p.read_bytes())
        clock[0] += 1
        os.utime(p, (clock[0], clock[0]))
        names.append(str(p.relative_to(s.world.root)))
        assert s.svc.watch_files() is None and len(s.svc.watcher.arriving) == when + 1
    for _ in range(3):                                          # settling: 2, 4, 6 s after the last write
        clock[0] += 2
        got = s.svc.watch_files()
    assert got is None and runs == [] and s.svc.watcher.arriving == {}       # ready, waiting for the quiet time
    clock[0] += 3
    rec = s.svc.watch_files()
    assert runs == [rec["run_id"]] and sorted(rec["files"]) == sorted(names)  # one run for the three files
    assert [c for c in s.af.calls if c[0] == "trigger_detection"] == [("trigger_detection", rec["run_id"])]
    for _ in range(5):
        clock[0] += 2
        assert s.svc.watch_files() is None                      # nothing new: no further run
    from pipeline_agent.service import latency
    sec = latency(rec)["seconds"]
    assert rec["accepted_at"] and rec["plan_at"] and rec["report_at"] and rec["summary"]["raised"] == 0
    assert all(sec[k] is not None for k in ("watching", "triggering", "airflow_scheduling", "pass", "ready_to_recorded"))
    saved = json.loads((s.ws.state / "internal" / "triggers.json").read_text())["triggers"]
    assert saved[-1]["run_id"] == rec["run_id"] and saved[-1]["seconds"]["pass"] is not None
    assert s.svc.status()["detection"]["triggered_runs"][-1]["run_id"] == rec["run_id"]


def test_a_batch_is_released_at_the_maximum_wait_even_while_another_file_is_still_arriving(system):
    s = system
    s.ws.cfg["detection"] = {"settle_seconds": 5}
    clock = [time.time()]
    w = R.Watcher(s.ws, quiet_s=3, max_wait_s=20, now=lambda: clock[0])
    assert w.poll() == []
    rides, docks = s.rides(), s.world.path("dock_feed", TEST_DAY)
    rides.write_bytes(rides.read_bytes())
    os.utime(rides, (clock[0], clock[0]))
    released = None
    for step in range(20):                                      # the dock feed is rewritten every 2 s throughout
        clock[0] += 2
        docks.write_bytes(docks.read_bytes())
        os.utime(docks, (clock[0], clock[0]))
        got = w.poll()
        if got:
            released = (step, got)
            break
    assert released is not None and released[1] == [str(rides.relative_to(s.world.root))]
    waited = 2 * (released[0] + 1)
    assert 20 <= waited - 6 <= 24                               # ready after 6 s, released 20 s (the maximum wait) later


def test_the_trigger_can_be_switched_off_and_a_failed_request_leaves_it_to_the_timed_pass(system):
    s = system
    clock = [time.time()]
    s.svc.watcher = R.Watcher(s.ws, quiet_s=0, max_wait_s=5, now=lambda: clock[0])
    s.svc.watch_files()

    def change():
        p = s.rides()
        p.write_bytes(p.read_bytes())
        clock[0] += 1
        os.utime(p, (clock[0], clock[0]))
        clock[0] += 1
    s.af.on_detection = lambda run_id: (_ for _ in ()).throw(RuntimeError("airflow is down"))
    change()
    rec = s.svc.watch_files()
    assert rec["error"].startswith("RuntimeError: airflow is down") and rec["accepted_at"] is None
    s.svc.trigger_on_ready = False
    change()
    assert s.svc.watch_files() is None


def test_a_source_has_the_same_fingerprint_in_every_process():
    """The unit signatures of the ledger contain it: if it differed between processes, every restart
    of Airflow or the service would evaluate every source period again."""
    import subprocess
    from tests.lifecycle.test_bikeshare_lifecycle import FIX
    code = ("import sys, yaml; from pipeline_agent.detection.manifest import compile_source; "
            "raw = yaml.safe_load(open(sys.argv[1])); "
            "print([compile_source(s).fingerprint for s in raw['sources']])")
    seen = set()
    for seed in ("0", "1", "7", "4242"):
        out = subprocess.run([sys.executable, "-c", code, str(FIX / "trips.yaml")], capture_output=True, text=True,
                             env={**os.environ, "PYTHONHASHSEED": seed, "PYTHONPATH": str(FIX.parents[3])},
                             check=True).stdout
        seen.add(out)
    assert len(seen) == 1


def test_the_due_time_used_for_readiness_is_the_schedule_s(system):
    """readiness.available_at computes a file's due time without listing the day: it must agree
    with the calendar (detection/schedule.py) for every file of every source."""
    from pipeline_agent.detection.schedule import due_date, expected_files
    s = system
    checked = 0
    for spec in specs_of(s).values():
        for rel, per in R.source_files(spec, s.world.root):
            day = due_date(spec, per) if per is not None else None
            slots = {x.rel.split("#", 1)[0]: x.available_at
                     for x in (expected_files(spec, day, s.world.root) if day else [])}
            assert R.available_at(spec, rel, per, s.world.root) == slots.get(rel), rel
            checked += 1
    assert checked > 150


def test_a_removed_file_starts_a_detection_run_like_a_changed_one(system, monkeypatch):
    s = system
    s.detect()
    clock = [time.time()]
    monkeypatch.setattr(R, "time", type("T", (), {"time": staticmethod(lambda: clock[0])}))
    s.svc.watcher = R.Watcher(s.ws, quiet_s=3, max_wait_s=30)
    assert s.svc.watch_files() is None                          # the first look takes stock
    gone = s.world.path("dock_feed", TEST_DAY)
    rel = str(gone.relative_to(s.world.root))
    gone.unlink()
    clock[0] += 1
    assert s.svc.watch_files() is None                          # noticed; waiting for the quiet time
    clock[0] += 4
    rec = s.svc.watch_files()
    assert rec["files"] == [rel] and rec["removed"] == [rel]
    assert [c for c in s.af.calls if c[0] == "trigger_detection"] == [("trigger_detection", rec["run_id"])]
    clock[0] += 10
    assert s.svc.watch_files() is None                          # once


def test_the_same_content_delivered_again_at_another_time_is_evaluated_again(system):
    s = system
    CK.set_time(s.ws.root, PAST)
    def evaluated():
        return watch.run_and_report(s.ws, log=lambda *_: None, client=s.client)["stats"]["evaluated"]
    evaluated()
    assert evaluated() == 0                                     # nothing changed: nothing evaluated
    p = s.world.path("rides", TEST_DAY)
    st = p.stat()
    os.utime(p, ns=(st.st_atime_ns, st.st_mtime_ns + 60 * 10**9))            # same bytes, arrived a minute later
    assert evaluated() >= 1
    assert evaluated() == 0


def test_files_of_a_source_whose_contract_appears_later_are_dated_by_their_own_time(system):
    """Brief X3, stage 5 (B): a table built during setup gets its contract after the watcher started.
    Its files have been there all along; they are not "still changing" because the watcher first
    looked at them just now. Seen fresh, they would make the first test-area load read nothing."""
    s = system
    s.ws.cfg["detection"] = {"settle_seconds": 10}
    fleet = s.ws.contracts / "fleet.yaml"
    held = fleet.read_text()
    fleet.unlink()
    clock = [time.time()]
    w = R.Watcher(s.ws, quiet_s=0, max_wait_s=100, now=lambda: clock[0])
    w.poll()                                                    # takes stock without the fleet sources
    pings = [rel for rel in w.seen if "pings" in rel]
    assert pings == []
    old = clock[0] - 3600                                       # delivered an hour ago, not touched since
    for p in s.world.root.rglob("*.jsonl"):
        os.utime(p, (old, old))
    clock[0] += 2
    fleet.write_text(held)                                      # the contract appears (setup built it)
    w.poll()
    pings = [rel for rel in w.seen if rel.endswith(".jsonl")]
    assert pings
    seen = R.load_seen(s.ws.state) or {}
    for rel in pings:
        assert w.seen[rel]["changed_at"] == pytest.approx(old) and not w.seen[rel].get("unsettled_since")
        assert rel not in w.arriving
        assert seen.get(rel, {}).get("changed_at", old) == pytest.approx(old)   # what a load reads: settled
    spec = specs_of(s)["telemetry"]
    g = R.Gate.for_workspace(s.ws, clock_now=WAITING)
    g.wall = clock[0]
    assert all(g.assess(spec, rel).settled for rel in pings)
    # a file that really changes after that is still seen changing
    p = s.world.root / pings[0]
    p.write_bytes(p.read_bytes() + b"\n")
    os.utime(p, (clock[0], clock[0]))
    clock[0] += 1
    w.poll()
    assert pings[0] in w.arriving and w.seen[pings[0]]["changed_at"] == pytest.approx(clock[0] - 1, abs=1.5)
