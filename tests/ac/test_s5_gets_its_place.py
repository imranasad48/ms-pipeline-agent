"""A file that lay without a place and gets it by an approved change was not delivered at that moment: the load after the
approval reads it. And a load that is still running says nothing yet about its table (brief AC, stages 1 and 5).
Invented data."""
from __future__ import annotations

import json

import yaml

from pipeline_agent import readiness as R
from pipeline_agent.healing import proposals as PR
from tests.ac.test_s5_source import NEW_NAME, other_name
from tests.lifecycle.test_new_column import system      # noqa: F401  (fixture)


def _renamed(s) -> None:
    f = s.ws.contracts / "trips.yaml"
    doc = yaml.safe_load(f.read_text())
    src = next(x for x in doc["sources"] if x["id"] == "rides")
    src["earlier"] = [{"until": "2027-04-25", "path_pattern": src["path_pattern"]}]
    src["path_pattern"] = "${DATA_ROOT}/ledger/journeys_{YYYY}-{MM}-{DD}.csv"
    f.write_text(yaml.safe_dump(doc, sort_keys=False))


def _seen(s) -> dict:
    return json.loads(R.arrivals_path(s.ws.state).read_text())["files"].get(NEW_NAME) or {}


def _watcher(s, clock):
    from pipeline_agent import workspace as W
    f = s.ws.root / "workspace.yaml"
    f.write_text(yaml.safe_dump({**yaml.safe_load(f.read_text()), "detection": {"settle_seconds": 10}}))
    ws = W.load(s.ws.root)
    assert R.workspace_settle(ws) == 10
    return R.Watcher(ws, quiet_s=0, max_wait_s=100, now=lambda: clock[0])


def test_a_file_that_gets_its_place_is_read_at_once(system):      # noqa: F811
    s, clock = system, [1_900_000_000.0]
    w = _watcher(s, clock)
    w.poll()
    other_name(s)
    for _ in range(4):
        clock[0] += 30
        w.poll()
    _renamed(s)                                            # what an approval does
    clock[0] += 1
    assert w.poll() == [NEW_NAME]                          # new to the checks, and ready now
    assert NEW_NAME not in w.arriving
    assert clock[0] - _seen(s)["changed_at"] >= 90


def test_one_that_is_still_being_written_when_it_gets_its_place_is_waited_for(system):      # noqa: F811
    s, clock = system, [1_900_000_000.0]
    w = _watcher(s, clock)
    w.poll()
    other_name(s)
    clock[0] += 30
    w.poll()
    p = s.world.root / NEW_NAME
    p.write_text(p.read_text() + "1;2;3\n")                # changed since the last look
    _renamed(s)
    clock[0] += 1
    w.poll()
    assert _seen(s)["changed_at"] == clock[0] and NEW_NAME in w.arriving


def test_what_a_running_load_reads_is_not_what_the_table_holds(system):      # noqa: F811
    from pipeline_agent.runtime import metadata as MD
    s = system
    s.af.trigger("trips", "first")
    db = s.ws.warehouse
    done = MD.latest_run(db, "trips")
    assert done["status"] == "succeeded"
    s.ws.storage.execute([["INSERT INTO _pa_runs (pipeline_id, run_id, status, started_at, origin) VALUES (?,?,?,?,?)",
                           ["trips", "still loading", "running", "2099-01-01T00:00:00", "test"]],
                          ["INSERT INTO _pa_run_files (pipeline_id, run_id, source_id, file, status, rows, bytes) VALUES (?,?,?,?,?,?,?)",
                           ["trips", "still loading", "rides", "one_more.csv", "ok", 1, 1]]])
    assert MD.latest_run(db, "trips")["run_id"] == "still loading"
    assert PR.same_input(db, db, "trips") is False          # the newest list of files is not what the table was built from
    assert MD.latest_done(db, "trips")["run_id"] == done["run_id"]
