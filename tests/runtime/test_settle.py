"""What Airflow knows about a run that its record does not (brief T2, part 1): a run whose task was
killed is closed with Airflow's answer instead of staying "running" forever; and a failed load that
another run followed at once is still a failed load."""
from __future__ import annotations

import datetime as dt

from pipeline_agent.runtime import metadata as M
from pipeline_agent.runtime import settle as SE


class FakeAirflow:
    def __init__(self, runs: dict):
        self.runs, self.asked = runs, []

    def run(self, dag_id, run_id):
        self.asked.append((dag_id, run_id))
        return self.runs.get((dag_id, run_id), {"state": None, "tasks": []})


def start(db, pid, run_id, minutes_ago, origin="airflow", status=None, phase=None, error=None):
    M.start_run(db, pid, run_id, contract_version=1, origin=origin, table=pid)
    at = (dt.datetime.now(dt.timezone.utc) - dt.timedelta(minutes=minutes_ago)).replace(microsecond=0).isoformat()
    fields = {"started_at": at}
    if status:
        fields.update(status=status, finished_at=at)
    if phase:
        fields["phase"] = phase
    if error:
        fields["error"] = error
    M.update_run(db, pid, run_id, **fields)


def test_a_run_whose_task_was_killed_is_closed_with_airflows_answer(tmp_path):
    db = tmp_path / "wh.db"
    start(db, "p", "killed", 10, phase="extract")
    start(db, "p", "retrying", 10, phase="validate")
    start(db, "p", "young", 0.5)
    start(db, "q", "test~scope~1", 10, origin="airflow")
    af = FakeAirflow({("p", "killed"): {"state": "failed", "tasks": [{"task_id": "extract", "state": "failed"}]},
                      ("p", "retrying"): {"state": "running", "tasks": [{"task_id": "validate", "state": "up_for_retry"}]}})
    closed = SE.close_unfinished(db, af, log=lambda *_: None)
    assert [c["run_id"] for c in closed] == ["killed"]
    run = M.run_of(db, "p", "killed")
    assert run["status"] == "failed" and run["finished_at"]
    assert "Airflow reports this run failed" in run["error"] and "extract step never finished" in run["error"]
    assert "killed or ran out of memory" in run["error"]
    assert M.run_of(db, "p", "retrying")["status"] == "running"   # Airflow will try it again: left alone
    assert M.run_of(db, "p", "young")["status"] == "running"
    assert ("p", "young") not in af.asked and ("q", "test~scope~1") not in af.asked
    assert SE.close_unfinished(db, af, log=lambda *_: None) == []  # nothing is closed twice


def test_a_failed_load_followed_at_once_by_another_run_is_still_a_failed_load(tmp_path):
    db = tmp_path / "wh.db"
    start(db, "p", "ok-before", 30, status="succeeded")
    start(db, "p", "broke", 10, status="failed", phase="validate", error="ValidationFailed: 1 of 3 check(s) failed: x")
    af = FakeAirflow({("p", "broke"): {"state": "failed", "tasks": [{"task_id": "validate", "state": "failed"}]}})
    # Airflow's latest run is a newer one (a delivery started it): the latest-run check sees nothing
    obs = SE.failed_load(db, "p", af, latest_airflow_run="arrival__newer")
    assert obs["run_id"] == "broke" and obs["failed_tasks"] == ["validate"] and obs["state"] == "failed"
    assert "1 of 3 check(s) failed" in M.failure_words(db, "p", "broke")
    assert SE.failed_load(db, "p", af, latest_airflow_run="broke") is None      # that check raises it itself
    af.runs[("p", "broke")] = {"state": "running", "tasks": []}                  # Airflow still trying it
    assert SE.failed_load(db, "p", af, latest_airflow_run="arrival__newer") is None
    af.runs[("p", "broke")] = {"state": "failed", "tasks": []}
    start(db, "p", "ok-after", 1, status="succeeded")                           # a later load worked
    assert SE.failed_load(db, "p", af, latest_airflow_run="ok-after") is None
