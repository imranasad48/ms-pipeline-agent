"""The Airflow run-state snapshot is written by the poller and by whoever asks for one."""
from __future__ import annotations

import json
import threading

from pipeline_agent.dashboard import airflow as AF


def test_two_writers_of_the_snapshot_at_once_both_succeed(tmp_path):
    """They shared one temporary file: the slower writer found it already moved and failed
    (FileNotFoundError in the service log, a snapshot not refreshed that round)."""
    path = tmp_path / "state" / "airflow_runs.json"
    dags = {f"d{i}": {"paused": False, "last_run_id": f"r{i}", "last_run_state": "success"} for i in range(40)}
    errors = []

    def writer():
        try:
            for _ in range(150):
                AF.write_snapshot(dags, path)
        except Exception as ex:                                  # noqa: BLE001
            errors.append(repr(ex))
    threads = [threading.Thread(target=writer) for _ in range(6)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    assert errors == []
    assert len(json.loads(path.read_text())["dags"]) == 40
    assert [p.name for p in path.parent.iterdir()] == ["airflow_runs.json"]      # nothing temporary left behind
