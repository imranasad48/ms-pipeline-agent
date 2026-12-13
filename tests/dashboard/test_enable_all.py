"""`pa pipelines enable --all` ends with every pipeline enabled, or says plainly which are not and
why (brief T2, part 3b): Airflow that does not answer is asked again, a first run killed beside the
others is tried again alone, and a run still going is not stranded by pausing its DAG."""
from __future__ import annotations

import time

from pipeline_agent.dashboard import airflow as AF
from tests.dashboard.fake_airflow import FakeAirflow


class Busy(FakeAirflow):
    """Airflow that times out on the first ``busy`` questions about a run, and kills the first run
    of the DAGs in ``killed`` (as the machine does when short of memory)."""

    def __init__(self, tmp, busy=0, killed=(), always_killed=(), **kw):
        (tmp / "pipelines").mkdir(exist_ok=True)
        super().__init__(repo_root=tmp, outcome="hang", **kw)
        self.busy, self.killed, self.always = busy, set(killed), set(always_killed)
        for d in ("a", "b", "c"):
            (tmp / "pipelines" / f"{d}_dag.py").write_text("")

    def manageable(self, dag_id):
        return dag_id in ("a", "b", "c")

    def run(self, dag_id, run_id):
        self._rec("run", dag_id, run_id)
        if self.busy > 0:
            self.busy -= 1
            raise RuntimeError("docker exec timed out after 60s")
        if dag_id in self.always or (dag_id in self.killed and not run_id.endswith("_again")):
            return {"state": "failed", "tasks": [{"task_id": "transform", "state": "failed", "start": "1"}]}
        return {"state": "success", "tasks": [{"task_id": "load", "state": "success", "start": "1"}]}

    def task_log_tail(self, dag_id, run_id, task_id, lines=40):
        return "INFO ::endgroup::\nINFO - Task exited with return code -9."


def test_airflow_that_does_not_answer_is_asked_again(tmp_path, monkeypatch):
    monkeypatch.setattr(AF, "BUSY_WAIT_S", 0.01)
    af, said = Busy(tmp_path, busy=3), []
    res = AF.orchestrate(af, "a", "pa_enable__1", time.monotonic() + 30, log=said.append, poll_s=0.01)
    assert res["ok"] and af.paused["a"] is False
    assert sum("did not answer (docker exec timed out after 60s); asking again" in s for s in said) == 3


def test_a_run_killed_beside_the_others_is_tried_again_alone_and_every_pipeline_ends_enabled(tmp_path, monkeypatch):
    monkeypatch.setattr(AF, "BUSY_WAIT_S", 0.01)
    af, said = Busy(tmp_path, killed={"b"}), []
    res = AF.enable_all(af, ["a", "b", "c"], "1", time.monotonic() + 30, 3, say=said.append, poll_s=0.01)
    assert all(r["ok"] for r in res.values()) and res["b"]["run_id"] == "pa_enable__1_again"
    assert not any(af.paused[d] for d in ("a", "b", "c"))
    assert any("trying again, one at a time: b" in s for s in said)


def test_a_pipeline_that_still_fails_alone_is_named_with_the_reason(tmp_path, monkeypatch):
    monkeypatch.setattr(AF, "BUSY_WAIT_S", 0.01)
    af = Busy(tmp_path, always_killed={"c"})
    res = AF.enable_all(af, ["a", "b", "c"], "1", time.monotonic() + 30, 3, poll_s=0.01)
    assert res["a"]["ok"] and res["b"]["ok"] and not res["c"]["ok"] and af.paused["c"] is True
    words = AF.not_enabled_words(res["c"])
    assert "killed at task 'transform'" in words and "out of memory" in words and "also when tried alone" in words


def test_a_failure_of_its_own_is_not_retried():
    assert not AF.retry_worth({"ok": False, "error": "The Airflow run failed at task 'load'.",
                               "log_tail": "KeyError: 'customer_id'"})
    assert AF.retry_worth({"ok": False, "error": "Airflow error: docker exec timed out", "log_tail": ""})


def test_a_run_still_going_when_time_runs_out_is_not_stranded(tmp_path):
    class Slow(Busy):
        def run(self, dag_id, run_id):
            return {"state": "running", "tasks": []}
    af = Slow(tmp_path)
    res = AF.orchestrate(af, "a", "pa_enable__1", time.monotonic() + 0.3, log=lambda t: None, poll_s=0.05,
                         leave_running=True)
    assert res["outcome"] == "timeout" and res["left_active"] and af.paused["a"] is False
    assert "Airflow will finish it" in AF.not_enabled_words(res)
    # a job that removes its files again (generation) pauses, as before: nothing runs without them
    af = Slow(tmp_path)
    res = AF.orchestrate(af, "a", "dashboard__1", time.monotonic() + 0.3, log=lambda t: None, poll_s=0.05)
    assert res["outcome"] == "timeout" and not res.get("left_active") and af.paused["a"] is True


def test_a_busy_airflow_is_not_called_down_and_a_refused_one_is_said_at_once(monkeypatch, tmp_path):
    import io
    import json
    import socket
    import urllib.error
    import urllib.request

    answers = [socket.timeout("timed out"), socket.timeout("timed out"),
               {"metadatabase": {"status": "healthy"}, "scheduler": {"status": "unhealthy"}},
               {"metadatabase": {"status": "healthy"}, "scheduler": {"status": "healthy"}}]

    def urlopen(url, timeout=0):
        a = answers.pop(0)
        if isinstance(a, Exception):
            raise a
        return io.BytesIO(json.dumps(a).encode())
    monkeypatch.setattr(urllib.request, "urlopen", urlopen)
    monkeypatch.setattr(AF.time, "sleep", lambda s: None)
    af = AF.AirflowCLI.__new__(AF.AirflowCLI)
    af.health_url = "http://localhost:1/health"
    assert af.is_available() == (True, "") and answers == []

    def refused(url, timeout=0):
        raise urllib.error.URLError(ConnectionRefusedError(61, "Connection refused"))
    monkeypatch.setattr(urllib.request, "urlopen", refused)
    t0 = time.monotonic()
    assert af.is_available()[0] is False and time.monotonic() - t0 < 1
