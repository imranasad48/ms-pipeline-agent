"""A run that exists already was asked for: an answer that timed out after Airflow made the run
must not make the asker believe nothing was started."""
import pytest

from pipeline_agent.dashboard import airflow as afl


def test_a_run_that_exists_already_counts_as_started(tmp_path, monkeypatch):
    af = afl.AirflowCLI(tmp_path)
    calls = []

    def exec_(args, timeout=None):
        calls.append(args)
        raise afl.AirflowError("airflow dags trigger exited 1: airflow.exceptions.DagRunAlreadyExists: "
                               "A DAG Run already exists for DAG p with run id r")
    monkeypatch.setattr(af, "_exec", exec_)
    monkeypatch.setattr(af, "_guard", lambda dag_id: None)
    af.trigger("p", "r")
    assert calls and af.last_trigger_via == "command line"


def test_any_other_failure_still_fails(tmp_path, monkeypatch):
    af = afl.AirflowCLI(tmp_path)

    def exec_(args, timeout=None):
        raise afl.AirflowError("airflow dags trigger: TimeoutExpired")
    monkeypatch.setattr(af, "_exec", exec_)
    monkeypatch.setattr(af, "_guard", lambda dag_id: None)
    with pytest.raises(afl.AirflowError):
        af.trigger("p", "r")
