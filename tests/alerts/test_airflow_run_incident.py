"""A failed Airflow run becomes a real incident: never auto-healed, and it DOES raise PIPELINE BROKE.

The findings are produced by detection's own run-health check from an Airflow status fixture (no
docker), applied exactly as the service's Airflow poller applies them, then judged by the unchanged
life cycle and alert code. A DAG's paused/active state and its latest run are reported
independently, so neither can be misreported through the other."""
from __future__ import annotations

import datetime as dt

from pipeline_agent.alerts.alerter import BROKE
from pipeline_agent.detection.checks.context import Context
from pipeline_agent.detection.checks.run_health import runtime_findings
from pipeline_agent.detection.manifest import Manifest
from pipeline_agent.healing.incidents import pick_next_incident
from pipeline_agent.lifecycle import is_eligible
from tests.alerts.test_alerts import PFX, _emls, _read, mk  # noqa: F401
from tests.helpers import det_config

TODAY = dt.date(2026, 11, 28)
SOURCES = ("airflow.toy", "warehouse.t")


def _dag(state="failed", paused=False, run_id="scheduled__2026-08-13T00:00:00+00:00"):
    return {"paused": paused, "active": True, "last_run_id": run_id, "last_run_state": state,
            "last_run_logical_date": "2026-08-13T00:00:00+00:00", "last_run_start": None, "last_run_end": None,
            "last_run_failed_tasks": ["load"] if state == "failed" else []}


def _findings(tmp_path, dag):
    found = runtime_findings(Manifest("toy", (), "t", ""), dag, Context(tmp_path, tmp_path / "wh.db", det_config()),
                             TODAY)
    return [f for f in found if f["source_id"] == "airflow.toy"]         # (the toy has no warehouse table)


def _poll(toy, tmp_path, dag):
    """One poll of the service's Airflow poller for the toy pipeline."""
    return toy.life.apply_run_health("toy", _findings(tmp_path, dag), sources=SOURCES)


def test_failed_airflow_run_is_not_auto_healed(toy, tmp_path):
    toy.fresh()
    [f] = _findings(tmp_path, _dag())
    assert (f["check_id"], f["severity"]) == ("run_health.airflow_run_failed", "critical")
    _poll(toy, tmp_path, _dag())
    [inc] = toy.store.incidents("check_id='run_health.airflow_run_failed'")
    assert not is_eligible({**inc, "status": "open", "needs_human": 0}, PFX)   # allowlist / never run_health.*
    assert (inc["status"], inc["needs_human"]) == ("escalated", 1) and toy.store.jobs(kind="heal") == []
    nxt = pick_next_incident(toy.settings)                          # `pa heal heal-next`
    assert nxt is None or nxt["incident_id"] != inc["incident_id"]


def test_failed_airflow_run_raises_pipeline_broke(toy, tmp_path, mk):  # noqa: F811
    a = mk()                                                        # (toy.fresh(): the DAG was seen healthy before)
    _poll(toy, tmp_path, _dag())
    _poll(toy, tmp_path, _dag())                                    # the next poll sees the same failed run
    assert a.deliver_pending() == 1 and a.deliver_pending() == 0
    [m] = [_read(p) for p in _emls(mk.outbox)]
    assert " ".join(m["Subject"].split()) == f"[pipeline-agent] {BROKE}: toy run_health.airflow_run_failed (airflow.toy -)"
    [inc] = toy.store.incidents("check_id='run_health.airflow_run_failed'")
    assert inc["incident_id"] in m.get_payload()


def test_the_next_failed_run_is_a_new_occurrence_and_a_success_resolves(toy, tmp_path, mk):  # noqa: F811
    a = mk()
    _poll(toy, tmp_path, _dag(run_id="r1"))
    assert a.deliver_pending() == 1
    _poll(toy, tmp_path, _dag(run_id="r2"))                         # it ran again and failed again
    [inc] = toy.store.incidents("check_id='run_health.airflow_run_failed'")
    assert inc["occurrence"] == 2 and a.deliver_pending() == 1
    _poll(toy, tmp_path, _dag(state="success", run_id="r3"))
    inc = toy.store.incident(inc["incident_id"])
    assert (inc["status"], inc["resolution"]) == ("resolved", "condition_gone")
    assert a.deliver_pending() == 0 and len(_emls(mk.outbox)) == 2


def test_paused_and_failed_are_reported_independently(toy, tmp_path):
    """A paused DAG whose last run failed is both; an active DAG is never reported paused; a paused
    DAG is not also called stale or never-run."""
    checks = lambda dag: sorted(f["check_id"] for f in _findings(tmp_path, dag))   # noqa: E731
    assert checks(_dag("failed", paused=True)) == ["run_health.airflow_run_failed", "run_health.dag_paused"]
    assert checks(_dag("success", paused=True)) == ["run_health.dag_paused"]
    assert checks(_dag("failed", paused=False)) == ["run_health.airflow_run_failed"]
    assert checks(_dag("success", paused=False)) == []
    assert checks({"paused": False, "last_run_id": None, "last_run_state": None}) == ["run_health.dag_never_run"]
    assert checks({"paused": True, "last_run_id": None, "last_run_state": None}) == ["run_health.dag_paused"]
    assert runtime_findings(Manifest("toy", (), "t", ""), None,
                            Context(tmp_path, tmp_path / "wh.db", det_config()), TODAY) == []     # unknown to Airflow
    [f] = [f for f in _findings(tmp_path, _dag("failed", paused=True)) if f["check_id"].endswith("run_failed")]
    assert f["observed"]["dag_paused"] is True
    toy.fresh()
    _poll(toy, tmp_path, _dag("success", paused=True))
    [inc] = toy.store.incidents("check_id='run_health.dag_paused'")
    _poll(toy, tmp_path, _dag("success", paused=False))             # unpaused: gone at the next poll
    assert toy.store.incident(inc["incident_id"])["status"] == "resolved"
