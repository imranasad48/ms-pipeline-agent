"""Brief X6, fault 12: a model that reads the warehouse's own clock is raised by the running service, and
its fix is staged for a person without an agent."""
from __future__ import annotations

import json

from pipeline_agent import state as S
from pipeline_agent.dbt import ownclock as OC
from pipeline_agent.dbt.project import pipeline_file_text
from pipeline_agent.healing import verdict as V
from pipeline_agent.healing.heal import run_heal
from pipeline_agent.healing.settings import Settings
from pipeline_agent.lifecycle import Lifecycle
from tests.dbt.rig import DbtRig
from tests.dbt.test_x6_clock_retry import _count_from

CAST = "{{ pa_days_between('r._period', \"cast(current_date as \" ~ pa_type('string') ~ \")\") }}"


def test_the_finding_is_raised_healed_without_an_agent_and_waits_for_a_person(tmp_path):
    rig = DbtRig(tmp_path, days=3)
    _count_from(rig, CAST)
    from pipeline_agent.runtime.dag import dag_file_text
    (rig.pipes / "trips_dag.py").write_text(dag_file_text("trips"))
    (rig.pipes / "trips" / "pipeline.py").write_text(pipeline_file_text("trips"))
    store = S.Store(tmp_path / "incidents.db")
    life = Lifecycle(store, rig.contracts)
    f = OC.finding("trips", rig.pipes / "trips")
    src = OC.SOURCE_PREFIX + "trips"
    out = life.apply_run_health("trips", [f], sources=(src,))
    inc = store.incident(out.raised[0])
    assert inc["check_id"] == OC.CHECK and not inc["backlog"] and inc["status"] == S.HEAL_QUEUED and out.heal_jobs
    assert life.apply_run_health("trips", [f], sources=(src,)).raised == []           # once

    st = Settings(repo_root=tmp_path, data_root=rig.root, incidents_db=store.path,
                  proposals_dir=tmp_path / "state" / "proposals", warehouse_db=rig.loc.warehouse,
                  pipelines_dir=rig.pipes, contracts_dir=rig.contracts)

    def no_agent(settings, case):
        raise AssertionError("no agent is needed for this")
    live = (rig.pipes / "trips" / "models" / "trips.sql").read_text()
    case, verdict = run_heal(st, inc["incident_id"], agent_fn=no_agent)
    v = json.loads((case.root / "validation.json").read_text())
    assert verdict == V.READY, (case.root / "proposal.md").read_text()
    assert v["before"][V.CLOCK_KEY] == "fail" and v["after"][V.CLOCK_KEY] == "pass" and v["proofs"]["whole"]["ok"]
    staged = (case.staging / "pipelines/trips/models/trips.sql").read_text()
    assert "current_date" not in staged and "pa_today()" in staged
    assert (rig.pipes / "trips" / "models" / "trips.sql").read_text() == live         # nothing in use changed
    gone = life.apply_run_health("trips", [], sources=(src,))
    assert gone.resolved == [inc["incident_id"]]
