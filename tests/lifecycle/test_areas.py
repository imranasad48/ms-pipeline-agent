"""The test area and the live area, through the whole life of a proposal (bike-share fixture, the
service in-process, the Airflow double).

Everything a proposal tries is loaded in its own scopes of the workspace's test area. Live changes
only when a person approves and the normal load runs; a rejected or failed proposal leaves the live
warehouse byte for byte as it was, and leaves nothing in the test area."""
from __future__ import annotations

import hashlib
import json

from pipeline_agent.healing.proposals import list_proposals, proposal_dir
from pipeline_agent.runtime.storage import workspace as SW
from tests.lifecycle.test_bikeshare_lifecycle import DAY, RENAMED, Sys, rename, system  # noqa: F401

READY = "READY_FOR_APPROVAL"


def live_bytes(s) -> str:
    return hashlib.sha256(s.ws.local_warehouse.read_bytes()).hexdigest()


def load_live(s, n=1):
    s.af.trigger("trips", f"scheduled__{n}")
    assert s.af.runs[f"scheduled__{n}"]["state"] == "success"


def proposal_to_ready(s) -> dict:
    assert s.detect()["heal_jobs"] == 1
    assert s.work() == 1
    [p] = [p for p in list_proposals(s.svc.settings) if p["status"] == READY]
    return p


def test_a_rejected_proposal_leaves_live_byte_for_byte_unchanged(system):
    s = system
    s.detect()
    load_live(s)
    before = live_bytes(s)
    assert SW.scopes(s.ws) == []

    rename(s.rides())
    p = proposal_to_ready(s)
    pid = p["proposal_id"]
    scopes = SW.scopes(s.ws)
    assert scopes and all(x.startswith(SW.scope_name(pid) + "__") for x in scopes)
    assert {x.split("__", 1)[1] for x in scopes} >= {"baseline", "patched", "preview"}
    assert live_bytes(s) == before                       # every proof ran elsewhere

    text = (proposal_dir(s.svc.settings, pid) / "proposal.md").read_text()
    assert "## In the test area" in text and "nothing was written to the live area" in text
    assert "loaded from ALL the files" in text and "live has" in text
    cmp_ = json.loads((proposal_dir(s.svc.settings, pid) / "preview_compare.json").read_text())
    assert cmp_["live_rows"] > 0 and cmp_["test_rows"] >= cmp_["live_rows"] and cmp_["columns_added"] == []
    assert cmp_["added"] == cmp_["test_rows"] - cmp_["live_rows"] and cmp_["removed"] == 0

    s.client.post("/internal/proposals/reject", {"proposal_id": pid, "reason": "not this way"})
    assert SW.scopes(s.ws) == []                         # the test area is cleaned
    assert not (s.ws.warehouse_dir / "test").exists() or list((s.ws.warehouse_dir / "test").iterdir()) == []
    assert live_bytes(s) == before                       # and live is exactly as it was


def test_a_failed_proposal_leaves_live_unchanged_and_the_test_area_clean(system):
    s = system

    def broken_agent(settings, case):
        p = case.staging / "pipelines" / "trips" / "pipeline.py"
        p.write_text(p.read_text() + "\nraise RuntimeError('this change does not even import')\n")
        (case.staging / "agent_out" / "diagnosis.md").write_text("A change that cannot work.\n")
        (case.staging / "agent_out" / "decision.json").write_text(json.dumps(
            {"decision": "FIX", "root_cause": "?", "attempts": 1, "files_changed": ["pipelines/trips/pipeline.py"]}))
        return {"ok": True, "error": None}

    from pipeline_agent.healing.heal import run_heal
    verdicts = []

    def heal(job, ids):
        case, verdict = run_heal(s.svc.settings, ids, agent_fn=broken_agent)
        verdicts.append(verdict)
        return case.proposal_id, verdict
    s.svc.worker.heal_fn = heal
    s.detect()
    load_live(s)
    before = live_bytes(s)
    rename(s.rides())
    assert s.detect()["heal_jobs"] == 1
    s.work()
    assert verdicts and verdicts[0] != READY
    assert SW.scopes(s.ws) == []
    assert live_bytes(s) == before


def test_an_approved_change_reaches_live_by_the_normal_load_and_is_compared_with_what_was_proven(system):
    s = system
    s.detect()
    load_live(s)
    rename(s.rides())
    p = proposal_to_ready(s)
    pid = p["proposal_id"]
    before = live_bytes(s)
    s.client.post("/internal/proposals/apply", {"proposal_id": pid})
    assert live_bytes(s) == before                       # approving installs the change; the load follows
    assert any(x.endswith("__preview") for x in SW.scopes(s.ws))      # nothing changed since the test that was shown: it stands (AC2)
    assert s.work() == 1                                 # the verify job: the pipeline runs through Airflow
    assert live_bytes(s) != before
    inc = s.inc()
    assert (inc["status"], inc["resolution"]) == ("resolved", "fix_verified")
    [vj] = s.store.jobs(kind="verify")
    assert "live now holds exactly the table that was tested" in json.dumps(vj["result"])
    assert SW.scopes(s.ws) == []
