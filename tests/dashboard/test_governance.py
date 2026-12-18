"""Governance page: contracts, autonomy policy (single source of truth), audit trail, actor logging."""
from __future__ import annotations

import json
from pathlib import Path

import pytest

from pipeline_agent.dashboard.__main__ import build
from pipeline_agent.dashboard.data import Paths
from tests.helpers import CONTRACTS
from pipeline_agent.dashboard.governance import assemble_governance, load_audit, render_governance
from tests.dashboard.test_server import _req, live  # noqa: F401  (fixture re-use)
from pipeline_agent.healing.proposals import reject_proposal
from pipeline_agent.lifecycle import DEFAULT_PREFIXES  # noqa: F401  (kept: other tests of this file)


def _paths(tmp_path, proposals_index: Path, manifests: Path = CONTRACTS) -> Paths:
    return Paths(manifests=manifests, warehouse=tmp_path / "none.db", incidents=tmp_path / "none.db",
                 proposals=proposals_index, eval_summary=tmp_path / "none.md", site=tmp_path / "site")


def _mk_proposal(base: Path, pid: str, status: str, verdict: str, archived=False, **extra):
    d = (base / "_archive" if archived else base) / pid
    d.mkdir(parents=True)
    (d / "proposal.md").write_text(f"# Proposal {pid}\n\n**Verdict: {verdict}**\n\n## Diagnosis\n\nbecause\n")
    idx = base / "index.json"
    cur = json.loads(idx.read_text()) if idx.exists() else {}
    cur[pid] = {"status": status, "pipeline_id": "toy", "check_id": "duplicates.key:id",
                "incident_id": "inc_" + pid[-4:], "decision": "FIX",
                "created_at": "2026-11-28T01:00:00", **extra}
    idx.write_text(json.dumps(cur))
    return d


def test_governance_renders_every_manifest(tmp_path):
    g = assemble_governance(_paths(tmp_path, tmp_path / "index.json"))
    html = render_governance(g)
    manifests = sorted((CONTRACTS).glob("*.yaml"))
    assert len(g["contracts"]) == len(manifests) >= 5
    assert html.count('<details class="card">') == len(manifests)
    for c in g["contracts"]:
        assert c["pipeline_id"] in html
        for chk in c["checks"]:
            assert chk["id"] in html
    assert "Autonomy policy" in html and "Audit trail" in html
    assert "setInterval" not in html and "refresh" not in html.lower().replace("no auto-refresh", "")


def test_allowlist_shown_equals_the_life_cycles_constant(tmp_path):
    html = render_governance(assemble_governance(_paths(tmp_path, tmp_path / "index.json")))
    # brief X1, F12: the text says what the life cycle's Policy does (guarantees.py), not a fixed list
    from pipeline_agent import guarantees as G
    from pipeline_agent.lifecycle import NEVER_HEALED
    pol = G.policy_of(None)
    if pol.prefixes is None:
        assert "every other kind" in html
    else:
        assert all(f"{p}*" in html for p in pol.prefixes)
    assert all(f"{p}*" in html for p in NEVER_HEALED) and all(f"{p}*" in html for p in pol.no_agent)
    # what the watch loop's list of "statuses never re-healed" said, as the life cycle's rule
    assert "never healed again while its files are unchanged" in html and "new occurrence" in html
    assert "second confirmation" in html and "verified" in html


def test_audit_includes_archived_and_failed_validation(tmp_path):
    _mk_proposal(tmp_path, "p-aaaa0001", "FAILED_VALIDATION", "FAILED_VALIDATION")
    _mk_proposal(tmp_path, "p-aaaa0002", "REJECTED", "READY_FOR_APPROVAL", archived=True,
                 reject_reason="smoke test", decided_by="alice", decided_via="dashboard",
                 decided_at="2026-11-28T02:00:00")
    _mk_proposal(tmp_path, "p-aaaa0003", "READY_FOR_APPROVAL", "READY_FOR_APPROVAL")
    (tmp_path / "_archive" / "p-orphan01").mkdir()          # on disk, not in the index
    g = assemble_governance(_paths(tmp_path, tmp_path / "index.json"))
    ids = [r["proposal_id"] for r in g["audit"]]
    assert {"p-aaaa0001", "p-aaaa0002", "p-aaaa0003", "p-orphan01"} <= set(ids)
    c = g["audit_counts"]
    assert (c["total"], c["failed_validation"], c["rejected"], c["awaiting"], c["applied"]) == (4, 1, 1, 1, 0)
    html = render_governance(g)
    assert "p-aaaa0001" in html and "FAILED_VALIDATION" in html
    assert "alice (dashboard)" in html and "smoke test" in html


def test_missing_actor_renders_not_recorded(tmp_path):
    _mk_proposal(tmp_path, "p-old00001", "APPLIED", "READY_FOR_APPROVAL")     # legacy: no decided_by
    rows = load_audit(tmp_path / "index.json")
    assert rows[0]["decided_by"] == "not recorded" and rows[0]["decided_at"] == "not recorded"
    html = render_governance(assemble_governance(_paths(tmp_path, tmp_path / "index.json")))
    assert "not recorded" in html


def test_reject_records_actor_channel_and_timestamp(toy, monkeypatch):
    from pipeline_agent.healing.heal import run_heal
    from tests.healing.conftest import good_agent
    monkeypatch.setenv("PIPELINE_AGENT_USER", "reviewer1")
    case, _ = run_heal(toy.settings, "inc_aaaa1111", agent_fn=good_agent)
    reject_proposal(toy.settings, case.proposal_id, "not now", channel="cli")
    idx = json.loads(toy.settings.index_path.read_text())[case.proposal_id]
    assert idx["decided_by"] == "reviewer1" and idx["decided_via"] == "cli" and idx["decided_at"]
    rej = json.loads((toy.settings.proposals_dir / "_archive" / case.proposal_id / "rejection.json").read_text())
    assert rej["decided_by"] == "reviewer1" and rej["decided_via"] == "cli" and rej["reason"] == "not now"
    row = {r["proposal_id"]: r for r in load_audit(toy.settings.index_path)}[case.proposal_id]
    assert (row["decided_by"], row["decided_via"], row["reason"]) == ("reviewer1", "cli", "not now")


def test_actor_falls_back_to_os_user(monkeypatch):
    import getpass
    from pipeline_agent.healing.proposals import decision_record
    monkeypatch.delenv("PIPELINE_AGENT_USER", raising=False)
    monkeypatch.setattr(getpass, "getuser", lambda: "osuser")
    r = decision_record("dashboard")
    assert (r["decided_by"], r["decided_via"]) == ("osuser", "dashboard") and r["decided_at"]


def test_dashboard_reject_and_approve_log_channel_dashboard(live, monkeypatch):  # noqa: F811
    toy, pid, port = live
    status, _, _ = _req(port, "POST", "/reject", {"proposal_id": pid, "reason": "nope"})
    assert status == 303
    idx = json.loads(toy.settings.index_path.read_text())[pid]
    assert idx["decided_via"] == "dashboard" and idx["decided_by"]
    _, _, html = _req(port, "GET", "/rules?tab=audit&s=trail")        # Rules › Governance audit › Audit trail (D20)
    assert pid in html and "nope" in html and "(dashboard)" in html


def test_governance_route_nav_and_no_refresh(live):  # noqa: F811
    _, _, port = live
    assert _req(port, "GET", "/governance/audit")[:2] == (303, "/rules?tab=audit")
    status, _, html = _req(port, "GET", "/rules?tab=audit")
    assert status == 200 and "setInterval" not in html and "http-equiv" not in html
    assert 'href="/"' in html
    _, _, main = _req(port, "GET", "/")
    assert 'href="/governance"' in main and 'id="live-region"' in main


def test_static_build_includes_governance(tmp_path):
    p = _paths(tmp_path, tmp_path / "index.json")
    out = build(p)
    assert out.exists() and (p.site / "governance.html").exists()
    assert "governance.html" in out.read_text()
    assert "index.html" in (p.site / "governance.html").read_text()


def test_removed_history_line_is_never_provenance_and_ends_the_old_one(tmp_path):
    from pipeline_agent.dashboard.data import load_history, provenance
    h = tmp_path / "generation_history.jsonl"
    lines = [{"pipeline_id": "po", "outcome": "succeeded", "job_id": "g-old", "actor": "a"},
             {"pipeline_id": "keep", "outcome": "succeeded", "job_id": "g-keep", "actor": "a"},
             {"pipeline_id": "po", "outcome": "removed", "actor": "b", "channel": "cli",
              "timestamp": "2026-11-28T21:00:00", "reason": "removed to rebuild live in demo"}]
    h.write_text("".join(json.dumps(r) + "\n" for r in lines))
    prov = provenance(load_history(h))
    assert "po" not in prov and prov["keep"]["job_id"] == "g-keep"
    with open(h, "a") as f:                                  # rebuilt: only the new job is provenance
        f.write(json.dumps({"pipeline_id": "po", "outcome": "succeeded", "job_id": "g-new"}) + "\n")
    assert provenance(load_history(h))["po"]["job_id"] == "g-new"
