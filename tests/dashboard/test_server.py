"""Approve / reject HTTP handlers against a toy proposal (fake agent, no LLM)."""
from __future__ import annotations

import http.client
import sys
import sqlite3
import threading
import urllib.parse

import pytest

from pipeline_agent.dashboard.data import Paths
from pipeline_agent.dashboard.jobs import GenConfig, JobManager
from pipeline_agent.dashboard.server import make_server
from tests.dashboard.fake_airflow import FakeAirflow
from pipeline_agent.healing.heal import run_heal
from pipeline_agent.healing.proposals import list_proposals
from tests.healing.conftest import good_agent


@pytest.fixture
def live(toy, tmp_path):
    case, verdict = run_heal(toy.settings, "inc_aaaa1111", agent_fn=good_agent)
    assert verdict == "READY_FOR_APPROVAL"
    toy.life.manual_result(["inc_aaaa1111"], case.proposal_id, verdict)      # the incident waits for approval
    s = toy.settings
    paths = Paths(manifests=s.repo_root / "manifests", warehouse=tmp_path / "none.db",
                  incidents=s.incidents_db, proposals=s.index_path,
                  eval_summary=tmp_path / "none.md", site=tmp_path / "site",
                  history=tmp_path / "history.jsonl")
    jobs = JobManager(GenConfig(repo_root=s.repo_root, data_root=tmp_path / "data", warehouse=tmp_path / "none.db",
                                jobs_dir=tmp_path / "jobs", history=tmp_path / "history.jsonl",
                                generator=[sys.executable, "-c", "raise SystemExit('generator not configured')"]),
                     FakeAirflow())
    srv = make_server(paths, s, 0, jobs=jobs, lifecycle=toy.life)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    yield toy, case.proposal_id, srv.server_address[1]
    srv.shutdown()
    srv.server_close()


def _req(port, method, path, body=None, headers=None):
    c = http.client.HTTPConnection("127.0.0.1", port, timeout=10)
    c.request(method, path, body=urllib.parse.urlencode(body) if body else None,
              headers={"Content-Type": "application/x-www-form-urlencoded", **(headers or {})})
    r = c.getresponse()
    data = r.read().decode()
    c.close()
    from pipeline_agent.dashboard.flash import cookie_of
    from tests.web import told
    where = r.getheader("Location")
    return r.status, where and told(where, cookie_of(r.headers)), data


def _inc_status(toy, iid):
    return toy.status(iid)


ENG = {"Cookie": "pa_engineer=1"}


def test_page_shows_ready_card_with_buttons_diff_validation_and_refresh(live):
    toy, pid, port = live
    status, _, html = _req(port, "GET", "/overview")                   # the engineer Overview lists it
    assert status == 200
    assert "Proposals awaiting approval" in html and pid in html and f"/review/{pid}" in html
    assert 'id="live-region"' in html and "data-live" in html and "location.reload" not in html
    js = _req(port, "GET", "/static/app.js")[2].split("A page keeps itself current", 1)[1]        # the script every page has (X7)
    assert "DOMParser" in js and "location.reload" not in js
    status, _, html = _req(port, "GET", f"/review/{pid}", headers=ENG)  # and it is decided on its page
    assert status == 200
    assert 'action="/approve"' in html and 'action="/reject"' in html
    assert "What would change" in html and "How it was tested" in html
    assert "The exact change" in html and 'class="add"' in html          # the diff, for engineers


def test_approve_applies_and_starts_verification_of_the_incident(live):
    toy, pid, port = live
    live_pipeline = toy.repo / "dags/toy/pipeline.py"
    before = live_pipeline.read_text()
    status, loc, _ = _req(port, "POST", "/approve", {"proposal_id": pid, "confirm": "apply"})
    assert status == 303 and loc.startswith("/?msg=Approved. The change to Toy is installed")
    assert live_pipeline.read_text() != before                       # the patch landed
    assert {p["proposal_id"]: p["status"] for p in list_proposals(toy.settings)}[pid] == "APPLIED"
    assert _inc_status(toy, "inc_aaaa1111") == "applied"             # not resolved: verified first
    [job] = toy.store.jobs(kind="verify")
    assert job["status"] == "queued" and job["payload"]["proposal_id"] == pid
    _, _, html = _req(port, "GET", "/proposals")                             # no longer waiting
    assert pid not in html
    _, _, html = _req(port, "GET", "/proposals?tab=history")                 # recorded as applied
    assert pid in html and ">Applied<" in html and "APPLIED" in html


def test_reject_archives_with_reason(live):
    toy, pid, port = live
    status, loc, _ = _req(port, "POST", "/reject", {"proposal_id": pid, "reason": "not now"})
    assert status == 303 and "Rejected" in urllib.parse.unquote_plus(loc)
    p = {p["proposal_id"]: p for p in list_proposals(toy.settings)}[pid]
    assert p["status"] == "REJECTED" and p["reject_reason"] == "not now"
    assert _inc_status(toy, "inc_aaaa1111") == "open"                # rejection leaves it open ...
    assert toy.store.incident("inc_aaaa1111")["needs_human"] == 1    # ... and marked as needing a human
    assert (toy.settings.proposals_dir / "_archive" / pid / "rejection.json").exists()


def test_reject_requires_reason(live):
    toy, pid, port = live
    _, loc, _ = _req(port, "POST", "/reject", {"proposal_id": pid, "reason": "  "})
    assert "err=1" in loc
    assert {p["proposal_id"]: p["status"] for p in list_proposals(toy.settings)}[pid] == "READY_FOR_APPROVAL"


def test_double_approve_is_refused_not_crashing(live):
    toy, pid, port = live
    _req(port, "POST", "/approve", {"proposal_id": pid, "confirm": "apply"})
    status, loc, _ = _req(port, "POST", "/approve", {"proposal_id": pid, "confirm": "apply"})
    assert status == 303 and "err=1" in loc and "Refused" in urllib.parse.unquote_plus(loc)
    from pipeline_agent.dashboard import flash as FL
    again = {"Cookie": f"{FL.NAME}={list(FL._KEPT)[-1]}"}             # the browser goes where it is sent, with its cookie
    assert "Refused" in _req(port, "GET", "/", headers=again)[2]
    assert "Refused" not in _req(port, "GET", "/", headers=again)[2]  # shown once


def test_unknown_proposal_and_cross_origin_and_routes(live):
    toy, pid, port = live
    _, loc, _ = _req(port, "POST", "/approve", {"proposal_id": "p-nope", "confirm": "apply"})
    assert "err=1" in loc
    status, _, _ = _req(port, "POST", "/approve", {"proposal_id": pid}, {"Origin": "http://evil.example"})
    assert status == 403
    assert {p["proposal_id"]: p["status"] for p in list_proposals(toy.settings)}[pid] == "READY_FOR_APPROVAL"
    assert _req(port, "GET", "/nope")[0] == 404
    assert _req(port, "POST", "/nope", {})[0] == 404


def test_flash_message_is_escaped(live):
    _, _, port = live
    from pipeline_agent.dashboard import flash as FL
    cookie = FL.put("<script>alert(1)</script>").split(";")[0]
    _, _, html = _req(port, "GET", "/", headers={"Cookie": cookie})
    assert "<script>alert(1)" not in html and "alert(1)" in html
    _, _, html = _req(port, "GET", "/?msg=not+from+an+address&err=1")   # a message in an address is not shown
    assert "not from an address" not in html


def test_approve_refused_while_generation_job_active_reject_still_allowed(live, tmp_path):
    import json
    import os
    toy, pid, port = live
    d = tmp_path / "jobs" / "g-20261128-010101-abcd"                # same tmp_path as the fixture's jobs dir
    d.mkdir(parents=True)
    (d / "job.json").write_text(json.dumps({"job_id": d.name, "pipeline_id": "newpipe",
                                            "status": "generating", "pid": os.getpid()}))
    _, _, html = _req(port, "GET", f"/review/{pid}")
    card = html.split("Your decision", 1)[1].split("</section>", 1)[0]
    assert "approve when it has finished" in card and 'action="/approve"' not in card
    assert 'action="/reject"' in card
    status, loc, _ = _req(port, "POST", "/approve", {"proposal_id": pid, "confirm": "apply"})
    assert status == 303 and "err=1" in loc
    assert "approve after it finishes" in urllib.parse.unquote_plus(loc)
    assert {p["proposal_id"]: p["status"] for p in list_proposals(toy.settings)}[pid] == "READY_FOR_APPROVAL"
    assert _inc_status(toy, "inc_aaaa1111") == "proposal_ready"      # untouched by the refused approve
    status, loc, _ = _req(port, "POST", "/reject", {"proposal_id": pid, "reason": "not now"})
    assert "err=1" not in loc
    assert {p["proposal_id"]: p["status"] for p in list_proposals(toy.settings)}[pid] == "REJECTED"
