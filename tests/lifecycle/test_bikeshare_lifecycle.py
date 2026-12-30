"""The whole incident life cycle on the bike-share fixture, as the running system does it: the one
service (store, internal API, worker, alerting), detection passes reported over the internal API
exactly as the Airflow task reports them, a fake healing agent, a fake Airflow. No LLM, no docker.

    raise -> group -> heal -> reject -> recur -> heal -> apply -> verify -> resolved
    break -> restore -> self-resolved
"""
from __future__ import annotations

import datetime as dt
import email
import json
import shutil
import sys
import threading
from pathlib import Path

import pytest

from pipeline_agent import clock as CK
from pipeline_agent import workspace as W
from pipeline_agent.alerts.mailer import FileMailer
from pipeline_agent.detection import watch
from pipeline_agent.healing.heal import run_heal
from pipeline_agent.healing.proposals import list_proposals
from pipeline_agent.internal_api import ApiError, Client, api_file
from pipeline_agent.runtime.dag import dag_file_text
from pipeline_agent.service import Service
from tests.bikeshare.world import CONTRACTS, TEST_DAY, Bikeshare, D
from tests.dashboard.fake_airflow import FakeAirflow

FIX = Path(__file__).parents[1] / "fixtures" / "bikeshare" / "runtime"
RENAMED = "schema.columns_changed"
DAY = TEST_DAY.isoformat()
SAID_DAY = f"{TEST_DAY.day} {TEST_DAY:%B %Y}"                    # as an email says it


def alias_agent(settings, case):
    """Fake agent: accept the vendor's new column name as an alias (pipeline code only)."""
    p = case.staging / "pipelines" / "trips" / "pipeline.py"
    old = 'rides = sources.read("rides", with_file=True)'
    assert old in p.read_text()
    p.write_text(p.read_text().replace(old, old[:-1] + ', aliases={"fare_eur": ["fare"]})'))
    (case.staging / "agent_out" / "diagnosis.md").write_text("The rides vendor renamed fare_eur to fare.\n")
    (case.staging / "agent_out" / "decision.json").write_text(json.dumps(
        {"decision": "FIX", "root_cause": "column renamed", "attempts": 1,
         "files_changed": ["pipelines/trips/pipeline.py"]}))
    return {"ok": True, "error": None}


class Sys:
    """One workspace with the service running in this process (no background threads)."""

    kind = "python"                            # "dbt": the same pipeline as a dbt pipeline (brief T2, part 2)

    def __init__(self, tmp: Path, on_arrival: bool = False):
        self.world = Bikeshare(tmp / "data").build()
        self.ws = W.init(tmp / "ws", self.world.root, name="bike", timezone="UTC", git=False,
                         restricted_files=["answer_key.*"],
                         # files in these tests are dropped whole and judged at once; the readiness
                         # tests (tests/lifecycle/test_readiness.py) set their own settle time
                         # and they start every pipeline run themselves: loading on arrival has its
                         # own tests (tests/lifecycle/test_load_on_arrival.py), which switch it on
                         extra={"detection": {"settle_seconds": 0}, "loads": {"on_arrival": on_arrival}})
        for name in ("fleet.yaml", "safety.yaml"):
            shutil.copy(CONTRACTS / name, self.ws.contracts / name)
        shutil.copy(FIX / "trips.yaml", self.ws.contracts / "trips.yaml")
        if self.kind == "dbt":
            import yaml
            shutil.copytree(FIX.parent / "dbt" / "trips", self.ws.pipelines / "trips",
                            ignore=shutil.ignore_patterns("__pycache__"))
            raw = yaml.safe_load((self.ws.contracts / "trips.yaml").read_text())
            raw["kind"] = "dbt"
            raw["destination"].pop("mode", None)
            (self.ws.contracts / "trips.yaml").write_text(yaml.safe_dump(raw, sort_keys=False))
        else:
            shutil.copytree(FIX / "pipelines" / "trips", self.ws.pipelines / "trips",
                            ignore=shutil.ignore_patterns("__pycache__"))
        (self.ws.pipelines / "trips_dag.py").write_text(dag_file_text("trips"))
        CK.set_time(self.ws.root, dt.datetime.combine(TEST_DAY + dt.timedelta(days=2), dt.time(12)))
        self.outbox = tmp / "outbox"
        self.heals: list = []
        self.af = FakeAirflow(repo_root=self.ws.root, data_root=self.world.root, warehouse=self.ws.warehouse)
        self.af.restricted = ("answer_key.*",)
        self.af.paused["trips"] = False
        self.start()

    def start(self):
        self.svc = Service(self.ws, 0, log=lambda *_: None, airflow=self.af, heal_fn=self.heal,
                           mailer=FileMailer(self.outbox))
        self.svc.start(background=False)
        self.thread = threading.Thread(target=self.svc.srv.serve_forever, daemon=True)
        self.thread.start()
        self.store, self.client = self.svc.store, Client.for_workspace(self.ws)

    def stop(self):
        self.svc.srv.shutdown()
        self.svc.stop()

    def heal(self, job, ids):
        self.heals.append(list(ids))
        case, verdict = run_heal(self.svc.settings, ids, agent_fn=alias_agent,
                                 on_case=lambda c: self.on_case(job, c))
        return case.proposal_id, verdict

    def on_case(self, job, case):
        pass

    def detect(self) -> dict:
        """One detection pass, as the Airflow task runs it (plan and report over the internal API)."""
        return watch.run_and_report(self.ws, log=lambda *_: None, client=self.client)["summary"]

    def work(self) -> int:
        n = 0
        while self.svc.worker.run_once():
            n += 1
        self.svc.deliver_alerts()
        return n

    def rides(self, day=TEST_DAY) -> Path:
        return self.world.path("rides", day)

    def mails(self) -> list:
        return [" ".join(email.message_from_bytes(p.read_bytes())["Subject"].split())
                for p in sorted(self.outbox.glob("*.eml"))] if self.outbox.exists() else []

    def inc(self, check=RENAMED, period=DAY) -> dict:
        [i] = self.store.incidents("check_id=? AND period=?", (check, period))
        return i

    def trail(self, iid) -> list:
        return [(e["occurrence"], e["to_status"]) for e in self.store.events(iid)]


@pytest.fixture
def system(tmp_path):
    for m in ("trips", "trips.pipeline"):
        sys.modules.pop(m, None)
    s = Sys(tmp_path)
    yield s
    s.stop()
    for m in ("trips", "trips.pipeline"):
        sys.modules.pop(m, None)


def rename(path: Path, extra: str = ""):
    """The vendor renames a column (and, with `extra`, sends the file again with one more row)."""
    text = path.read_text().replace("fare_eur", "fare", 1)
    path.write_text(text + extra)


def test_life_cycle_raise_group_heal_reject_recur_apply_verify_and_self_resolve(system):
    s = system
    # ---- the first evaluation: whatever the history already has is recorded, never healed or mailed
    first = s.detect()
    assert first["heal_jobs"] == 0 and first["alerts"] == 0 and first["raised"] == first["backlog"] > 0
    assert s.work() == 0 and s.mails() == [] and s.store.jobs() == []
    assert s.detect() == {"raised": 0, "resolved": 0, "groups": 0, "heal_jobs": 0, "alerts": 0, "backlog": 0}

    # ---- raise + group: a file changes; no date is named anywhere
    rename(s.rides())
    out = s.detect()
    assert (out["raised"], out["groups"], out["heal_jobs"], out["alerts"]) == (1, 1, 1, 0)
    inc = s.inc()
    assert (inc["status"], inc["occurrence"], inc["source_id"], inc["backlog"]) == ("heal_queued", 1, "rides", 0)
    [job] = s.store.jobs(kind="heal")
    assert job["payload"]["incident_ids"] == [inc["incident_id"]] and job["payload"]["period"] == DAY
    assert s.detect()["heal_jobs"] == 0                                # the same files: nothing new

    # ---- heal: the worker runs the job; one proposal, one alert
    assert s.work() == 1
    inc = s.inc()
    [p1] = [p for p in list_proposals(s.svc.settings) if p["status"] == "READY_FOR_APPROVAL"]
    assert (inc["status"], inc["proposal_id"]) == ("proposal_ready", p1["proposal_id"])
    assert s.mails() == [f"[datAutonomic] A fix is ready for your approval: The columns of a file changed: Rides, {SAID_DAY}"]

    # ---- reject: open, marked as needing a human; the unchanged file is never healed again
    s.client.post("/internal/proposals/reject", {"proposal_id": p1["proposal_id"], "reason": "wrong fix"})
    inc = s.inc()
    assert (inc["status"], inc["needs_human"], inc["occurrence"]) == ("open", 1, 1)
    for _ in range(2):
        assert s.detect()["raised"] == 0 and s.work() == 0
    assert len(s.heals) == 1 and len(s.mails()) == 1

    # ---- recur: the file changes again and the check still fails -> a new occurrence, healed and mailed once
    rename(s.rides(), extra="R-extra;B01;DK-101;DK-102;2027-04-26T23:30:00;10;2.5\n")
    out = s.detect()
    assert (out["raised"], out["heal_jobs"]) == (1, 1), [(i["check_id"], i["period"], i["status"], i["occurrence"], i["backlog"], i["reason"]) for i in s.store.incidents("status<>'resolved' AND period<>'2027-04-27'")]
    assert s.inc()["occurrence"] == 2 and s.inc()["needs_human"] == 0
    assert s.work() == 1 and len(s.heals) == 2
    inc = s.inc()
    ready = [p for p in list_proposals(s.svc.settings) if p["status"] == "READY_FOR_APPROVAL"]
    assert [p["proposal_id"] for p in ready] == [inc["proposal_id"]] and inc["proposal_id"] != p1["proposal_id"]
    assert s.mails()[-1] == f"[datAutonomic] A fix is ready for your approval: The columns of a file changed: Rides, {SAID_DAY} (time 2)"
    assert len(s.mails()) == 2

    # ---- apply: a human approves; the incident is applied, not resolved, and a verify job is queued
    live = s.ws.pipelines / "trips" / "pipeline.py"
    assert "aliases" not in live.read_text()
    s.client.post("/internal/proposals/apply", {"proposal_id": inc["proposal_id"]})
    assert "aliases" in live.read_text() and s.inc()["status"] == "applied"
    [vj] = s.store.jobs(kind="verify")
    assert vj["status"] == "queued" and vj["payload"]["units"] == [["rides", DAY]]

    # ---- verify: the pipeline runs through Airflow, the period is re-evaluated, only then resolved
    assert s.work() == 1
    inc = s.inc()
    assert (inc["status"], inc["resolution"], inc["needs_human"]) == ("resolved", "fix_verified", 0)
    assert any(c[0] == "trigger" and c[1] == "trips" and c[2].startswith("verify__") for c in s.af.calls)
    assert s.store.job(vj["job_id"])["result"]["verified"] is True
    assert s.trail(inc["incident_id"]) == [
        (1, "open"), (1, "heal_queued"), (1, "healing"), (1, "proposal_ready"), (1, "open"),
        (2, "open"), (2, "heal_queued"), (2, "healing"), (2, "proposal_ready"), (2, "applied"), (2, "verifying"),
        (2, "resolved")]
    assert s.detect()["raised"] == 0 and s.work() == 0                 # the fixed, unchanged file stays resolved
    assert len(s.mails()) == 2                                         # approving and verifying mail nothing

    # ---- self-resolution: a file breaks and is corrected before anyone acts
    other = s.rides(D(50))
    good = other.read_bytes()
    rename(other)
    assert s.detect()["heal_jobs"] == 1
    other.write_bytes(good)
    out = s.detect()
    assert out["resolved"] == 1
    gone = s.inc(period=D(50).isoformat())
    assert (gone["status"], gone["resolution"]) == ("resolved", "condition_gone") and "passes now" in gone["reason"]
    assert s.store.jobs(kind="heal")[-1]["status"] == "cancelled"
    assert s.work() == 0 and len(s.heals) == 2 and len(s.mails()) == 2

    # ---- a period a human confirmed as bad is never learned as normal
    assert s.svc.life.confirmed_periods() == {"rides": {DAY}}


def test_internal_api_needs_the_token_and_is_local(system):
    s = system
    doc = json.loads(api_file(s.ws).read_text())
    assert doc["host_url"] == f"http://127.0.0.1:{s.svc.port}" and doc["container_url"].startswith("http://host.docker.internal:")
    assert (api_file(s.ws).stat().st_mode & 0o777) == 0o600
    assert s.svc.srv.server_address[0] == "127.0.0.1"
    st = s.client.get("/internal/status")
    assert st["clock"]["mode"] == "replay" and set(st["parts"]) == {"dashboard", "internal_api", "worker", "alerts",
                                                                   "airflow_poller"}
    for token in ("", "wrong", doc["token"][:-1]):
        with pytest.raises(ApiError, match="403"):
            Client(doc["host_url"], token).get("/internal/status")
        with pytest.raises(ApiError, match="403"):
            Client(doc["host_url"], token).post("/internal/detect/report", {"units": []})
    assert s.store.query("SELECT COUNT(*) n FROM units")[0]["n"] == 0  # nothing a refused caller sent was applied
    with pytest.raises(ApiError, match="404"):
        s.client.get("/internal/nope")


def test_service_down_fails_the_pass_and_loses_nothing(system):
    s = system
    s.detect()
    rename(s.rides())
    s.stop()
    with pytest.raises(ApiError, match="not reachable"):               # the Airflow task fails and is retried
        watch.run_and_report(s.ws, log=lambda *_: None, client=s.client)
    s.start()
    out = s.detect()                                                   # the retry, once the service is back
    assert (out["raised"], out["heal_jobs"]) == (1, 1)


# ------------------------------------------------------------------ restart
def _dead_pid() -> int:
    import subprocess
    p = subprocess.Popen([sys.executable, "-c", "pass"])
    p.wait()
    return p.pid


def test_service_stopped_mid_heal_then_restarted_gives_one_proposal_and_one_alert(system):
    from pipeline_agent.worker import Interrupted
    s = system
    s.detect()
    rename(s.rides())
    assert s.detect()["heal_jobs"] == 1
    [job] = s.store.jobs(kind="heal")

    def stop_here(job_, case):                      # the case exists, the agent is running: the service stops
        (s.svc.worker.heal_dir(job_["job_id"]) / "proposal_id").write_text(case.proposal_id)
        raise Interrupted()

    s.on_case = stop_here
    assert s.svc.worker.run_once() is True
    half = [p for p in (s.ws.proposals_work).glob("p-*")]
    assert len(half) == 1 and list_proposals(s.svc.settings) == []      # a half-made proposal nobody indexed
    assert (s.store.job(job["job_id"])["status"], s.inc()["status"]) == ("running", "healing")
    s.store.update_job(job["job_id"], owner_pid=_dead_pid())            # ... and its process is gone
    s.stop()

    s.on_case = lambda job_, case: None
    s.start()                                                           # `pa up` again
    j = s.store.job(job["job_id"])
    assert (j["status"], j["attempts"], s.inc()["status"]) == ("queued", 0, "heal_queued")
    assert list(s.ws.proposals_work.glob("p-*")) == []                  # the orphan is gone
    assert s.detect()["heal_jobs"] == 0 and len(s.store.jobs(kind="heal")) == 1   # never a second job
    assert s.work() == 1
    [p] = list_proposals(s.svc.settings)
    assert p["status"] == "READY_FOR_APPROVAL" and len(list(s.ws.proposals_work.glob("p-*"))) == 1
    assert s.store.job(job["job_id"])["attempts"] == 1                  # the interrupted attempt was not counted
    assert s.mails() == [f"[datAutonomic] A fix is ready for your approval: The columns of a file changed: Rides, {SAID_DAY}"]
    s.stop()
    s.start()                                                           # another restart changes nothing
    assert s.work() == 0 and len(s.mails()) == 1 and len(list_proposals(s.svc.settings)) == 1


def test_restart_requeues_an_interrupted_verify_and_marks_a_pipeline_job_interrupted(system):
    s = system
    dead = _dead_pid()
    v = s.store.enqueue("verify", {"proposal_id": "p-x", "pipeline_id": "trips", "incident_ids": [], "units": []},
                        max_attempts=2)
    g = s.store.enqueue("generate", {"pipeline_id": "newpipe"}, job_id="g-20270428-010101-abcd")
    for jid, kind in ((v, "verify"), (g, "generate")):
        assert s.store.lease((kind,))["job_id"] == jid
        s.store.update_job(jid, owner_pid=dead)
    alive = s.store.enqueue("learn", {"sources": []})
    s.store.lease(("learn",))                                           # owned by this (living) process
    s.stop()
    s.start()
    assert (s.store.job(v)["status"], s.store.job(v)["attempts"]) == ("queued", 0)
    assert s.store.job(g)["status"] == "interrupted"
    assert s.store.job(alive)["status"] == "running"                    # never taken from a living owner


# ------------------------------------------------------------------ verification
def _to_applied(s):
    s.detect()
    rename(s.rides())
    s.detect()
    assert s.work() == 1
    s.client.post("/internal/proposals/apply", {"proposal_id": s.inc()["proposal_id"]})
    assert s.inc()["status"] == "applied"


def test_a_fix_whose_pipeline_run_fails_is_reopened_and_needs_a_human(system):
    s = system
    _to_applied(s)
    s.af.outcome = "failed"                                             # the Airflow run of the fixed pipeline fails
    assert s.work() == 1
    inc = s.inc()
    assert (inc["status"], inc["needs_human"], inc["resolution"]) == ("open", 1, None)
    assert "verification failed" in inc["reason"] and "Airflow run" in inc["reason"]
    [vj] = s.store.jobs(kind="verify")
    assert vj["status"] == "failed" and vj["result"]["verified"] is False
    assert s.mails()[-1] == f"[datAutonomic] An approved fix did not work: The columns of a file changed: Rides, {SAID_DAY}" and len(s.mails()) == 2
    assert s.detect()["heal_jobs"] == 0 and s.work() == 0               # not healed again while unchanged


def test_a_fix_that_leaves_the_period_with_a_new_problem_is_not_resolved(system):
    s = system
    _to_applied(s)
    p = s.rides()                                                       # the file changes under the fix: two rides
    lines = p.read_text().splitlines()                                  # with the same reference
    p.write_text("\n".join(lines + [lines[1]]) + "\n")
    assert s.work() == 1
    inc = s.inc()
    assert (inc["status"], inc["needs_human"]) != ("resolved", 0)
    assert s.store.jobs(kind="verify")[0]["result"]["verified"] is False


# ------------------------------------------------------------------ schedule checks follow the clock
def test_missing_file_is_raised_when_the_clock_makes_it_due_and_never_healed(system):
    s = system
    CK.set_time(s.ws.root, dt.datetime.combine(TEST_DAY, dt.time(12)))  # the day's rides file is due tomorrow 03:00
    s.detect()
    s.rides().unlink()                                                  # it never arrives
    out = s.detect()
    assert out["raised"] == 0, "not due yet: absence is not a problem"
    CK.advance(s.ws.root, CK.parse_duration("1d"))
    out = s.detect()
    assert (out["raised"], out["heal_jobs"], out["alerts"]) == (1, 0, 1)
    inc = s.inc("freshness.missing_file")
    assert (inc["severity"], inc["status"], inc["needs_human"]) == ("critical", "escalated", 1)
    assert s.work() == 0 and s.store.jobs(kind="heal") == []
    assert s.mails() == [f"[datAutonomic] A problem needs you: A file did not arrive: Rides, {SAID_DAY}"]
    assert s.client.get("/internal/status")["clock"]["as_of"] == "2027-04-27T12:00:00"
    s.world.write_rides(TEST_DAY)                                       # the file arrives
    assert s.detect()["resolved"] == 1
    assert s.inc("freshness.missing_file")["resolution"] == "condition_gone" and len(s.mails()) == 1


def test_an_undated_source_is_one_period_and_one_incident(system):
    import sqlite3
    s = system
    s.detect()
    assert [u["period"] for u in s.store.query("SELECT period FROM units WHERE source_id='fleet_register'")] == ["-"]
    reg = s.world.root / "ref" / "registry.sqlite"
    con = sqlite3.connect(reg)
    con.execute("ALTER TABLE bikes RENAME COLUMN frame_cm TO frame")
    con.commit()
    out = s.detect()
    assert out["raised"] >= 1 and out["groups"] == 1
    mine = s.store.incidents("source_id='fleet_register' AND status<>'resolved'")
    assert {i["period"] for i in mine} == {"-"} and len({i["group_id"] for i in mine}) == 1
    n = len(mine)
    con.execute("INSERT INTO bikes VALUES ('B99', 'city', '2026-01-15', 54)")     # it changes again, still broken
    con.commit()
    con.close()
    s.detect()
    again = s.store.incidents("source_id='fleet_register' AND status<>'resolved'")
    assert len(again) == n and {i["period"] for i in again} == {"-"}    # the same incidents, never one per day


# ------------------------------------------------------------------ learning
def test_learning_leaves_out_periods_with_a_confirmed_incident(system):
    from pipeline_agent.detection import config as C
    from pipeline_agent.detection import learn as L
    from pipeline_agent.detection.manifest import load_manifests
    s = system
    cfg = C.load_config(workspace=s.ws)
    manifests = load_manifests(s.ws.contracts, cfg)
    ctx = watch.context_for(s.ws, cfg)
    before = L.learn(manifests, ctx, {"rides"})["rides"]
    _to_applied(s)                                                       # a human approved a fix for that period
    exclude = s.svc.life.confirmed_periods()
    assert exclude == {"rides": {DAY}}
    after = L.learn(manifests, watch.context_for(s.ws, cfg), {"rides"}, exclude=exclude)["rides"]
    assert after["provenance"]["excluded_confirmed_incident_periods"] == [DAY]
    assert after["provenance"]["periods_read"] == before["provenance"]["periods_read"] - 1
    assert "excluded_confirmed_incident_periods" not in before["provenance"]
    # ... and after a pipeline is generated or replaced, re-learning is queued by itself
    assert s.work() == 1                                                 # (the fix is verified)
    jid = s.svc.worker.enqueue_learn("trips", "learn:test")
    assert s.store.job(jid)["payload"]["sources"] == ["dock_feed", "rides"]
    assert s.work() == 1 and s.store.job(jid)["status"] == "succeeded"
    assert (s.ws.learned / "rides.yaml").exists()


def test_a_heal_process_ended_by_a_service_stop_is_interrupted_not_crashed(system):
    """`pa down` ends the heal's process group itself; the worker must read that as a stop (the job is
    queued again and the attempt is not counted), never as a crashed heal."""
    import signal
    import subprocess

    from pipeline_agent.worker import Interrupted
    s = system
    w = s.svc.worker
    jid = s.store.enqueue("heal", {"incident_ids": []}, max_attempts=2)
    job = s.store.lease(("heal",))
    proc = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(60)"], start_new_session=True)
    w._stop.set()                                   # the service is stopping ...
    proc.send_signal(signal.SIGTERM)                # ... and has already ended the child
    proc.wait()
    try:
        with pytest.raises(Interrupted):
            w._wait(job, proc, 30)
    finally:
        w._stop.clear()
    assert job["job_id"] == jid


def test_the_service_keeps_the_detection_dag_scheduled(system):
    """A detection DAG left paused (an earlier session, or by hand in Airflow) would silently stop
    detection: the service's Airflow poller unpauses it; no other DAG's pause state is touched."""
    s = system
    s.af.paused.update({"detection_watch": True, "trips": True})
    s.svc.poll_airflow()
    assert s.af.paused == {**s.af.paused, "detection_watch": False, "trips": True}
    assert ("schedule_detection",) in s.af.calls and ("unpause", "trips") not in s.af.calls
    n = s.af.calls.count(("schedule_detection",))
    s.svc.poll_airflow()
    assert s.af.calls.count(("schedule_detection",)) == n               # already scheduled: left alone


def test_an_approved_proposals_load_is_not_a_warehouse_finding(system):
    """A person approves a fix; the verify run loads the table again through Airflow. That load is
    one of the system's: the warehouse checks, reading every row back after it, find nothing.

    Local storage only. On BigQuery the healing step runs as a separate program, which cannot use
    the test's fake BigQuery (it stops with "no BigQuery key"), so the fake cannot cover it here.
    The same behaviour was confirmed on real BigQuery in brief S1's scratch workspace: a proposal
    approved there, its verify run's load read back in full, 0 findings, "as its loads left it"."""
    from pipeline_agent.runtime.storage import watch as WC
    s = system
    s.detect()
    s.af.trigger("trips", "scheduled__1")
    assert s.af.runs["scheduled__1"]["state"] == "success"
    s.svc.warehouse_tick(full_now=["trips"])
    before = WC.expectations(s.ws.storage)["trips"]
    rename(s.rides())
    assert s.detect()["heal_jobs"] == 1 and s.work() == 1
    [p] = [p for p in list_proposals(s.svc.settings) if p["status"] == "READY_FOR_APPROVAL"]
    s.client.post("/internal/proposals/apply", {"proposal_id": p["proposal_id"]})
    assert s.work() == 1                                                      # the verify run loads the table
    assert any(c[0] == "trigger" and c[2].startswith("verify__") for c in s.af.calls)
    assert WC.expectations(s.ws.storage)["trips"]["written"] != before["written"]
    doc = s.svc.warehouse_tick(full_now=["trips"])
    assert doc["tables"]["trips"] == {**doc["tables"]["trips"], "tier": "full", "state": "as its loads left it"}
    assert s.store.incidents("check_family='warehouse'") == []


def test_a_live_table_that_is_not_the_proven_one_is_not_called_verified(system, monkeypatch):
    """Brief X6, found on Hand test: the load after an approval built another table than the one that was
    proven, from the same files, and was called verified ("files may have arrived since")."""
    from pipeline_agent.generation import validate as V
    from pipeline_agent.healing import proposals as PR
    s = system
    _to_applied(s)
    monkeypatch.setattr(V, "beside_live", lambda *a, **k: {"identical": False, "test_rows": 3, "live_rows": 3, "text": "3 rows changed."})
    same = PR.same_input
    monkeypatch.setattr(PR, "same_input", lambda *a: seen.append(same(*a)) or seen[-1])
    seen = []
    assert s.work() == 1
    assert seen == [True]                                               # read from the two loads' own records
    inc, [vj] = s.inc(), s.store.jobs(kind="verify")
    assert (inc["status"], inc["needs_human"]) == ("open", 1) and vj["result"]["verified"] is False
    assert "from the same files: 3 rows changed." in inc["reason"]


@pytest.mark.parametrize("who", ["an approval of another table", "nobody known", "an approval of this table"])
def test_a_live_file_changed_while_the_agent_works_is_judged_by_who_changed_it(system, who):
    """Brief X6, found on Hand test: a repair was refused as an "integrity violation" of the agent because
    a person approved the repair of another table while it was being worked on."""
    from pipeline_agent import installs as INS
    s = system
    s.detect()
    rename(s.rides())
    s.detect()
    f = s.ws.contracts / ("trips.yaml" if "this table" in who else "safety.yaml")

    def on_case(job, case):
        f.write_text(f.read_text() + "# changed while the agent worked\n")
        if who != "nobody known":
            INS.note(s.ws.root, [f])
    agent = globals()["alias_agent"]

    def run(job, ids):
        def fn(settings, case):
            on_case(job, case)
            return agent(settings, case)
        case, verdict = run_heal(s.svc.settings, ids, agent_fn=fn)
        return case.proposal_id, verdict
    s.svc.worker.heal_fn = run
    assert s.work() == 1
    inc = s.inc()
    said = (s.svc.settings.proposals_dir / inc["proposal_id"] / "proposal.md").read_text() if inc["proposal_id"] else ""
    if "another" in who:
        assert inc["status"] == "proposal_ready"
    elif who == "nobody known":
        assert inc["status"] == "heal_failed" and "INTEGRITY VIOLATION" in said
    else:
        assert inc["status"] == "heal_failed" and "was changed by an approval while" in said and "INTEGRITY" not in said


def test_what_the_system_could_not_finish_can_be_sent_back_as_the_page_says(system):
    """Brief X6, found on Hand test: "You can send it back with your own words" was said of a fix that could
    not be proven, and sending it back was refused."""
    from pipeline_agent.lifecycle import can_send_back, person_can
    s = system
    s.detect()
    rename(s.rides())
    s.detect()
    assert s.work() == 1
    pid = s.inc()["proposal_id"]
    s.client.post("/internal/proposals/reject", {"proposal_id": pid, "reason": "not like this"})
    inc = s.inc()
    assert inc["status"] == "open" and person_can(inc, None)["send_back"] is None
    s.store.update_incident(inc["incident_id"], status="heal_failed")
    assert can_send_back(s.inc(), None) and person_can(s.inc(), None)["send_back"] is None
    out = s.svc.life.treat_differently(inc["incident_id"], "call it by its new name", {"decided_by": "me", "decided_via": "dashboard"})
    assert out["heal_jobs"] and s.inc()["status"] == "heal_queued"
    assert not can_send_back(s.inc(), "instruction")                       # one at a time


def test_a_pass_with_nothing_to_check_yet_is_reported_as_made_and_ends_no_finding(system):
    """Brief X6 stage 7: `pa up` in a workspace whose setup is not finished waited ten minutes for a pass
    that had been made, because a pass without a table reported nothing."""
    from pipeline_agent.detection import watch as DW
    s = system
    s.detect()
    rename(s.rides())
    s.detect()
    before = s.store.incidents("status<>'resolved'")
    assert before
    con = s.store.tx()
    with con:
        s.store.set_meta("last_pass_at", "")
    kept = {p: p.read_text() for p in s.ws.contracts.rglob("*.yaml")}
    for p in kept:
        p.unlink()
    try:
        assert DW.run_and_report(s.ws, log=lambda *_: None, client=s.client, run_id="up__1") == {"units": 0}
    finally:
        for p, text in kept.items():
            p.write_text(text)
    assert s.store.meta("last_pass_at")
    assert s.store.incidents("status<>'resolved'") == before
