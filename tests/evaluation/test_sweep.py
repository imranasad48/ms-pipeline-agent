"""The live sweep (pipeline_agent/evaluation/sweep.py): a case through a running workspace, watched
only through the dashboard's pages and the alert log, cleaned up the way a person would."""
import json
import os
import sys
import threading
import time

import pytest
import yaml

from pipeline_agent.dashboard.data import Paths
from pipeline_agent.dashboard.pages import route
from pipeline_agent.evaluation import demo
from pipeline_agent.evaluation import settings as S
from pipeline_agent.evaluation import sweep as SW
from pipeline_agent.healing.proposals import list_proposals
from tests.bikeshare.world import TEST_DAY
from tests.lifecycle.test_bikeshare_lifecycle import Sys

SEED = 7
DAY = TEST_DAY.isoformat()


class LiveSys(Sys):
    def heal(self, job, ids):                                   # as the production worker: triage leaves no proposal
        from pipeline_agent.healing.heal import run_heal
        from tests.lifecycle.test_bikeshare_lifecycle import alias_agent
        case, verdict = run_heal(self.svc.settings, ids, agent_fn=alias_agent, agent=job["payload"].get("agent", True))
        return (case.proposal_id if case.root.exists() else None), verdict


@pytest.fixture
def live(tmp_path, monkeypatch):
    yield from _live(tmp_path, monkeypatch)


@pytest.fixture
def live_on_arrival(tmp_path, monkeypatch):
    """The same, with the service starting a pipeline's load when its files arrive (as a workspace runs)."""
    yield from _live(tmp_path, monkeypatch, on_arrival=True)


def _live(tmp_path, monkeypatch, on_arrival=False):
    """The bike-share workspace with its service, and an evaluation home with three evaluated cases:
    a renamed column (a fix), a dock feed that never came (a held load) and rides sent newest first
    (nothing to change)."""
    for m in ("trips", "trips.pipeline"):
        sys.modules.pop(m, None)
    s = LiveSys(tmp_path / "sys", on_arrival=on_arrival)
    s.detect()                                                  # the history's own findings: backlog
    s.af.trigger("trips", "first")
    h = tmp_path / "home"
    rides, feed = s.world.path("rides", TEST_DAY), s.world.path("dock_feed", TEST_DAY)
    rel = {k: str(p.relative_to(s.world.root)) for k, p in (("rides", rides), ("feed", feed))}
    later = (rides.stat().st_atime_ns, rides.stat().st_mtime_ns + 60 * 10**9)
    renamed = h / "scenarios" / "t_renamed" / str(SEED) / "data" / rel["rides"]
    renamed.parent.mkdir(parents=True)
    renamed.write_text(rides.read_text().replace("fare_eur", "fare", 1))
    os.utime(renamed, ns=later)
    lines = rides.read_text().splitlines()
    reversed_ = h / "scenarios" / "t_reversed" / str(SEED) / "data" / rel["rides"]
    reversed_.parent.mkdir(parents=True)
    reversed_.write_text("\n".join([lines[0], *reversed(lines[1:])]) + "\n")
    os.utime(reversed_, ns=later)
    (h / "scenarios" / "t_missing" / str(SEED) / "data").mkdir(parents=True)
    res = h / "results" / "healing_x"
    res.mkdir(parents=True)
    case = {"mode": "detected", "business_date": DAY}
    (res / "cases.json").write_text(json.dumps({
        "t_renamed": {**case, "type": "t_renamed", "target": rel["rides"], "source_id": "rides"},
        "t_missing": {**case, "type": "t_missing", "target": rel["feed"], "source_id": "dock_feed"},
        "t_reversed": {**case, "type": "t_reversed", "target": rel["rides"], "source_id": "rides"}}))
    (res / "table.csv").write_text(
        "type,case,detected_as,outcome\n"
        f't_renamed,"trips <- rides, {DAY}",schema.renamed,FIX ready for approval\n'
        f't_missing,"trips <- dock_feed, {DAY}",freshness.missing_file,"escalated by policy (no agent), load held"\n'
        f't_reversed,"trips <- rides, {DAY}",ordering.non_monotonic,"no change needed (triage, no agent)"\n')
    for t, sev in (("t_missing", "critical"), ("t_renamed", "critical"), ("t_reversed", "warn")):
        (res / "cases" / t).mkdir(parents=True)
        (res / "cases" / t / "plan.json").write_text(json.dumps(
            {"incident_ids": ["i1"], "all_incidents": [{"incident_id": "i1", "severity": sev}]}))
    (h / "mapping.yaml").write_text(yaml.safe_dump({"types": {"t_renamed": {}, "t_missing": {}, "t_reversed": {}}}))
    monkeypatch.setattr(S, "DEFAULT_SEED", SEED)
    S.configure(h)
    monkeypatch.setattr(demo, "_ws", lambda: s.ws)
    stop = threading.Event()

    def service():                                              # what the running service does by itself
        while not stop.is_set():
            try:
                s.detect()
                s.work()
            except Exception as ex:                             # noqa: BLE001
                print("service loop:", type(ex).__name__, ex)
            stop.wait(0.2)
    th = threading.Thread(target=service, daemon=True)
    th.start()
    sw = SW.Sweep(s.ws, tmp_path / "out", log=lambda *_: None, poll_s=0.2, visible_timeout_s=30, outcome_timeout_s=60,
                  agent_timeout_s=60, clean_timeout_s=60, email_wait_s=10, quiet_email_wait_s=1, run_wait_s=1,
                  base_url=f"http://127.0.0.1:{s.svc.port}", screenshots=False)
    yield s, sw, rel
    stop.set()
    th.join(timeout=20)
    s.stop()
    S.configure(None) if os.environ.get("PA_EVALUATION_DIR") else None
    for m in ("trips", "trips.pipeline"):
        sys.modules.pop(m, None)


def test_the_expectation_of_each_outcome_label_and_the_email_it_promises():
    e = SW.expectation
    assert (e("FIX ready for approval")["kind"], e("CONTAIN pending confirmation ready for approval")["kind"]) == ("READY", "READY")
    assert e("escalated by policy (no agent), load held") == {"label": "escalated by policy (no agent), load held",
                                                              "kind": "POLICY", "held": True, "agent": False}
    assert e("no change needed (agent)")["agent"] and not e("no change needed (triage, no agent)")["agent"]
    assert e("asks a person: load it or ignore it")["kind"] == "ASK" and e("informational finding: no action")["kind"] == "INFO"
    assert SW.expected_email(e("FIX ready for approval"), ["warn"]) == "FIX STAGED"
    assert SW.expected_email(e("escalated by the agent"), ["warn"]) == "NEEDS A HUMAN"
    assert SW.expected_email(e("escalated by policy (no agent), load held"), ["critical", "warn"]) == "PIPELINE BROKE"
    assert SW.expected_email(e("escalated by policy (no agent)"), ["warn"]) is None
    assert SW.expected_email(e("no change needed (triage, no agent)"), ["critical"]) is None


def test_a_held_load_is_seen_on_the_incidents_page_mailed_once_and_gone_after_the_restore(live):
    s, sw, rel = live
    before = demo.snapshot(s.ws)
    rec = sw.run_case("t_missing", 1)
    assert rec["observed"] == "escalated by policy (no agent), load held" and rec["page"] == "/incidents"
    assert rec["text"].startswith("A file did not arrive: A file that was due for this period did not arrive.")
    assert "waiting for a person" in rec["text"] and "Held loads: trips" in rec["text"]
    assert rec["load"]["held"] and rec["load"]["state"] == "held: table unchanged"
    assert rec["email_expected"] == "PIPELINE BROKE" and rec["email_seen"] == ["PIPELINE BROKE (sent)"] and rec["email_ok"]
    assert [e["trigger"] for e in rec["emails"]] == ["PIPELINE BROKE"]
    assert rec["restore"]["verified"] and rec["restore"]["clean"] and demo.snapshot(s.ws) == before
    assert rec["visible_s"] is not None and rec["outcome_s"] >= rec["visible_s"]
    assert rec["pass"] and rec["why_failed"] == []
    # the feed says what the person was shown, and that the file arrived
    assert any(x.startswith("A file did not arrive (went away by itself): The file arrived after all.")
               for x in rec["feed_after_restore"])
    assert sw.clean_state()["clean"]


def test_a_proposal_is_seen_on_the_overview_rejected_never_applied_and_the_workspace_is_clean_again(live):
    s, sw, rel = live
    contract = (s.ws.contracts / "trips.yaml").read_text()
    rec = sw.run_case("t_renamed", 1)
    assert rec["observed"] == "FIX ready for approval" and rec["page"] == "/"
    assert rec["text"].startswith("Awaiting your approval: trips") and "agent decision: FIX" in rec["text"]
    assert rec["email_seen"] == ["FIX STAGED (sent)"] and rec["email_ok"]
    assert len(rec["cleanup"]) == 1 and rec["cleanup"][0].startswith("rejected p-")
    props = list_proposals(s.svc.settings)
    assert [p["status"] for p in props] == ["REJECTED"] and props[0]["reject_reason"] == "live sweep"
    assert (s.ws.contracts / "trips.yaml").read_text() == contract          # nothing was installed
    assert rec["restore"]["verified"] and rec["restore"]["clean"] and rec["pass"]
    sw.save([rec])
    recs = sw.run(["t_renamed"])                                            # a second attempt is kept beside the first
    assert [(r["attempt"], r["pass"]) for r in recs] == [(1, True), (2, True)]
    table = (sw.out / "table.md").read_text()
    assert "| t_renamed | FIX ready for approval | FIX ready for approval | / |" in table and "pass (attempt 2)" in table
    assert len(list_proposals(s.svc.settings)) == 2 and {p["status"] for p in list_proposals(s.svc.settings)} == {"REJECTED"}


def test_what_ends_without_a_person_is_seen_in_the_feed_with_no_email(live):
    s, sw, rel = live
    rec = sw.run_case("t_reversed", 1)
    assert rec["observed"] == "no change needed (triage, no agent)" and rec["page"] == "/handled"
    assert "Records out of order (checked, nothing to change)" in rec["text"] and "both gave exactly the same table" in rec["text"]
    assert rec["email_expected"] == "none" and rec["email_seen"] == [] and rec["emails"] == [] and rec["email_ok"]
    assert rec["load"]["rows"] == rec["load"]["rows_before"] and rec["pass"]


def test_an_outcome_other_than_the_expected_one_fails_and_the_workspace_is_still_cleaned(live):
    s, sw, rel = live
    sw.rows["t_missing"]["outcome"] = "FIX ready for approval"              # the expectation is not what happens
    rec = sw.run_case("t_missing", 1)
    assert not rec["pass"] and rec["observed"] == "escalated by policy (no agent), load held"
    assert any(w.startswith("outcome: expected “FIX ready for approval”") for w in rec["why_failed"])
    assert any(w.startswith("email: expected FIX STAGED") for w in rec["why_failed"])
    assert rec["restore"]["verified"] and rec["restore"]["clean"] and sw.clean_state()["clean"]


def test_the_pages_are_read_as_a_person_reads_them(live):
    s, sw, rel = live
    paths = Paths.from_workspace(s.ws)
    (s.world.root / rel["feed"]).unlink()
    time.sleep(1.5)                                             # the service loop sees it
    page = route(paths, "/incidents", live=True)[1]
    [row] = [r for r in SW.open_incidents(page) if r["source"] == "dock_feed" and r["period"] == DAY]
    assert (row["what"], row["check"], row["family"], row["pipeline"]) == (
        "A file did not arrive", "freshness.missing_file", "freshness", "trips")
    assert row["state"] == "escalated (needs a human)" and row["id"].startswith("inc_")
    [held] = SW.held_loads(page)
    assert (held["pipeline"], held["source"], held["period"], held["incident"]) == ("trips", "dock_feed", DAY, row["id"])
    assert SW.pipeline_page(route(paths, "/pipeline/trips", live=True)[1])["held"]
    inc = SW.incident_page(route(paths, f"/incident/{row['id']}", live=True)[1])
    assert inc["stands"] == "waiting for a person" and inc["latest"] == "policy: this check is not healed automatically"
    assert inc["seen"] == "A file that was due for this period did not arrive."


def test_a_condition_answered_once_is_raised_again_when_it_is_delivered_again_after_being_corrected(live):
    """The answer "nothing to change" was for one delivery. The file was corrected; the same faulty
    file delivered again, byte for byte, is a new event a person is told about again. While the
    faulty file simply stays, it is never raised twice."""
    s, sw, rel = live
    first = sw.run_case("t_reversed", 1)
    again = sw.run_case("t_reversed", 2)
    assert first["pass"] and again["pass"] and again["observed"] == "no change needed (triage, no agent)"
    # The second delivery's entry was acknowledged by the clean-up and stays listed (without a key).
    # The third delivery is a NEW entry, one a person has not seen yet: wait for that one, not for
    # any entry of this kind (the old one is on the page before the third delivery is even noticed,
    # and it leaves the page for a moment while the incident is open again and being checked).
    # A delivery is "again" only if the corrected file was seen in between: the case's clean-up does
    # not wait for a pass (the incident was closed before the restore), so one is made here.
    s.detect()
    demo.inject("t_reversed")

    def third():
        return [x for x in sw.dash.feed() if x["source"] == "rides" and x["period"] == DAY and x["key"]
                and x["kind"] == "checked, nothing to change"]
    seen = sw.wait_for(third, 30, "the third delivery")
    assert seen and len(seen) == 1
    [inc] = s.store.incidents("source_id='rides' AND period=? AND check_id LIKE 'ordering.%'", (DAY,))
    assert (inc["occurrence"], inc["status"]) == (3, "resolved")
    events = len(s.store.events(inc["incident_id"]))
    for _ in range(5):                                          # five more passes over the unchanged faulty file,
        s.detect()                                              # made here (not waited for): never raised twice
        s.work()
    assert third() == seen
    [now] = s.store.incidents("incident_id=?", (inc["incident_id"],))
    assert (now["occurrence"], now["status"]) == (3, "resolved") and len(s.store.events(inc["incident_id"])) == events
    rows = [r for r in SW.open_incidents(sw.dash.get("/incidents")) if r["source"] == "rides" and "first evaluation" not in r["state"]]
    assert rows == []
    assert "verified" in demo.restore()


def test_the_same_number_of_rows_is_not_the_same_table():
    """A period replaced by the wrong rows left the row count as it was; the sweep compared counts."""
    from pipeline_agent.evaluation.sweep import content_of
    cols = ["k", "v", "loaded_at"]
    a = content_of((cols, [(1, "a", "t1"), (2, "b", "t1")]), "loaded_at")
    assert a == content_of((cols, [(2, "b", "t9"), (1, "a", "t8")]), "loaded_at")        # order and load time aside
    assert a != content_of((cols, [(1, "a", "t1"), (2, "a", "t1")]), "loaded_at")
    assert a != content_of((cols, [(1, "a", "t1"), (2, "b", "t1")]), None)
    assert content_of(None) is None


# ------------------------------------------------------------------ a case is over when the restored file's load is
def clean_as_it_was_judged_before(sw, tg, base) -> bool:
    """The check the sweep made until brief T3, in what it looked at: nothing open on the pages, no
    run of the case's pipeline going or failed, and the case's table with the rows and the content
    it had before the injection."""
    if not sw.clean_state()["clean"]:
        return False
    p = sw.dash.pipeline(tg["pipeline"])
    if p["run_status"] in ("running", "queued", "failed") or sw.table_rows(tg["pipeline"]) != base["rows"]:
        return False
    return sw.content(tg["pipeline"]) == base["content"]


def _hold_loads(s):
    """Airflow accepts a run of trips and executes it when the test says so."""
    held, gate, real = [], {"hold": False}, s.af.trigger

    def trigger(dag_id, run_id):
        if gate["hold"] and dag_id == "trips":
            held.append((dag_id, run_id))
            return None
        return real(dag_id, run_id)
    s.af.trigger = trigger
    return held, gate, real


def test_a_case_is_not_clean_while_the_load_of_the_restored_file_is_still_to_come(live_on_arrival):
    """Rides delivered newest first load the same rows: the table is what it was before the
    injection while the injected file is loaded, and still is once the file is put back. The old
    check called the case clean at that moment, with the load of the restored file accepted by
    Airflow and not yet run: the next case's injection then met that load. Now the case is clean
    only when that load has finished."""
    s, sw, rel = live_on_arrival
    tg = sw.target("t_reversed")
    base = sw.baseline(tg)
    key = ("rides", rel["rides"])
    before = base["loaded_from"]["trips"][key]
    demo.inject("t_reversed")
    assert sw.wait_for(lambda: sw.loaded_from(["trips"])["trips"].get(key) not in (None, before)
                       and sw.clean_state()["clean"], 60, "the injected file to be loaded and judged")
    held, gate, run = _hold_loads(s)
    gate["hold"] = True
    restored = sw.restoring()
    assert restored["files"] == [rel["rides"]] and restored["pipelines"] == {"trips": [key]}
    assert "verified: all" in demo.restore()
    assert sw.wait_for(lambda: held, 60, "the service to start the load of the restored file")
    assert sw.wait_for(lambda: sw.clean_state()["clean"], 30, "the pages to be empty")

    assert clean_as_it_was_judged_before(sw, tg, base)             # the hole: the load is still to come
    why = sw.load_to_come(base, restored)
    assert why and held[0][1] in why and "has not finished" in why, why
    assert sw.loads_since(restored) == [f"trips: {held[0][1]}"]

    gate["hold"] = False
    run(*held[0])                                                  # Airflow runs it
    # the service's arrival pass that started this load ends on its own thread: on a busy machine
    # it may still be ending here, so the case becomes clean once it has (and must, within 30 s)
    assert sw.wait_for(lambda: sw.load_to_come(base, restored) is None, 30, "the restored file's load to be over")
    assert sw.load_to_come(base, restored) is None
    assert sw.tables_changed(base) == []
    assert sw.loaded_from(["trips"])["trips"][key] == before


def test_the_clean_up_of_a_case_waits_for_the_load_of_the_restored_file(live_on_arrival):
    """The whole case through the sweep, with Airflow taking two seconds to run what it accepted
    after the restore: the case ends only after that run."""
    s, sw, rel = live_on_arrival
    held, gate, run = _hold_loads(s)
    finished, restoring = [], sw.restoring

    def late():
        while not held:
            time.sleep(0.05)
        time.sleep(2)
        run(*held[0])
        finished.append(held[0][1])

    def at_restore():
        gate["hold"] = True
        threading.Thread(target=late, daemon=True).start()
        return restoring()
    sw.restoring = at_restore
    rec = sw.run_case("t_reversed", 1)
    gate["hold"] = False
    assert rec["pass"] and rec["restore"]["clean"], rec
    assert finished and rec["restore"]["loads_waited_for"] == [f"trips: {finished[0]}"]
    assert rec["restore"]["read_by"] == ["trips"] and rec["restore"]["restored_files"] == 1


def test_a_table_other_than_the_cases_own_that_changed_is_not_clean(live):
    """Every table is compared with what it held before the injection, not the case's alone. A
    table is not read again only where the storage itself says it was not written since."""
    s, sw, rel = live
    tg = sw.target("t_reversed")
    base = sw.baseline(tg)
    assert set(base["tables"]) == {"trips", "fleet_health", "safety_log"}   # every destination of the workspace
    assert base["tables"]["fleet_health"]["content"] is None and sw.tables_changed(base) == []
    st, kind = s.ws.storage, type(s.ws.storage)
    reads, fetch, info = [], kind.fetch, kind.info
    kind.fetch = lambda self, t: (reads.append(t), fetch(self, t))[1]
    try:
        assert sw.tables_changed(base) == [] and reads == ["trips"]    # a local file does not say: read again
        st.write(lambda con: con.execute('UPDATE trips SET minutes = minutes + 1 WHERE rowid = 1'))
        assert sw.tables_changed(base) == ["trips"]                # the same number of rows, other content
        st.write(lambda con: con.execute('UPDATE trips SET minutes = minutes - 1 WHERE rowid = 1'))
        assert sw.tables_changed(base) == []
        # a warehouse says when each table was last written
        stamp = {"trips": 1000}
        kind.info = lambda self, t: (lambda i: i and {**i, "modified": stamp.get(t, 1)})(info(self, t))
        sw._tables = None
        base = sw.baseline(tg)
        reads.clear()
        assert sw.tables_changed(base) == [] and reads == []       # not written since: not read
        st.write(lambda con: con.execute('UPDATE trips SET minutes = minutes + 1 WHERE rowid = 1'))
        stamp["trips"] = 2000
        assert sw.tables_changed(base) == ["trips"] and reads == ["trips"]
    finally:
        kind.fetch, kind.info = fetch, info


def test_the_sweep_runs_on_the_workspaces_own_cases_when_no_evaluation_is_about_it(live, monkeypatch, tmp_path):
    """Brief X6, stage 6: no evaluated outcome is known, so a case passes when the check that should see the
    fault did, the outcome was final, its email was the promised one, and the workspace is as before."""
    s, sw, _ = live
    monkeypatch.setattr(demo, "evaluated", lambda ws: None)
    own = SW.Sweep(s.ws, tmp_path / "own", log=lambda *_: None, poll_s=0.2, visible_timeout_s=30, outcome_timeout_s=60,
                   agent_timeout_s=60, clean_timeout_s=60, email_wait_s=10, quiet_email_wait_s=1, run_wait_s=1,
                   base_url=f"http://127.0.0.1:{s.svc.port}", screenshots=False)
    before = demo.snapshot(s.ws)
    rec = own.run_case("timing_missing_file", 1)
    assert own.own and rec["checks"] == ["freshness.missing_file"], rec
    assert rec["pass"] and rec["why_failed"] == [], rec
    assert rec["restore"]["verified"] and rec["restore"]["clean"] and demo.snapshot(s.ws) == before
    monkeypatch.setitem(own.cases["timing_missing_file"], "sees", ["schema.columns_changed"])      # another check than promised
    rec = own.run_case("timing_missing_file", 2)
    assert not rec["pass"] and "expected a finding of schema.columns_changed" in rec["why_failed"][0]
