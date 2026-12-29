"""The remaining healing rules, end to end on the bike-share fixture with the service in-process:
contain pending confirmation (confirm, release), a fix must not invent, an incident a person
reported, a finding on a held source period, and "heal this" for a backlog incident."""
from __future__ import annotations

import json
import shutil
import sys

import pytest
import yaml

from pipeline_agent.lifecycle import HELD_REASON, PassSummary
from pipeline_agent.runtime import holds as H
from tests.bikeshare.world import TEST_DAY
from tests.lifecycle.test_bikeshare_lifecycle import DAY, RENAMED, Sys, alias_agent, rename
from tests.lifecycle.test_bikeshare_outcomes import Sys2, _contract, _decide, _rewrite, _tried, _trips

import datetime as dt


@pytest.fixture
def system(tmp_path):
    for m in ("trips", "trips.pipeline"):
        sys.modules.pop(m, None)
    s = Sys2(tmp_path)
    s.agent_ran = False
    s.detect()
    yield s
    s.stop()
    for m in ("trips", "trips.pipeline"):
        sys.modules.pop(m, None)


def _rel(s) -> str:
    return s.rides().relative_to(s.world.root).as_posix()


def _raise(s, check: str, rule: dict, severity: str = "warn") -> dict:
    """A finding of a check this small workspace has no learned values for, raised as a pass would."""
    iid = s.store.insert_incident(pipeline_id="trips", source_id="rides", check_id=check, period=DAY,
                                  severity=severity, check_family=check.split(".")[0],
                                  observed={"row_rule": rule}, files=[_rel(s)], fingerprint="f1")
    s.svc.life._after_raise({("rides", DAY): [iid]}, PassSummary())
    return s.store.incident(iid)


def _pending(column: str, decision: str = "CONTAIN_PENDING", **bounds):
    def agent(settings, case):
        _contract(case, lambda raw: raw.update(quarantine=[
            {"id": f"suspect_{column}", "source": "rides", "rule": "out_of_range", "column": column,
             "max_fraction": 0.2, **bounds}]), f"set aside rides with a suspect {column}")
        return _decide(case, decision, "the values may be real; the file cannot settle it")
    return agent


FARE = {"rule": "out_of_range", "column": "fare_eur", "max": 5000}


def _to_pending(s, hundredfold=(4, 5, 6)):
    """Three rides with a fare ten thousand times too high (or real?): contained pending confirmation."""
    s.af.trigger("trips", "first")
    _rewrite(s, lambda rows: [rows[i].update(fare_eur=round(rows[i]["fare_eur"] * 10000, 2)) for i in hundredfold])
    s.detect()
    inc = _raise(s, "value_range.out_of_bounds:fare_eur", FARE)
    s.agent = _pending("fare_eur", max=5000)
    assert s.work() == 1
    inc = s.store.incident(inc["incident_id"])
    assert inc["status"] == "proposal_ready", inc["reason"]
    return inc


# ------------------------------------------------------------------ a. contain pending confirmation
def test_contain_pending_sets_the_rows_aside_and_leaves_the_incident_open_until_a_person_confirms(system):
    s = system
    inc = _to_pending(s)
    root = s.svc.settings.proposals_dir / inc["proposal_id"]
    v = json.loads((root / "validation.json").read_text())
    proof = v["proofs"]["containment"]                          # its own proof: exactly the suspect rows, nothing else
    assert proof["expected"] == {_rel(s): {"rows": [4, 5, 6]}} == proof["quarantined"] and proof["comparison"]["equal"]
    assert "contain_pending:exactly_the_suspect_rows" in v["target_keys"]
    assert "Contain pending confirmation" in (root / "proposal.md").read_text()
    good = _trips(s)[0][0]
    s.svc.apply_proposal(inc["proposal_id"], channel="test")    # a human approves the contract change
    assert s.work() >= 1
    inc = s.store.incident(inc["incident_id"])
    assert (inc["status"], inc["needs_human"], inc["resolution"]) == ("contained_pending", 1, None), inc["reason"]
    assert "a person confirms they are bad or releases them" in inc["reason"]
    assert _trips(s)[0][0] == good - 3 and _trips(s, "SELECT COUNT(*) FROM _pa_quarantine") == [(3,)]
    assert s.detect()["resolved"] == 0 and s.store.incident(inc["incident_id"])["status"] == "contained_pending"
    out = s.client.post("/internal/incidents/action", {"action": "confirm", "incident_id": inc["incident_id"],
                                                       "note": "the till was misconfigured that morning"})
    assert (out["status"], out["resolution"]) == ("resolved", "contained_confirmed")
    last = s.store.events(inc["incident_id"])[-1]["reason"]
    assert last.startswith("the rows set aside are bad: confirmed by ") and "via cli" in last and "till" in last
    assert _trips(s, "SELECT COUNT(*) FROM _pa_quarantine") == [(3,)]         # they stay set aside
    assert "quarantine" in yaml.safe_load((s.ws.contracts / "trips.yaml").read_text())


def test_releasing_contained_rows_removes_the_rule_and_loads_them_and_is_logged(system):
    s = system
    inc = _to_pending(s)
    s.svc.apply_proposal(inc["proposal_id"], channel="test")
    s.work()
    before = yaml.safe_load((s.ws.contracts / "trips.yaml").read_text())
    n = _trips(s)[0][0]
    with pytest.raises(Exception, match="statement"):
        s.client.post("/internal/incidents/action", {"action": "release", "incident_id": inc["incident_id"]})
    out = s.client.post("/internal/incidents/action", {"action": "release", "incident_id": inc["incident_id"],
                                                       "note": "three group bookings, the fares are real"})
    assert out["status"] == "resolved" and out["rules"] == ["suspect_fare_eur"] and out["run_id"]
    after = yaml.safe_load((s.ws.contracts / "trips.yaml").read_text())
    assert "quarantine" not in after and after["version"] == before["version"] + 1
    assert "released by" in after["change_log"][-1] and "group bookings" in after["change_log"][-1]
    assert {k: v for k, v in after.items() if k not in ("quarantine", "version", "change_log")} == {
        k: v for k, v in before.items() if k not in ("quarantine", "version", "change_log")}
    assert _trips(s)[0][0] == n + 3 and _trips(s, "SELECT COUNT(*) FROM _pa_quarantine") == [(0,)]   # they loaded
    inc = s.store.incident(inc["incident_id"])
    assert (inc["status"], inc["resolution"]) == ("resolved", "released")
    assert "the values are real: released into the table by" in inc["reason"] and "group bookings" in inc["reason"]
    assert s.detect()["raised"] == 0


def test_rows_a_check_of_the_pipeline_rejects_cannot_be_released_and_stay_set_aside(system):
    s = system
    s.af.trigger("trips", "first")
    _rewrite(s, lambda rows: [r.update(minutes=-7) for r in rows[4:7]])
    s.detect()
    inc = s.inc("value_range.out_of_bounds:minutes")
    s.agent = _pending("minutes", min=0)
    s.work()
    inc = s.inc(inc["check_id"])
    s.svc.apply_proposal(inc["proposal_id"], channel="test")
    s.work()
    assert s.inc(inc["check_id"])["status"] == "contained_pending"
    text = (s.ws.contracts / "trips.yaml").read_text()
    with pytest.raises(Exception, match="cannot be released"):
        s.client.post("/internal/incidents/action", {"action": "release", "incident_id": inc["incident_id"],
                                                     "note": "they are real"})
    assert (s.ws.contracts / "trips.yaml").read_text() == text                # nothing changed
    assert s.inc(inc["check_id"])["status"] == "contained_pending"
    assert _trips(s, "SELECT COUNT(*) FROM _pa_quarantine") == [(3,)]
    assert any("release refused" in e["reason"] and "they are real" in e["reason"]
               for e in s.store.events(inc["incident_id"]))


def test_a_plain_contain_still_resolves_when_verified(system):
    s = system
    s.af.trigger("trips", "first")
    _rewrite(s, lambda rows: [r.update(minutes=-7) for r in rows[4:7]])
    s.detect()
    s.agent = _pending("minutes", decision="CONTAIN", min=0)
    s.work()
    inc = s.inc("value_range.out_of_bounds:minutes")
    s.svc.apply_proposal(inc["proposal_id"], channel="test")
    s.work()
    assert (s.inc(inc["check_id"])["status"], s.inc(inc["check_id"])["resolution"]) == ("resolved", "fix_verified")


# ------------------------------------------------------------------ b. a fix must not invent
def _divide(basis=None):
    def agent(settings, case):
        p = case.staging / "pipelines" / "trips" / "pipeline.py"
        old = '    table = rides.merge('
        assert old in p.read_text()
        p.write_text(p.read_text().replace(
            old, '    rides.loc[rides["fare_eur"] > 5000, "fare_eur"] = rides["fare_eur"] / 10000\n' + old))
        out = case.staging / "agent_out"
        (out / "diagnosis.md").write_text("Three fares look like cents.\n")
        (out / "decision.json").write_text(json.dumps(
            {"decision": "FIX", "root_cause": "fares in cents", "attempts": 1,
             "files_changed": ["pipelines/trips/pipeline.py"], **({"basis": basis} if basis else {})}))
        return {"ok": True, "error": None}
    return agent


def _cents(s, with_unit: bool):
    s.af.trigger("trips", "first")
    rows = s.world.ride_rows(TEST_DAY)
    for i, r in enumerate(rows):
        if 4 <= i < 7:
            r["fare_eur"] = round(r["fare_eur"] * 10000, 2)
        if with_unit:
            r["fare_unit"] = "cent" if 4 <= i < 7 else "eur"
    s.world.write_rides(TEST_DAY, rows, header=list(rows[0]))
    s.detect()
    return _raise(s, "value_range.out_of_bounds:fare_eur", FARE)


@pytest.mark.parametrize("basis, why", [
    (None, "names no column"),                                  # an inferred pattern is not a stated basis
    ({"column": "fare_eur"}, "the flagged column itself"),
    ({"column": "bike_ref"}, "does not separate"),              # a column that says nothing about these rows
    ({"column": "no_such"}, "has no column"),
])
def test_a_fix_that_changes_values_without_a_basis_stated_in_the_delivery_is_not_ready(system, basis, why):
    s = system
    inc = _cents(s, with_unit=False)
    s.agent = _divide(basis)
    s.work()
    inc = s.store.incident(inc["incident_id"])
    assert _tried(s, inc), inc["reason"]        # the values would load "corrected": no fix to approve with one click
    [p] = list(s.svc.settings.proposals_dir.glob("p-*"))
    v = json.loads((p / "validation.json").read_text())
    assert v["proofs"]["basis"]["ok"] is False and why in v["proofs"]["basis"]["why"]
    assert v["proofs"]["basis"]["flagged_rows"] == 3
    assert "fix:changed_values_have_a_stated_basis" in v["regressions"]
    assert "Does the delivery state the basis" in (p / "proposal.md").read_text()


def test_a_fix_that_changes_values_is_ready_when_a_column_of_the_delivery_states_the_basis(system):
    s = system
    inc = _cents(s, with_unit=True)
    s.agent = _divide({"column": "fare_unit"})
    s.work()
    inc = s.store.incident(inc["incident_id"])
    assert inc["status"] == "proposal_ready", inc["reason"]
    v = json.loads((s.svc.settings.proposals_dir / inc["proposal_id"] / "validation.json").read_text())
    assert v["proofs"]["basis"]["ok"] and v["proofs"]["basis"]["values_on_flagged_rows"] == ["cent"]


def test_a_fix_of_how_the_data_is_read_needs_no_basis(system):
    s = system
    s.agent = alias_agent                                       # a renamed column: naming, not values
    rename(s.rides())
    s.detect()
    s.work()
    inc = s.inc(RENAMED)
    assert inc["status"] == "proposal_ready"
    v = json.loads((s.svc.settings.proposals_dir / inc["proposal_id"] / "validation.json").read_text())
    assert "basis" not in v["proofs"]


# ------------------------------------------------------------------ c. an incident a person raised
def _report(s, text="the fares of the afternoon look too low"):
    return s.client.post("/internal/incidents/report", {"pipeline_id": "trips", "source_id": "rides", "period": DAY,
                                                        "text": text})["incident_id"]


def test_an_incident_a_person_reported_is_diagnosed_but_never_closed_by_the_system(system):
    s = system
    s.af.trigger("trips", "first")
    s.agent = lambda settings, case: _decide(case, "NO_CHANGE", "the fares follow the tariff; nothing is wrong")
    iid = _report(s)
    inc = s.store.incident(iid)
    assert (inc["check_id"], inc["check_family"], inc["status"]) == ("person.report", "person", "heal_queued")
    assert json.loads(inc["observed_json"])["report"].startswith("the fares")
    assert s.work() == 1 and s.agent_ran                        # no triage: the agent looked at it
    inc = s.store.incident(iid)
    assert (inc["status"], inc["needs_human"], inc["resolution"]) == ("escalated", 1, None)   # not "no change needed"
    assert "the agent recommends no change" in inc["reason"] and "only a person closes it" in inc["reason"]
    s.world.stamp("rides", TEST_DAY)
    _rewrite(s, lambda rows: rows.pop())                        # the period's data changes; a pass re-evaluates it
    s.detect()
    assert s.store.incident(iid)["status"] == "escalated"       # a pass never resolves it
    with pytest.raises(Exception, match="still open"):
        _report(s, "again")
    out = s.client.post("/internal/incidents/action", {"action": "resolve", "incident_id": iid, "note": "tariff checked"})
    assert (out["status"], out["resolution"]) == ("resolved", "resolved_by_person")
    assert "closed by" in s.store.incident(iid)["reason"] and "tariff checked" in s.store.incident(iid)["reason"]


def test_a_verified_fix_for_a_reported_incident_still_waits_for_the_person(system):
    s = system
    s.agent = lambda settings, case: _decide(case, "ESCALATE", "needs a look")
    iid = _report(s, "the rides file has a new header")
    s.work()
    life = s.svc.life
    s.store.transition(iid, "proposal_ready", "a fix is staged", proposal_id="p-x", needs_human=0)   # as a READY heal leaves it
    jid = life.applied("p-x", "trips")
    job = s.store.job(jid)
    assert life.verify_started(job) == [iid]
    life.verify_finished(job, True, "run ok; periods clean")
    inc = s.store.incident(iid)
    assert (inc["status"], inc["needs_human"], inc["resolution"]) == ("open", 1, None)
    assert "fix verified" in inc["reason"] and "only a person closes it" in inc["reason"]
    assert s.client.post("/internal/incidents/action", {"action": "resolve", "incident_id": iid})["status"] == "resolved"


def test_only_a_reported_incident_can_be_closed_by_hand_and_a_report_needs_a_real_source(system):
    s = system
    rename(s.rides())
    s.agent = alias_agent
    s.detect()
    with pytest.raises(Exception, match="raised by a check"):
        s.client.post("/internal/incidents/action", {"action": "resolve", "incident_id": s.inc(RENAMED)["incident_id"]})
    with pytest.raises(Exception, match="does not read"):
        s.client.post("/internal/incidents/report", {"pipeline_id": "trips", "source_id": "nope", "period": DAY,
                                                     "text": "x"})


# ------------------------------------------------------------------ d. a held source period
def test_a_finding_on_a_source_period_whose_load_is_held_does_not_go_to_the_agent(system):
    s = system
    shutil.copyfile(s.world.path("rides", TEST_DAY - dt.timedelta(days=1)), s.rides())     # yesterday's file again
    out = s.detect()
    assert out["raised"] == 2 and out["heal_jobs"] == 0
    stale, other = s.inc("stale.identical_to_previous"), s.inc("ordering.out_of_window:started_at")
    assert "trips" in H.read(H.path(s.ws.state)) and stale["status"] == "escalated"
    assert (other["status"], other["reason"], other["needs_human"]) == ("escalated", HELD_REASON, 1)
    assert s.work() == 0 and not s.agent_ran                    # no triage job, no agent
    # the same finding without a hold goes its normal way (here: triage)
    s.world.write_rides(TEST_DAY)
    s.world.stamp("rides", TEST_DAY)
    s.detect()
    assert H.read(H.path(s.ws.state)) == {}


# ------------------------------------------------------------------ e. heal this
def test_a_backlog_incident_is_healed_only_when_a_person_chooses_heal_this(tmp_path):
    for m in ("trips", "trips.pipeline"):
        sys.modules.pop(m, None)
    s = Sys(tmp_path)
    try:
        rename(s.rides())                                       # already wrong when the source is first evaluated
        out = s.detect()
        assert out["backlog"] >= 1 and out["heal_jobs"] == 0
        inc = s.inc(RENAMED)
        assert (inc["backlog"], inc["status"]) == (1, "open") and s.work() == 0 and s.mails() == []
        got = s.client.post("/internal/incidents/action", {"action": "heal_this", "incident_id": inc["incident_id"]})
        assert got["status"] == "heal_queued" and len(got["heal_jobs"]) == 1
        assert s.work() == 1 and s.heals == [[inc["incident_id"]]]
        inc = s.inc(RENAMED)
        assert (inc["status"], inc["backlog"]) == ("proposal_ready", 0)
        assert any(e["reason"].startswith("heal this: chosen by") for e in s.store.events(inc["incident_id"]))
        assert any("A fix is ready for your approval" in m for m in s.mails()), s.mails()        # alerted like any other heal
        with pytest.raises(Exception, match="not a backlog incident"):
            s.client.post("/internal/incidents/action", {"action": "heal_this", "incident_id": inc["incident_id"]})
    finally:
        s.stop()
        for m in ("trips", "trips.pipeline"):
            sys.modules.pop(m, None)


# ------------------------------------------------------------------ a shared source in a heal
def _share_rides(s):
    """Declare rides in shared/sources.yaml and reference it from trips (as a converted workspace does)."""
    from pipeline_agent.contracts import shared as SH
    p = s.ws.contracts / "trips.yaml"
    before = SH.load(p)
    decl = next(x for x in before["sources"] if x["id"] == "rides")
    SH.write_declarations(s.ws.contracts, {"rides": decl}, {"rides": SH.declaration_text(p.read_text(), "rides")})
    p.write_text(SH.with_references(p.read_text(), ["rides"]))
    assert SH.load(p) == before and "{shared: rides}" in p.read_text()
    return SH


def test_a_heal_works_on_a_shared_source_and_a_wrong_change_of_its_declaration_is_refused(system):
    s = system
    SH = _share_rides(s)
    assert s.detect()["raised"] == 0                            # where it is declared changes nothing detection sees
    rename(s.rides())
    s.detect()
    inc = s.inc(RENAMED)

    def edits_the_shared_declaration(settings, case):
        sh = SH.path(case.staging / "contracts")
        assert sh.is_file() and SH.path(case.originals / "contracts").is_file()     # it travels with the case
        sh.write_text(sh.read_text().replace("fare_eur: float64", "fare: float64"))
        return alias_agent(settings, case)

    s.agent = edits_the_shared_declaration
    s.work()
    inc = s.inc(RENAMED)
    assert inc["status"] == "heal_failed", inc["reason"]
    [p] = list(s.svc.settings.proposals_dir.glob("p-*"))
    # a renamed column is answered in the shared declaration (X8, C2), and only a right change passes: this one
    # leaves the contract naming a column the declaration no longer has
    v = json.loads((p / "validation.json").read_text())
    assert v["verdict"] == "FAILED_VALIDATION" and "detect:contract:invalid" in v["regressions"]
    live = SH.path(s.ws.contracts).read_text()
    assert "fare_eur: float64" in live                          # nothing of it reached the workspace
    s.agent = alias_agent                                       # the fix in the pipeline's own code is fine
    s.store.transition(inc["incident_id"], "open", "again", needs_human=0)
    s.svc.life._after_raise({("rides", DAY): [inc["incident_id"]]}, PassSummary())
    s.work()
    inc = s.inc(RENAMED)
    assert inc["status"] == "proposal_ready", inc["reason"]
    s.svc.apply_proposal(inc["proposal_id"], channel="test")
    s.work()
    assert s.inc(RENAMED)["status"] == "resolved" and SH.path(s.ws.contracts).read_text() == live
    assert "{shared: rides}" in (s.ws.contracts / "trips.yaml").read_text()


def test_a_heal_of_a_finding_about_values_cannot_change_a_shared_declaration(system):
    s = system
    SH = _share_rides(s)
    s.detect()
    live = SH.path(s.ws.contracts).read_text()
    rows = s.world.ride_rows(TEST_DAY)
    rows[5]["dock_from"] = "DK-999"
    s.world.write_rides(TEST_DAY, rows)
    s.detect()

    def edits_the_shared_declaration(settings, case):
        sh = SH.path(case.staging / "contracts")
        sh.write_text(sh.read_text().replace("fare_eur: float64", "fare_eur: string"))
        return alias_agent(settings, case)

    s.agent = edits_the_shared_declaration
    s.work()
    assert s.agent_ran
    [p] = list(s.svc.settings.proposals_dir.glob("p-*"))
    assert "policy:shared_sources_unchanged" in json.loads((p / "validation.json").read_text())["regressions"]
    assert SH.path(s.ws.contracts).read_text() == live


# ------------------------------------------------------------------ a held run is not a success
def test_enable_tells_a_held_run_from_a_run_that_loaded(system):
    from pipeline_agent import clock as CK
    from pipeline_agent.cli import held_run
    s = system
    last = lambda: _trips(s, "SELECT run_id FROM _pa_runs ORDER BY rowid DESC LIMIT 1")[0][0]     # noqa: E731
    s.af.trigger("trips", "first")
    first = last()
    assert held_run(s.ws.warehouse, "trips", first) is None     # it loaded
    CK.set_time(s.ws.root, dt.datetime.combine(TEST_DAY, dt.time(12)))
    s.rides().unlink()
    CK.advance(s.ws.root, CK.parse_duration("1d"))
    s.detect()
    assert "trips" in H.read(H.path(s.ws.state))
    s.af.trigger("trips", "second")                             # Airflow calls this run a success
    why = held_run(s.ws.warehouse, "trips", last())
    assert why and "freshness.missing_file" in why and why.startswith("held:")
    assert held_run(s.ws.warehouse, "trips", first) is None     # not the latest run: not judged


# ------------------------------------------------------------------ what a person sees and decides
def test_the_incidents_page_offers_each_decision_and_the_dashboard_carries_it_out(system):
    import urllib.parse
    import urllib.request

    from pipeline_agent.dashboard.data import Paths
    from pipeline_agent.dashboard.pages import route
    s = system
    paths = Paths.from_workspace(s.ws)
    port = s.svc.srv.server_address[1]

    def post(path, **form):
        from tests.web import press
        return press(f"http://127.0.0.1:{port}{path}", form)

    inc = _to_pending(s)
    s.svc.apply_proposal(inc["proposal_id"], channel="test")
    s.work()
    html = route(paths, "/incidents")[1]
    assert "contained, awaiting confirmation" in html and "Waiting for your decision" in html
    assert "Confirm bad" in html and "Release rows" in html and 'action="/incident-action"' in html
    assert "Report an incident no check raised" in html and 'action="/report-incident"' in html
    assert ">contained, pending confirmation<" in route(paths, "/health/quality")[1]     # its own outcome
    assert "Refused" in post("/incident-action", action="release", incident_id=inc["incident_id"])   # no statement
    assert "The rows stay out of the table and this is closed" in post("/incident-action", action="confirm", incident_id=inc["incident_id"],
                                             note="till misconfigured")
    done = s.store.incident(inc["incident_id"])
    assert (done["status"], done["resolution"]) == ("resolved", "contained_confirmed") and "via dashboard" in done["reason"]
    assert "resolved (rows set aside, confirmed bad)" in route(paths, "/incidents")[1]
    # a report, through the form; the agent recommends no change; the person closes it
    s.agent = lambda settings, case: _decide(case, "NO_CHANGE", "nothing is wrong")
    assert "Reported as inc_" in post("/report-incident", pipeline_id="trips", source_id="rides", period=DAY,
                                      text="fares look low")
    assert "Refused" in post("/report-incident", pipeline_id="trips", source_id="nope", period=DAY, text="x")
    [rep] = s.store.incidents("check_family='person'")
    s.work()
    html = route(paths, "/incidents")[1]
    assert rep["incident_id"] in html and ">Close&hellip;<" in html
    assert "is closed" in post("/incident-action", action="resolve", incident_id=rep["incident_id"], note="checked")
    assert s.store.incident(rep["incident_id"])["resolution"] == "resolved_by_person"
    assert "resolved (closed by a person)" in route(paths, "/incidents")[1]
    # the health page counts the new endings as their own outcomes
    q = route(paths, "/health/quality")[1]
    assert ">closed by a person<" in q and ">contained<" in q and "contained, pending confirmation" not in q
    assert "hygiene" in q                                        # the hygiene family is in the coverage grid
    assert "full rebuild" in route(paths, "/")[1]                # the load mode of each pipeline


def test_the_incidents_page_offers_heal_this_for_a_backlog_incident(tmp_path):
    from pipeline_agent.dashboard.data import Paths
    from pipeline_agent.dashboard.pages import route
    for m in ("trips", "trips.pipeline"):
        sys.modules.pop(m, None)
    s = Sys(tmp_path)
    try:
        rename(s.rides())
        s.detect()
        inc = s.inc(RENAMED)
        html = route(Paths.from_workspace(s.ws), "/incidents")[1]
        assert "open (found at first evaluation)" in html and "Heal this&hellip;" in html
        assert f'name="incident_id" value="{inc["incident_id"]}"' in html and 'name="action" value="heal_this"' in html
        assert "Heal this&hellip;" not in route(Paths.from_workspace(s.ws), "/incidents", {}, live=False)[1]
    finally:
        s.stop()
        for m in ("trips", "trips.pipeline"):
            sys.modules.pop(m, None)


# ------------------------------------------------------------------ nothing is quiet (the feed)
def test_what_the_system_handles_alone_is_in_the_feed_and_can_be_acknowledged_or_sent_back(system):
    import urllib.parse
    import urllib.request

    from pipeline_agent import feed as F
    from pipeline_agent.dashboard.data import Paths
    from pipeline_agent.dashboard.pages import route
    s = system
    paths = Paths.from_workspace(s.ws)
    port = s.svc.srv.server_address[1]

    def post(path, **form):
        from tests.web import press
        return press(f"http://127.0.0.1:{port}{path}", form)

    assert F.entries(s.ws.incidents_db, s.ws.warehouse) == []
    s.af.trigger("trips", "first")
    _rewrite(s, lambda rows: rows.reverse())                    # another order: triage closes it by itself
    s.detect()
    s.work()
    [x] = F.entries(s.ws.incidents_db, s.ws.warehouse)
    inc = s.store.incident(x["incident_id"])
    assert inc["resolution"] == "no_change_needed" and x["acknowledged"] is None and x["kind"] == "checked, nothing to change"
    assert "both gave exactly the same table" in x["why"] and "exactly what it would have been" in x["effect"]
    home = route(paths, "/")[1]
    assert "Handled automatically" in home and "have not been looked at by anyone yet" in home and x["seen"] in home
    assert "no_change_needed" not in route(paths, "/handled")[1]            # no internal state names
    page = route(paths, f"/incident/{x['incident_id']}")[1]
    assert "What was seen" in page and "Everything that happened" in page and "The check the system ran" in page
    assert 'href="/handled"' in route(paths, "/health/quality")[1]
    # acknowledged: counted no more, kept in the full list, logged with who
    assert "1 entry marked as seen by you" in post("/feed/ack", key=x["key"], back="/handled")
    [y] = F.entries(s.ws.incidents_db, s.ws.warehouse)
    assert y["acknowledged"]["via"] == "dashboard" and F.unacknowledged([y]) == []
    assert any("seen and acknowledged by" in e["reason"] for e in s.store.events(x["incident_id"]))
    assert "All 1 have been looked at" in route(paths, "/")[1]
    # treat this differently: an instruction is required; the agent gets it; the proposal is a normal one
    assert "Not done" in post("/feed/treat", incident_id=x["incident_id"], instruction="  ")
    seen = {}

    def agent(settings, case):
        seen["instruction"] = json.loads(case.incident["observed_json"]).get("instruction")
        return alias_agent(settings, case) if False else _decide(case, "NO_CHANGE", "the order does not matter")
    s.agent = agent
    assert "Sent back with your instruction" in post("/feed/treat", incident_id=x["incident_id"],
                                                     instruction="sort the rides by start time before loading")
    cur = s.store.incident(x["incident_id"])
    assert cur["status"] == "heal_queued" and cur["occurrence"] == inc["occurrence"] + 1
    assert any("treat this differently: asked by" in e["reason"] and "sort the rides" in e["reason"]
               for e in s.store.events(x["incident_id"]))
    s.work()
    assert seen["instruction"]["text"] == "sort the rides by start time before loading"
    cur = s.store.incident(x["incident_id"])
    # the agent's "no change" is a recommendation now: the system does not close it a second time
    assert cur["status"] == "escalated" and cur["needs_human"] == 1 and "asked for this to be treated differently" in cur["reason"]
    assert F.entries(s.ws.incidents_db, s.ws.warehouse) == []
    s.detect()                                                  # nor does a later pass
    assert s.store.incident(x["incident_id"])["status"] == "escalated"
    s.svc.incident_action("resolve", x["incident_id"], note="fine as it is", channel="test")
    assert s.store.incident(x["incident_id"])["resolution"] == "resolved_by_person"
    with pytest.raises(SystemExit, match="was not handled automatically"):
        s.svc.treat_differently(x["incident_id"], "again")
