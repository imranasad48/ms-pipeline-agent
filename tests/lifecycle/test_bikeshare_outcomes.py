"""The ways an incident ends besides a code fix or an escalation, end to end on the bike-share
fixture with the service in-process: triage ("no change needed"), a fix judged on what the
pipeline produces, containment, an optional column, and the circuit breaker. Every mechanism is
also shown NOT firing when it should not."""
from __future__ import annotations

import datetime as dt
import json
import sqlite3
import sys

import pytest
import yaml

from pipeline_agent import clock as CK
from pipeline_agent.healing.heal import run_heal, triage_dir
from pipeline_agent.runtime import holds as H
from tests.bikeshare.world import TEST_DAY
from tests.lifecycle.test_bikeshare_lifecycle import DAY, Sys


class Sys2(Sys):
    agent = None                               # the fake agent of the test; None: the agent must not run

    def heal(self, job, ids):
        self.heals.append(list(ids))

        def agent(settings, case):
            assert self.agent is not None, "the agent ran although it should not have"
            self.agent_ran = True
            return self.agent(settings, case)
        case, verdict = run_heal(self.svc.settings, ids, agent_fn=agent, agent=job["payload"].get("agent", True))
        return (case.proposal_id if case.root.exists() else None), verdict


@pytest.fixture
def system(tmp_path):
    for m in ("trips", "trips.pipeline"):
        sys.modules.pop(m, None)
    s = Sys2(tmp_path)
    s.agent_ran = False
    s.detect()                                 # the first evaluation: everything found now is backlog
    yield s
    s.stop()
    for m in ("trips", "trips.pipeline"):
        sys.modules.pop(m, None)


def _decide(case, decision, why="because"):
    out = case.staging / "agent_out"
    (out / "diagnosis.md").write_text(why + "\n")
    (out / "decision.json").write_text(json.dumps({"decision": decision, "root_cause": why, "attempts": 1}))
    return {"ok": True, "error": None}


def _contract(case, fn, note):
    p = case.staging / "contracts" / "trips.yaml"
    raw = yaml.safe_load(p.read_text())
    fn(raw)
    raw["version"] = raw.get("version", 1) + 1
    raw.setdefault("change_log", []).append(note)
    p.write_text(yaml.safe_dump(raw, sort_keys=False))


def _trips(s, sql="SELECT COUNT(*) FROM trips"):
    con = sqlite3.connect(s.ws.warehouse)
    try:
        return con.execute(sql).fetchall()
    finally:
        con.close()


def _rewrite(s, fn, day=TEST_DAY):
    rows = s.world.ride_rows(day)
    fn(rows)
    s.world.write_rides(day, rows)
    return rows


# ------------------------------------------------------------------ 1. triage
def test_a_deviation_that_does_not_reach_the_table_is_closed_without_agent_proposal_or_alert(system):
    s = system
    _rewrite(s, lambda rows: rows.reverse())                    # the vendor sends the day's rides newest first
    out = s.detect()
    assert out["raised"] == 1 and out["heal_jobs"] == 1
    inc = s.inc("ordering.non_monotonic:started_at")
    assert json.loads(inc["observed_json"])["row_rule"] == {"rule": "order", "column": "started_at"}
    assert s.work() == 1 and not s.agent_ran                    # one job, and it never started the agent
    inc = s.inc("ordering.non_monotonic:started_at")
    assert (inc["status"], inc["resolution"], inc["severity"], inc["needs_human"]) == (
        "resolved", "no_change_needed", "info", 0)
    assert inc["proposal_id"] is None and s.mails() == []
    assert not [p for p in s.svc.settings.proposals_dir.glob("p-*")]      # no proposal was kept
    ev = json.loads((triage_dir(s.svc.settings) / f"{inc['incident_id']}.json").read_text())
    assert ev["outcome"] == "no_change" and ev["comparison"]["equal"] and ev["comparison"]["table"] == "trips"
    assert ev["comparison"]["rows_a"] == ev["comparison"]["rows_b"] > 0
    assert s.detect()["raised"] == 0                            # the same file again: nothing
    _rewrite(s, lambda rows: rows.sort(key=lambda r: r["ride_ref"], reverse=True))
    s.world.stamp("rides", TEST_DAY)
    out = s.detect()                                            # a later occurrence: the same cheap triage
    if out["raised"]:
        assert s.work() == 1 and not s.agent_ran
        assert s.inc("ordering.non_monotonic:started_at")["resolution"] == "no_change_needed"


def test_a_real_failure_is_not_triaged_away(system):
    s = system

    def blank(rows):                                            # a null spike in a column the table carries
        for r in rows[: len(rows) // 2]:
            r["bike_ref"] = ""
    _rewrite(s, blank)
    s.store.insert_incident(pipeline_id="trips", source_id="rides", check_id="nulls.spike:bike_ref", period=DAY,
                            severity="critical", check_family="volume_nulls",
                            observed={"row_rule": {"rule": "null", "column": "bike_ref"}},
                            files=[s.rides().relative_to(s.world.root).as_posix()], incident_id_="inc_nulls1")
    s.agent = lambda settings, case: _decide(case, "ESCALATE", "half of the rides have no bike")
    case, verdict = run_heal(s.svc.settings, ["inc_nulls1"], agent_fn=s.agent)
    assert verdict == "ESCALATED"                               # the agent was asked: triage did not close it
    ev = json.loads((triage_dir(s.svc.settings) / "inc_nulls1.json").read_text())
    assert ev["outcome"] == "not_triaged" and "does not pass" in ev["why"]

    def far(rows):                                              # a deviation that loads, but changes the table
        for r in rows[:3]:
            r["minutes"] = 100000
    _rewrite(s, far)
    s.store.insert_incident(pipeline_id="trips", source_id="rides", check_id="value_range.out_of_bounds:minutes",
                            period=DAY, severity="warn", check_family="value_range",
                            observed={"row_rule": {"rule": "out_of_range", "column": "minutes", "max": 500}},
                            files=[s.rides().relative_to(s.world.root).as_posix()], incident_id_="inc_range1")
    case, verdict = run_heal(s.svc.settings, ["inc_range1"], agent_fn=s.agent)
    ev = json.loads((triage_dir(s.svc.settings) / "inc_range1.json").read_text())
    assert verdict == "ESCALATED" and ev["outcome"] == "not_triaged" and "the damage reaches the table" in ev["why"]
    assert ev["comparison"]["only_in_a"] == 3


def test_an_agent_that_changes_nothing_is_a_recorded_outcome_and_an_empty_fix_is_never_ready(system):
    s = system
    _rewrite(s, lambda rows: [r.update(bike_ref="B0l") for r in rows[:1]])   # one unknown bike: it loads
    s.detect()
    inc = s.inc("referential.orphan:bike_ref->fleet_register.bike_ref")
    s.agent = lambda settings, case: _decide(case, "FIX", "nothing to do")       # says FIX, changes nothing
    case, verdict = run_heal(s.svc.settings, [inc["incident_id"]], agent_fn=s.agent)
    assert verdict == "FAILED_VALIDATION" and "identical to live" in (case.root / "proposal.md").read_text()
    s.agent = lambda settings, case: _decide(case, "NO_CHANGE", "the unknown bike is loaded as it is; by design")
    assert s.work() == 1
    inc = s.inc(inc["check_id"])
    assert (inc["status"], inc["resolution"], inc["severity"]) == ("resolved", "no_change_needed", "info")
    assert inc["proposal_id"] and s.mails() == []               # the diagnosis is kept; nobody is alerted
    md = (s.svc.settings.proposals_dir / inc["proposal_id"] / "proposal.md").read_text()
    assert "Verdict: NO_CHANGE_NEEDED" in md and "Nothing to approve" in md


# ------------------------------------------------------------------ 2. the finding as the target
def _fix_typo(settings, case):
    p = case.staging / "pipelines" / "trips" / "pipeline.py"
    p.write_text(p.read_text().replace(
        'rides = sources.read("rides", with_file=True)',
        'rides = sources.read("rides", with_file=True)\n'
        '    rides["bike_ref"] = rides["bike_ref"].str.replace("O", "0").str.replace("l", "1")'))
    return _decide(case, "FIX", "letters typed for digits in bike_ref")


def test_when_nothing_was_failing_the_fix_is_judged_on_what_the_patched_pipeline_produces(system):
    s = system
    _rewrite(s, lambda rows: [r.update(bike_ref="B0l") for r in rows[:2]])       # B01 typed with a letter l
    s.detect()
    inc = s.inc("referential.orphan:bike_ref->fleet_register.bike_ref")
    assert json.loads(inc["observed_json"])["row_rule"] == {"rule": "orphan", "column": "bike_ref", "values": ["B0l"]}
    s.agent = _fix_typo
    assert s.work() == 1 and s.agent_ran
    inc = s.inc(inc["check_id"])
    assert inc["status"] == "proposal_ready", inc["reason"]
    v = json.loads((s.svc.settings.proposals_dir / inc["proposal_id"] / "validation.json").read_text())
    key = "output:rides:referential.orphan:bike_ref->fleet_register.bike_ref"
    assert v["target_keys"] == [key] and (v["before"][key], v["after"][key]) == ("fail", "pass")
    assert not v["regressions"] and all(x == "pass" for k, x in v["before"].items() if k.startswith(("step:", "validate:")))


def _tried(s, inc) -> bool:
    """The change was tried and is not proven: it is shown with the objection, a person decides, and it is not
    offered as a fix (brief AC, stage 4; until then it was refused without a word on the page)."""
    from pipeline_agent.healing.proposals import _read_index
    return (inc["status"], inc["needs_human"], (_read_index(s.svc.settings).get(inc["proposal_id"]) or {}).get("status")) == \
        ("escalated", 1, "TRIED_NOT_PROVEN")


def test_a_patch_that_leaves_the_damage_in_the_table_is_not_ready(system):
    s = system
    _rewrite(s, lambda rows: [r.update(bike_ref="B0l") for r in rows[:2]])
    s.detect()

    def cosmetic(settings, case):
        p = case.staging / "pipelines" / "trips" / "pipeline.py"
        p.write_text(p.read_text() + "\n# reviewed\n")
        return _decide(case, "FIX", "looked at it")
    s.agent = cosmetic
    s.work()
    inc = s.inc("referential.orphan:bike_ref->fleet_register.bike_ref")
    assert _tried(s, inc), inc["reason"]


# ------------------------------------------------------------------ 3. containment
def _contain(max_fraction=0.2, **bounds):
    def agent(settings, case):
        _contract(case, lambda raw: raw.update(quarantine=[
            {"id": "impossible_minutes", "source": "rides", "rule": "out_of_range", "column": "minutes",
             "max_fraction": max_fraction, **(bounds or {"min": 0})}]), "set aside rides with impossible minutes")
        return _decide(case, "CONTAIN", "a few rides carry negative minutes")
    return agent


def test_contain_end_to_end_bad_rows_set_aside_good_rows_load_after_a_human_approves(system):
    s = system
    s.af.trigger("trips", "first")
    good = _trips(s)[0][0]
    rows = _rewrite(s, lambda rows: [r.update(minutes=-7) for r in rows[4:7]])
    s.detect()
    inc = s.inc("value_range.out_of_bounds:minutes")
    assert json.loads(inc["observed_json"])["row_rule"] == {"rule": "out_of_range", "column": "minutes", "min": 0}
    s.agent = _contain()
    assert s.work() == 1
    inc = s.inc(inc["check_id"])
    assert inc["status"] == "proposal_ready", inc["reason"]
    root = s.svc.settings.proposals_dir / inc["proposal_id"]
    v = json.loads((root / "validation.json").read_text())
    rel = s.rides().relative_to(s.world.root).as_posix()
    assert v["proofs"]["containment"]["expected"] == {rel: {"rows": [4, 5, 6]}} == v["proofs"]["containment"]["quarantined"]
    assert v["proofs"]["containment"]["comparison"]["equal"]
    assert "contain:exactly_the_failing_rows" in v["target_keys"] and "validate:minutes_not_negative" in v["target_keys"]
    assert "Containment proof" in (root / "proposal.md").read_text()
    assert _trips(s)[0][0] == good                              # nothing changes before a human approves
    assert "quarantine" not in yaml.safe_load((s.ws.contracts / "trips.yaml").read_text())
    s.svc.apply_proposal(inc["proposal_id"], channel="test")
    assert s.work() >= 1                                        # the verify job: Airflow run + re-evaluation
    inc = s.inc(inc["check_id"])
    assert (inc["status"], inc["resolution"]) == ("resolved", "fix_verified"), inc["reason"]
    assert _trips(s, "SELECT COUNT(*) FROM trips WHERE minutes < 0") == [(0,)]
    q = _trips(s, "SELECT rule_id, source_file, period, row, reason, original FROM _pa_quarantine ORDER BY row")
    assert [(r[0], r[1], r[2], r[3]) for r in q] == [("impossible_minutes", rel, DAY, i) for i in (4, 5, 6)]
    assert json.loads(q[0][5])["ride_ref"] == rows[4]["ride_ref"] and "outside min 0" in q[0][4]
    assert s.detect()["raised"] == 0                            # the contained rows do not raise it again


def test_a_contain_rule_that_selects_other_rows_than_the_findings_is_not_ready(system):
    s = system
    _rewrite(s, lambda rows: [r.update(minutes=-7) for r in rows[4:7]])
    s.detect()
    s.agent = _contain(max_fraction=0.9, min=30)                # would also set aside every short, true ride
    s.work()
    inc = s.inc("value_range.out_of_bounds:minutes")
    assert _tried(s, inc), inc["reason"]
    [p] = list(s.svc.settings.proposals_dir.glob("p-*"))
    v = json.loads((p / "validation.json").read_text())
    assert v["proofs"]["containment"]["ok"] is False and "not exactly the rows" in v["proofs"]["containment"]["why"]


# ------------------------------------------------------------------ 5. optional columns
def _drop(s, source, column):
    if source == "rides":
        rows = [{k: v for k, v in r.items() if k != column} for r in s.world.ride_rows(TEST_DAY)]
        s.world.write_rides(TEST_DAY, rows, header=list(rows[0]))
    else:
        s.world.write_docks(TEST_DAY, [{k: v for k, v in r.items() if k != column}
                                       for r in s.world.dock_records(TEST_DAY)])


def _optional(source, column):
    def agent(settings, case):
        _contract(case, lambda raw: raw.update(optional_columns={source: [column]}), f"{column} may be absent")
        return _decide(case, "FIX", f"{column} is no longer delivered")
    return agent


def test_a_dropped_column_nothing_uses_becomes_optional_after_approval(system):
    s = system
    _drop(s, "dock_feed", "free_slots")                         # the trips table never carries free_slots
    s.detect()
    inc = s.inc("schema.missing_column:free_slots")
    s.agent = _optional("dock_feed", "free_slots")
    assert s.work() == 1
    inc = s.inc(inc["check_id"])
    assert inc["status"] == "proposal_ready", inc["reason"]
    v = json.loads((s.svc.settings.proposals_dir / inc["proposal_id"] / "validation.json").read_text())
    assert v["proofs"]["optional"]["dock_feed.free_slots"]["ok"]
    assert v["after"]["detect:dock_feed:schema.missing_column:free_slots"] == "pass"
    s.svc.apply_proposal(inc["proposal_id"], channel="test")
    s.work()
    assert s.inc(inc["check_id"])["resolution"] == "fix_verified", s.inc(inc["check_id"])["reason"]
    assert s.detect()["raised"] == 0


def test_a_dropped_column_the_table_uses_cannot_be_made_optional(system):
    s = system
    _drop(s, "rides", "dock_to")                                # dock_to is a column of the trips table
    s.detect()
    s.agent = _optional("rides", "dock_to")
    s.work()
    inc = s.inc("schema.missing_column:dock_to")
    assert _tried(s, inc), inc["reason"]
    [p] = list(s.svc.settings.proposals_dir.glob("p-*"))
    v = json.loads((p / "validation.json").read_text())
    assert v["proofs"]["optional"]["rides.dock_to"]["ok"] is False
    assert "optional:rides.dock_to:unused" in v["regressions"]


# ------------------------------------------------------------------ 4. the circuit breaker
def test_a_missing_period_holds_the_load_until_the_file_arrives(system):
    s = system
    s.af.trigger("trips", "first")
    good = _trips(s, "SELECT COUNT(*), MAX(ingested_at) FROM trips")[0]
    assert H.read(H.path(s.ws.state)) == {}              # a complete period: nothing is held
    CK.set_time(s.ws.root, dt.datetime.combine(TEST_DAY, dt.time(12)))
    s.rides().unlink()
    CK.advance(s.ws.root, CK.parse_duration("1d"))
    assert s.detect()["raised"] == 1
    inc = s.inc("freshness.missing_file")
    assert inc["status"] == "escalated" and s.work() == 0       # no agent for a schedule finding
    held = H.read(H.path(s.ws.state))
    assert list(held) == ["trips"] and held["trips"][0]["incident_id"] == inc["incident_id"]
    assert any("the load of trips is held" in e["reason"] for e in s.store.events(inc["incident_id"]))
    s.af.trigger("trips", "while_held")                         # the scheduled run: held, nothing is written
    assert _trips(s, "SELECT COUNT(*), MAX(ingested_at) FROM trips")[0] == good
    run = _trips(s, "SELECT status, error FROM _pa_runs ORDER BY rowid DESC LIMIT 1")[0]
    assert run[0] == "held" and "freshness.missing_file" in run[1] and inc["incident_id"] in run[1]
    s.world.write_rides(TEST_DAY)                               # the file arrives
    assert s.detect()["resolved"] == 1
    assert H.read(H.path(s.ws.state)) == {}              # released with the incident
    s.af.trigger("trips", "after")
    after = _trips(s, "SELECT COUNT(*), MAX(ingested_at) FROM trips")[0]
    last = _trips(s, "SELECT status, rows_written FROM _pa_runs ORDER BY rowid DESC LIMIT 1")[0]
    assert after[0] == good[0] and after[1] >= good[1] and last == ("succeeded", good[0])      # it loads again


def test_load_anyway_is_a_recorded_decision_that_releases_the_hold_and_leaves_the_incident_open(system):
    s = system
    s.af.trigger("trips", "first")
    good = _trips(s)[0][0]
    CK.set_time(s.ws.root, dt.datetime.combine(TEST_DAY, dt.time(12)))
    n_day = len(s.world.ride_rows(TEST_DAY))
    s.rides().unlink()
    CK.advance(s.ws.root, CK.parse_duration("1d"))
    s.detect()
    inc = s.inc("freshness.missing_file")
    assert "trips" in H.read(H.path(s.ws.state))
    out = s.client.post("/internal/incidents/load-anyway", {"incident_id": inc["incident_id"]})
    assert out["held"] == {} and H.read(H.path(s.ws.state)) == {}
    ev = [e["reason"] for e in s.store.events(inc["incident_id"])]
    assert any(r.startswith("load anyway: a person released the hold on trips (by ") and "via cli" in r for r in ev)
    assert s.inc("freshness.missing_file")["status"] == "escalated"       # the incident itself is unchanged
    s.af.trigger("trips", "anyway")
    assert _trips(s)[0][0] == good - n_day                      # loaded without the missing day, knowingly
    with pytest.raises(Exception, match="already released"):
        s.client.post("/internal/incidents/load-anyway", {"incident_id": inc["incident_id"]})
    assert s.detect()["raised"] == 0 and H.read(H.path(s.ws.state)) == {}   # the release holds for this occurrence


# ------------------------------------------------------------------ what a person sees
def test_the_dashboard_shows_triage_evidence_held_loads_and_quarantined_rows(system):
    import urllib.parse
    import urllib.request

    from pipeline_agent.dashboard.data import Paths
    from pipeline_agent.dashboard.pages import route
    s = system
    paths = Paths.from_workspace(s.ws)
    s.af.trigger("trips", "first")
    _rewrite(s, lambda rows: rows.reverse())
    s.detect()
    s.work()                                                    # triaged: no change needed
    html = route(paths, "/incidents")[1]
    assert "resolved (no change needed)" in html and "<h2>Triage</h2>" in html and "identical" in html
    assert "Held loads" not in html
    # a contained row
    s.world.write_rides(TEST_DAY)
    s.detect()
    raw = yaml.safe_load((s.ws.contracts / "trips.yaml").read_text())
    raw["quarantine"] = [{"id": "impossible_minutes", "source": "rides", "rule": "out_of_range", "column": "minutes",
                          "min": 0, "max_fraction": 0.2}]
    (s.ws.contracts / "trips.yaml").write_text(yaml.safe_dump(raw, sort_keys=False))
    rows = _rewrite(s, lambda rows: [r.update(minutes=-7) for r in rows[:1]])
    s.af.trigger("trips", "contained")
    html = route(paths, "/pipeline/trips")[1]
    assert "<h2>Quarantine</h2>" in html and "impossible_minutes" in html and rows[0]["ride_ref"] in html
    assert "within bound" in html and "Held loads" not in html
    # a held load, and the decision on the page
    s.world.write_rides(TEST_DAY)
    CK.set_time(s.ws.root, dt.datetime.combine(TEST_DAY, dt.time(12)))
    s.rides().unlink()
    CK.advance(s.ws.root, CK.parse_duration("1d"))
    s.detect()
    inc = s.inc("freshness.missing_file")
    s.af.trigger("trips", "held")
    for path in ("/incidents", "/pipeline/trips"):
        html = route(paths, path)[1]
        assert "Held loads" in html and inc["incident_id"] in html and 'action="/load-anyway"' in html
    assert ">held<" in route(paths, "/pipeline/trips")[1]       # the latest run is shown as held
    port = s.svc.srv.server_address[1]

    def post(**form):
        from tests.web import press
        return press(f"http://127.0.0.1:{port}/load-anyway", form)
    assert "needs its confirmation" in post(incident_id=inc["incident_id"]) and "trips" in H.read(H.path(s.ws.state))
    assert "Hold released" in post(incident_id=inc["incident_id"], confirm="load")
    assert H.read(H.path(s.ws.state)) == {} and "Held loads" not in route(paths, "/incidents")[1]
    assert any("via dashboard" in e["reason"] for e in s.store.events(inc["incident_id"]))
