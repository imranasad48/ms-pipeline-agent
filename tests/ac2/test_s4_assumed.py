"""Brief AC2, stage 4: a rule the building agent made up tells and stops nothing until the owner confirms it; the notes of a
table hold for the table as it is; a line in time that somebody chose is named. Invented data: rides between docks, lands."""
from __future__ import annotations

import json
import shutil
import sys

import pytest
import yaml

from pipeline_agent import assumed as ASM
from pipeline_agent import plain
from pipeline_agent.contracts.schema import validate_contract
from pipeline_agent.generation import notes as NT
from pipeline_agent.healing import proposals as PR
from pipeline_agent.healing import verdict as V
from pipeline_agent.healing.heal import run_heal
from pipeline_agent.runtime import metadata as M
from tests.ac.test_s4_proof import CLAIM, World, less_ten, report
from tests.dbt.rig import DbtRig
from tests.healing.x8_world import done, edit, said

SHORT = {"id": "not_too_long", "type": "range", "description": "A ride is over within a day", "params": {"column": "minutes", "max": 5}}
WORDS = "minutes is at most 5"


def rule(raw, **more):
    raw["validation_checks"].append({**SHORT, **more})


# ------------------------------------------------------------------ what is assumed
@pytest.mark.parametrize("check, yes", [
    (SHORT, True),
    ({"id": "a", "type": "accepted_values", "params": {"column": "c", "values": ["x"]}}, True),
    ({"id": "a", "type": "format", "params": {"column": "c", "kind": "regex", "pattern": "^A"}}, True),
    ({"id": "a", "type": "format", "params": {"column": "c", "kind": "datetime"}}, False),
    ({"id": "a", "type": "unique", "params": {"columns": ["c"]}}, False),
    ({"id": "a", "type": "custom"}, False),
    ({"id": "a", "type": "custom", "assumed": True}, True),
    ({**SHORT, "confirmed": "the owner, 2027-01-01"}, False),
    ({**SHORT, "stated": "no ride is longer than five minutes"}, False),
    ({**SHORT, "stated": "no ride is longer than ten minutes"}, True),          # the owner did not say that
    ({**SHORT, "assumed": False}, True)])                                        # its author cannot wave a limit through
def test_what_is_assumed(check, yes):
    assert ASM.is_assumed(check, "Rides per day. No ride is longer than five minutes, and ...") is yes


def test_the_contract_takes_the_marks_and_refuses_others(tmp_path):
    r = DbtRig(tmp_path)
    raw = yaml.safe_load((r.contracts / "trips.yaml").read_text())
    rule(raw, assumed=True, stated="some words", confirmed="somebody, 2027-01-01")
    assert validate_contract(raw) == []
    raw["validation_checks"][-1].update(assumed="yes", stated="")
    assert [b for b in validate_contract(raw) if "must be true or false" in b] and [b for b in validate_contract(raw) if "non-empty string" in b]


@pytest.mark.parametrize("sql, limit", [
    ("select * from {{ this_table }} where minutes > 1440", True),
    ("select * from t where state not in ('open', 'done')", True),
    ("select * from t where 30 < n", True),
    ("select * from t where n between 2 and 9", True),
    ("select * from t where abs(a - b) > 0.01", False),
    ("select * from t group by k having count(*) > 1", False),
    ("select * from t join {{ ref('cleaned_rides') }} r using (k) where r.n > 1440", False),
    ("select * from t where a <> b -- never > 500", False)])
def test_a_limit_in_a_check_written_by_hand_is_seen(sql, limit):
    assert ASM.limits_in(sql) is limit


def test_such_a_check_has_to_say_what_it_is(tmp_path):
    (tmp_path / "tests").mkdir()
    (tmp_path / "tests" / "long.sql").write_text("select * from t where minutes > 1440")
    raw = {"validation_checks": [{"id": "long", "type": "custom"}]}
    [line] = ASM.unsaid(raw, tmp_path)
    assert "'long'" in line and "assumed: true" in line
    for mark in ({"assumed": True}, {"assumed": False}, {"stated": "over a day is wrong"}):
        assert ASM.unsaid({"validation_checks": [{"id": "long", "type": "custom", **mark}]}, tmp_path) == []


# ------------------------------------------------------------------ a load
def last(rig):
    return next(c for c in M.latest_run(rig.loc.warehouse, "trips")["checks"] if c["check_id"] == "not_too_long")


@pytest.mark.parametrize("python", [False, True])
def test_a_breach_is_told_and_the_rows_are_loaded_until_the_owner_confirms_it(tmp_path, python):
    r = DbtRig(tmp_path)
    loc = r.ref if python else r.loc

    def change(fn):
        if not python:
            return r.edit(fn)
        p = r.ref_contracts / "trips.yaml"
        raw = yaml.safe_load(p.read_text())
        fn(raw)
        p.write_text(yaml.safe_dump(raw, sort_keys=False))
    change(rule)
    r.run(loc)
    run = M.latest_run(loc.warehouse, "trips")
    c = next(x for x in run["checks"] if x["check_id"] == "not_too_long")
    assert run["status"] == "succeeded" and run["rows_written"] and not c["passed"] and c["failing_rows"] and ASM.told(c)
    change(lambda raw: raw["validation_checks"][-1].update(confirmed="the owner, 2027-01-01"))
    loc.warehouse.unlink()                                                       # as if all of it came anew
    res = r.run(loc)
    assert not res["ok"] and "not_too_long" in str(res["errors"]) and M.latest_run(loc.warehouse, "trips")["status"] == "failed"


def test_a_check_that_could_not_run_is_never_waved_through():
    from pipeline_agent.runtime.checks import CheckResult
    raw = {"validation_checks": [SHORT]}
    broke = CheckResult("not_too_long", "range", False, 0, 0, [], "could not run: no such column")
    bad = CheckResult("not_too_long", "range", False, 9, 2, [], "2 rows")
    assert ASM.mark([broke], raw) == [] and ASM.mark([bad], raw) == [bad] and "2 rows break a rule that was assumed" in bad.message


# ------------------------------------------------------------------ in a running system
@pytest.fixture
def running(tmp_path):
    from tests.dbt.test_dbt_service import FIX, Sys, as_dbt
    for m in ("trips", "trips.pipeline"):
        sys.modules.pop(m, None)
    s = Sys(tmp_path)
    shutil.rmtree(s.ws.pipelines / "trips")
    shutil.copytree(FIX / "trips", s.ws.pipelines / "trips", ignore=shutil.ignore_patterns("__pycache__"))
    p = s.ws.contracts / "trips.yaml"
    raw = yaml.safe_load(p.read_text())
    as_dbt(raw)
    rule(raw)
    next(c for c in raw["validation_checks"] if c["id"] == "minutes_not_negative").pop("confirmed")
    p.write_text(yaml.safe_dump(raw, sort_keys=False))
    s.detect()
    load(s, 1)
    yield s
    s.stop()
    for m in ("trips", "trips.pipeline"):
        sys.modules.pop(m, None)


def load(s, n, state="success"):
    s.af.trigger("trips", f"scheduled__{n}")
    assert s.af.runs[f"scheduled__{n}"]["state"] == state, s.af.logs
    s.af.status_all = lambda: {"trips": {"paused": False, "last_run_id": f"scheduled__{n}", "last_run_state": state,
                                         "last_run_failed_tasks": [] if state == "success" else ["validate"], "active": True}}
    s.svc.poll_airflow()


def found(s, **kw):
    return [i for i in s.store.incidents("check_id='result.assumed_rule:not_too_long'") if kw.get("all") or i["status"] != "resolved"]


def entry(s):
    return next((c for c in yaml.safe_load((s.ws.contracts / "trips.yaml").read_text())["validation_checks"] if c["id"] == "not_too_long"), None)


def table_page(s):
    from pipeline_agent.dashboard.data import Paths
    from pipeline_agent.dashboard.ui import datapage as DP
    from pipeline_agent.dashboard.ui import model as UM
    return DP.render_table(UM.world(Paths.from_workspace(s.ws)), "trips", False)


def test_it_is_told_once_with_its_rows_and_listed_on_the_page(running):
    from pipeline_agent.dashboard.render import incident_choices
    from tests.dashboard.test_ui import visible
    s = running
    [inc] = found(s)
    words = plain.seen(inc)
    assert "break a rule I assumed" in words and "is at most 5" in words and "the rows are loaded" in words and inc["severity"] == "warn"
    assert [a for a, _ in incident_choices(inc)] == ["rule_gone", "rule_right", "close"]
    assert s.store.incidents("check_id LIKE 'run_health.%' AND status<>'resolved'") == []
    page = table_page(s)
    assert "Rules I assumed" in visible(page) and "is at most 5" in visible(page) and "Some rows break it" in visible(page)
    assert 'action="/rule-says"' in page and 'value="gone"' in page and "minutes is at least 0" not in visible(page).split("Rules I assumed")[0]
    s.svc.poll_airflow()
    assert len(found(s, all=True)) == 1


def test_these_rows_are_real_takes_the_rule_away(running):
    s = running
    [inc] = found(s)
    out = s.svc.incident_action("rule_gone", inc["incident_id"], channel="dashboard")
    assert out["status"] == "resolved" and entry(s) is None
    raw = yaml.safe_load((s.ws.contracts / "trips.yaml").read_text())
    assert validate_contract(raw) == [] and "taken away" in raw["change_log"][-1]
    load(s, 2)
    assert found(s) == [] and "is at most 5" not in table_page(s)
    with pytest.raises(SystemExit):                                          # an answer that was given is not asked again
        s.svc.rule_says("trips", "not_too_long", "gone")


def test_the_rule_is_right_makes_it_stop_a_load(running):
    s = running
    [inc] = found(s)
    s.svc.incident_action("rule_right", inc["incident_id"], channel="dashboard")
    assert entry(s)["confirmed"] and found(s) == []
    f = s.rides()
    f.write_text("\n".join([*(ls := f.read_text().splitlines()), ls[-1].replace(ls[-1].split(";")[0], "R-NEW")]) + "\n")
    load(s, 2, "failed")
    [failed] = s.store.incidents("check_id='run_health.airflow_run_failed' AND status<>'resolved'")
    assert "not_too_long" in plain.seen(failed)


def test_a_rule_without_a_breach_is_answered_on_the_page_of_its_table(running):
    s = running
    out = s.svc.rule_says("trips", "minutes_not_negative", "right")
    assert out["rule"] == "minutes is at least 0"
    raw = yaml.safe_load((s.ws.contracts / "trips.yaml").read_text())
    assert next(c for c in raw["validation_checks"] if c["id"] == "minutes_not_negative")["confirmed"]
    with pytest.raises(SystemExit, match="not waiting"):
        s.svc.rule_says("trips", "minutes_not_negative", "gone")
    with pytest.raises(SystemExit, match="not waiting"):
        s.svc.rule_says("trips", "ride_ref_unique", "gone")                  # what the table is, is no assumption


def test_closed_as_it_is_it_comes_back_only_for_more_rows(running):
    s = running
    [inc] = found(s)
    s.svc.incident_action("close", inc["incident_id"], note="known", channel="dashboard")
    s.svc.poll_airflow()
    assert found(s) == [] and entry(s) is not None
    from pipeline_agent import normal as N
    [r] = N.active(s.ws.root).values()
    assert r["fine"]["most"] == json.loads(inc["observed_json"])["rows"]


# ------------------------------------------------------------------ a change that is approved
LIMIT = {"id": "few_heads", "type": "range", "description": "never many", "params": {"column": "heads", "max": 100000}}


def changed(tmp_path, limit=LIMIT, notes=None):
    w = World(tmp_path)
    iid = report(w)

    def agent(settings, case):
        less_ten(case)
        edit(case.staging / "contracts" / "lands.yaml", lambda d: d["validation_checks"].append(dict(limit)))
        if notes is not None:
            (case.staging / "agent_out" / NT.FILE).write_text(json.dumps(notes))
        return done(case, root_cause="ten too many", **CLAIM)
    return w, *run_heal(w.settings, iid, agent_fn=agent)


def approve(w, case):
    PR.apply_proposal(w.settings, case.proposal_id, unproven="Approve without proof", confirm_redefined=PR.redefined_names(w.settings, case.proposal_id))


def a_build(w, notes):
    d = w.root / "state" / "jobs" / "g-1"
    (d / "staging").mkdir(parents=True)
    (d / "job.json").write_text(json.dumps({"pipeline_id": "lands", "status": "succeeded"}))
    (d / "staging" / NT.FILE).write_text(json.dumps(notes))
    return d.parent


def test_an_approved_change_confirms_the_rule_it_brings_and_its_notes_take_over(tmp_path):
    new = {"decisions": ["The heads are counted less ten"], "boundaries": [], "warnings": []}
    w, case, verdict = changed(tmp_path, notes=new)
    jobs = a_build(w, {"decisions": ["The heads are counted as they come"], "warnings": []})
    approve(w, case)
    raw = yaml.safe_load((w.root / "contracts" / "lands.yaml").read_text())
    assert next(c for c in raw["validation_checks"] if c["id"] == "few_heads")["confirmed"] and validate_contract(raw) == [] or raw.get("sources")
    assert NT.of_table(jobs, "lands", w.root) == {"decisions": new["decisions"]}
    (jobs / "g-2" / "staging").mkdir(parents=True)                           # built anew: what that build says holds
    (jobs / "g-2" / "job.json").write_text(json.dumps({"pipeline_id": "lands", "status": "succeeded"}))
    (jobs / "g-2" / "staging" / NT.FILE).write_text(json.dumps({"decisions": ["Anew"]}))
    assert NT.of_table(jobs, "lands", w.root) == {"decisions": ["Anew"]}


def test_a_change_that_hands_in_no_notes_is_named_beside_the_old_ones(tmp_path):
    from pipeline_agent.dashboard.ui.datapage import notes_section
    from tests.dashboard.test_ui import visible
    w, case, _ = changed(tmp_path)
    jobs = a_build(w, {"decisions": ["The heads are counted as they come"]})
    approve(w, case)
    got = NT.of_table(jobs, "lands", w.root)
    assert got["decisions"] and [x["what"] for x in got["since"]] == ["ten too many"]
    text = visible(notes_section(got))
    assert "a sentence above may no longer hold" in text and "ten too many" in text


def test_a_rule_a_change_brings_that_its_own_rows_break_is_an_objection(tmp_path):
    w, case, verdict = changed(tmp_path, {**LIMIT, "params": {"column": "heads", "max": 1}})
    v = json.loads((case.root / "validation.json").read_text())
    assert verdict != V.READY and "validate:few_heads" in v["regressions"], said(case)


def test_the_repair_agent_reads_the_notes_as_they_are(tmp_path):
    w = World(tmp_path)
    a_build(w, {"decisions": ["As they come"], "boundaries": ["A week begins on Monday"]})
    seen = {}

    def agent(settings, case):
        seen.update(json.loads((case.staging / "case" / NT.FILE).read_text()))
        less_ten(case)
        return done(case, **CLAIM)
    run_heal(w.settings, report(w), agent_fn=agent)
    assert seen == {"lands": {"decisions": ["As they come"], "boundaries": ["A week begins on Monday"], "warnings": []},
                    "places": {"decisions": [], "boundaries": [], "warnings": []}}


def test_one_change_hands_in_the_notes_of_every_table_it_touches(tmp_path):
    f = tmp_path / NT.FILE
    f.write_text(json.dumps({"lands": {"decisions": ["a"]}, "places": {"warnings": ["b"]}}))
    assert [NT.handed_in(f, p, first=p == "lands") for p in ("lands", "places", "other")] == [{"decisions": ["a"]}, {"warnings": ["b"]}, None]
    f.write_text(json.dumps({"decisions": ["a"]}))
    assert [NT.handed_in(f, p, first=p == "lands") for p in ("lands", "places")] == [{"decisions": ["a"]}, None]
    assert NT.handed_in(tmp_path / "none.json", "lands", first=True) is None


# ------------------------------------------------------------------ a line in time
@pytest.mark.parametrize("sql, what", [
    ("select date_trunc('week', day) as w from t", "weeks or days of the week"),
    ("select extract(dow from day) from t", "weeks or days of the week"),
    ("select case when month(day) in (12, 1, 2) then 'winter' end from t", "seasons or parts of the year"),
    ("select case when extract(hour from at) < 6 then 'night' end from t", "parts of the day"),
    ("select cast(at - interval 4 hour as date) from t", "days that do not begin at midnight"),
    ("select date_trunc('month', day), day, hour from t", None),
    ("select day from t -- by week, dayofweek(day)", None)])
def test_a_line_in_time_is_seen(sql, what):
    assert NT.lines_in_time(sql) == ([what] if what else [])


def test_it_has_to_be_named_and_is_shown(tmp_path):
    from pipeline_agent.dashboard.ui.datapage import notes_section
    (tmp_path / "models").mkdir()
    (tmp_path / "models" / "t.sql").write_text("select date_trunc('week', day) as w from t")
    [line] = NT.unsaid(tmp_path, {"decisions": ["x"]})
    assert "weeks or days of the week" in line and "`boundaries`" in line
    assert NT.unsaid(tmp_path, {"boundaries": ["A week begins on Monday"]}) == []
    page = notes_section({"boundaries": ["A week begins on Monday"]})
    assert "A week begins on Monday" in page and "Where I drew the line in time" in page


def test_the_end_of_the_build_lists_them_with_what_they_make_of_the_history():
    from pipeline_agent.dashboard.ui import setuppage as SP
    x = {"id": "a", "words": "minutes is at most 5", "rows": 3, "of": 9, "known": True, "least": False, "examples": ["77"]}
    html = SP._assumed("trips", [x, {**x, "words": "minutes is at least 0", "rows": 0, "least": True, "examples": []}])
    assert "minutes is at most 5: 3 of 9 rows break it, for example 77" in html and "at least 0" not in html and "/data/trips#assumed" in html


def test_the_agents_are_told():
    from pipeline_agent.generation import instructions as I
    from pipeline_agent.healing import agent as A
    assert "ASSUMPTION unless the TASK states it" in I.CONVENTIONS and '"boundaries"' in I.CONVENTIONS and "agent_out/notes.json" in A.SYSTEM
