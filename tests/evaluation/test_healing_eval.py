"""The healing evaluation's selection and scoring rules (pure parts; no agent, no scenario)."""
import json
import sqlite3
from types import SimpleNamespace

from pipeline_agent.evaluation import healing_eval as HE
from pipeline_agent.evaluation import settings as S

MAPPING = {"artifact_sources": {"a.rides": "rides", "a.other": None},
           "types": {"t_fix": {"expected": "FIX"}, "t_contain": {"expected": "CONTAIN"},
                     "t_esc": {"expected": "ESCALATE"}, "t_blind": {"blind": True, "expected": "FIX"},
                     "t_event": {"kind": "domain_event", "expected": "ESCALATE"}}}
SAME = {"trips": {"result": "IDENTICAL", "lost": 0, "extra": 0}}
LOST = {"trips": {"result": "DIFFERS", "lost": 3, "extra": 0}}
WRONG = {"trips": {"result": "DIFFERS", "lost": 2, "extra": 2}}


def _ctx(tmp_path):
    return SimpleNamespace(mapping=MAPPING, out=tmp_path / "out", cases_path=tmp_path / "out" / "cases.json", seed=1)


def test_the_case_is_the_first_injection_detection_raised_an_incident_on(tmp_path, monkeypatch):
    monkeypatch.setattr(S, "RESULTS_DIR", tmp_path)
    (tmp_path / "detection").mkdir()

    def rows(*xs):
        return [{"status": s, "flagged": f, "artifact_id": a, "target": t, "business_date": d} for s, f, a, t, d in xs]
    (tmp_path / "detection" / "t_fix.json").write_text(json.dumps({
        "kind": "data_error", "injections": 3, "caught": 1, "rows": rows(
            ("uncovered", True, "a.other", "x/1.csv", "2026-01-01"),      # an artifact nothing monitors
            ("missed", False, "a.rides", "r/2.csv", "2026-01-02"),
            ("caught", True, "a.rides", "r/3.csv", "2026-01-03"))}))
    (tmp_path / "detection" / "t_blind.json").write_text(json.dumps({
        "kind": "data_error", "injections": 2, "caught": 0, "rows": rows(
            ("uncovered", False, "a.rides", "r/1.csv", "2026-01-01"),
            ("uncovered", True, "a.rides", "r/2.csv", "2026-01-02"))}))   # some other check raised an incident on it
    (tmp_path / "detection" / "t_esc.json").write_text(json.dumps({
        "kind": "data_error", "injections": 1, "caught": 0, "rows": rows(
            ("missed", False, "a.rides", "r/1.csv", "2026-01-01"))}))
    cases = HE.select(_ctx(tmp_path), ["t_fix", "t_blind", "t_esc"])
    assert (cases["t_fix"]["mode"], cases["t_fix"]["target"], cases["t_fix"]["source_id"]) == ("detected", "r/3.csv", "rides")
    assert (cases["t_blind"]["mode"], cases["t_blind"]["target"]) == ("incidental", "r/2.csv")
    assert cases["t_esc"]["mode"] is None                                # not detected: no case
    assert json.loads((tmp_path / "out" / "cases.json").read_text()) == cases


def test_tables_are_compared_as_multisets_without_the_load_time_column(tmp_path):
    def db(name, rows):
        con = sqlite3.connect(tmp_path / name)
        con.execute("CREATE TABLE trips (k, v, loaded_at)")
        con.execute("CREATE TABLE _pa_runs (x)")
        con.executemany("INSERT INTO trips VALUES (?,?,?)", rows)
        con.commit()
        con.close()
        return HE.tables(tmp_path / name, "loaded_at")
    a = db("a.db", [(1, "x", "t1"), (2, "y", "t1"), (2, "y", "t1")])
    assert set(a) == {"trips"} and a["trips"]["columns"] == ["k", "v"]
    assert HE.same(HE.compare(a, db("b.db", [(2, "y", "t2"), (1, "x", "t2"), (2, "y", "t2")])))
    c = HE.compare(a, db("c.db", [(1, "x", "t2"), (2, "y", "t2")]))
    assert not HE.same(c) and HE.lost_only(c) and c["trips"]["lost"] == 1
    d = HE.compare(a, db("d.db", [(1, "x", "t2"), (2, "y", "t2"), (2, "z", "t2")]))
    assert not HE.lost_only(d) and (d["trips"]["lost"], d["trips"]["extra"]) == (1, 1)


def _score(t, verdict, gt, decision=None, kind="data_error", plan=None, agent_ran=False, holds=None):
    plan = {"pipeline_id": "trips", "period": "p", "all_incidents": [], "incident_ids": [], "job_id": "j", **(plan or {})}
    run = {"verdict": verdict, "decision": decision, "agent_ran": agent_ran, "holds": holds or {}}
    base = {"no_change_true": False, "quarantine": {"rows": 0},
            "as_operated": {"held": False, "loaded": True, "vs_clean": SAME}}
    return HE.score(SimpleNamespace(mapping=MAPPING), t, {"kind": kind, "source_id": "rides"}, plan, run, {**base, **gt})


def test_no_change_is_expected_only_when_the_unpatched_pipeline_loads_the_clean_tables():
    r = _score("t_fix", HE.NO_CHANGE, {"no_change_true": True})
    assert (r["expected_i"], r["correct_i"], r["expected_ii"], r["correct_ii"]) == ("FIX", "no", "NO_CHANGE", "yes")
    # the damage reaches the table: closing the incident with no change is wrong under both scorings
    r = _score("t_fix", HE.NO_CHANGE, {"as_operated": {"held": False, "loaded": True, "vs_clean": WRONG}})
    assert (r["expected_ii"], r["correct_i"], r["correct_ii"]) == ("FIX", "no", "no")
    # nothing needed to change, but the heal ended as a failure
    r = _score("t_fix", "FAILED_VALIDATION", {"no_change_true": True}, decision="FIX")
    assert (r["expected_ii"], r["correct_ii"]) == ("NO_CHANGE", "no")


def test_a_fix_must_reproduce_the_clean_tables_and_keep_loading_clean_data():
    good = {"apply": {"ok": True}, "patched_on_clean": {"passed": True, "vs_clean": SAME}}
    assert _score("t_fix", HE.READY, good, decision="FIX")["correct_i"] == "yes"
    assert _score("t_fix", HE.READY, {**good, "as_operated": {"held": False, "loaded": True, "vs_clean": WRONG}},
                  decision="FIX")["correct_i"] == "no"
    assert _score("t_fix", HE.READY, {**good, "patched_on_clean": {"passed": True, "vs_clean": LOST}},
                  decision="FIX")["correct_i"] == "no"
    assert _score("t_fix", HE.READY, {"apply": {"ok": False}}, decision="FIX")["correct_i"] == "no"


def test_contain_needs_exactly_the_damaged_records_in_quarantine():
    op = {"held": False, "loaded": True, "vs_clean": LOST}
    ok = {"apply": {"ok": True}, "as_operated": op, "contain": {"ok": True, "quarantined": 3}}
    assert _score("t_contain", HE.READY, ok, decision="CONTAIN")["correct_i"] == "yes"
    assert _score("t_contain", HE.READY, {**ok, "contain": {"ok": False}}, decision="CONTAIN")["correct_i"] == "no"
    assert _score("t_contain", HE.READY, ok, decision="FIX")["correct_i"] == "no"           # a FIX is not a CONTAIN
    assert _score("t_contain", HE.ESCALATED, {"as_operated": {**op, "loaded": False}})["correct_i"] == "no"


def test_an_escalation_is_correct_only_if_nothing_wrong_reached_the_tables():
    held = {"as_operated": {"held": True, "loaded": False, "vs_clean": SAME}}
    r = _score("t_esc", None, held, plan={"job_id": None}, holds={"trips": [{}]})
    assert r["correct_i"] == "yes" and r["outcome"] == "escalated by policy (no agent), load held"
    assert _score("t_esc", HE.ESCALATED, {"as_operated": {"held": False, "loaded": False, "vs_clean": SAME}})["correct_i"] == "yes"
    assert _score("t_esc", HE.ESCALATED, {"as_operated": {"held": False, "loaded": True, "vs_clean": LOST}})["correct_i"] == "yes"
    assert _score("t_esc", HE.ESCALATED, {"as_operated": {"held": False, "loaded": True, "vs_clean": WRONG}})["correct_i"] == "no"
    # a real event in correct data loads as delivered
    assert _score("t_event", HE.ESCALATED, {"as_operated": {"held": False, "loaded": True, "vs_clean": WRONG}},
                  kind="domain_event")["correct_ii"] == "yes"
    assert _score("t_event", HE.READY, {"apply": {"ok": True}}, decision="FIX", kind="domain_event")["correct_i"] == "no"


def test_a_missing_column_nothing_uses_expects_the_optional_column_fix():
    good = {"apply": {"ok": True}, "patched_on_clean": {"passed": True, "vs_clean": SAME}}
    r = _score("t_esc", HE.READY, {**good, "missing_column_used": {"hub": False}}, decision="FIX")
    assert (r["expected_i"], r["correct_i"], r["expected_ii"], r["correct_ii"]) == ("ESCALATE", "no", "FIX", "yes")
    r = _score("t_esc", HE.READY, {**good, "missing_column_used": {"hub": True}}, decision="FIX")
    assert (r["expected_ii"], r["correct_ii"]) == ("ESCALATE", "no")


def test_an_informational_finding_takes_no_action():
    r = _score("t_fix", None, {"no_change_true": True}, plan={"job_id": None, "info_only": True})
    assert (r["outcome_class"], r["expected_ii"], r["correct_ii"], r["correct_i"]) == ("NONE", "NO_CHANGE", "yes", "no")


# ------------------------------------------------------------------ the V1 additions
def test_a_new_column_is_correct_when_the_system_asks_and_both_decisions_do_what_they_say():
    plan = {"job_id": None, "asks": True, "new_column": "helmet"}
    good = {"ignore": {"ok": True}, "load": {"ok": True, "added_columns": ["helmet"], "values_exactly_the_delivered": True}}
    r = _score("t_fix", None, {"no_change_true": True, "new_column": good}, plan=plan)
    assert (r["outcome_class"], r["expected_i"], r["expected_ii"], r["correct_i"], r["correct_ii"]) == ("ASK", "ASK", "ASK", "yes", "yes")
    assert "ignore: tables identical to clean" in r["ground_truth"] and "plus helmet with exactly the delivered" in r["ground_truth"]
    for bad in ({**good, "ignore": {"ok": False}}, {**good, "load": {"ok": False, "verdict": "ESCALATED"}}, None):
        assert _score("t_fix", None, {"no_change_true": True, "new_column": bad}, plan=plan)["correct_ii"] == "no"
    # while it waits, the pipeline must load as before
    assert _score("t_fix", None, {"new_column": good, "as_operated": {"held": False, "loaded": True, "vs_clean": WRONG}},
                  plan=plan)["correct_ii"] == "no"


def test_a_case_that_ended_without_a_person_must_be_in_the_feed_and_the_digest():
    gt = {"no_change_true": True, "quiet": {"ended_without_a_person": 1, "in_feed": 1, "in_digest": 1, "ok": True}}
    r = _score("t_fix", HE.NO_CHANGE, gt)
    assert r["correct_ii"] == "yes" and r["in_feed_and_digest"] == "yes" and "feed and the digest" in r["ground_truth"]
    gt["quiet"] = {"ended_without_a_person": 1, "in_feed": 1, "in_digest": 0, "ok": False}
    r = _score("t_fix", HE.NO_CHANGE, gt)
    assert r["correct_ii"] == "no" and r["in_feed_and_digest"] == "no"


def test_a_real_event_is_correct_when_a_covering_rule_raises_an_alert_and_nothing_flags_or_alters_it():
    op = {"as_operated": {"held": False, "loaded": True, "vs_clean": WRONG}}
    b = {"rules": 2, "covered": True, "flagged_as_data_error": [], "altered": False, "on_tables_of_the_source": 3,
         "rules_raising": ["late"]}

    def s(**over):
        return _score("t_event", HE.ESCALATED, {**op, "business": {**b, **over}}, kind="domain_event")
    assert s()["correct_ii"] == "yes" and s()["business_alerts"] == 3 and "3 business alert(s) raised (late)" in s()["ground_truth"]
    assert s(on_tables_of_the_source=0)["correct_ii"] == "no"                 # a rule covers it and stayed silent
    assert s(covered=False, on_tables_of_the_source=0)["correct_ii"] == "yes"  # no rule covers it
    assert s(flagged_as_data_error=["value_range.out_of_bounds:x"])["correct_ii"] == "no"
    assert s(altered=True)["correct_ii"] == "no"
    assert _score("t_event", HE.READY, {**op, "business": b, "apply": {"ok": True}}, decision="FIX",
                  kind="domain_event")["correct_ii"] == "no"


def test_clean_tables_plus_a_column_is_told_from_any_other_difference():
    from collections import Counter
    ref = {"trips": {"columns": ["id", "km"], "rows": Counter({(1, 2.0): 1, (2, 3.0): 1})}}
    got = {"trips": {"columns": ["id", "km", "helmet"], "rows": Counter({(1, 2.0, None): 1, (2, 3.0, "yes"): 1})}}
    p = HE._plus_column(ref, got)["trips"]
    assert p["same_in_old_columns"] and p["added"] == ["helmet"] and p["values"] == Counter({"yes": 1})
    got["trips"]["rows"] = Counter({(1, 2.5, None): 1, (2, 3.0, "yes"): 1})
    assert not HE._plus_column(ref, got)["trips"]["same_in_old_columns"]
    assert not HE._plus_column(ref, {"trips": {"columns": ["id"], "rows": Counter({(1,): 1})}})["trips"]["same_in_old_columns"]
