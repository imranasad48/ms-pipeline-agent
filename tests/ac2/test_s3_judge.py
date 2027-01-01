"""Brief AC2, stage 3: what counts against a tried change, and what does not; nothing that cannot be installed is offered."""
from __future__ import annotations

import json
import os

import pytest

from pipeline_agent.healing import proposals as PR
from pipeline_agent.healing import verdict as V
from pipeline_agent.healing.heal import run_heal
from tests.ac.test_s4_proof import CLAIM, World, index, less_ten, model, report, with_check
from tests.healing.x8_world import done, edit, said

ORDER, SAME = "detect:counts:schema.column_order", "detect:counts:duplicates.row"
UNFIT = "validate:cleaned.counts.types_hold"


def result(**more):
    return {"verdict": V.FAILED, "target_keys": ["detect:counts:schema.missing_column:x"], "target_resolved": True, "unresolved_targets": [],
            "regressions": [], "unmasked_failures": [], **more}


# ------------------------------------------------------------------ rules of the verdict
def test_another_order_of_columns_is_no_objection():
    from pipeline_agent.healing import judge as JD
    got = JD.settle(result(regressions=[ORDER]), {}, [])
    assert got["verdict"] == V.READY and got["regressions"] == [] and "by their names" in got["settled"][ORDER]


def test_a_cell_nobody_could_read_is_said_and_is_no_objection_when_it_is_seen_for_the_first_time():
    from pipeline_agent.healing import judge as JD
    checks = [{"check_id": UNFIT.partition(":")[2], "failing_rows": 7}]
    got = JD.settle(result(unmasked_failures=[UNFIT]), {}, checks)
    assert got["verdict"] == V.READY and "7" in got["settled"][UNFIT] and "stops no load" in got["settled"][UNFIT]
    worse = JD.settle(result(regressions=[UNFIT]), {}, checks)                                  # it held before the change
    assert worse["verdict"] == V.FAILED and worse["regressions"] == [UNFIT]


@pytest.mark.parametrize("by_owner,verdict", [(True, V.READY), (False, V.FAILED)])
def test_rows_alike_are_no_objection_only_when_the_owner_took_the_key_away(by_owner, verdict):
    from pipeline_agent.healing import judge as JD
    got = JD.settle(result(unmasked_failures=[SAME]), {"declared_key": {"counts": {"ok": True, "by_owner": by_owner}}}, [])
    assert got["verdict"] == verdict


def test_the_one_thing_a_change_has_to_put_right_is_never_taken_out():
    from pipeline_agent.healing import judge as JD
    got = JD.settle(result(target_keys=[ORDER], unresolved_targets=[ORDER], target_resolved=False), {}, [])
    assert got["verdict"] == V.FAILED and got["unresolved_targets"] == [ORDER]


def test_a_check_that_holds_on_all_the_files_is_no_objection_and_one_of_the_files_themselves_stays():
    from pipeline_agent.healing import judge as JD
    v = result(unmasked_failures=["validate:some_rows", "detect:counts:types.changed:y"], proofs={"tables": {
        "places": {"ok": False, "why": "x", "keys": ["validate:keyed"], "newly": ["validate:keyed"]}}})
    got = JD.on_all_files(v, {"places": {"ok": True}})
    assert got["unmasked_failures"] == ["detect:counts:types.changed:y"] and got["verdict"] == V.FAILED
    assert got["proofs"]["tables"]["places"]["ok"]


# ------------------------------------------------------------------ the whole way
def test_a_change_with_which_another_table_does_not_load_is_failed_and_not_tried(tmp_path):
    w = World(tmp_path)
    iid = report(w)

    def agent(settings, case):
        less_ten(case)
        model(case, "places", lambda t: t.replace("Head_Count", "No_Such_Column"))
        return done(case, tables={**CLAIM["tables"], "places": {"columns_added": [], "columns_changed": ["heads"]}})
    case, verdict = run_heal(w.settings, iid, agent_fn=agent)
    assert verdict == V.FAILED, said(case)
    with pytest.raises(SystemExit):
        PR.apply_proposal(w.settings, case.proposal_id, unproven="approve all the same")


def test_a_change_there_is_an_objection_to_is_approved_with_the_words_of_now_and_of_before(tmp_path):
    for n, words in enumerate(("approve all the same", "approve without proof")):
        w = World(tmp_path / str(n))
        case, verdict = run_heal(w.settings, report(w), agent_fn=lambda s, c: (less_ten(c), done(c, **CLAIM))[1])
        assert verdict == V.TRIED
        with pytest.raises(SystemExit, match="objection"):
            PR.apply_proposal(w.settings, case.proposal_id)
        PR.apply_proposal(w.settings, case.proposal_id, unproven=words)
        assert index(w, case)["status"] == PR.APPLIED
    assert "proven" not in said(case).lower() and "without proof" not in said(case)


def test_the_proposal_says_tested_and_not_right(tmp_path):
    w = World(tmp_path)

    def agent(settings, case):
        with_check(case, "select * from {{ ref('lands') }} where heads > 266\n")
        less_ten(case)
        return done(case, **CLAIM)
    case, verdict = run_heal(w.settings, report(w), agent_fn=agent)
    assert verdict == V.READY, said(case)
    assert "TESTED" in said(case) and "READY_FOR_APPROVAL" not in said(case).split("##")[0]


@pytest.mark.parametrize("stays,more,ready", [("Keep every row", {}, True), ("", {}, False), ("they said it is all fine", {}, False),
                                              ("Keep every row", {"columns_changed": ["head_count"]}, False)])
def test_values_the_owner_said_to_keep_are_no_objection_in_any_table_that_holds_them(tmp_path, stays, more, ready):
    """Seen: such a change was right, and the run ended in a crash when it was written down; then the values that were to
    stay, and did, were held against it. Only the owner's own words allow it, and only when nothing else is done to the values."""
    w = World(tmp_path)
    for p in (w.root / "pipelines/places/models/places.sql", w.root / "contracts/places.yaml"):       # the table has the delivered column
        p.write_text(p.read_text().replace("as heads", "as head_count").replace("heads", "head_count"))
    edit(w.root / "contracts/shared/sources.yaml", lambda d: d["sources"][0].update(ranges={"Head Count": {"learn": False, "max": 500}}))
    w.write(3, rows=[*w.rows(3)[:5], ["Weir", "Land2", 900, 0]])
    iid = w.finding("value_range.out_of_bounds:Head Count", 3, rule={"rule": "out_of_range", "column": "Head Count", "max": 500}, family="values",
                    asked="They are real. Keep every row, and say in Places which ones are above 500.")

    def agent(settings, case):
        model(case, "places", lambda t: t.replace("Head_Count as head_count", "Head_Count as head_count, Head_Count > 500 as above_500"))
        return done(case, tables={"places": {"columns_added": ["above_500"], "columns_changed": [], **more}}, stays=stays)
    case, verdict = run_heal(w.settings, iid, agent_fn=agent)
    v = json.loads((case.root / "validation.json").read_text())
    assert v["proofs"]["basis"]["by_owner"] and "the owner's word" in said(case) and "Keep every row" in said(case)
    assert ready or "output:" in json.dumps(v["proofs"]["tables"]), v["proofs"]["tables"]          # it is in the other table, and held against the change
    assert (verdict == V.READY) is ready, (v["unresolved_targets"], v["regressions"], v["proofs"].get("tables"))
    assert bool(v["proofs"].get("stays")) is ready and ("is meant to be" in said(case)) is ready


def test_the_page_says_whose_word_it_is_that_unusual_values_stay():
    from pipeline_agent.dashboard.ui import change as C
    told = C.tested({"proofs": {"basis": {"ok": True, "by_owner": True, "why": "the owner said how: “Keep them”"},
                                "stays": {"s:c": {"ok": True, "why": "these values stay as they were delivered, as the owner said: “Keep them”"}}}},
                    None, str, {}, False, {})
    assert any("is your word" in x and "Keep them" in x for x in told) and not any("0 rows would load" in x for x in told)
    assert any("is meant to be" in x for x in told)


def test_a_finding_that_was_never_tried_is_not_said_to_have_been():
    from pipeline_agent import plain as P
    inc = {"check_id": "value_range.out_of_bounds:heads", "reason": "goes with the same finding in 2027-W10 (inc_1): one decision answers both"}
    assert "2027-W10" in P.not_settled(inc, tried="The system could not finish its work on it.") and "could not finish" not in P.not_settled(inc, tried="could not finish")
    inc["reason"] = "policy: this check is not healed automatically"
    assert "could not finish" not in P.not_settled(inc, tried="could not finish") and "for you to say" in P.not_settled(inc)


# ------------------------------------------------------------------ an approval stands on the test that was shown
def ready(w, monkeypatch):
    """A tested change that waits; and a list of the pipelines an approval loads again."""
    def agent(settings, case):
        with_check(case, "select * from {{ ref('lands') }} where heads > 266\n")
        less_ten(case)
        return done(case, **CLAIM)
    case, verdict = run_heal(w.settings, report(w), agent_fn=agent)
    assert verdict == V.READY, said(case)
    loads, real = [], PR.validate_runtime_proposal
    monkeypatch.setattr(PR, "validate_runtime_proposal", lambda s, r, pid: (loads.append(pid), real(s, r, pid))[1])
    return case, loads, PR.redefined_names(w.settings, case.proposal_id)


def test_nothing_is_loaded_again_when_nothing_has_changed(tmp_path, monkeypatch):
    w = World(tmp_path)
    case, loads, names = ready(w, monkeypatch)
    PR.apply_proposal(w.settings, case.proposal_id, confirm_redefined=names)
    assert loads == [] and index(w, case)["status"] == PR.APPLIED
    assert "that test stands" in (PR.proposal_dir(w.settings, case.proposal_id) / "apply_validation.txt").read_text()


@pytest.mark.parametrize("what", ["a file", "a contract", "the change"])
def test_everything_is_loaded_again_when_something_came(tmp_path, monkeypatch, what):
    w = World(tmp_path)
    case, loads, names = ready(w, monkeypatch)
    if what == "a file":
        w.write(4, rows=w.rows(0))
    elif what == "a contract":
        edit(w.root / "contracts" / "places.yaml", lambda d: d.update(brief="the places, one by one"))
    else:
        p = case.staging / "pipelines" / "lands" / "models" / "lands.sql"
        p.write_text(p.read_text() + "\n")
    PR.apply_proposal(w.settings, case.proposal_id, confirm_redefined=names)
    assert "lands" in loads


def test_a_tested_change_that_no_longer_fits_is_refused_and_not_offered_again_as_it_was(tmp_path, monkeypatch):
    w = World(tmp_path)
    case, _, names = ready(w, monkeypatch)
    f = w.data / w.write(4, rows=[["Mill", "Land0", 9000, 0]])                       # above the limit of the change's own check
    os.utime(f, (1.7e9, 1.7e9))                                                      # and complete
    with pytest.raises(SystemExit, match="not installed"):
        PR.apply_proposal(w.settings, case.proposal_id, confirm_redefined=names)
    rec = index(w, case)
    assert rec["status"] != PR.APPLIED and rec["refused_at_install"]
    assert "- 10" not in (w.root / "pipelines/lands/models/lands.sql").read_text()


def test_a_file_that_was_still_arriving_when_the_change_was_tested_is_in_no_test(tmp_path, monkeypatch):
    """Its size and its time are the same afterwards, and the test did not read it."""
    w = World(tmp_path)
    edit(w.root / "workspace.yaml", lambda d: d.update(detection={"settle_seconds": 600}))
    for f in (w.data / "counts").iterdir():
        os.utime(f, (1.7e9, 1.7e9))
    w.write(4, rows=w.rows(0))                                                        # just written: left out of the test
    case, loads, names = ready(w, monkeypatch)
    import time
    monkeypatch.setattr(time, "time", lambda real=time.time: real() + 3600)           # an hour later nobody touched it
    PR.apply_proposal(w.settings, case.proposal_id, confirm_redefined=names)
    assert "lands" in loads


# ------------------------------------------------------------------ refused changes
def test_a_change_the_owner_refused_comes_again_with_their_reason_on_it_and_the_agent_was_told(tmp_path):
    w = World(tmp_path)
    agent = lambda s, c: (less_ten(c), done(c, **CLAIM))[1]                          # noqa: E731
    first, verdict = run_heal(w.settings, report(w), agent_fn=agent)
    assert verdict == V.TRIED
    PR.reject_proposal(w.settings, first.proposal_id, "the ten are real heads")
    w.write(4)
    other = w.finding("person.report", 4, family="person", pid="lands", iid="inc_0b0b0b0b", report="ten too high again")
    got = {}

    def again(settings, case):
        got.update(told=json.loads((case.staging / "case" / "refused.json").read_text()))
        model(case, "lands", lambda t: "-- written in other words\n" + t)
        return agent(settings, case)
    second, verdict = run_heal(w.settings, other, agent_fn=again)
    assert got["told"][0]["why"] == "the ten are real heads" and "- 10" in got["told"][0]["the change"]
    assert verdict == V.TRIED and "the ten are real heads" in said(second) and "refused before" in said(second)


@pytest.mark.parametrize("since,offered", [("nothing", False), ("a file", True)])
def test_what_could_not_be_installed_is_offered_again_only_when_something_else_has_changed(tmp_path, since, offered):
    from pipeline_agent.healing import asbefore as AB
    w = World(tmp_path)
    agent = lambda s, c: (less_ten(c), done(c, **CLAIM))[1]                          # noqa: E731
    first, _ = run_heal(w.settings, report(w), agent_fn=agent)
    PR.update_index(w.settings, first.proposal_id, refused_at_install="the places do not load with it", refused_with=AB.around(w.settings))
    PR.reject_proposal(w.settings, first.proposal_id, "could not be installed")
    if since == "a file":
        w.write(4)
    iid = w.finding("person.report", 1, family="person", pid="lands", iid="inc_0b0b0b0b", report="ten too high here too")
    second, verdict = run_heal(w.settings, iid, agent_fn=agent)
    v = json.loads((second.root / "validation.json").read_text())
    assert (verdict == V.TRIED) is offered
    assert offered or ("could not be installed before" in v["stopped"] and "the places do not load with it" in v["stopped"])


@pytest.mark.parametrize("a,b,same,alike", [
    ("quarantine:\n- {id: one, rule: out_of_range, source: s, column: c, max: 10}\n", "quarantine:\n- {id: two, description: other, rule: out_of_range, source: s, column: c, max: 10}\n", True, True),
    ("quarantine:\n- {id: one, rule: out_of_range, source: s, column: c, max: 10}\n", "quarantine:\n- {id: one, rule: out_of_range, source: s, column: c, max: 11}\n", False, True),
    ("quarantine:\n- {id: one, rule: out_of_range, source: s, column: c, max: 10}\n", "quarantine:\n- {id: one, rule: out_of_range, source: s, column: d, max: 10}\n", False, False)])
def test_what_a_change_is_does_not_hang_on_how_it_is_described(tmp_path, a, b, same, alike):
    from pipeline_agent.healing import refused as RF
    for d, text in (("live", "version: 1\nquarantine: []\n"), ("a", "version: 2\nchange_log: [x]\n" + a), ("b", "version: 2\nchange_log: [y]\n" + b)):
        (tmp_path / d / "contracts").mkdir(parents=True)
        (tmp_path / d / "contracts" / "t.yaml").write_text(text)
    marks = [[RF.mark(tmp_path / "live", tmp_path / d, ["contracts/t.yaml"], loose) for d in "ab"] for loose in (False, True)]
    assert (marks[0][0] == marks[0][1], marks[1][0] == marks[1][1]) == (same, alike) and all(map(all, marks))


# ------------------------------------------------------------------ two right changes one after the other
@pytest.mark.parametrize("second,fails", [
    (None, True),
    ({"status": "APPLIED", "decided_at": "2027-03-01T10:05:00", "applied_files": ["pipelines/a/models/a.sql"]}, False),
    ({"status": "APPLIED", "decided_at": "2027-03-01T10:05:00", "applied_files": ["contracts/shared/sources.yaml"]}, False),
    ({"status": "APPLIED", "decided_at": "2027-03-01T10:05:00", "applied_files": ["pipelines/other/models/other.sql"]}, True),
    ({"status": "APPLIED", "decided_at": "2027-03-01T09:00:00", "applied_files": ["pipelines/a/models/a.sql"]}, True),
    ({"status": "REJECTED", "decided_at": "2027-03-01T10:05:00", "applied_files": ["pipelines/a/models/a.sql"]}, True)])
def test_a_change_approved_just_after_another_is_no_sign_that_the_first_did_not_work(tmp_path, monkeypatch, second, fails):
    """Seen: two approvals in a row, both right, and the mail "An approved fix did not work" for the first."""
    from pipeline_agent.generation import validate as GV
    from pipeline_agent.healing import checks as HC
    from pipeline_agent.healing.settings import Settings
    (tmp_path / "contracts").mkdir()
    (tmp_path / "proposals" / "p-1").mkdir(parents=True)
    (tmp_path / "contracts" / "a.yaml").write_text("pipeline_id: a\ndestination: {table: a}\nsources: []\n")
    s = Settings(repo_root=tmp_path, data_root=tmp_path, incidents_db=tmp_path / "i.db", proposals_dir=tmp_path / "proposals",
                 warehouse_db=tmp_path / "w.db", pipelines_dir=tmp_path / "pipelines", contracts_dir=tmp_path / "contracts")
    index = {"p-1": {"status": "APPLIED", "decided_at": "2027-03-01T10:00:00", "applied_files": ["pipelines/a/models/a.sql"]}}
    monkeypatch.setattr(PR, "_read_index", lambda settings: {**index, **({"p-2": second} if second else {})})
    monkeypatch.setattr(PR, "_tested_scope", lambda *a: tmp_path / "t.db")
    monkeypatch.setattr(PR, "same_input", lambda *a: True)
    monkeypatch.setattr(HC, "clean_trials", lambda *a: None)
    monkeypatch.setattr(GV, "beside_live", lambda *a, **k: {"identical": False, "test_rows": 3, "live_rows": 3, "text": "a column more"})
    if fails:
        with pytest.raises(PR.NotAsProven):
            PR.proven_beside_live(s, "p-1", "a")
    else:
        assert "another change too" in PR.proven_beside_live(s, "p-1", "a")
