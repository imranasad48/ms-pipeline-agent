"""Brief AC, stage 4: every proposed change is tried and has one of three outcomes, never a silent refusal; what a
person reports becomes a check; a table is proven on its first load and on one more delivery."""
from __future__ import annotations

import json

import pytest
import yaml

from pipeline_agent import lifecycle as LC
from pipeline_agent import state as S
from pipeline_agent.generation import onemore as OM
from pipeline_agent.healing import proposals as PR
from pipeline_agent.healing import tried as TR
from pipeline_agent.healing import verdict as V
from pipeline_agent.healing.heal import run_heal
from pipeline_agent.state import Store
from pipeline_agent.healing.settings import Settings
from tests.healing.x8_world import World as Bare
from tests.healing.x8_world import done, edit, said


class World(Bare):
    """The same two tables in a real workspace, which has a test area."""

    def __init__(self, tmp, **kw):
        from pipeline_agent import workspace as W
        super().__init__(tmp, **kw)
        (self.root / "workspace.yaml").write_text(yaml.safe_dump({"name": "w", "data_root": str(self.data), "timezone": "UTC"}))
        self.settings = Settings.from_workspace(W.load(self.root))
        self.db = self.settings.incidents_db
        for d in (self.db.parent, self.settings.proposals_dir, self.settings.records_dir):
            d.mkdir(parents=True, exist_ok=True)


def report(w, n=2, text="the heads are ten too high in every row", pid="lands"):
    return w.finding("person.report", n, family="person", pid=pid, iid="inc_0a0a0a0a", report=text)


def model(case, pid, fn):
    p = case.staging / "pipelines" / pid / "models" / f"{pid}.sql"
    p.write_text(fn(p.read_text()))


def less_ten(case):
    model(case, "lands", lambda t: t.replace("sum(Head_Count) as heads", "sum(Head_Count - 10) as heads"))


CLAIM = {"tables": {"lands": {"columns_added": [], "columns_changed": ["heads"]}}}


def with_check(case, sql, cid="heads_not_above_limit"):
    edit(case.staging / "contracts" / "lands.yaml", lambda d: d["validation_checks"].append(
        {"id": cid, "type": "custom", "description": "The heads of a land stay under the limit"}))
    t = case.staging / "pipelines" / "lands" / "tests"
    t.mkdir(parents=True, exist_ok=True)
    (t / f"{cid}.sql").write_text(sql)


def index(w, case):
    return PR._read_index(w.settings)[case.proposal_id]


# ------------------------------------------------------------------ three outcomes
def test_a_change_the_trial_cannot_prove_is_shown_as_tried_and_not_failed(tmp_path):
    w = World(tmp_path)
    iid = report(w)

    def agent(settings, case):
        less_ten(case)
        return done(case, **CLAIM)
    case, verdict = run_heal(w.settings, iid, agent_fn=agent)
    assert verdict == V.TRIED, said(case)
    v = json.loads((case.root / "validation.json").read_text())
    assert v["outcome"] == V.TRIED and not v["target_keys"]
    cmp = json.loads((case.root / "preview_compare.json").read_text())
    assert cmp["test_rows"] and cmp["others"]["places"]["test_rows"]        # every table that reads the source is compared
    with pytest.raises(SystemExit, match="there is an objection to it"):                    # never by the one click
        PR.apply_proposal(w.settings, case.proposal_id)
    assert "- 10" not in (w.root / "pipelines/lands/models/lands.sql").read_text()
    PR.apply_proposal(w.settings, case.proposal_id, unproven="Approve without  proof")
    rec = index(w, case)
    assert rec["status"] == PR.APPLIED and rec["approved_without_proof"] is True
    assert "- 10" in (w.root / "pipelines/lands/models/lands.sql").read_text()


def test_a_change_that_does_not_load_is_never_approvable(tmp_path):
    w = World(tmp_path)
    iid = report(w)

    def agent(settings, case):
        model(case, "lands", lambda t: t.replace("Head_Count", "No_Such_Column"))
        return done(case, **CLAIM)
    case, verdict = run_heal(w.settings, iid, agent_fn=agent)
    assert verdict == V.FAILED
    with pytest.raises(SystemExit):
        PR.apply_proposal(w.settings, case.proposal_id, unproven=TR.TYPED)
    assert json.loads((case.root / "validation.json").read_text())["stopped"]


def test_a_contract_change_without_a_new_version_is_not_lost_for_it(tmp_path):
    w = World(tmp_path)
    iid = report(w)

    def agent(settings, case):
        less_ten(case)
        p = case.staging / "contracts" / "lands.yaml"
        raw = yaml.safe_load(p.read_text())
        raw["validation_checks"].append({"id": "some_heads", "type": "row_count", "description": "there are rows", "params": {"min": 1}})
        p.write_text(yaml.safe_dump(raw, sort_keys=False))
        return done(case, **CLAIM)
    case, verdict = run_heal(w.settings, iid, agent_fn=agent)
    new = yaml.safe_load((case.staging / "contracts" / "lands.yaml").read_text())
    assert new["version"] == 2 and "person.report" in new["change_log"][-1] and verdict == V.TRIED


# ------------------------------------------------------------------ what a person reports becomes a check
def test_what_a_person_reports_becomes_a_check_that_fails_before_and_passes_after(tmp_path):
    w = World(tmp_path)
    top = 2 * (100 + 10 * 3) + 7 - 1                                         # the highest sum of the last day, less one
    iid = report(w)

    def agent(settings, case):
        with_check(case, f"select * from {{{{ ref('lands') }}}} where heads > {top}\n")
        less_ten(case)
        return done(case, **CLAIM)
    case, verdict = run_heal(w.settings, iid, agent_fn=agent)
    v = json.loads((case.root / "validation.json").read_text())
    assert verdict == V.READY, said(case)
    assert v["target_keys"] == ["shown:heads_not_above_limit"]
    p = v["proofs"]["shown"]["heads_not_above_limit"]
    assert (p["before"], p["after"]) == ("fail", "pass")
    # the check, with its query file that was not there before, is installed with the fix: it stays
    PR.apply_proposal(w.settings, case.proposal_id, confirm_redefined=PR.redefined_names(w.settings, case.proposal_id))
    assert (w.root / "pipelines/lands/tests/heads_not_above_limit.sql").is_file()
    assert any(c["id"] == "heads_not_above_limit" for c in
               yaml.safe_load((w.root / "contracts/lands.yaml").read_text())["validation_checks"])


def test_a_check_that_passes_already_shows_nothing_and_says_so(tmp_path):
    w = World(tmp_path)
    iid = report(w)

    def agent(settings, case):
        with_check(case, "select * from {{ ref('lands') }} where heads > 100000\n")
        less_ten(case)
        return done(case, **CLAIM)
    case, verdict = run_heal(w.settings, iid, agent_fn=agent)
    v = json.loads((case.root / "validation.json").read_text())
    assert verdict == V.TRIED
    assert "passes on the table as it is too" in v["proofs"]["shown"]["heads_not_above_limit"]["why"]


# ------------------------------------------------------------------ the table as it is, plus the new file
def test_a_fault_only_the_table_in_use_has_is_found_and_the_fix_is_proven_on_it(tmp_path):
    w = World(tmp_path, days=0, pids=("places",))
    names = [[f"P{n}{i}" for i in range(3)] for n in range(4)]
    names[3][0] = "P00"                                                     # comes back in the newest file
    for n in range(4):
        w.write(n, rows=[[p, "Land", 5, 0] for p in names[n]])
    edit(w.root / "contracts" / "places.yaml", lambda d: d["validation_checks"][0]["params"].update(columns=["place"]))
    iid = report(w, 3, "the load of this table fails", pid="places")
    seen = {}

    def agent(settings, case):
        seen.update(json.loads((case.staging / "case" / "baseline.json").read_text()))
        seen["files"] = (case.staging / "case" / "added" / "all").is_dir()
        model(case, "places", lambda _: "select Place_Name as place, max(Land_Area) as land_area, max(_period) as day, "
                                        "sum(Head_Count) as heads from {{ ref('cleaned_counts') }} group by Place_Name\n")
        return done(case, tables={"places": {"columns_added": [], "columns_changed": ["day", "heads"]}})
    case, verdict = run_heal(w.settings, iid, agent_fn=agent)
    assert not [k for k, r in seen["pipeline"].items() if r == "fail"]      # the file alone, in an empty table, shows nothing
    assert seen["added"]["on"] == "added" and "validate:keyed" in seen["added"]["failing"] and seen["files"]
    v = json.loads((case.root / "validation.json").read_text())
    assert "added:validate:keyed" in v["target_keys"] and v["after"]["added:validate:keyed"] == "pass"
    assert verdict in (V.READY, V.TRIED), said(case)
    assert v["proofs"]["added"]["ok"]


# ------------------------------------------------------------------ one more delivery
def test_the_newest_delivery_is_held_back_and_then_added(tmp_path):
    w = World(tmp_path)
    contract = w.root / "contracts" / "lands.yaml"
    assert OM.newest(contract, w.data, w.settings.detection_config()) == [f"counts/counts_{w.day(3)}.csv"]
    calls = []

    def run(files, pid, root, area, sub, keep):
        calls.append((sorted(p.name for p in (root / "counts").iterdir()), sub, keep))
        return {"results": {"step:load": "pass", "validate:keyed": "pass" if sub == "first" else "fail"},
                "checks": [{"check_id": "keyed", "passed": sub == "first", "message": "2 rows share a key"}]}
    got = OM.load_twice(w.root, "lands", w.data, [f"counts/counts_{w.day(3)}.csv"], None, tmp_path / "k", run)
    assert [len(c[0]) for c in calls] == [3, 4] and [c[2] for c in calls] == [False, True]
    assert OM.passed(got["first"]) and not OM.passed(got["more"]) and "2 rows share a key" in OM.why(got["more"])
    assert len(list((w.data / "counts").iterdir())) == 4                    # the files themselves are untouched


def test_one_delivery_alone_leaves_nothing_to_add(tmp_path):
    w = World(tmp_path, days=1)
    assert OM.newest(w.root / "contracts" / "lands.yaml", w.data, w.settings.detection_config()) == []


def test_a_new_table_that_loads_once_and_not_again_is_refused_with_that_reason(tmp_path, monkeypatch):
    from pipeline_agent.generation import validate as VA
    w = World(tmp_path)
    staging = tmp_path / "staging"
    import shutil
    shutil.copytree(w.root / "pipelines" / "lands", staging / "pipelines" / "lands")
    shutil.copytree(w.root / "contracts", staging / "contracts")
    (staging / "contracts" / "places.yaml").unlink()
    real, subs = VA.run_staged, []

    def second_fails(*a, **k):
        subs.append(k.get("sub"))
        res = real(*a, **k)
        if k.get("keep"):
            res["results"]["step:load"] = "fail"
            res["errors"] = {"step:load": "out of memory: could not hold the table"}
        return res
    monkeypatch.setattr(VA, "run_staged", second_fails)
    (tmp_path / "none").mkdir()
    rep = VA.validate_staged(staging, "lands", w.root / "contracts", w.data, replacing="lands", trial=None, one_more=True)
    assert not rep.ok and any("loads once and not again" in x and "out of memory" in x for x in rep.errors), rep.text()
    monkeypatch.setattr(VA, "run_staged", real)
    rep = VA.validate_staged(staging, "lands", w.root / "contracts", w.data, replacing="lands", trial=None, one_more=True)
    assert rep.ok, rep.text()
    assert any("then that was added to it" in x for x in rep.lines)


def test_the_second_load_of_the_trial_takes_the_way_of_a_live_load(tmp_path):
    """Only then does it show what a live load would meet: it adds the new rows and does not read the history."""
    from pipeline_agent.dbt import onlynew as ON
    from pipeline_agent.generation.validate import run_staged
    from pipeline_agent.runtime import metadata as M
    w = World(tmp_path)
    area, work = tmp_path / "area" / "wh.db", tmp_path / "work"
    area.parent.mkdir()

    def run(files, pid, root, a, sub, keep):
        return run_staged(work, pid, root, trial=a, files=files, sub=sub, keep=keep, cache=work / "cache")
    got = OM.load_twice(w.root, "places", w.data, [f"counts/counts_{w.day(3)}.csv"], area, work, run)
    assert OM.passed(got["first"]) and OM.passed(got["more"]), (got["first"], got["more"])
    assert ON.work_of(M.storage(area), "places")["how"] in (ON.RL.APPEND, ON.RL.KEYS)


# ------------------------------------------------------------------ the finding of a tried change
@pytest.fixture
def waiting(tmp_path):
    w = World(tmp_path)
    iid = report(w)

    def agent(settings, case):
        less_ten(case)
        return done(case, decisions=["Is ten the right number?"], warnings=["The old figures move"], **CLAIM)
    case, verdict = run_heal(w.settings, iid, agent_fn=agent)
    store = Store(w.db)
    life = LC.Lifecycle(store, w.root / "contracts", healing_settings=w.settings)
    life.manual_result([iid], case.proposal_id, verdict)
    return w, store, life, iid, case


def test_a_tried_change_waits_for_a_person_and_can_be_approved(waiting):
    w, store, life, iid, case = waiting
    inc = store.incident(iid)
    assert inc["status"] == S.ESCALATED and inc["needs_human"] and inc["proposal_id"] == case.proposal_id
    PR.apply_proposal(w.settings, case.proposal_id, lifecycle=life, unproven=TR.TYPED)
    assert store.incident(iid)["status"] == S.APPLIED
    assert store.jobs(kind="verify")


@pytest.fixture
def forged(tmp_path):
    """A finding with a tried change on record (made without a trial: these tests are about what follows)."""
    w = World(tmp_path)
    iid, pid = report(w), "p-0a0a0a0a-1"
    (w.settings.proposals_dir / pid).mkdir()
    PR.update_index(w.settings, pid, status=V.TRIED, incident_ids=[iid], pipeline_id="lands")
    store = Store(w.db)
    life = LC.Lifecycle(store, w.root / "contracts", healing_settings=w.settings)
    life.manual_result([iid], pid, V.TRIED)
    return w, store, life, iid, pid


def status(w, pid):
    return PR._read_index(w.settings)[pid]["status"]


def test_a_tried_change_that_is_rejected_no_longer_waits(forged):
    w, store, life, iid, pid = forged
    PR.reject_proposal(w.settings, pid, "not this", lifecycle=life)
    inc = store.incident(iid)
    assert inc["status"] == S.OPEN and inc["needs_human"] and status(w, pid) == PR.REJECTED


def test_sending_it_back_or_closing_it_puts_the_tried_change_aside(forged):
    w, store, life, iid, pid = forged
    life.treat_differently(iid, "take twenty")
    assert status(w, pid) == PR.SUPERSEDED
    assert not life._offered(store.incident(iid))
