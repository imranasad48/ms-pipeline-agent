"""Brief X8, C2: one proposal changes the description of a source for every table that reads it."""
from __future__ import annotations

import json
import shutil

import pytest
import yaml

from pipeline_agent import lifecycle as LC
from pipeline_agent.contracts import shared as SH
from pipeline_agent.healing.heal import run_heal
from pipeline_agent.healing.proposals import apply_proposal
from tests.healing.x8_world import NEW, OLD, World, aliased, done, edit, said


# ------------------------------------------------------------------ C2
def renamed_world(tmp_path):
    w = World(tmp_path)
    w.write(3, columns=NEW)
    return w, w.finding("schema.renamed:Land/Area->Land_Area", 3)


def test_one_proposal_changes_the_shared_description_for_every_table(tmp_path):
    w, iid = renamed_world(tmp_path)

    def agent(settings, case):
        aliased(case)
        return done(case)
    case, verdict = run_heal(w.settings, iid, agent_fn=agent)
    assert case.others == ["places"] and verdict == "READY_FOR_APPROVAL", said(case)
    assert "places" in said(case)
    apply_proposal(w.settings, case.proposal_id, confirm_redefined=json.loads(json.dumps(
        [f"source:{s['id']}" for s in json.loads((case.root / 'redefined.json').read_text())["sources"]])))
    assert "aliases" in SH.declarations(w.root / "contracts")["counts"]


def test_a_description_that_changes_another_tables_history_is_refused(tmp_path):
    w, iid = renamed_world(tmp_path)

    def agent(settings, case):
        aliased(case)
        edit(case.staging / "contracts" / "shared" / "sources.yaml",
             lambda d: d["sources"][0]["expected_schema"].update({"Head Count": "string"}))
        for pid in ("lands",):
            p = case.staging / "pipelines" / pid / "models" / f"{pid}.sql"
            p.write_text(p.read_text().replace("sum(Head_Count)", "sum(cast(Head_Count as bigint))"))
        return done(case)
    case, verdict = run_heal(w.settings, iid, agent_fn=agent)
    assert verdict == "FAILED_VALIDATION" and "places" in said(case)


def test_a_renamed_column_that_is_ignored_does_not_stop_the_load(tmp_path):
    from tests.dbt.three_tables import together
    w = World(tmp_path)
    for n in range(4):
        w.write(n, OLD + ["Rate-Share"], [r + [1.5] for r in w.rows(n)])
    w.write(3, OLD + ["Rate_Share"], [r + [2.5] for r in w.rows(3)])
    shutil.copytree(w.root / "contracts", tmp_path / "contracts")
    shutil.copytree(w.root / "pipelines", tmp_path / "pipelines")
    for pid, (code, text) in together(tmp_path, "r1", pids=("lands", "places")).items():
        assert code == 0, (pid, text[-600:])


def test_two_spellings_are_two_columns_each_with_its_own_name():
    """Changed by brief AC, stage 2: they were refused in one file, and one column in different files."""
    from pipeline_agent.columns import assign
    assert assign(["A/B", "A_B"], {}) == {"A/B": "A_B", "A_B": "A_B_2"}


def test_an_ignored_column_under_another_name_goes_on_being_ignored_and_is_recorded():
    f = {"check_id": "schema.new_column:Rate_Share", "observed": {"columns_delivered": ["Rate_Share"]}}
    assert LC.same_as_ignored(f, ["Rate-Share"]) == "Rate-Share"
    near = {"check_id": "schema.new_column:Incident_Share", "observed": {"columns_delivered": ["Incident_Share"]}}
    assert LC.same_as_ignored(near, ["Incidence_Share"]) == ""       # only like it: whether it is the same one is no rule's to say
    both = {"check_id": "schema.new_column:Incident_Share", "observed": {"columns_delivered": ["Incident_Share", "Incidence_Share"]}}
    assert LC.same_as_ignored(both, ["Incidence_Share"]) == ""              # both are there: it is a new column
    assert LC.same_as_ignored({**f, "check_id": "schema.new_column:Weather"}, ["Rate-Share"]) == ""


def test_the_last_table_takes_the_description_of_its_source_with_it(tmp_path):
    from pipeline_agent.generation import job as G
    w = World(tmp_path)
    G.remove_files(w.root, "lands", tmp_path / "kept1")
    assert "counts" in SH.declarations(w.root / "contracts")
    G.remove_files(w.root, "places", tmp_path / "kept2")
    assert SH.declarations(w.root / "contracts") == {}
    assert SH.path(tmp_path / "kept2" / "contracts").is_file()
