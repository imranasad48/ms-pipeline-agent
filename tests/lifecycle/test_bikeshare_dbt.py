"""Healing on a dbt pipeline (brief T2, part 2): the bike-share life cycle with the same pipeline
built by dbt. The outcome tests written for the Python pipeline run here UNCHANGED (they change only
the contract, or nothing): triage's "no change needed", containment with its proof, contain-pending,
release and confirm, an optional column, held loads and "load anyway", the Handled feed, a reported
incident. The fixes that the Python tests make in pipeline code are made here in a model, as a dbt
pipeline's fix is: the same judging, approval and verification follow."""
from __future__ import annotations

import json
import sys

import pytest
import yaml

from tests.bikeshare.world import TEST_DAY
from tests.lifecycle import test_bikeshare_outcomes as OUT
from tests.lifecycle import test_bikeshare_rules as RUL
from tests.lifecycle.test_bikeshare_lifecycle import DAY, RENAMED, rename

# the Python pipeline's outcome tests, run on the dbt pipeline as they are
from tests.lifecycle.test_bikeshare_outcomes import (  # noqa: F401
    test_a_contain_rule_that_selects_other_rows_than_the_findings_is_not_ready,
    test_a_deviation_that_does_not_reach_the_table_is_closed_without_agent_proposal_or_alert,
    test_a_dropped_column_nothing_uses_becomes_optional_after_approval,
    test_a_dropped_column_the_table_uses_cannot_be_made_optional,
    test_a_missing_period_holds_the_load_until_the_file_arrives,
    test_a_real_failure_is_not_triaged_away,
    test_contain_end_to_end_bad_rows_set_aside_good_rows_load_after_a_human_approves,
)
from tests.lifecycle.test_bikeshare_rules import (  # noqa: F401
    test_a_finding_on_a_source_period_whose_load_is_held_does_not_go_to_the_agent,
    test_an_incident_a_person_reported_is_diagnosed_but_never_closed_by_the_system,
    test_contain_pending_sets_the_rows_aside_and_leaves_the_incident_open_until_a_person_confirms,
    test_releasing_contained_rows_removes_the_rule_and_loads_them_and_is_logged,
    test_rows_a_check_of_the_pipeline_rejects_cannot_be_released_and_stay_set_aside,
    test_what_the_system_handles_alone_is_in_the_feed_and_can_be_acknowledged_or_sent_back,
)


class DbtSys(OUT.Sys2):
    kind = "dbt"


@pytest.fixture
def system(tmp_path, request):
    for m in ("trips", "trips.pipeline"):
        sys.modules.pop(m, None)
    s = DbtSys(tmp_path)
    s.agent_ran = False
    s.detect()
    yield s
    import os
    if os.environ.get("PA_TEST_DUMP"):                        # what each fake Airflow run said, for a failure
        from pathlib import Path
        d = Path(os.environ["PA_TEST_DUMP"])
        d.mkdir(parents=True, exist_ok=True)
        (d / f"{request.node.name}.json").write_text(json.dumps(
            {"runs": s.af.runs, "logs": {f"{k[0]}|{k[1]}": v for k, v in s.af.logs.items()}}, indent=1, default=str))
    s.stop()
    for m in ("trips", "trips.pipeline"):
        sys.modules.pop(m, None)


MODEL = ("pipelines", "trips", "models", "trips.sql")


def model_agent(old: str, new: str, decision="FIX", why="", basis=None):
    """A fake agent that fixes the dbt pipeline in its model (a staged .sql file)."""
    def agent(settings, case):
        p = case.staging.joinpath(*MODEL)
        assert old in p.read_text(), p.read_text()
        p.write_text(p.read_text().replace(old, new))
        out = case.staging / "agent_out"
        (out / "diagnosis.md").write_text((why or "fixed in the model") + "\n")
        (out / "decision.json").write_text(json.dumps(
            {"decision": decision, "root_cause": why or "fixed in the model", "attempts": 1,
             "files_changed": ["/".join(MODEL)], **({"basis": basis} if basis else {})}))
        return {"ok": True, "error": None}
    return agent


def alias_in_declaration(settings, case):
    """A fake agent: the vendor renamed fare_eur to fare; the source's declaration says a file may call
    it so (`aliases`), which landing, the cleaned table and detection honour (a dbt pipeline's fix for
    a renamed column: the file is refused at landing otherwise)."""
    OUT._contract(case, lambda raw: raw["sources"][0].setdefault("aliases", {}).update(fare_eur=["fare"]),
                  "the rides vendor calls fare_eur fare: read as fare_eur")
    out = case.staging / "agent_out"
    (out / "diagnosis.md").write_text("The rides vendor renamed fare_eur to fare.\n")
    (out / "decision.json").write_text(json.dumps({"decision": "FIX", "root_cause": "column renamed", "attempts": 1,
                                                   "files_changed": ["contracts/trips.yaml"]}))
    return {"ok": True, "error": None}


ALIAS = alias_in_declaration


def test_the_staging_copy_of_a_dbt_pipeline_is_its_models_tests_and_contract(system):
    from pipeline_agent.healing.agent import build_prompts, containment
    from pipeline_agent.healing.case import assemble_case
    s = system
    s.af.trigger("trips", "first")
    rename(s.rides())
    s.detect()
    case = assemble_case(s.svc.settings, s.inc()["incident_id"])
    assert case.live_files == ["contracts/trips.yaml", "pipelines/trips/models/trips.sql",
                               "pipelines/trips/pipeline.py",
                               "pipelines/trips/tests/capacity_known_when_dock_observed_that_day.sql"]
    assert case.staging.joinpath(*MODEL).exists()
    system_prompt, user = build_prompts(s.svc.settings, case)
    assert "pipelines/trips/models/trips.sql" in system_prompt
    box = containment(s.svc.settings, case)
    assert box.check("Edit", {"file_path": "/".join(MODEL)}) is None
    assert box.check("Edit", {"file_path": "pipelines/trips/tests/capacity_known_when_dock_observed_that_day.sql"}) is None
    assert box.check("Write", {"file_path": str(s.ws.pipelines / "trips" / "models" / "trips.sql")})   # live: refused


def test_a_renamed_column_is_fixed_in_the_source_declaration_approved_applied_and_verified(system):
    s = system
    s.af.trigger("trips", "first")
    before = OUT._trips(s)
    rename(s.rides())
    s.detect()
    s.agent = ALIAS
    s.work()
    inc = s.inc()
    assert inc["status"] == "proposal_ready", (inc["status"], inc["reason"])
    assert "aliases" not in (s.ws.contracts / "trips.yaml").read_text()       # nothing changes before approval
    assert OUT._trips(s) == before
    s.svc.apply_proposal(inc["proposal_id"], confirm_redefined=["source:rides"], channel="test")
    s.work()
    assert "fare" in yaml.safe_load((s.ws.contracts / "trips.yaml").read_text())["sources"][0]["aliases"]["fare_eur"]
    done = s.inc()
    assert (done["status"], done["resolution"]) == ("resolved", "fix_verified"), (done["status"], done["reason"])
    assert OUT._trips(s, "SELECT COUNT(*) FROM trips WHERE fare_eur IS NULL") == [(0,)]
    assert s.detect()["raised"] == 0                                   # the other name is known now


def test_a_detection_pass_while_a_fix_is_verified_leaves_the_incident_to_the_verification(system):
    """Approving a fix to a declaration changes the contract, so the next detection pass looks at the
    source again and finds the condition gone, while the verification run is still in Airflow. The
    incident is the verification's to close (fix_verified), not that pass's (brief T2: seen on the
    supply-chain copy as an approved, working fix that ended "condition gone")."""
    s = system
    s.af.trigger("trips", "first")
    rename(s.rides())
    s.detect()
    s.agent = ALIAS
    s.work()
    inc = s.inc()
    s.svc.apply_proposal(inc["proposal_id"], confirm_redefined=["source:rides"], channel="test")
    s.detect()                                                         # before the verify job runs
    mid = s.inc()
    assert mid["status"] in ("applied", "verifying"), (mid["status"], mid["reason"])
    s.work()
    done = s.inc()
    assert (done["status"], done["resolution"]) == ("resolved", "fix_verified"), (done["status"], done["reason"])


def test_a_fix_in_a_model_with_a_stated_basis_is_proposed_approved_applied_and_verified(system):
    """Fares delivered in cents, said so by a column of the delivery (fare_unit): the model divides
    those rows. A fix in a model, judged like the Python kind's (basis proof), approved, verified."""
    s = system
    inc = RUL._cents(s, with_unit=True)
    before = OUT._trips(s)
    s.agent = model_agent("r.fare_eur,", "case when r.fare_unit = 'cent' then r.fare_eur / 10000 else r.fare_eur end "
                          "as fare_eur,", why="Three fares are in cents, as fare_unit says.",
                          basis={"column": "fare_unit"})
    s.work()
    inc = s.store.incident(inc["incident_id"])
    assert inc["status"] == "proposal_ready", inc["reason"]
    v = json.loads((s.svc.settings.proposals_dir / inc["proposal_id"] / "validation.json").read_text())
    assert v["proofs"]["basis"]["ok"] and v["proofs"]["basis"]["values_on_flagged_rows"] == ["cent"]
    assert "fare_unit" not in s.ws.pipelines.joinpath(*MODEL[1:]).read_text() and OUT._trips(s) == before
    s.svc.apply_proposal(inc["proposal_id"], channel="test")
    s.work()
    assert "fare_unit" in s.ws.pipelines.joinpath(*MODEL[1:]).read_text()
    done = s.store.incident(inc["incident_id"])
    assert (done["status"], done["resolution"]) == ("resolved", "fix_verified"), done["reason"]
    assert OUT._trips(s, "SELECT COUNT(*) FROM trips WHERE fare_eur > 5000") == [(0,)]


def test_a_fix_whose_model_applying_would_refuse_is_never_ready(system):
    """The model rules (docs/dbt-models.md) are checked in validation, as applying checks them: a fix
    that builds and passes every check but sets a template variable is refused there, with the rule
    it breaks (brief T2: seen as a FIX ready for approval that applying then refused)."""
    s = system
    inc = RUL._cents(s, with_unit=True)
    fix = model_agent("r.fare_eur,", "case when r.fare_unit = 'cent' then r.fare_eur / {{ cents }} else r.fare_eur end "
                      "as fare_eur,", why="Three fares are in cents, as fare_unit says.", basis={"column": "fare_unit"})

    def agent(settings, case):
        out = fix(settings, case)
        p = case.staging.joinpath(*MODEL)
        p.write_text("{% set cents = 10000 %}\n" + p.read_text())
        return out
    s.agent = agent
    s.work()
    inc = s.store.incident(inc["incident_id"])
    assert inc["status"] != "proposal_ready", inc["reason"]
    v = json.loads((s.svc.settings.proposals_dir / inc["proposal_id"] / "validation.json").read_text())
    assert v["verdict"] == "FAILED_VALIDATION" and "policy:dbt_model_rules" in v["regressions"]
    assert any("template blocks" in e for e in v["model_rules"]), v["model_rules"]


def test_a_changed_custom_check_is_listed_and_is_not_evidence(system):
    """A test (a custom check's .sql) changed by a fix is a redefined check: listed for the approver,
    and a fix that only passes because of it is not ready."""
    s = system
    s.af.trigger("trips", "first")
    rename(s.rides())
    s.detect()
    t = ("pipelines", "trips", "tests", "capacity_known_when_dock_observed_that_day.sql")

    def weaken(settings, case):
        ALIAS(settings, case)
        p = case.staging.joinpath(*t)
        p.write_text("select * from {{ ref('trips') }} where 1 = 0\n")
        d = json.loads((case.staging / "agent_out" / "decision.json").read_text())
        d["files_changed"].append("/".join(t))
        (case.staging / "agent_out" / "decision.json").write_text(json.dumps(d))
        return {"ok": True, "error": None}
    s.agent = weaken
    s.work()
    inc = s.inc()
    p = s.svc.settings.proposals_dir / inc["proposal_id"]
    md = (p / "proposal.md").read_text()
    assert "capacity_known_when_dock_observed_that_day" in md and "changed" in md


def test_a_dbt_triage_says_no_change_by_the_same_test(system):
    """Shown above by the Python test run unchanged; here: the record says it compared the dbt build."""
    test_a_deviation_that_does_not_reach_the_table_is_closed_without_agent_proposal_or_alert(system)
    assert not system.agent_ran


_ = (DAY, RENAMED, TEST_DAY, RUL)


def test_load_it_on_a_dbt_pipeline_is_one_proposal_across_raw_cleaned_ready_and_the_contract(system):
    """A new column, "load it": raw already holds it as delivered; the proposal declares it in the
    contract (so the cleaned table types it), carries it through the model (ready), and lists it in
    the check of the table's columns. Proven like the Python kind's, approved once, verified."""
    from tests.lifecycle import test_new_column as NC
    s = system
    s.af.trigger("trips", "first")
    before = NC._table(s)
    inc = NC._helmet(s)

    def agent(settings, case):
        def edit(raw):
            raw["sources"][0]["expected_schema"]["helmet"] = "string"
            raw["optional_columns"] = {"rides": ["helmet"]}
            next(c for c in raw["validation_checks"] if c["id"] == "table_columns")["params"]["columns"].append("helmet")
        OUT._contract(case, edit, "the rides source delivers helmet: loaded as delivered")
        return model_agent("    c.start_dock_capacity\n", "    c.start_dock_capacity,\n    r.helmet\n",
                           why="The rides vendor added a helmet column; it is loaded as delivered.")(settings, case)
    s.agent = agent
    s.client.post("/internal/incidents/action", {"action": "load_column", "incident_id": inc["incident_id"]})
    s.work()
    cur = s.store.incident(inc["incident_id"])
    root = s.svc.settings.proposals_dir / cur["proposal_id"]
    v = json.loads((root / "validation.json").read_text())
    assert cur["status"] == "proposal_ready", (cur["reason"], v.get("regressions"))
    assert v["target_keys"] == ["load_column:added_as_delivered_nothing_else_changed:rides.helmet"]
    assert NC._table(s) == before                                       # nothing installed before approval
    from pipeline_agent.healing import redefined as R
    s.svc.apply_proposal(cur["proposal_id"], confirm_redefined=R.names(json.loads((root / "redefined.json").read_text())),
                         channel="test")
    s.work()
    cur = s.store.incident(inc["incident_id"])
    assert (cur["status"], cur["resolution"]) == ("resolved", "fix_verified"), cur["reason"]
    assert NC._table(s) == before
    got = dict(OUT._trips(s, f"SELECT ride_ref, helmet FROM trips WHERE ride_date='{DAY}'"))
    want = {r["ride_ref"]: ("yes" if i % 3 else "no") for i, r in enumerate(s.world.ride_rows(TEST_DAY))}
    assert got == want
    cleaned = s.svc.settings.warehouse_db.with_name(s.svc.settings.warehouse_db.stem + ".cleaned.db")
    import sqlite3
    cols = [r[1] for r in sqlite3.connect(cleaned).execute("PRAGMA table_info(rides)")]
    assert "helmet" in cols                                             # the cleaned layer types it now


def test_load_anyway_on_a_dbt_pipeline_releases_the_hold_and_loads_without_the_missing_day(system):
    """The Python test deletes a file that was already loaded and expects the table without that day:
    a full refresh of the files now present. A dbt pipeline's raw layer keeps every delivered period
    (the record of what was delivered, docs/dbt.md), so the dbt version is the case the circuit
    breaker is for: a file that never arrived. The hold, its release and the record are the same."""
    import datetime as dt

    from pipeline_agent import clock as CK
    from pipeline_agent.runtime import holds as H
    s = system
    CK.set_time(s.ws.root, dt.datetime.combine(TEST_DAY, dt.time(12)))
    s.rides().unlink()                                                  # the day's file never arrives
    s.af.trigger("trips", "first")
    without = OUT._trips(s)[0][0]
    CK.advance(s.ws.root, CK.parse_duration("1d"))
    s.detect()
    inc = s.inc("freshness.missing_file")
    assert "trips" in H.read(H.path(s.ws.state))                        # the load is held
    s.af.trigger("trips", "held")
    out = s.client.post("/internal/incidents/load-anyway", {"incident_id": inc["incident_id"]})
    assert out["held"] == {} and H.read(H.path(s.ws.state)) == {}
    ev = [e["reason"] for e in s.store.events(inc["incident_id"])]
    assert any(r.startswith("load anyway: a person released the hold on trips (by ") for r in ev)
    assert s.inc("freshness.missing_file")["status"] == "escalated"
    s.af.trigger("trips", "anyway")
    assert s.af.runs["anyway"]["state"] == "success" and OUT._trips(s)[0][0] == without
    with pytest.raises(Exception, match="already released"):
        s.client.post("/internal/incidents/load-anyway", {"incident_id": inc["incident_id"]})
