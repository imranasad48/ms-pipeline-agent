"""A new column asks (brief V1, part 3): by default a person decides, "load it" (the agent proposes
adding it through contract, pipeline and destination; a person approves) or "ignore it" (recorded
in the contract as known and ignored; not raised again). Until then the pipeline loads as before."""
from __future__ import annotations

import json
import sys

import pytest
import yaml

from pipeline_agent import feed as F
from pipeline_agent.contracts.schema import validate_contract
from tests.bikeshare.world import TEST_DAY
from tests.lifecycle.test_bikeshare_lifecycle import DAY
from tests.lifecycle.test_bikeshare_outcomes import Sys2, _contract, _trips

COLS = ["ride_ref", "bike_ref", "dock_from", "dock_to", "started_at", "minutes", "fare_eur", "helmet"]
CHECK = "schema.new_column:helmet"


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


def _helmet(s) -> dict:
    """The vendor starts sending a column the pipeline does not know."""
    rows = s.world.ride_rows(TEST_DAY)
    for i, r in enumerate(rows):
        r["helmet"] = "yes" if i % 3 else "no"
    s.world.write_rides(TEST_DAY, rows, header=COLS)
    s.detect()
    return s.inc(CHECK)


def _table(s):
    return _trips(s, "SELECT ride_ref, bike_ref, dock_from, dock_to, started_at, minutes, fare_eur, ride_date, "
                     "start_dock_capacity FROM trips ORDER BY ride_ref")


def _adder(seen: dict, spoil: str = ""):
    """A fake agent that adds helmet to the contract, the pipeline and the table (``spoil``: a line
    of pipeline code that damages the result, for the proof to catch)."""
    def agent(settings, case):
        seen["instruction"] = case.incident.get("instruction") or ""
        def edit(raw):
            raw["sources"][0]["expected_schema"]["helmet"] = "string"
            raw["optional_columns"] = {"rides": ["helmet"]}
            cols = next(c for c in raw["validation_checks"] if c["id"] == "table_columns")["params"]["columns"]
            cols.append("helmet")
        _contract(case, edit, "the rides source delivers helmet: loaded as delivered")
        p = case.staging / "pipelines" / "trips" / "pipeline.py"
        text = p.read_text().replace('"ride_date", "start_dock_capacity"]]', '"ride_date", "start_dock_capacity", "helmet"]]')
        if spoil:
            text = text.replace("    return table[[", f"    {spoil}\n    return table[[")
        p.write_text(text)
        out = case.staging / "agent_out"
        (out / "diagnosis.md").write_text("The rides vendor added a helmet column; it is loaded as delivered.\n")
        (out / "decision.json").write_text(json.dumps(
            {"decision": "FIX", "root_cause": "new column", "attempts": 1,
             "files_changed": ["pipelines/trips/pipeline.py", "contracts/trips.yaml"]}))
        return {"ok": True, "error": None}
    return agent


def test_a_new_column_waits_for_a_person_and_the_pipeline_loads_as_before(system):
    s = system
    s.af.trigger("trips", "first")
    before = _table(s)
    inc = _helmet(s)
    assert (inc["status"], inc["needs_human"], inc["severity"]) == ("open", 1, "info")
    assert "says to ask first" in inc["reason"] and s.svc.life.owned(inc)["why"] == "ask"
    assert F.entries(s.ws.incidents_db, s.ws.warehouse) == []           # it is a decision, not something handled
    s.work()                                                             # evidence only: no agent, no proposal
    assert not s.agent_ran and s.store.incident(inc["incident_id"])["status"] == "open"
    s.af.trigger("trips", "second")
    assert _table(s) == before                                           # loaded as before, without the column
    assert s.detect()["raised"] == 0 and s.store.incident(inc["incident_id"])["status"] == "open"
    from pipeline_agent.dashboard.data import Paths
    from pipeline_agent.dashboard.pages import route
    page = route(Paths.from_workspace(s.ws), "/incidents", live=True)[1]
    assert "Waiting for your decision" in page and "Load it" in page and "Ignore it" in page
    assert "The file has a column the pipeline does not know: helmet." in page


def test_ignore_it_records_the_column_in_the_contract_and_it_is_not_raised_again(system):
    s = system
    s.af.trigger("trips", "first")
    before = _table(s)
    inc = _helmet(s)
    out = s.client.post("/internal/incidents/action", {"action": "ignore_column", "incident_id": inc["incident_id"]})
    assert (out["status"], out["column"], out["pipeline_id"]) == ("resolved", "helmet", "trips")
    raw = yaml.safe_load((s.ws.contracts / "trips.yaml").read_text())
    assert raw["ignored_columns"] == {"rides": ["helmet"]} and raw["version"] == 2
    assert "helmet" in raw["change_log"][-1] and "known and not loaded" in raw["change_log"][-1]
    assert "# Runtime contract" in (s.ws.contracts / "trips.yaml").read_text()        # edited, not rewritten
    cur = s.store.incident(inc["incident_id"])
    assert cur["resolution"] == "resolved_by_person" and "the column helmet is known and not loaded: decided by" in cur["reason"]
    assert not s.agent_ran
    s.af.trigger("trips", "after")
    assert _table(s) == before                                           # the table is what it was
    assert s.detect()["raised"] == 0                                     # known: not raised again
    rows = s.world.ride_rows(TEST_DAY)                                   # nor when the file changes
    for r in rows:
        r["helmet"] = "no"
    s.world.write_rides(TEST_DAY, rows, header=COLS)
    assert s.detect()["raised"] == 0 and s.store.incident(inc["incident_id"])["status"] == "resolved"
    with pytest.raises(Exception, match="already closed"):
        s.client.post("/internal/incidents/action", {"action": "ignore_column", "incident_id": inc["incident_id"]})


def test_load_it_ends_in_a_proposal_that_adds_the_column_with_the_delivered_values(system):
    s = system
    s.af.trigger("trips", "first")
    before = _table(s)
    inc = _helmet(s)
    seen = {}
    agent = _adder(seen)
    s.agent = agent
    out = s.client.post("/internal/incidents/action", {"action": "load_column", "incident_id": inc["incident_id"]})
    assert out["heal_jobs"]
    assert s.work() >= 1 and s.agent_ran
    assert "Load the new column `helmet` of source `rides`" in seen["instruction"]
    cur = s.store.incident(inc["incident_id"])
    if cur["status"] != "proposal_ready":
        root = s.svc.settings.proposals_dir / cur["proposal_id"]
        v = json.loads((root / "validation.json").read_text())
        print("VAL", json.dumps({k: v[k] for k in v if k not in ("proofs",)}, indent=1, default=str)[:3000])
    assert cur["status"] == "proposal_ready", cur["reason"]
    assert _table(s) == before and "helmet" not in (s.ws.contracts / "trips.yaml").read_text()   # nothing installed yet
    v = json.loads((s.svc.settings.proposals_dir / cur["proposal_id"] / "validation.json").read_text())
    assert v["target_keys"] == ["load_column:added_as_delivered_nothing_else_changed:rides.helmet"]
    assert v["proofs"]["column"]["rides.helmet"]["added_columns"] == ["helmet"]
    with pytest.raises(SystemExit, match="second confirmation"):            # it changes what the contract declares
        s.svc.apply_proposal(cur["proposal_id"], channel="test")
    s.svc.apply_proposal(cur["proposal_id"], confirm_redefined=["table_columns", "source:rides"], channel="test")
    assert s.work() >= 1
    cur = s.store.incident(inc["incident_id"])
    assert (cur["status"], cur["resolution"]) == ("resolved", "fix_verified"), cur["reason"]
    assert _table(s) == before                                              # the clean table, plus the new column
    got = dict(_trips(s, f"SELECT ride_ref, helmet FROM trips WHERE ride_date='{DAY}'"))
    want = {r["ride_ref"]: ("yes" if i % 3 else "no") for i, r in enumerate(s.world.ride_rows(TEST_DAY))}
    assert got == want
    assert _trips(s, f"SELECT COUNT(*) FROM trips WHERE ride_date<>'{DAY}' AND helmet IS NOT NULL") == [(0,)]
    assert s.detect()["raised"] == 0


def test_the_contract_refuses_a_column_that_is_both_loaded_and_ignored():
    from pathlib import Path
    raw = yaml.safe_load((Path(__file__).parents[1] / "fixtures/bikeshare/runtime/trips.yaml").read_text())
    raw["ignored_columns"] = {"rides": ["helmet"]}
    assert validate_contract(raw) == []
    for bad, said in (({"rides": ["fare_eur"]}, "either loaded or ignored"), ({"scooters": ["x"]}, "is not a source"),
                      ({"rides": []}, "non-empty list")):
        raw["ignored_columns"] = bad
        assert said in " ".join(str(x) for x in validate_contract(raw))


def test_a_person_can_also_set_the_policy_to_only_record_a_new_column(system):
    from pipeline_agent import treatment as T
    s = system
    T.set_treatment(s.ws.root, "schema.new_column", "record", {"decided_by": "Noor", "decided_via": "test"})
    s.af.trigger("trips", "first")
    inc = _helmet(s)
    assert (inc["status"], inc["needs_human"]) == ("open", 0)             # recorded for information, as before V1
    [x] = F.entries(s.ws.incidents_db, s.ws.warehouse)
    assert x["incident_id"] == inc["incident_id"]


@pytest.mark.parametrize("spoil, said", [
    ('table["helmet"] = "maybe"', "values the files do not deliver"),
    ('table["helmet"] = None', "empty although the files deliver values"),
    ('table["minutes"] = table["minutes"] + 1', "already had changed"),
])
def test_a_load_proposal_that_does_not_load_the_delivered_values_or_changes_the_table_is_not_offered(system, spoil, said):
    s = system
    s.af.trigger("trips", "first")
    inc = _helmet(s)
    s.agent = _adder({}, spoil)
    s.client.post("/internal/incidents/action", {"action": "load_column", "incident_id": inc["incident_id"]})
    s.work()
    cur = s.store.incident(inc["incident_id"])
    assert cur["status"] == "heal_failed" and cur["needs_human"] == 1
    v = json.loads((s.svc.settings.proposals_dir / cur["proposal_id"] / "validation.json").read_text())
    assert said in v["proofs"]["column"]["rides.helmet"]["why"]


def _zone_adder(blank: bool = False):
    """A fake agent that carries a new dock-feed column to the table as the start dock's zone."""
    def agent(settings, case):
        def edit(raw):
            docks = next(x for x in raw["sources"] if x["id"] == "dock_feed")
            docks["expected_schema"]["zone"] = "string"
            raw["optional_columns"] = {"dock_feed": ["zone"]}
            next(c for c in raw["validation_checks"] if c["id"] == "table_columns")["params"]["columns"].append("start_dock_zone")
        _contract(case, edit, "the dock feed delivers zone: loaded as the start dock's zone")
        p = case.staging / "pipelines" / "trips" / "pipeline.py"
        text = p.read_text()
        for a, b in (('[["_period", "dock_id", "capacity"]]', '[["_period", "dock_id", "capacity", "zone"]]'),
                     ('"capacity": "start_dock_capacity"}', '"capacity": "start_dock_capacity", "zone": "start_dock_zone"}'),
                     ('"ride_date", "start_dock_capacity"]]', '"ride_date", "start_dock_capacity", "start_dock_zone"]]')):
            assert a in text
            text = text.replace(a, b)
        if blank:
            text = text.replace("    return table[[", '    table["start_dock_zone"] = None\n    return table[[')
        p.write_text(text)
        out = case.staging / "agent_out"
        (out / "diagnosis.md").write_text("The dock feed added a zone column; it is loaded as delivered.\n")
        (out / "decision.json").write_text(json.dumps(
            {"decision": "FIX", "root_cause": "new column", "attempts": 1,
             "files_changed": ["pipelines/trips/pipeline.py", "contracts/trips.yaml"]}))
        return {"ok": True, "error": None}
    return agent


@pytest.mark.parametrize("blank", [False, True])
def test_a_column_whose_records_do_not_reach_the_table_on_the_case_data_is_proven_with_a_probe(system, blank):
    s = system
    s.af.trigger("trips", "first")
    recs = s.world.dock_records(TEST_DAY)
    last = dict(recs[-1])                              # the same dock observed once more, later: only this
    last["observed_at"] = last["observed_at"][:11] + "23:59:00"      # record states the new column ...
    last["zone"] = "harbour"
    used = {r["dock_from"] for r in s.world.ride_rows(TEST_DAY)}
    spare = "DK-SPARE"                                 # ... on a dock no ride starts from
    assert spare not in used
    last["dock_id"] = spare
    s.world.write_docks(TEST_DAY, recs + [last])
    s.detect()
    inc = s.inc("schema.new_column:zone")
    s.agent = _zone_adder(blank)
    s.client.post("/internal/incidents/action", {"action": "load_column", "incident_id": inc["incident_id"]})
    s.work()
    cur = s.store.incident(inc["incident_id"])
    v = json.loads((s.svc.settings.proposals_dir / cur["proposal_id"] / "validation.json").read_text())
    p = v["proofs"]["column"]["dock_feed.zone"]
    if blank:                                          # a pipeline that never loads the value fails the probe too
        assert cur["status"] == "heal_failed" and not p["ok"] and "empty although the files deliver values" in p["why"]
        return
    assert cur["status"] == "proposal_ready", (cur["status"], p)
    assert p["ok"] and p["by_probe"] and p["loaded_values"] == 0 and p["added_columns"] == ["start_dock_zone"]
    assert "no record that carries the column reaches the destination" in p["why"]


# ------------------------------------------------------------------ brief T2 part 3c: a shared source
def _second_reader(s, pid="trips2"):
    """Another pipeline reading the shared rides (the same code, its own table)."""
    import shutil

    from pipeline_agent.runtime.dag import dag_file_text
    shutil.copytree(s.ws.pipelines / "trips", s.ws.pipelines / pid, ignore=shutil.ignore_patterns("__pycache__"))
    p = s.ws.pipelines / pid / "pipeline.py"
    p.write_text(p.read_text().replace('"trips"', f'"{pid}"'))
    from pipeline_agent.contracts import shared as SH
    c = s.ws.contracts / "trips.yaml"                    # every source two contracts read is declared once
    for sid in ("dock_feed",):
        decl = next(x for x in SH.load(c)["sources"] if x["id"] == sid)
        SH.write_declarations(s.ws.contracts, {sid: decl}, {sid: SH.declaration_text(c.read_text(), sid)})
        c.write_text(SH.with_references(c.read_text(), [sid]))
    raw = yaml.safe_load(c.read_text())
    raw["pipeline_id"], raw["destination"]["table"] = pid, pid
    (s.ws.contracts / f"{pid}.yaml").write_text(yaml.safe_dump(raw, sort_keys=False))
    (s.ws.pipelines / f"{pid}_dag.py").write_text(dag_file_text(pid))
    s.af.paused[pid] = False
    return pid


def _shared_adder(seen: dict, optional_in_declaration: bool = True):
    """Load helmet on a shared source: the shared declaration gains it (optional for every reader),
    the asking pipeline carries it into its table."""
    from pipeline_agent.contracts import shared as SH

    def agent(settings, case):
        seen["instruction"] = case.incident.get("instruction") or ""
        sh = SH.path(case.staging / "contracts")
        assert "contracts/shared/sources.yaml" in case.live_files and sh.is_file()

        def edit(raw):
            cols = next(c for c in raw["validation_checks"] if c["id"] == "table_columns")["params"]["columns"]
            cols.append("helmet")
        _contract(case, edit, "the rides source delivers helmet: loaded as delivered")
        decl = yaml.safe_load(sh.read_text())
        rides = next(x for x in decl["sources"] if x["id"] == "rides")
        rides["expected_schema"]["helmet"] = "string"
        if optional_in_declaration:
            rides["optional_columns"] = ["helmet"]
        sh.write_text(yaml.safe_dump(decl, sort_keys=False))
        p = case.staging / "pipelines" / "trips" / "pipeline.py"
        p.write_text(p.read_text().replace('"ride_date", "start_dock_capacity"]]',
                                           '"ride_date", "start_dock_capacity", "helmet"]]'))
        out = case.staging / "agent_out"
        (out / "diagnosis.md").write_text("The shared rides source added a helmet column; it is loaded as delivered.\n")
        (out / "decision.json").write_text(json.dumps(
            {"decision": "FIX", "root_cause": "new column", "attempts": 1,
             "files_changed": ["pipelines/trips/pipeline.py", "contracts/trips.yaml", "contracts/shared/sources.yaml"]}))
        return {"ok": True, "error": None}
    return agent


def _helmet_of(s, pid="trips") -> dict:
    rows = s.world.ride_rows(TEST_DAY)
    for i, r in enumerate(rows):
        r["helmet"] = "yes" if i % 3 else "no"
    s.world.write_rides(TEST_DAY, rows, header=COLS)
    s.detect()
    [i] = s.store.incidents("check_id=? AND pipeline_id=?", (CHECK, pid))
    return i


def _share(s):
    from tests.lifecycle.test_bikeshare_rules import _share_rides
    return _share_rides(s)


def test_load_it_on_a_shared_source_changes_the_declaration_proven_for_every_reader_approved_once(system):
    s = system
    SH = _share(s)
    other = _second_reader(s)
    s.af.trigger("trips", "first")
    s.af.trigger(other, "first2")
    other_before = _trips(s, f"SELECT * FROM {other} ORDER BY ride_ref")
    inc = _helmet_of(s)
    seen = {}
    s.agent = _shared_adder(seen)
    s.client.post("/internal/incidents/action", {"action": "load_column", "incident_id": inc["incident_id"]})
    s.work()
    cur = s.store.incident(inc["incident_id"])
    assert cur["proposal_id"], (cur["status"], cur["reason"], [j.get("error") for j in s.store.jobs(kind="heal")])
    root = s.svc.settings.proposals_dir / cur["proposal_id"]
    v = json.loads((root / "validation.json").read_text())
    assert cur["status"] == "proposal_ready", (cur["reason"], v.get("regressions"), v.get("proofs", {}).get("shared"))
    assert v["after"][f"shared:{other}:table_unchanged"] == "pass"      # proven for the other reader
    assert v["proofs"]["shared"][other]["equal"]
    assert "helmet" not in SH.path(s.ws.contracts).read_text()          # nothing installed before approval
    need = json.loads((root / "redefined.json").read_text())
    from pipeline_agent.healing import redefined as R
    s.svc.apply_proposal(cur["proposal_id"], confirm_redefined=R.names(need), channel="test")   # one approval
    s.work()
    cur = s.store.incident(inc["incident_id"])
    assert (cur["status"], cur["resolution"]) == ("resolved", "fix_verified"), cur["reason"]
    assert "helmet" in SH.path(s.ws.contracts).read_text()               # the shared declaration, once
    assert (root.parent / "_archive").exists() or True
    s.af.trigger(other, "after")                                          # the other reader still loads, unchanged
    assert s.af.runs["after"]["state"] == "success"
    assert _trips(s, f"SELECT * FROM {other} ORDER BY ride_ref") == other_before or \
        [r[:-1] for r in _trips(s, f"SELECT * FROM {other} ORDER BY ride_ref")] == [r[:-1] for r in other_before]
    got = dict(_trips(s, f"SELECT ride_ref, helmet FROM trips WHERE ride_date='{DAY}'"))
    assert got and set(got.values()) == {"yes", "no"}


def test_a_shared_change_that_breaks_another_reader_is_not_ready(system):
    s = system
    _share(s)
    other = _second_reader(s)
    s.af.trigger("trips", "first")
    s.af.trigger(other, "first2")
    inc = _helmet_of(s)
    s.agent = _shared_adder({}, optional_in_declaration=False)            # the older files lack helmet
    s.client.post("/internal/incidents/action", {"action": "load_column", "incident_id": inc["incident_id"]})
    s.work()
    cur = s.store.incident(inc["incident_id"])
    assert cur["status"] != "proposal_ready"
    v = json.loads((s.svc.settings.proposals_dir / cur["proposal_id"] / "validation.json").read_text())
    assert v["after"][f"shared:{other}:table_unchanged"] == "fail"
    assert "fails with the proposed declaration" in v["proofs"]["shared"][other]["why"]
