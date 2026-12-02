"""Healing a runtime pipeline (bike-share fixture, fake agent): the case stages the real folder
names, baseline and validation read every check's structured result from the runtime runner, the
agent is contained, and apply goes through generation's validate-then-install."""
from __future__ import annotations

import json
import shutil
import sqlite3
import sys
from pathlib import Path

import pytest

from pipeline_agent.healing.agent import build_prompts, containment
from pipeline_agent.healing.heal import run_heal
from pipeline_agent.healing.proposals import apply_proposal
from pipeline_agent.healing.settings import Settings
from pipeline_agent.runtime.dag import dag_file_text
from tests.bikeshare.world import CONTRACTS, Bikeshare, D

FIX = Path(__file__).parents[1] / "fixtures" / "bikeshare" / "runtime"
INC = "inc_trips0001"


@pytest.fixture
def ws(tmp_path):
    w = Bikeshare(tmp_path / "data").build()
    (w.root / "ledger" / "answer_key.csv").write_text("never read")
    day = D(7)
    p = w.path("rides", day)
    p.write_text(p.read_text().replace("fare_eur", "fare", 1))           # the vendor renamed a column
    root = tmp_path / "ws"
    (root / "contracts").mkdir(parents=True)
    for name in ("fleet.yaml", "safety.yaml"):
        shutil.copy(CONTRACTS / name, root / "contracts" / name)
    shutil.copy(FIX / "trips.yaml", root / "contracts" / "trips.yaml")
    shutil.copytree(FIX / "pipelines" / "trips", root / "pipelines" / "trips", ignore=shutil.ignore_patterns("__pycache__"))
    (root / "pipelines" / "trips_dag.py").write_text(dag_file_text("trips"))
    db = tmp_path / "incidents.db"
    con = sqlite3.connect(db)
    con.executescript((Path(__file__).parents[2] / "pipeline_agent/detection/incidents.py").read_text()
                      .split('SCHEMA = """')[1].split('"""')[0])
    con.execute("INSERT INTO incidents VALUES (?,?,?,?,?,?,?,?,?,?,?,?)",
                (INC, "2027-04-01T00:00:00", day.isoformat(), "trips", "rides", "schema.renamed:fare_eur->fare",
                 "schema", "warn", "{}", "{}", json.dumps([p.relative_to(w.root).as_posix()]), "open"))
    con.commit()
    con.close()
    s = Settings(repo_root=root, data_root=w.root, incidents_db=db, proposals_dir=root / "state" / "proposals",
                 warehouse_db=root / "warehouse" / "wh.db", pipelines_dir=root / "pipelines",
                 contracts_dir=root / "contracts", restricted_files=("answer_key.*",))
    (root / "warehouse").mkdir()
    for m in ("trips", "trips.pipeline"):
        sys.modules.pop(m, None)
    yield s
    for m in ("trips", "trips.pipeline"):
        sys.modules.pop(m, None)


def alias_agent(settings, case):
    p = case.staging / "pipelines" / "trips" / "pipeline.py"
    p.write_text(p.read_text().replace('rides = sources.read("rides", with_file=True)',
                                       'rides = sources.read("rides", with_file=True, aliases={"fare_eur": ["fare"]})'))
    (case.staging / "agent_out" / "diagnosis.md").write_text("The rides vendor renamed fare_eur to fare.\n")
    (case.staging / "agent_out" / "decision.json").write_text(json.dumps(
        {"decision": "FIX", "root_cause": "column renamed", "attempts": 1,
         "files_changed": ["pipelines/trips/pipeline.py"]}))
    return {"ok": True, "error": None}


def test_runtime_heal_stages_real_names_reads_every_check_and_applies_through_validation(ws):
    case, verdict = run_heal(ws, INC, agent_fn=alias_agent)
    assert case.runtime and case.live_files == ["contracts/trips.yaml", "pipelines/trips/pipeline.py"]
    assert (case.staging / "pipelines" / "trips" / "pipeline.py").exists()
    base = json.loads((case.root / "baseline.json").read_text())
    assert base["pipeline"]["step:transform"] == "fail" and "no column 'fare_eur'" in base["errors"]["step:transform"]
    declared = ["one_row_per_ride", "ride_ref_unique", "keys_present", "table_columns", "minutes_not_negative",
                "started_at_iso", "start_dock_observed", "capacity_known_when_dock_observed_that_day"]
    assert [k for k in base["pipeline"] if k.startswith("validate:")] == [f"validate:{c}" for c in declared]
    assert verdict == "READY_FOR_APPROVAL", (case.root / "proposal.md").read_text()
    v = json.loads((case.root / "validation.json").read_text())
    assert all(v["after"][f"validate:{c}"] == "pass" for c in declared)
    assert [c["check_id"] for c in v["checks_after"]] == declared and all(c["passed"] for c in v["checks_after"])
    md = (case.root / "proposal.md").read_text()
    assert "| step:transform | fail | pass |" in md
    # apply: validated on the live (full) data, then installed with a backup
    apply_proposal(ws, case.proposal_id)
    live = (ws.pipelines_dir / "trips" / "pipeline.py").read_text()
    assert 'aliases={"fare_eur": ["fare"]}' in live
    assert (case.root / "backup" / "pipelines" / "trips" / "pipeline.py").exists()
    assert "PASSED" in (case.root / "apply_validation.txt").read_text()
    assert (ws.pipelines_dir / "trips_dag.py").read_text() == dag_file_text("trips")


def test_apply_refuses_a_proposal_that_fails_on_the_live_data(ws):
    case, verdict = run_heal(ws, INC, agent_fn=alias_agent)
    assert verdict == "READY_FOR_APPROVAL"
    other = ws.data_root / "ledger" / sorted(p.name for p in (ws.data_root / "ledger").glob("rides_*.csv"))[3]
    lines = other.read_text().splitlines()                      # another day goes bad after the proposal
    cells = lines[1].split(";")
    cells[5] = "twelve"
    lines[1] = ";".join(cells)
    other.write_text("\n".join(lines) + "\n")
    before = (ws.pipelines_dir / "trips" / "pipeline.py").read_bytes()
    with pytest.raises(SystemExit, match="does not pass validation"):
        apply_proposal(ws, case.proposal_id)
    assert (ws.pipelines_dir / "trips" / "pipeline.py").read_bytes() == before


def test_healing_agent_prompt_is_generic_and_contained(ws):
    from pipeline_agent.healing.case import assemble_case
    case = assemble_case(ws, INC)
    system, user = build_prompts(ws, case)
    assert "pipelines/trips/pipeline.py" in system and "contracts/trips.yaml" in system
    assert "dags/" not in system and "manifests/" not in system and "/opt/" not in system
    assert "# Pipeline runtime" in system and "aliases" in system         # the runtime it patches
    assert "pipeline_agent.runtime run" in system and "case/data_root" in system
    box = containment(ws, case)
    assert box.check("Edit", {"file_path": "pipelines/trips/pipeline.py"}) is None
    assert box.check("Edit", {"file_path": "case/incident.json"})                       # read-only
    assert box.check("Write", {"file_path": str(ws.pipelines_dir / "trips" / "pipeline.py")})
    assert box.check("Read", {"file_path": str(ws.data_root / "ledger" / "answer_key.csv")})
    assert box.check("Read", {"file_path": str(ws.contracts_dir / "fleet.yaml")})
    deny = box.sandbox()["filesystem"]["denyRead"]
    assert str(ws.data_root.resolve()) in deny and str(ws.contracts_dir.resolve()) in deny
    assert box.options("x", 3).permission_mode == "dontAsk"
