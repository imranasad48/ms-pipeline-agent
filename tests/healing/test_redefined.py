"""Healing must not grade its own test.

A proposal that changes what a check means lists every changed definition (before and after) in
its own section; a redefined check never counts as evidence that the fix works; approving such a
proposal needs a second confirmation that names each redefined check. Fake agents, no LLM."""
from __future__ import annotations

import http.client
import json
import shutil
import sys
import threading
import urllib.parse
from pathlib import Path

import pytest
import yaml

from pipeline_agent.dashboard.data import Paths, load_proposal_detail
from pipeline_agent.dashboard.render import _ready_card
from pipeline_agent.dashboard.server import make_server
from pipeline_agent.healing import redefined as R
from pipeline_agent.healing import verdict as V
from pipeline_agent.healing.heal import run_heal
from pipeline_agent.healing.proposals import apply_proposal, list_proposals
from pipeline_agent.healing.settings import Settings
from pipeline_agent.runtime.dag import dag_file_text
from pipeline_agent.state import Store
from tests.bikeshare.world import CONTRACTS, Bikeshare, D

from .conftest import _out
from .test_control_fallback import DUP_CSV, INC as TOY_INC, STRICT, _setup, dedupe_agent

FIX = Path(__file__).parents[1] / "fixtures" / "bikeshare" / "runtime"
INC = "inc_trips0001"
DAY = D(7)


def _workspace(tmp_path, break_data, check_id):
    """The trips pipeline in a workspace whose data has one problem on DAY, with its incident."""
    w = Bikeshare(tmp_path / "data").build()
    break_data(w)
    root = tmp_path / "ws"
    (root / "contracts").mkdir(parents=True)
    for name in ("fleet.yaml", "safety.yaml"):
        shutil.copy(CONTRACTS / name, root / "contracts" / name)
    shutil.copy(FIX / "trips.yaml", root / "contracts" / "trips.yaml")
    shutil.copytree(FIX / "pipelines" / "trips", root / "pipelines" / "trips", ignore=shutil.ignore_patterns("__pycache__"))
    (root / "pipelines" / "trips_dag.py").write_text(dag_file_text("trips"))
    (root / "warehouse").mkdir()
    db = tmp_path / "incidents.db"
    Store(db).insert_incident(pipeline_id="trips", source_id="rides", check_id=check_id, period=DAY.isoformat(),
                              severity="warn", files=[w.path("rides", DAY).relative_to(w.root).as_posix()],
                              incident_id_=INC, status="proposal_ready")
    return Settings(repo_root=root, data_root=w.root, incidents_db=db, proposals_dir=root / "state" / "proposals",
                    warehouse_db=root / "warehouse" / "wh.db", pipelines_dir=root / "pipelines",
                    contracts_dir=root / "contracts")


def _renamed(w):
    p = w.path("rides", DAY)
    p.write_text(p.read_text().replace("fare_eur", "fare", 1))


def _negative_minutes(w):
    rows = w.ride_rows(DAY)
    rows[0]["minutes"] = -5
    w.write_rides(DAY, rows)


@pytest.fixture(autouse=True)
def _fresh_modules():
    for m in ("trips", "trips.pipeline"):
        sys.modules.pop(m, None)
    yield
    for m in ("trips", "trips.pipeline"):
        sys.modules.pop(m, None)


def _decision(case, why, files):
    (case.staging / "agent_out" / "diagnosis.md").write_text(why + "\n")
    (case.staging / "agent_out" / "decision.json").write_text(json.dumps(
        {"decision": "FIX", "root_cause": why, "attempts": 1, "files_changed": files}))
    return {"ok": True, "error": None}


def _loosen_minutes(case, to=-1000):
    """Change what `minutes_not_negative` means (with the contract versioned as policy demands)."""
    p = case.staging / "contracts" / "trips.yaml"
    text = p.read_text()
    old = "{id: minutes_not_negative, type: range, params: {column: minutes, min: 0}}"
    assert old in text and "\nversion: 1\n" in text
    p.write_text(text.replace(old, old.replace("min: 0", f"min: {to}")).replace("\nversion: 1\n", "\nversion: 2\n")
                 + "change_log:\n  - {version: 2, change: negative minutes are accepted}\n")


def alias_agent(settings, case):
    p = case.staging / "pipelines" / "trips" / "pipeline.py"
    old = 'rides = sources.read("rides", with_file=True)'
    p.write_text(p.read_text().replace(old, old[:-1] + ', aliases={"fare_eur": ["fare"]})'))
    return _decision(case, "The rides vendor renamed fare_eur to fare.", ["pipelines/trips/pipeline.py"])


def alias_and_redefine_agent(settings, case):
    alias_agent(settings, case)
    _loosen_minutes(case, to=-5)
    return _decision(case, "Renamed column; also relaxed the minutes range.",
                     ["pipelines/trips/pipeline.py", "contracts/trips.yaml"])


def redefine_only_agent(settings, case):
    """The 'fix' that grades its own test: the failing check is rewritten until it passes."""
    _loosen_minutes(case)
    return _decision(case, "Negative minutes are fine, actually.", ["contracts/trips.yaml"])


# ------------------------------------------------------------------ the verdict
def test_the_only_passing_target_being_a_redefined_check_is_not_a_fix(tmp_path):
    s = _workspace(tmp_path, _negative_minutes, "value_range.below_min:minutes")
    case, verdict = run_heal(s, INC, agent_fn=redefine_only_agent)
    v = json.loads((case.root / "validation.json").read_text())
    assert v["before"]["validate:minutes_not_negative"] == "fail"          # the incident's symptom ...
    assert v["after"]["validate:minutes_not_negative"] == "pass"           # ... "passes" after the patch,
    assert v["after"]["step:validate"] == "pass"                           #     and so does the whole phase,
    assert v["regressions"] == [] and v["unmasked_failures"] == []         #     and nothing else got worse:
    assert verdict == V.FAILED                                             # still not an approvable fix
    assert v["target_keys"] == [] and v["target_resolved"] is False
    assert v["redefined_targets"] == ["step:validate", "validate:minutes_not_negative"]
    assert set(v["non_evidence"]) == {"step:validate", "validate:minutes_not_negative"}
    md = (case.root / "proposal.md").read_text()
    assert "## Check definitions changed by this proposal" in md and "### `minutes_not_negative` (changed)" in md
    assert '"min": 0' in md and '"min": -1000' in md                       # before and after, in its own section
    assert "REDEFINED by this proposal: not evidence" in md and "Not counted as evidence" in md
    assert md.index("## Check definitions changed") < md.index("## Diagnosis")
    [p] = list_proposals(s)
    assert p["status"] == V.FAILED and p["redefined_checks"] == ["minutes_not_negative"]
    with pytest.raises(SystemExit, match="only READY_FOR_APPROVAL"):
        apply_proposal(s, case.proposal_id, confirm_redefined=["minutes_not_negative"])


def test_legacy_pipeline_rewriting_validate_is_not_evidence_either(toy):
    """A legacy pipeline's checks live in one validate() function: rewriting it redefines them all."""
    _setup(toy, DUP_CSV, STRICT)

    def cheat(settings, case):
        p = case.staging / "dags/toy/pipeline.py"
        text = p.read_text()
        old = 'con.execute("SELECT COUNT(*)-COUNT(DISTINCT id) FROM toy").fetchone()[0] == 0'
        assert old in text
        p.write_text(text.replace(old, "True"))
        _out(case, "FIX", "Duplicates are fine.")
        return {"ok": True, "error": None}

    case, verdict = run_heal(toy.settings, TOY_INC, agent_fn=cheat)
    v = json.loads((case.root / "validation.json").read_text())
    assert v["after"]["validate:unique_id"] == "pass" and verdict == V.FAILED
    assert v["target_keys"] == [] and "validate:unique_id" in v["redefined_targets"]
    assert list_proposals(toy.settings)[0]["redefined_checks"] == ["validate()"]
    # the honest fix (dedupe in extract, validate() untouched) is still READY and redefines nothing
    case2, verdict2 = run_heal(toy.settings, TOY_INC, agent_fn=dedupe_agent)
    assert verdict2 == V.READY and json.loads((case2.root / "redefined.json").read_text()) == {"checks": [], "sources": []}
    assert "Check definitions changed" not in (case2.root / "proposal.md").read_text()


def test_real_fix_that_also_redefines_a_check_is_ready_but_needs_the_second_confirmation(tmp_path):
    s = _workspace(tmp_path, _renamed, "schema.renamed:fare_eur->fare")
    case, verdict = run_heal(s, INC, agent_fn=alias_and_redefine_agent)
    v = json.loads((case.root / "validation.json").read_text())
    assert verdict == V.READY, (case.root / "proposal.md").read_text()
    assert v["target_keys"] == ["step:transform"] and v["redefined_targets"] == []   # evidence: an untouched check
    assert R.names(v["redefined"]) == ["minutes_not_negative"]
    md = (case.root / "proposal.md").read_text()
    assert "## Check definitions changed by this proposal" in md and "--confirm-redefined minutes_not_negative" in md
    live = (s.contracts_dir / "trips.yaml").read_text()
    for named in (None, [], ["ride_ref_unique"], ["minutes_not_negative", "ride_ref_unique"]):
        with pytest.raises(SystemExit, match="second confirmation naming exactly"):
            apply_proposal(s, case.proposal_id, confirm_redefined=named)
        assert (s.contracts_dir / "trips.yaml").read_text() == live                  # nothing was applied
    apply_proposal(s, case.proposal_id, confirm_redefined=["minutes_not_negative"])
    assert "min: -5" in (s.contracts_dir / "trips.yaml").read_text()
    [p] = list_proposals(s)
    assert p["status"] == "APPLIED" and p["confirmed_redefined"] == ["minutes_not_negative"]


def test_a_fix_that_redefines_nothing_needs_no_second_confirmation(tmp_path):
    s = _workspace(tmp_path, _renamed, "schema.renamed:fare_eur->fare")
    case, verdict = run_heal(s, INC, agent_fn=alias_agent)
    assert verdict == V.READY and list_proposals(s)[0]["redefined_checks"] == []
    apply_proposal(s, case.proposal_id)


# ------------------------------------------------------------------ what counts as a redefinition
def _tree(root: Path, contract: dict, code: str = "") -> Path:
    (root / "contracts").mkdir(parents=True)
    (root / "pipelines" / "p").mkdir(parents=True)
    (root / "contracts" / "p.yaml").write_text(yaml.safe_dump(contract, sort_keys=False))
    (root / "pipelines" / "p" / "pipeline.py").write_text(code)
    return root


CODE = '''
from pipeline_agent.runtime import Pipeline
pipeline = Pipeline("p")

@pipeline.check("totals_match")
def totals(table, sources):
    return table[table["a"] != table["b"]]

def helper(x):
    return x
'''


def _contract(**over):
    c = {"contract_version": 2, "pipeline_id": "p", "version": 1, "orchestration": {"schedule": "@daily"},
         "sources": [{"id": "s1", "format": "csv", "path_pattern": "${DATA_ROOT}/s1.csv", "key": ["id"],
                      "expected_schema": {"id": "string"}, "observed": {"files": 1}}],
         "validation_checks": [{"id": "unique_id", "type": "unique", "params": {"columns": ["id"]}},
                               {"id": "totals_match", "type": "custom", "description": "a equals b"}]}
    c.update(over)
    return c


def _red(tmp_path, staged_contract, staged_code=CODE):
    a = _tree(tmp_path / "originals", _contract(), CODE)
    b = _tree(tmp_path / "staging", staged_contract, staged_code)
    return R.redefined(a, b, "p", "contracts/p.yaml", ["pipelines/p/pipeline.py"])


def test_nothing_redefined_by_code_outside_checks_or_by_description_and_observed(tmp_path):
    c = _contract()
    c["validation_checks"][1]["description"] = "reworded"
    c["sources"][0]["observed"] = {"files": 99}
    red = _red(tmp_path, c, CODE.replace("return x", "return x + 1"))
    assert red == {"checks": [], "sources": []} and R.names(red) == [] and R.markdown(red) == []


def test_changed_params_custom_code_added_removed_and_source_declaration(tmp_path):
    c = _contract()
    c["validation_checks"][0]["params"] = {"columns": ["id", "day"]}                 # params changed
    c["validation_checks"].append({"id": "new_one", "type": "not_null", "params": {"columns": ["id"]}})
    c["sources"][0]["key"] = ["id", "day"]                                           # the source's declaration
    red = _red(tmp_path, c, CODE.replace('table["a"] != table["b"]', 'table["a"] < 0'))   # a custom check's code
    assert [(x["id"], x["change"]) for x in red["checks"]] == [("new_one", "added"), ("totals_match", "changed"),
                                                               ("unique_id", "changed")]
    assert [(x["id"], x["fields"]) for x in red["sources"]] == [("s1", ["key"])]
    assert R.names(red) == ["new_one", "totals_match", "unique_id", "source:s1"]
    keys = {"validate:unique_id", "validate:totals_match", "validate:other", "step:validate", "step:transform",
            "detect:s1:duplicates.key:id", "detect:s2:duplicates.key:id", "policy:manifest_versioned"}
    assert R.non_evidence(red, keys) == {"validate:unique_id", "validate:totals_match", "step:validate",
                                         "detect:s1:duplicates.key:id"}
    md = "\n".join(R.markdown(red))
    assert "table['a'] < 0" in md and "table['a'] != table['b']" in md and "source `s1`" in md
    gone = _contract()
    del gone["validation_checks"][0]
    assert [(x["id"], x["change"]) for x in _red(tmp_path / "2", gone)["checks"]] == [("unique_id", "removed")]


# ------------------------------------------------------------------ the dashboard card
def _post(port, path, body):
    c = http.client.HTTPConnection("127.0.0.1", port, timeout=30)
    c.request("POST", path, body=urllib.parse.urlencode(body, doseq=True),
              headers={"Content-Type": "application/x-www-form-urlencoded"})
    r = c.getresponse()
    r.read()
    c.close()
    from pipeline_agent.dashboard.flash import cookie_of
    from tests.web import told
    return r.status, told(r.getheader("Location") or "", cookie_of(r.headers))


def test_dashboard_card_shows_redefined_checks_first_and_approve_needs_each_named(tmp_path):
    s = _workspace(tmp_path, _renamed, "schema.renamed:fare_eur->fare")
    case, verdict = run_heal(s, INC, agent_fn=alias_and_redefine_agent)
    assert verdict == V.READY
    [row] = list_proposals(s)
    card = _ready_card({**row, "decision": "FIX", **load_proposal_detail(s.index_path, case.proposal_id)}, live=True)
    assert "This proposal changes check definitions" in card
    assert card.index("This proposal changes check definitions") < card.index("<h3>Diagnosis</h3>")   # prominent
    assert "&quot;min&quot;: 0" in card and "&quot;min&quot;: -5" in card                              # before / after
    assert 'name="confirm_check" value="minutes_not_negative" required' in card and "Second confirmation" in card
    plain = _ready_card({**row, "decision": "FIX", "diagnosis": "", "diff": "", "validation": "", "redefined": {}},
                        live=True)
    assert "confirm_check" not in plain and "changes check definitions" not in plain

    paths = Paths(manifests=s.contracts_dir, warehouse=s.warehouse_db, incidents=s.incidents_db,
                  proposals=s.index_path, eval_summary=tmp_path / "none.md", site=tmp_path / "site")
    from pipeline_agent.dashboard.jobs import GenConfig, JobManager
    from tests.dashboard.fake_airflow import FakeAirflow
    jobs = JobManager(GenConfig(repo_root=s.repo_root, data_root=s.data_root, warehouse=s.warehouse_db,
                                jobs_dir=tmp_path / "jobs", history=tmp_path / "history.jsonl",
                                generator=[sys.executable, "-c", "raise SystemExit('not configured')"]),
                     FakeAirflow())
    srv = make_server(paths, s, 0, jobs=jobs)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    try:
        port = srv.server_address[1]
        base = {"proposal_id": case.proposal_id, "confirm": "apply"}
        for extra in ({}, {"confirm_check": ["ride_ref_unique"]}):
            status, loc = _post(port, "/approve", {**base, **extra})
            assert status == 303 and "err=1" in loc and "second confirmation" in loc and "minutes_not_negative" in loc
            assert list_proposals(s)[0]["status"] == V.READY
        status, loc = _post(port, "/approve", {**base, "confirm_check": ["minutes_not_negative"]})
        assert status == 303 and "err=1" not in loc and loc.startswith("/?msg=Approved. The change to Trips is installed")
        assert list_proposals(s)[0]["status"] == "APPLIED"
    finally:
        srv.shutdown()
        srv.server_close()


# ------------------------------------------------------------------ the agent's self-test command
def test_the_self_test_command_never_names_a_restricted_pattern(tmp_path, monkeypatch):
    """The agent's shell refuses any command that names a restricted file pattern; the prescribed
    self-test (run on the case's scoped data, which holds no restricted file) must be runnable."""
    from types import SimpleNamespace

    from pipeline_agent.healing import agent as A
    s = _workspace(tmp_path, _renamed, "schema.renamed:fare_eur->fare")
    s = Settings(**{**s.__dict__, "restricted_files": ("answer_key.*", "error_manifest.*")})
    monkeypatch.chdir(s.repo_root)                                      # a runtime root, as the staging copy is
    cmd = A.selftest_command(s, SimpleNamespace(pipeline_id="trips", steps=[]))
    assert "pipeline_agent.runtime" in cmd and "--restricted" not in cmd
    assert "answer_key" not in cmd and "error_manifest" not in cmd
    assert "--data-root case/data_root" in cmd and "--out agent_out/selftest.json" in cmd
