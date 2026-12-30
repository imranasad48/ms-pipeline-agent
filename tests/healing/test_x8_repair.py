"""Brief X8, stage C: pairs of renamed columns, the rows a value has to be looked at with, and the way back to
a person's words; one finding for all tables of a source (D3)."""
from __future__ import annotations

import json

import pytest
import yaml

from pipeline_agent import lifecycle as LC
from pipeline_agent import state as S
from pipeline_agent.contracts import shared as SH
from pipeline_agent.dbt.project import pipeline_file_text
from pipeline_agent.healing import triage as T
from pipeline_agent.healing.heal import run_heal
from pipeline_agent.runtime.dag import dag_file_text
from pipeline_agent.state import Store
from tests.healing.x8_world import World, done, edit, said


# ------------------------------------------------------------------ C3
def pairs_of(tmp_path, old_columns, new_columns, rows_before, rows_now):
    from pipeline_agent.detection.checks.context import Context
    from pipeline_agent.detection.checks.schema import check_schema
    from pipeline_agent.detection.config import load_config
    from pipeline_agent.detection.manifest import compile_source
    from pipeline_agent.detection.readers import profile_file
    from pipeline_agent.detection.schedule import _slot
    (tmp_path / "in").mkdir(exist_ok=True)
    for d, c, rows in (("2027-03-01", old_columns, rows_before), ("2027-03-02", new_columns, rows_now)):
        (tmp_path / "in" / f"f_{d}.csv").write_text("\n".join(",".join(map(str, r)) for r in [c, *rows]) + "\n")
    spec = compile_source({"id": "f", "format": "csv", "path_pattern": "${DATA_ROOT}/in/f_{YYYY}-{MM}-{DD}.csv",
                           "schedule": {"cadence": "daily", "period": "filename"},
                           "expected_schema": {c: "string" for c in old_columns}})
    ctx = Context(tmp_path, None, load_config())
    prof = profile_file(_slot(spec, tmp_path, "in/f_2027-03-02.csv", None, None), spec, ctx.cfg(spec)["nulls"]["null_tokens"])
    [f] = [f for f in check_schema(spec, [prof], ctx) if f.check_id == "schema.columns_changed"]
    return next(iter(f.observed["per_file"].values()))


def test_a_change_of_layout_is_told_with_its_facts_and_no_pairing(tmp_path):
    """Until brief AC a rule paired the names by their spelling, their content and their place. It states now what is
    gone and what is new; the agent says which became which."""
    rows = [[f"p{i}", f"c{i}", f"t{i}"] for i in range(6)]
    new = ["Code", "District", "Place_Name", "Land_Area", "Last_Seen"]
    got = pairs_of(tmp_path, ["Place/Name", "Land/Area", "Last Seen"], new, rows, [[i, f"d{i}", *r] for i, r in enumerate(rows)])
    assert (got["gone"], got["new"]) == (["Place/Name", "Land/Area", "Last Seen"], new) and "paired_by" not in got


def test_how_much_content_two_columns_share_is_part_of_the_facts(tmp_path):
    rows = [[f"shop{i}", f"town{i}", f"{i}x"] for i in range(8)]
    got = pairs_of(tmp_path, ["branch", "locality", "zz"], ["municipality", "outlet", "qq"], rows, [[r[1], r[0], f"{r[2]}9"] for r in rows])
    assert {(x["gone"], x["new"], x["same"], x["of"]) for x in got["share_values"]} == {("branch", "outlet", 8, 8), ("locality", "municipality", 8, 8)}


# ------------------------------------------------------------------ C4
RULE = {"id": "below_zero", "name": "Below zero", "kind": "limit", "table": "moves", "column": "balance_after", "direction": "below",
        "limit": {"value": 0}, "per": ["account", "move_no"], "date": "day", "message": "x", "treatment": "record"}


def moves(tmp_path, monkeypatch, rule=True):
    """Withdrawals with a running balance; the last file takes an account far below its usual range."""
    w = World(tmp_path, days=0, pids=())
    src = {"id": "moves", "format": "csv", "path_pattern": "${DATA_ROOT}/moves/moves_{YYYY}-{MM}-{DD}.csv",
           "schedule": {"cadence": "daily", "period": "filename", "available_after_hours": 24}, "delivery": "incremental",
           "expected_schema": {"move_no": "string", "acc": "string", "amount": "float64", "balance": "float64"},
           "unique": [["move_no"]], "series": {"entity_column": "acc", "time_column": "move_no", "value_columns": ["balance"]}}
    src.pop("series")
    raw = {"contract_version": 2, "pipeline_id": "moves", "kind": "dbt", "version": 1, "brief": "x",
           "sources": [src, {**src, "id": "accounts", "path_pattern": "${DATA_ROOT}/accounts.csv", "delivery": "snapshot",
                             "schedule": {"cadence": "static", "period": "filename"},
                             "expected_schema": {"acc": "string"}, "unique": [["acc"]]}],
           "orchestration": {"schedule": "@daily", "start_date": "2027-03-01"},
           "destination": {"table": "moves", "load_time_column": "loaded_at"},
           "validation_checks": [{"id": "keyed", "type": "unique", "description": "one", "params": {"columns": ["move_no"]}}]}
    from pipeline_agent.contracts.schema import validate_contract
    if validate_contract(raw):
        raw["sources"] = raw["sources"][:1]
    assert validate_contract(raw) == [], validate_contract(raw)
    (w.root / "contracts" / "moves.yaml").write_text(yaml.safe_dump(raw, sort_keys=False))
    m = w.root / "pipelines" / "moves" / "models"
    m.mkdir(parents=True)
    (m / "moves.sql").write_text("select move_no, acc as account, _period as day, amount, balance as balance_after from {{ ref('cleaned_moves') }}\n")
    (m.parent / "pipeline.py").write_text(pipeline_file_text("moves"))
    (w.root / "pipelines" / "moves_dag.py").write_text(dag_file_text("moves"))
    (w.data / "moves").mkdir()
    (w.data / "accounts.csv").write_text("acc\n77\n78\n")
    for n, rows in enumerate(([["m1", "77", 100, 300], ["m2", "78", 5, 50]], [["m3", "77", 412.5, -112.5]],
                              [["m4", "78", 5, 45]], [["m5", "77", 88, -200.5], ["m6", "78", 5, 40]])):
        (w.data / "moves" / f"moves_{w.day(n)}.csv").write_text(
            "move_no,acc,amount,balance\n" + "".join(",".join(map(str, r)) + "\n" for r in rows))
    from pipeline_agent import business as B
    (w.root / "business").mkdir()
    (w.root / "business" / "rules.yaml").write_text(yaml.safe_dump({"version": 1, "rules": [B.check_shape(RULE)] if rule else []}))
    iid = "inc_moves0001"
    Store(w.db).insert_incident(
        pipeline_id="moves", source_id="moves", check_id="value_range:balance", period=w.day(3), severity="warn",
        check_family="value_range", files=[f"moves/moves_{w.day(3)}.csv"], incident_id_=iid, detected_at="2027-04-01T00:00:00",
        observed={"row_rule": {"rule": "out_of_range", "column": "balance", "min": -150}})
    return w, iid


def set_aside(settings, case):
    edit(case.staging / "contracts" / "moves.yaml", lambda c: c.update(quarantine=[
        {"id": "low", "source": "moves", "rule": "out_of_range", "column": "balance", "min": -150, "max_fraction": 0.6}]))
    return done(case, "CONTAIN_PENDING")


def test_the_case_holds_the_rows_that_explain_a_running_figure(tmp_path, monkeypatch):
    from pipeline_agent.healing import context as CX
    w, iid = moves(tmp_path, monkeypatch, rule=False)
    monkeypatch.setattr(CX, "_links", lambda *a: ["acc"])
    seen = {}

    def agent(settings, case):
        seen["rows"] = json.loads((case.staging / "case" / "earlier_rows.json").read_text())
        seen["files"] = sorted(p.name for p in (case.staging / "case" / "earlier_files").rglob("*.csv"))
        return done(case, "ESCALATE")
    _, verdict = run_heal(w.settings, iid, agent_fn=agent)
    assert verdict == "ESCALATED"
    [flagged] = seen["rows"]
    before = flagged["earlier"]["acc"][0]
    assert float(before["balance"]) - float(flagged["row"]["amount"]) == pytest.approx(float(flagged["row"]["balance"]))
    assert seen["files"] == [f"moves_{w.day(1)}.csv", f"moves_{w.day(2)}.csv"]


def test_a_row_a_business_rule_reports_needs_no_agent_and_no_removal(tmp_path, monkeypatch):
    w, iid = moves(tmp_path, monkeypatch)
    from pipeline_agent import workspace as W
    if not (w.root / "workspace.yaml").exists():
        W.init(w.root, w.data, name="moves", git=False)
    w.settings.workspace_root = w.root
    asked = []
    _, verdict = run_heal(w.settings, iid, agent_fn=lambda s, c: asked.append(1) or set_aside(s, c))
    assert verdict == "BUSINESS_EVENT" and not asked
    # with an instruction the agent runs, and what it may not do is still refused
    Store(w.db).set_meta("owned:" + iid, json.dumps({"instruction": "set it aside", "occurrence": 1, "by": "x", "at": "2027-04-01"}))
    case, verdict = run_heal(w.settings, iid, agent_fn=set_aside)
    assert verdict == "FAILED_VALIDATION" and "Below zero" in said(case)


# ------------------------------------------------------------------ C5
def test_a_number_is_the_same_number_however_it_is_written():
    assert T._text("13.0") == T._text(13) == T._text(13.0) == "13"
    assert T._text("2.50") == T._text(2.5) and T._text("-0.0") == T._text(0)
    assert T._text("007") == "007" and T._text("1.2.3") == "1.2.3" and T._text("12a") == "12a"


def test_ignoring_a_column_for_one_table_leaves_loading_it_for_another_possible(tmp_path):
    from pipeline_agent.contracts.schema import validate_contract
    w = World(tmp_path)
    edit(w.root / "contracts" / "lands.yaml", lambda c: c.update(ignored_columns={"counts": ["Share"]}))
    edit(SH.path(w.root / "contracts"), lambda d: (d["sources"][0]["expected_schema"].update(Share="float64"),
                                                   d["sources"][0].update(optional_columns=["Share"])))
    assert not [x for x in validate_contract(SH.load(w.root / "contracts" / "lands.yaml")) if "ignored" in x]


# ------------------------------------------------------------------ C6
def test_what_was_escalated_can_be_sent_back_with_a_persons_words(tmp_path):
    w = World(tmp_path)
    store = Store(w.db)
    iid = w.finding("value_range:Head Count", 3, family="value_range")
    store.transition(iid, S.ESCALATED, "the healing agent escalated: a human must decide", needs_human=1)
    life = LC.Lifecycle(store, w.root / "contracts")
    assert LC.person_can(store.incident(iid), None)["send_back"] is None
    assert life.treat_differently(iid, "keep the value")["heal_jobs"]
    held = {**store.incident(iid), "status": S.ESCALATED, "reason": LC.HELD_REASON}
    assert not LC.can_send_back(held, None)


def test_a_report_that_names_no_file_can_be_worked_on(tmp_path):
    from pipeline_agent.healing.case import assemble_case
    w = World(tmp_path)
    store = Store(w.db)
    iid = store.insert_incident(pipeline_id="lands", source_id="counts", check_id="person.report", period="2027-04-20",
                                severity="warn", check_family="person", files=[], observed={"report": "the totals look low"},
                                detected_at="2027-04-01T00:00:00")
    case = assemble_case(w.settings, iid)
    assert (case.staging / "case" / "incident.json").is_file()


# ------------------------------------------------------------------ one finding for all tables (D3)
def test_one_file_with_one_problem_is_one_finding_and_one_run_and_holds_every_table(tmp_path):
    w = World(tmp_path)
    store = Store(w.db)
    life = LC.Lifecycle(store, w.root / "contracts")
    store.query("SELECT 1")
    rel = f"counts/counts_{w.day(3)}.csv"
    unit = {"source_id": "counts", "period": w.day(3), "signature": "s", "cause": "data", "evidence": {rel: "e1"}}
    with store.tx() as con:                                      # the source was looked at before: nothing is backlog
        con.execute("INSERT INTO units VALUES ('counts','2027-01-01','x','{}','2027-01-01')")
    f = {"source_id": "counts", "severity": "critical", "files": [rel], "observed": {}, "expected": {}}
    out = life.apply_pass({"units": [{**unit, "findings": [{**f, "check_id": "value_range:Head Count", "family": "value_range"}]}],
                           "partial": True})
    incs = store.incidents("status<>?", (S.RESOLVED,))
    assert len(incs) == 1 and len(out.heal_jobs) == 1
    assert json.loads(incs[0]["observed_json"])["tables"] == ["lands", "places"]
    life.apply_pass({"units": [{**unit, "period": w.day(4), "findings": [
        {**f, "check_id": "freshness.missing_file", "family": "freshness"}]}], "partial": True})
    assert sorted(life.held()) == ["lands", "places"]
