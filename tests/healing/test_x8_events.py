"""Brief X8, C4: a row a business rule reports is one event, also when the rule is about another table of the
source and when other findings about the same file go on to an agent."""
from __future__ import annotations

import json

import yaml

from pipeline_agent import state as S
from pipeline_agent import workspace as W
from pipeline_agent.contracts import shared as SH
from pipeline_agent.contracts.schema import validate_contract
from pipeline_agent.dbt.project import pipeline_file_text
from pipeline_agent.healing.heal import run_heal
from pipeline_agent.runtime.dag import dag_file_text
from pipeline_agent.state import Store
from tests.healing.test_x8_repair import RULE, moves
from tests.healing.x8_world import done, edit, said


def two_tables(tmp_path, monkeypatch):
    """`moves` (the finding's own) and `ledger`, which the business rule is about and which reads one source more.
    The same file is also flagged for its missing notes."""
    from pipeline_agent import business as B
    w, low = moves(tmp_path, monkeypatch)
    for n in range(4):                                                     # a note on every row but the withdrawal
        p = w.data / "moves" / f"moves_{w.day(n)}.csv"
        head, *rows = p.read_text().splitlines()
        p.write_text("\n".join([head + ",note", *(r + ("," if r.startswith("m5,") else ",ok") for r in rows)]) + "\n")
    c = w.root / "contracts"
    raw = yaml.safe_load((c / "moves.yaml").read_text())
    src = next(s for s in raw["sources"] if s["id"] == "moves")
    src["expected_schema"]["note"] = "string"
    edit(SH.path(c), lambda d: d["sources"].append(src))
    accounts = {"id": "accounts", "format": "csv", "path_pattern": "${DATA_ROOT}/accounts.csv", "delivery": "incremental",
                "schedule": {"cadence": "static", "period": "none"}, "expected_schema": {"acc": "string"}, "unique": [["acc"]]}
    (c / "moves.yaml").write_text(yaml.safe_dump({**raw, "sources": [{"shared": "moves"}]}, sort_keys=False))
    (c / "ledger.yaml").write_text(yaml.safe_dump({**raw, "pipeline_id": "ledger", "sources": [{"shared": "moves"}, accounts],
                                                   "destination": {**raw["destination"], "table": "ledger"}}, sort_keys=False))
    assert validate_contract(SH.load(c / "ledger.yaml")) == [] == validate_contract(SH.load(c / "moves.yaml"))
    (w.root / "pipelines" / "moves" / "models" / "moves.sql").write_text(
        "select move_no, acc as account, _period as day, amount, balance as balance_after, note from {{ ref('cleaned_moves') }}\n")
    m = w.root / "pipelines" / "ledger" / "models"
    m.mkdir(parents=True)
    (m / "ledger.sql").write_text("select m.move_no, m.acc as account, m._period as day, m.amount, m.balance as balance_after "
                                  "from {{ ref('cleaned_moves') }} m join {{ ref('cleaned_accounts') }} a on a.acc = m.acc\n")
    (m.parent / "pipeline.py").write_text(pipeline_file_text("ledger"))
    (w.root / "pipelines" / "ledger_dag.py").write_text(dag_file_text("ledger"))
    if not (w.root / "workspace.yaml").exists():
        W.init(w.root, w.data, name="moves", git=False)
    (w.root / "business" / "rules.yaml").write_text(yaml.safe_dump({"version": 1, "rules": [B.check_shape({**RULE, "table": "ledger"})]}))
    w.settings.workspace_root = w.root
    empty = "inc_notes0001"
    Store(w.db).insert_incident(
        pipeline_id="moves", source_id="moves", check_id="nulls.spike:note", period=w.day(3), severity="warn", check_family="nulls",
        files=[f"moves/moves_{w.day(3)}.csv"], incident_id_=empty, detected_at="2027-04-01T00:00:00",
        observed={"row_rule": {"rule": "null", "column": "note"}})
    return w, low, empty


def test_an_event_is_recorded_by_itself_and_the_other_finding_goes_on(tmp_path, monkeypatch):
    w, low, empty = two_tables(tmp_path, monkeypatch)
    seen = []

    def agent(settings, case):
        seen.append([t["incident_id"] for t in case.targets])
        # setting the rows without a note aside would take the reported withdrawal with them
        edit(case.staging / "contracts" / "moves.yaml", lambda c: c.update(quarantine=[
            {"id": "blank", "source": "moves", "rule": "null", "column": "note", "max_fraction": 0.6}]))
        return done(case, "CONTAIN_PENDING")
    case, verdict = run_heal(w.settings, [empty, low], agent_fn=agent)
    assert seen == [[empty]], seen                                        # one agent run, about the notes only
    assert verdict == "FAILED_VALIDATION" and "Below zero" in said(case)
    from pipeline_agent.healing.heal import recorded_events
    incs = [Store(w.db).incident(i) for i in (empty, low)]
    assert recorded_events(w.settings, incs, "2020") == {low}
    assert recorded_events(w.settings, incs, "2999") == set()              # what an earlier heal recorded is not this one's


def test_the_event_ends_as_one_and_the_rest_with_the_heals_own_verdict(tmp_path, monkeypatch):
    from pipeline_agent import lifecycle as LC
    w, low, empty = two_tables(tmp_path, monkeypatch)
    store = Store(w.db)
    life = LC.Lifecycle(store, w.root / "contracts")
    for i in (low, empty):
        store.transition(i, S.HEAL_QUEUED, "queued")
    jid = store.enqueue("heal", {"incident_ids": [empty, low], "group_id": "g", "occurrence": 1, "pipeline_id": "moves"})
    jid = jid if isinstance(jid, str) else store.jobs(kind="heal")[0]["job_id"]
    life.heal_finished(store.job(jid), "p-1", "ESCALATED", events={low})
    assert (store.incident(low)["status"], store.incident(low)["resolution"]) == (S.RESOLVED, S.RECORDED)
    assert "business rules" in store.incident(low)["reason"] and store.incident(empty)["status"] == S.ESCALATED
