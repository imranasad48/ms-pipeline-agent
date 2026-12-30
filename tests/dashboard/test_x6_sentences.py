"""Brief X6, stage 3: every sentence of the everyday pages and the emails is true, and the agent's
diagnosis reaches the person (faults 14-18, 21, 22, 28, 30, 33, 35, 40, 42)."""
from __future__ import annotations

import datetime as dt
import json
import types

import pytest

from pipeline_agent import plain as P
from pipeline_agent.dashboard.ui import change as C
from pipeline_agent.dashboard.ui import home as H
from pipeline_agent.dashboard.ui import model as M
from pipeline_agent.dashboard.ui import words as W
from pipeline_agent.healing import diagnosis as D
from pipeline_agent.runtime import storage as ST
from pipeline_agent.runtime.storage import workspace as SW

PROPOSAL = """# Proposal p-1

## Check definitions changed by this proposal

none

## Diagnosis

# inc_1: deliveries

## Root cause
The logistics partner renamed one column in **one** hourly file: `vehicleId` instead of `vehicle_id`.

## Evidence
- the load failed

## Proposed change

```diff
--- a
+++ b
```

## Validation (deterministic, same case data, before vs after)

| check | before |

## Decision

waits
"""


def test_the_whole_diagnosis_is_read_although_it_has_headings_of_its_own(tmp_path):
    from pipeline_agent.dashboard.data import load_proposal_detail
    d = tmp_path / "p-1"
    d.mkdir()
    (d / "proposal.md").write_text(PROPOSAL)
    assert D.short(d) == "The logistics partner renamed one column in one hourly file: vehicleId instead of vehicle_id."
    got = load_proposal_detail(tmp_path / "index.json", "p-1")
    assert "## Evidence" in got["diagnosis"] and "Proposed change" not in got["diagnosis"]
    assert got["diff"].startswith("--- a") and got["validation"].startswith("| check")
    (d / "decision.json").write_text(json.dumps({"root_cause": "Sensor IOT-Z003 is faulty: have it inspected."}))
    assert D.short(d) == "Sensor IOT-Z003 is faulty: have it inspected."


def _inc(check, observed=None, **more):
    return {"incident_id": "inc_1", "check_id": check, "source_id": "orders", "period": "2026-08-14", "status": "open",
            "observed_json": json.dumps(observed or {}), "pipeline_id": "sales", "occurrence": 1, **more}


def test_a_cut_off_file_is_told_as_it_is():
    whole = _inc("freshness.truncated_file", {"per_file": {"a.json": {"detail": "declared record count 4 != 2 records"}}})
    assert P.seen(whole) == "The file for this period says it holds 4 records, and it holds 2."
    cut = _inc("freshness.truncated_file", {"per_file": {"a.csv": {"detail": "last record cut mid-row"}}})
    assert P.seen(cut) == "The file for this period ends in the middle of a record."


def test_a_load_of_all_the_files_that_failed_says_why_and_a_column_with_no_value_is_said(tmp_path):
    d = tmp_path / "p-1"
    d.mkdir()
    (d / "proposal.md").write_text(PROPOSAL.replace("## Decision", "## In the test area\n\n- That full test load did not pass "
                                   "(the check one_row_per_customer failed). Approving runs the same load again and refuses "
                                   "the change while it fails.\n\n## Decision"))
    rec = C.records(types.SimpleNamespace(proposals=tmp_path / "index.json"), None, "p-1")
    said = " ".join(C.tested({"before": {"validate:a": "pass"}, "after": {"validate:a": "pass"}}, rec["trial"], str, {}, rec["full_load_failed"]))
    assert "did not succeed in the test area: the check one_row_per_customer failed. Approving tries" in said
    lines = C.compared({"test_rows": 5, "live_rows": 5, "columns_added": ["tier"], "columns_empty": ["tier"], "same": 5}, "Customers")
    assert any("tier would be empty in every row" in x for x in lines)


def test_the_comparison_knows_a_new_column_that_holds_no_value():
    class S:
        def __init__(self, cols, rows): self.got = (cols, rows)
        def rows(self, _): return self.got
        def each(self, _, fn): return fn(*self.got)
    out = SW.compare(S(["id", "tier", "kind"], [(1, None, "a"), (2, None, None)]), S(["id"], [(1,), (2,)]), "t")
    assert out["columns_added"] == ["tier", "kind"] and out["columns_empty"] == ["tier"]


def _world(needs, opened=(), **more):
    w = M.World.__new__(M.World)
    w.needs, w.open, w.pipelines, w.by_pid = needs, list(opened), [], {}
    w.names = __import__("pipeline_agent.names", fromlist=["Names"]).Names({})
    for k, v in more.items():
        setattr(w, k, v)
    return w


def _need(iid, check, pid, title, period="2026-08-14", source="orders"):
    return {"key": f"incident:{iid}", "kind": "stuck", "title": title, "text": "t", "at": "2026-08-14T10:00:00", "source_id": source,
            "pipeline_id": pid, "incident": {**_inc(check), "incident_id": iid, "pipeline_id": pid, "period": period, "source_id": source},
            "proposal": None, "choices": [], "hold": None}


def test_one_bad_file_is_one_card_with_its_parts_and_no_two_parts_read_the_same():
    needs = [_need("a", "schema.new_column:x", "sales", "A new column appeared in Orders"),
             _need("b", "schema.new_column:x", "customers", "A new column appeared in Orders"),
             _need("c", "freshness.empty_file", "sales", "A file is empty: Orders"),
             _need("d", "freshness.empty_file", "sales", "A file is empty: Orders", period="2026-08-15"),
             _need("e", "person.report", "sales", "A problem was reported in Orders")]
    w = _world(needs)
    cards = w._cards()
    assert [len(c["parts"]) for c in cards] == [3, 1, 1]
    assert cards[0]["title"] == "Orders, 14 August 2026: one file, 3 things to decide"
    assert [n["title"] for n in cards[0]["parts"][:2]] == ["A new column appeared in Orders (for the table Sales)",
                                                          "A new column appeared in Orders (for the table Customers)"]
    page = H.card_row(cards[0], "/")
    assert page.count('data-need="') == 3 and page.count("data-card=") == 1


def test_what_was_only_pressed_is_not_quoted_as_typed_and_a_rejected_change_is_not_being_worked_on():
    w = _world([])
    inc = _inc("schema.new_column:tier", status="open", needs_human=1)
    n = w._sent_back_need(inc, {"instruction": "Load the new column `tier`: declare it in the contract", "pressed": "Load it (the new column tier)"})
    assert "You chose “Load it (the new column tier)”." in n["text"] and "contract" not in n["text"] + n["instruction"]
    assert "is working on it" not in n["title"] and "nothing is being worked on" in n["text"]
    assert [a for a, _ in n["choices"]] == ["resolve", "treat"]
    n = w._sent_back_need({**inc, "status": "healing", "needs_human": 0}, {"instruction": "Keep every row."})
    assert "working on it" in n["title"] and "You asked: “Keep every row.”" in n["text"]


def test_quality_never_says_every_check_passed_when_the_newest_data_was_not_checked():
    t = {"name": "Sales", "pipeline_id": "sales", "state": W.FRESH, "run": {"status": "succeeded", "checks": [{"check_type": "unique", "passed": True}]}}
    good = _world([], tables=[t], sto={})
    assert good.quality_of()["line"] == "Every check passed at the last load" and good.quality_of()["state"] == W.GOOD
    seen = _world([], [_inc("schema.renamed:a->b", backlog=0)], tables=[t], sto={})
    assert seen.quality_of()["line"] == "1 problem found in the newest data" and seen.quality_of()["state"] == W.LOOK
    failed = _world([], [_inc("run_health.airflow_run_failed", backlog=0)], tables=[t], sto={})
    assert failed.quality_of()["line"] == "The newest load of 1 table did not finish its checks"


def test_the_words_of_a_decision_are_shown_as_words_not_as_tags():
    n = _need("a", "schema.new_column:loyalty_tier", "sales", "x")
    n["choices"] = [("load_column", "column"), ("ignore_column", "column")]
    page = H.need_actions(n, "/")
    assert page.count("<b>loyalty_tier</b>") == 2 and "&lt;b&gt;" not in page


def test_a_preview_goes_through_the_whole_table(tmp_path):
    import sqlite3

    from pipeline_agent.runtime.storage.local import LocalStorage
    assert ST.steps(100, 5) == [0, 20, 40, 60, 80] and ST.steps(3, 20) == [0, 1, 2] and ST.steps(0, 20) == []
    db = tmp_path / "w.db"
    con = sqlite3.connect(db)
    con.execute("CREATE TABLE sales (customer TEXT, n INTEGER)")
    con.executemany("INSERT INTO sales VALUES (?,?)", [(f"C{i // 50}", i) for i in range(200)])
    con.commit()
    con.close()
    cols, rows = LocalStorage(db).spread("sales", 20)
    assert cols == ["customer", "n"] and len(rows) == 20 and {r[0] for r in rows} == {"C0", "C1", "C2", "C3"}


@pytest.mark.parametrize("period,said", [("2026-08-14", "14 August 2026"), ("2026-08-14T11", "14 August 2026, 11:00"),
                                         ("2026-W45", "2026-W45"), ("", "")])
def test_a_period_is_said_as_a_person_writes_it(period, said):
    assert W.period_word(period) == said


def test_runs_held_back_on_purpose_are_not_called_not_succeeded():
    import inspect

    from pipeline_agent.dashboard.ui import engineer
    src = inspect.getsource(engineer.overview)
    assert "held back on purpose" in src and "} not\"" not in src


def test_a_finding_about_how_a_table_is_built_is_named_by_the_table():
    from pipeline_agent import names as N
    from pipeline_agent.dashboard.ui import words as W
    assert W.name("pipeline.stock_by_batch") == "Stock by batch"
    n = N.Names()
    assert W.name("pipeline.stock_by_batch", n.name("source", "pipeline.stock_by_batch")) == "Stock by batch"


def test_a_trial_that_loads_neither_way_says_so_once_and_why():
    said = C.tested({"excused": ["validate:a"], "before": {}, "after": {}}, (None, None), str, {}, False)[0]
    assert "neither the pipeline as it is nor the one with the fix" in said and "need the rest of the files" in said
    assert "with the fix it loaded 5 rows" in C.tested(None, (None, 5), str, {}, False)[0]


def test_the_number_of_checks_is_the_same_on_every_part_of_a_pipelines_page():
    """Brief X6 fault 42: "validation checks 11" above "checks 17 recorded" (the build adds its own for raw and cleaned)."""
    from pipeline_agent.dashboard import pages as PG
    run = {"checks": [{"check_id": x} for x in ("raw.a.lines_parsed", "cleaned.a.types_hold", "key_unique", "rows")]}
    assert PG.checks_said(2, run) == "2 on the ready table and 2 on raw and cleaned: 4 at a load"
    assert PG.checks_said(5, {"checks": [{"check_id": "key_unique"}]}) == "5" and PG.checks_said(5, None) == "5"
