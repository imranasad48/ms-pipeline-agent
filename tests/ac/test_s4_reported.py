"""What a person reports: the repair may change what the system believes about the source, a table that could not be
built is no objection to the change that makes it load, and a confirmed repair is told as one (brief AC, stages 4 and 5).
Invented data."""
from __future__ import annotations

import json
import time
from types import SimpleNamespace

import pytest

from pipeline_agent import state as S
from pipeline_agent.healing import case as CA
from pipeline_agent.healing import heal as HE
from tests.ac.test_s3_promises import LAST, Rig
from tests.dashboard.test_ui import get, visible     # noqa: F401
from tests.dashboard.test_ui import system as pages  # noqa: F401  (fixture)
from tests.lifecycle.test_new_column import CHECK, _helmet, system  # noqa: F401  (fixture)


def test_a_report_may_change_the_declaration_of_the_source():
    assert CA.may_change_shared([{"check_id": "person.report", "observed_json": "{}"}])
    assert not CA.may_change_shared([{"check_id": "volume.row_count", "observed_json": "{}"}])


def _full(**compare):
    return SimpleNamespace(result=lambda: SimpleNamespace(ok=True, compare=compare))


SAME = {"added": 14, "removed": 0, "changed": 0, "columns_added": [], "columns_removed": []}


@pytest.mark.parametrize("compare,claim,ok,said", [
    (SAME, None, True, "14 row(s) more, and every row it has stays"),
    ({**SAME, "changed": 3}, None, False, "3 row(s) of it would hold other values"),
    ({**SAME, "changed": 3}, {"columns_changed": ["price"]}, True, "every row it has stays"),
    ({**SAME, "removed": 2}, None, False, "2 row(s) of it would be gone"),
    ({**SAME, "columns_added": ["tint"]}, None, False, "tint"),
    ({**SAME, "columns_removed": ["tint"]}, None, False, "it loses the column(s) tint"),
    ({}, None, True, "nothing to hold the change against")])
def test_a_table_that_cannot_be_built_as_it_is_is_held_against_the_one_in_use(compare, claim, ok, said):
    got = HE.beside_the_one_in_use(_full(**compare), "shelves", claim)
    assert got["ok"] is ok and said in got["why"]


def test_a_confirmed_repair_of_a_report_asks_whether_it_is_right_now(pages):  # noqa: F811
    s = pages
    i = s.store.insert_incident(pipeline_id="trips", source_id="rides", check_id="person.report", period="2027-04-10", severity="warn",
                                check_family="person", status=S.VERIFYING, observed={"note": "the prices are wrong"})
    s.store.transition(i, S.OPEN, "fix verified: the run succeeded; reported by a person: only a person closes it", needs_human=1)
    home = visible(get(s, "/")[1])
    assert "was repaired: is it right now?" in home and "every check passes" in home
    s.store.set_meta(f"owned:{i}", json.dumps({"why": "instruction", "occurrence": 1, "instruction": "Take the other price."}))
    home = visible(get(s, "/")[1])
    assert "is in place: is it right now?" in home and "rejected" not in home


def test_one_explanation_of_a_case_is_said_once(pages):  # noqa: F811
    from pipeline_agent import cases as CS
    s = pages
    ids = [s.store.insert_incident(pipeline_id="trips", source_id="rides", check_id=f"nulls.spike:{c}", period="2027-04-10", severity="warn",
                                   files=["rides/rides_2027-04-10.csv"], status=S.OPEN, observed={"rows": 3}) for c in ("fare_eur", "minutes", "dock_to")]
    CS.place(s.store, [s.store.incident(i) for i in ids])
    d = s.ws.proposals / "p-77"
    d.mkdir(parents=True)
    (d / "decision.json").write_text(json.dumps({"decision": "ESCALATE", "root_cause": "The till printed forty blank lines."}))
    for i in ids:
        s.store.transition(i, S.ESCALATED, "a human must decide", needs_human=1, proposal_id="p-77")
    home = visible(get(s, "/")[1])
    assert home.count("The till printed forty blank lines") == 1


def test_ignoring_a_column_is_not_refused_for_what_stops_the_table_anyway(system, monkeypatch):  # noqa: F811
    s = system
    inc = _helmet(s)
    from pipeline_agent.generation import validate as V
    seen = []

    def validate(st, pid, *a, **k):
        text = (st / "contracts" / f"{pid}.yaml").read_text()
        rep = V.Report(pid)
        rep.errors = ["run: 1 of 9 checks failed: totals"] + (["contract: worse"] if seen and seen[0] == "worse" and "helmet" in text else [])
        return rep
    monkeypatch.setattr(V, "validate_staged", validate)
    ask = {"action": "ignore_column", "incident_id": inc["incident_id"]}
    seen.append("worse")
    with pytest.raises(Exception, match="could not be recorded as ignored"):
        s.client.post("/internal/incidents/action", ask)
    seen[0] = "same"
    time.sleep(1.1)                                       # a record is named by its second
    assert s.client.post("/internal/incidents/action", ask)["status"] == "resolved"
    assert s.inc(CHECK)["status"] == S.RESOLVED


def test_a_column_that_was_there_from_the_first_file_on_is_no_new_one(tmp_path):
    r = Rig(tmp_path)
    r.history(lambda i, rows: [{**x, "till": "3"} for x in rows])
    r.put(LAST, [{**x, "till": "3", "tint": "red"} for x in r.rows(LAST)])
    got = r.found(LAST)
    assert "schema.new_column:till" not in got and "schema.new_column:tint" in got


def test_a_column_that_came_later_is_a_new_one(tmp_path):
    r = Rig(tmp_path)
    r.history(lambda i, rows: [{**x, "till": "3"} for x in rows] if i else rows)
    r.put(LAST, [{**x, "till": "3"} for x in r.rows(LAST)])
    assert "schema.new_column:till" in r.found(LAST)
