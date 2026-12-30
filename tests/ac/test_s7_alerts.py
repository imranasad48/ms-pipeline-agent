"""Brief AC, stage 7: what a proposed alert would raise is known before it is switched on, and a ceiling on a list is
never told as a count."""
from __future__ import annotations

import datetime as dt
import sqlite3

import pytest

from pipeline_agent import business as B
from pipeline_agent.setup import howmany as HM
from tests.dashboard.test_ui import get, visible
from tests.dashboard.test_ui import system as pages  # noqa: F401  (fixture)

BY = {"decided_by": "Noor", "decided_via": "test", "decided_at": "2027-02-01T10:00:00"}
RULE = {"id": "too_warm", "name": "Too warm", "kind": "limit", "table": "rooms", "column": "warmth", "direction": "above",
        "limit": {"value": 8}, "per": ["no"], "message": "It is {worst}."}


@pytest.fixture
def files(tmp_path):
    (tmp_path / "in").mkdir()
    for d in range(1, 11):
        rows = "".join(f"{d}-{i},{9.5 if i < d else 4},{'x' if i % 2 else 'y'}\n" for i in range(50))
        (tmp_path / "in" / f"r_2027-01-{d:02d}.csv").write_text("no,temp,kind\n" + rows)
    cols = [{"name": "no", "type": "string"}, {"name": "temp", "type": "float64"}, {"name": "kind", "type": "string"}]
    return tmp_path, {"in/r": {"format": "csv", "facts": {"pattern": "${DATA_ROOT}/in/r_{YYYY}-{MM}-{DD}.csv", "columns": cols, "reader": {}}}}


def table(**frm):
    return {"id": "rooms", "columns": [{"id": c, "name": c, "from": {"source": "in/r", "column": s} if s else None} for c, s in frm.items()]}


def test_a_proposed_alert_says_how_many_it_would_raise_on_the_files_that_are_there(files):
    root, sources = files
    plan = {"tables": [table(no="no", warmth="temp")], "alerts": [{"rule": B.check_shape(RULE)}]}
    HM.add(plan, sources, root)
    w = plan["alerts"][0]["would"]
    assert (w["alerts"], w["rows"], w["of"], w["files"], w["all_files"]) == (55, 55, 500, 10, 10)
    assert "55 alerts" in HM.in_words(w) and "500 rows" in HM.in_words(w)


def test_a_history_too_long_to_read_is_said_to_be_read_in_part(files, monkeypatch):
    root, sources = files
    monkeypatch.setattr(HM, "limits", lambda: {"ask_beyond": 100, "count_rows": 120})
    plan = {"tables": [table(no="no", warmth="temp")], "alerts": [{"rule": B.check_shape(RULE)}]}
    HM.add(plan, sources, root)
    w = plan["alerts"][0]["would"]
    assert w["files"] == 3 and w["rows"] == 10 + 9 + 8 and "the newest 3 of the 10 files" in HM.in_words(w)


def test_what_is_worked_out_first_is_said_to_be_counted_later(files):
    root, sources = files
    plan = {"tables": [table(no="no", warmth=None)], "alerts": [{"rule": B.check_shape(RULE)}]}
    HM.add(plan, sources, root)
    assert "would" not in plan["alerts"][0] and "before I switch it on" in HM.in_words(plan["alerts"][0].get("would"))


def loaded(path, n):
    con = sqlite3.connect(path)
    con.execute("CREATE TABLE rooms (no TEXT, warmth REAL)")
    con.executemany("INSERT INTO rooms VALUES (?,?)", [(str(i), 9.0) for i in range(n)])
    con.commit()
    con.close()


def test_a_count_is_of_all_of_them_also_when_not_every_one_is_listed(tmp_path, monkeypatch):
    monkeypatch.setattr(B, "MAX_ALERTS_PER_RULE", 40)
    loaded(tmp_path / "w.db", 130)
    got = B.validate(RULE, tmp_path / "w.db", dt.datetime(2027, 2, 1))
    assert (got["groups"], got["rows"], got["listed"]) == (130, 130, 40)


def a_workspace(tmp_path):
    from types import SimpleNamespace as NS
    from pipeline_agent import workspace as W
    (tmp_path / "data").mkdir()
    W.init(tmp_path / "ws", tmp_path / "data", git=False)
    return NS(root=tmp_path / "ws", contracts=tmp_path / "ws" / "contracts", warehouse=tmp_path / "w.db", alerts={})


def test_a_flood_nobody_could_know_of_is_offered_and_not_switched_on(tmp_path):
    from pipeline_agent.setup import decisions as D
    loaded(tmp_path / "w.db", 130)
    ws = a_workspace(tmp_path)
    d = {**D.defaults(), "alerts": {"too_warm": True}}
    said = [x for x in D.apply(ws, d, BY, {}, {}, [{"rule": B.check_shape(RULE)}], {"rooms"}, as_of=dt.datetime(2027, 2, 1)) if x["card"] == "alerts"]
    doc = B.load(ws.root)
    assert doc["rules"] == [] and doc["offered"][0]["alerts"] == 130
    assert "130 alerts" in said[0]["said"] and "not switched on yet" in said[0]["said"]
    B.add_rule(ws.root, doc["offered"][0]["rule"], tmp_path / "w.db", dt.datetime(2027, 2, 1), BY)      # "Switch it on"
    doc = B.load(ws.root)
    assert [r["id"] for r in doc["rules"]] == ["too_warm"] and doc["offered"] == []


def test_an_offered_rule_can_be_left_out(tmp_path):
    B.offer(tmp_path, B.check_shape(RULE), {"groups": 500, "rows": 700}, BY)
    B.leave(tmp_path, "too_warm", BY)
    assert B.load(tmp_path)["offered"] == [] and "left out" in B.history(tmp_path)[0]["change"]


def test_a_flood_that_was_shown_before_it_was_ticked_is_switched_on(tmp_path):
    from pipeline_agent.setup import decisions as D
    loaded(tmp_path / "w.db", 130)
    ws = a_workspace(tmp_path)
    d = {**D.defaults(), "alerts": {"too_warm": True}}
    D.apply(ws, d, BY, {}, {}, [{"rule": B.check_shape(RULE), "would": {"alerts": 130}}], {"rooms"}, as_of=dt.datetime(2027, 2, 1))
    assert [r["id"] for r in B.load(ws.root)["rules"]] == ["too_warm"]


def test_home_asks_about_the_rules_that_wait_for_an_answer(pages):  # noqa: F811
    s = pages
    assert "wait for your yes or no" not in visible(get(s, "/")[1])
    for i, n in (("too_warm", 1300), ("too_cold", 700)):
        B.offer(s.ws.root, B.check_shape({**RULE, "id": i, "name": i.replace("_", " ").title()}), {"groups": n, "rows": n}, BY)
    text = get(s, "/")[1]
    home = visible(text)
    assert "2 alert rules wait for your yes or no" in home and "“Too Warm” 1,300; “Too Cold” 700" in home and "1 low priority" in home
    assert 'href="/rules?tab=business"' in text and "Switch it on" in visible(get(s, "/rules?tab=business")[1])
    B.leave(s.ws.root, "too_warm", BY)
    B.leave(s.ws.root, "too_cold", BY)
    assert "wait for your yes or no" not in visible(get(s, "/")[1])
