"""Brief AC: a rule written on a page asks before it floods the list, as one proposed at setup does (stage 7), and the
words for a table are kept whatever signs a delivered column name has (stage 2)."""
from __future__ import annotations

import json

import pytest

from pipeline_agent import business as B
from pipeline_agent import names as N
from tests.dashboard.test_ui import get, visible
from tests.dashboard.test_ui import system as pages  # noqa: F401  (fixture)
from tests.test_names import contracts, decided  # noqa: F401  (fixture)

FORM = {"id": "long_ride", "name": "A long ride", "kind": "limit", "table": "rooms", "column": "warmth", "direction": "above",
        "value": "8", "per": "no", "message": "It is {worst}."}


def fill(db, n):
    import sqlite3
    con = sqlite3.connect(db)
    con.execute("CREATE TABLE IF NOT EXISTS rooms (no TEXT, warmth REAL)")
    con.execute("DELETE FROM rooms")
    con.executemany("INSERT INTO rooms VALUES (?,?)", [(str(i), 9.0) for i in range(n)])
    con.commit()
    con.close()


def test_a_rule_written_on_the_page_says_its_number_before_it_is_on(pages):  # noqa: F811
    from tests.lifecycle.test_business_rules import _post
    s = pages
    fill(s.ws.warehouse, 130)
    said = visible(_post(s, "/business/rule", **FORM))
    assert "not switched on yet" in said and "130 alerts" in said
    doc = B.load(s.ws.root)
    assert doc["rules"] == [] and [o["alerts"] for o in doc["offered"]] == [130]
    assert "is switched on" in visible(_post(s, "/business/take", id="long_ride"))
    assert [r["id"] for r in B.load(s.ws.root)["rules"]] == ["long_ride"]
    # a change of a rule that is on: it stays as it was until the person says yes
    said = visible(_post(s, "/business/rule", **{**FORM, "value": "5"}))
    doc = B.load(s.ws.root)
    assert "not switched on yet" in said and doc["rules"][0]["limit"] == {"value": 8} and len(doc["offered"]) == 1
    assert "is switched on" in visible(_post(s, "/business/take", id="long_ride"))
    doc = B.load(s.ws.root)
    assert [r["limit"] for r in doc["rules"]] == [{"value": 5}] and doc["offered"] == []


def test_a_rule_that_raises_few_is_on_at_once(pages):  # noqa: F811
    from tests.lifecycle.test_business_rules import _post
    s = pages
    fill(s.ws.warehouse, 3)
    assert "Saved rule" in visible(_post(s, "/business/rule", **FORM))
    assert [r["id"] for r in B.load(s.ws.root)["rules"]] == ["long_ride"]


@pytest.mark.parametrize("odd", ["No. #", "Size (cm)", "50% off", "größe", "3rd", "a\nb"])
def test_the_words_of_a_table_are_kept_whatever_signs_a_column_has(contracts, tmp_path, odd):  # noqa: F811
    import yaml

    from pipeline_agent.generation import job as J
    f = contracts / "p.yaml"
    doc = yaml.safe_load(f.read_text())
    doc["sources"][0]["expected_schema"][odd] = "string"
    f.write_text(yaml.safe_dump(doc))
    out = J.staging_dir(tmp_path / "job")
    out.mkdir(parents=True)
    (out / J.WORDS).write_text(json.dumps({"table": {"name": "Order totals", "columns": {"total": {"name": "Total"}}},
                                           "sources": {"orders": {"name": "Orders", "columns": {odd: {"name": "The odd one"}}}}}))
    said = J.save_words(tmp_path / "job", tmp_path, "order_totals", decided())
    kept = N.load(contracts).doc()
    assert "not saved" not in said and kept["tables"]["order_totals"]["columns"]["total"]["name"] == "Total"
    assert kept["sources"]["orders"]["columns"][odd]["name"] == "The odd one"


@pytest.mark.parametrize("rows", [[], [(7, {"no": "a7"})]])
def test_a_person_who_names_rows_is_told_how_they_are_counted(monkeypatch, tmp_path, rows):
    """Also when no row is offered to tick: a spreadsheet counts the line of names, this page does not."""
    from types import SimpleNamespace as NS

    from pipeline_agent.dashboard.ui import acts
    from pipeline_agent.healing import leave_out as LO
    monkeypatch.setattr(LO, "offer", lambda *a: {"file": "in/r.csv", "files": ["in/r.csv"], "of": 129, "rows": rows, "more": 0})
    w = NS(paths=NS(manifests=tmp_path, data_root=tmp_path, restricted=()))
    said = visible(acts._leave_out(w, {"incident_id": "inc_1"}, "/"))
    assert "129 rows" in said and "Row 1 is its first record" in said and "one number higher" in said
