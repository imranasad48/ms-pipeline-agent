"""What the setup says after a correction is what really happened (brief X6, stage 1, items 1 and 2;
report faults S4, S5, S6): changed, with before and after; or declined, with the reason and the rows."""
from __future__ import annotations

import json

import pytest

from pipeline_agent.setup import build as SB
from pipeline_agent.setup import figures as FG
from pipeline_agent.setup import identity as ID
from tests.setup.rig import DOCKS, RIDES, Fresh
from tests.setup.test_setup_conversation import plain


@pytest.fixture
def s(tmp_path):
    f = Fresh(tmp_path)
    f.explained()
    yield f
    f.stop()


def last(s) -> str:
    return [m["text"] for m in s.doc()["messages"] if m["who"] == "system"][-1]


def script(s, **more):
    s.script.write_text(json.dumps({**json.loads(s.script.read_text()), **more}))


# ------------------------------------------------------------------ item 1: no fixed success sentence
def test_a_correction_that_changed_something_says_what_it_was_and_what_it_is(s):
    page = plain(s.post("/setup/correct", key=RIDES, text="Call it Trip book"))
    assert last(s) == "Changed Trip book: its name."                              # its before and after: in its panel, once (X7)
    assert "What changed" in page and "Its name: Trip book (was Ride ledger)" in page and "Undo" in page
    s.post("/setup/undo", key=RIDES)
    assert s.doc()["sources"][RIDES]["understanding"]["name"] == "Ride ledger"


def test_a_declined_correction_never_reads_as_a_success(s):
    """The report's S6: the agent declined; its reason held a figure the profile does not hold."""
    script(s, declines="I did not change it: 7777 of the rows contradict you. The docks have no other name in the data.")
    page = plain(s.post("/setup/correct", key=DOCKS, text="These are called stands"))
    assert "Nothing was changed for" in last(s) and "The docks have no other name in the data." in last(s)
    assert "I changed it" not in page and "7777" not in last(s)


def test_a_refusal_whose_every_figure_is_wrong_is_still_shown_as_a_refusal(s):
    script(s, declines="I left it, because 7777 rows contradict you.")
    s.post("/setup/correct", key=DOCKS, text="These are called stands")
    assert "Nothing was changed" in last(s) and "whose figures I could not confirm" in last(s)


def test_a_correction_the_agent_could_not_work_through_changes_nothing_and_says_so(s):
    before = s.doc()["sources"][RIDES]["understanding"]
    s.agent("--break", "none")
    s.post("/setup/correct", key=RIDES, text="Call it Trip book")
    assert last(s).startswith("Nothing was changed") and s.doc()["sources"][RIDES]["understanding"] == before


def test_a_correction_of_one_source_leaves_the_others_as_they_were(s):
    before = s.doc()["sources"][DOCKS]["understanding"]
    s.post("/setup/correct", key=RIDES, text="Call it Trip book")
    assert s.doc()["sources"][DOCKS]["understanding"] == before


# ------------------------------------------------------------------ item 2: an identifier the data contradicts
def test_an_identifier_the_data_contradicts_is_asked_about_with_the_rows(s):
    page = plain(s.post("/setup/correct", key=RIDES, text="It is identified by bike_ref and dock_from."))
    u = s.doc()["sources"][RIDES]["understanding"]
    assert u["key"] == [] and u["asked"]["shared"] >= 2 and u["asked"]["examples"]
    first = u["asked"]["examples"][0]["rows"]
    assert len(first) >= 2 and first[0][0] in page and first[1][0] in page          # the rows themselves
    assert f"{u['asked']['shared']:,} rows share their" in last(s)
    want = SB.request_text({"id": "t", "name": "T", "meaning": "", "row": "", "sources": [RIDES], "columns": []}, s.doc())
    assert "Nothing identifies a row by itself" in want.replace("nothing identifies", "Nothing identifies") and "`ride_ref`" not in want
    s.post("/setup/repeats", key=RIDES, answer="report")
    want = SB.request_text({"id": "t", "name": "T", "meaning": "", "row": "", "sources": [RIDES], "columns": []}, s.doc())
    assert "should be identified by `bike_ref`, `dock_from`" in want and "keep every row" in want
    s.post("/setup/repeats", key=RIDES, answer="keep")
    want = SB.request_text({"id": "t", "name": "T", "meaning": "", "row": "", "sources": [RIDES], "columns": []}, s.doc())
    assert "are separate records" in want


def test_a_rejected_identifier_is_never_kept(s):
    s.post("/setup/correct", key=RIDES, text="ride_ref does not identify a ride.")
    assert s.doc()["sources"][RIDES]["understanding"]["key"] == []
    assert "Which columns identify a row" in last(s)


@pytest.mark.parametrize("flag", ["", "named", "rejected"])
def test_an_agent_that_returns_the_rejected_identifier_does_not_get_it_kept(s, flag):
    script(s, declines="I left it as it was.", identifier=flag)
    s.post("/setup/correct", key=RIDES, text="That number is wrong: it does not identify a row.")
    assert s.doc()["sources"][RIDES]["understanding"]["key"] == []


def test_an_identifier_that_holds_a_quantity_is_not_built_on_until_the_person_says_so():
    f = {"columns": [{"name": "Item Code", "type": "string"}, {"name": "On Hand", "type": "int64", "min": 0, "max": 90, "distinct": 60},
                     {"name": "line_no", "type": "int64", "min": 1, "max": 9, "distinct": 9}, {"name": "Weight", "type": "float64"},
                     {"name": "visit", "type": "int64", "min": 1, "max": 400, "distinct": 400}],
         "keys": [["Item Code", "On Hand"], ["Item Code", "line_no"]], "links": []}
    assert ID.quantities(["Item Code", "On Hand", "line_no", "Weight"], f) == ["On Hand", "Weight"]
    assert ID.first_key(f) == ["Item Code", "line_no"]
    assert not ID.is_quantity("visit", {**f, "keys": [["visit"]]})                     # a running number
    src = {"facts": f, "understanding": {"key": ["Item Code", "On Hand"]}}
    assert ID.settled(src)["key"] == [] and [d["kind"] for d in ID.doubts(src)] == ["quantity"]
    src["understanding"]["key_confirmed"] = True
    assert ID.settled(src)["key"] == ["Item Code", "On Hand"] and not ID.doubts(src)


def test_a_source_nothing_identifies_is_questioned_and_the_person_can_say_nothing_does(s):
    """Brief X6 stage 7: a stock count whose only identifier held a quantity came back with none and "Looks right"."""
    s.post("/setup/correct", key=RIDES, text="ride_ref does not identify a ride.")
    with s.flow.session.change() as d:
        u = d["sources"][RIDES]["understanding"]
        u["key"] = []
        for k in ("asked", "key_confirmed", "repeats"):
            u.pop(k, None)
    src = s.doc()["sources"][RIDES]
    assert [d["kind"] for d in ID.doubts(src)][:1] == ["none"]
    f = {**src, "facts": {**src["facts"], "keys": [["item", "on_hand"]], "columns": [
        {"name": "item", "type": "string"}, {"name": "on_hand", "type": "int64", "min": 0, "max": 9, "distinct": 9}]}}
    assert "on_hand is a measured quantity, so that may be a coincidence" in ID.doubts(f)[0]["text"]
    page = plain(s.get("/setup"))
    assert "Not settled yet" in page and "Check this" in page
    s.post("/setup/identifier", key=RIDES)
    src = s.doc()["sources"][RIDES]
    assert not [d for d in ID.doubts(src) if d["kind"] == "none"] and ID.settled(src)["key"] == []
    assert "Nothing: each row counts" in plain(s.get("/setup"))


# ------------------------------------------------------------------ S4: a figure equals what it counts
def known(**kw):
    src = {f"s{i}": {"id": f"list_{i}", "files": 1, "facts": {"rows_total": 50, "columns": [
        {"name": "opened_at", "examples": ["17:00"], "min": 3, "max": 17}]}, "understanding": {"name": f"List {chr(65 + i)}"}}
        for i in range(16)}
    return FG.Counts(src, corpus="opened 17:00, room WH-01-Z2 on 2026-08-26, and 17 again", **kw)


@pytest.mark.parametrize("said, shown", [
    ("I looked at all 17 sources: shops and stock.", "I looked at all 16 sources: shops and stock."),
    ("I read seventeen sources.", "I read 16 sources."),
    ("I read all 16 sources.", "I read all 16 sources."),
    ("There are 17 late deliveries.", ""),                       # 17 is in the data, but counts nothing of the kind
    ("Room WH-01-Z2 was read on 2026-08-26.", "Room WH-01-Z2 was read on 2026-08-26."),
    ("Room WH-01-Z9 was read.", ""),
    ("List C has 50 rows.", "List C has 50 rows."),
    ("List C has 51 rows. Check it.", "Check it."),
    ("One row is one visit.", "One row is one visit."),
    ("The highest opened at is 17.", "The highest opened at is 17."),
])
def test_a_figure_must_equal_the_thing_it_counts(said, shown):
    assert FG.checked(said, known())[0] == shown


def test_the_rows_that_contradict_an_identifier_are_counts_that_can_be_said():
    m = {"rows": 1214, "shared": 4, "groups": 2, "identical": 0, "examples": []}
    k = known(measured=[m])
    assert FG.checked("2 of the 1,214 rows repeat them.", k)[0] and FG.checked("2 pairs of rows share it.", k)[0]
    assert not FG.checked("3 of the 1,214 rows repeat them.", k)[0]
