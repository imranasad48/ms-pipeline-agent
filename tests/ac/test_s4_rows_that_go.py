"""A person reports that a table groups its rows wrongly: the right table has fewer rows, and a change that says so, with
its reason, can be proven. Said for anything else, it counts for nothing (brief AC, stage 4)."""
from __future__ import annotations

import pytest

from pipeline_agent.healing import claims as CL

COLS = ["shop", "week", "sold"]
WAS = (COLS, [("a", "1", 3), ("a", "2", 4), ("b", "1", 5)])
IS = (COLS, [("a", "1", 7), ("b", "1", 5)])
SAYS = {"tables": {"sales": {"columns_added": [], "columns_changed": ["sold"], "rows_gone": "week 2 was a part of week 1."}}}


@pytest.fixture
def tables(monkeypatch):
    monkeypatch.setattr(CL.T, "table_rows", lambda db, table, ignore=(): {"was": WAS, "is": IS}[db])


def test_rows_that_go_are_counted_and_told_with_the_reason(tables):
    got = CL.against("was", "is", "sales", (), CL.stated(SAYS, rows=True)["sales"])
    assert got["ok"] and got["lost"] == 1
    assert "1 row(s) go or hold other values, as said: week 2 was a part of week 1" in got["why"]
    assert "every other value stays as it is" not in got["why"]


def test_what_nobody_reported_is_not_allowed_by_saying_it(tables):
    claim = CL.stated(SAYS)["sales"]
    assert "rows_gone" not in claim
    got = CL.against("was", "is", "sales", (), claim)
    assert not got["ok"] and "1 row(s) it has now would be gone" in got["why"]


def test_rows_that_come_need_a_reason_of_their_own(monkeypatch):
    monkeypatch.setattr(CL.T, "table_rows", lambda db, table, ignore=(): {"was": IS, "is": WAS}[db])
    assert not CL.against("was", "is", "sales", (), CL.stated(SAYS, rows=True)["sales"])["ok"]
