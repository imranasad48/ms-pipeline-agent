"""Brief X9: what a page offers is what can be done, and what it says is what is so."""
from __future__ import annotations

import pytest

from pipeline_agent.dashboard.ui import home as H
from tests.dashboard.test_x6_sentences import _inc, _world


@pytest.mark.parametrize("status", ["heal_failed", "escalated", "open"])
def test_a_new_column_can_still_be_ignored_or_loaded_after_a_change_for_it_failed(status):
    w = _world([])
    w.trial_why = lambda *a: "It could not be offered."
    w.could_take = lambda inc: [("a_table", "A"), ("b_table", "B")]
    n = w._sent_back_need(_inc("schema.new_column:tier", status=status, needs_human=1),
                          {"instruction": "x", "pressed": "Load it (the new column tier)"})
    page = H.need_actions(n, "/")
    assert "Ignore it" in page and "Load it" in page and "ignore the column" in n["text"]
    assert 'name="table" value="b_table"' in page                    # and which table is asked again


def test_a_finding_that_is_only_noted_is_not_said_to_be_worked_on():
    w = _world([])
    w.open, w.needs = [_inc("schema.column_order", status="open", severity="info", backlog=0, needs_human=0)], []
    w.working = w._working()
    assert w.working == []
    assert "worked on" not in w.finding_state(w.open[0])["word"]


def test_passed_checks_are_not_said_to_make_the_new_figures_right():
    """A fix whose figures were wrong passed the checks its tables have; the page called that "every check passes"."""
    from pipeline_agent.dashboard.ui import change as C
    text = " ".join(C.tested({"proofs": {"whole": {"ok": True, "why": "x"}}, "target_keys": []}, None, lambda s: s, {}, False))
    assert "every check passes" not in text and "compare the tables" in text
