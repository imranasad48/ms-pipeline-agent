"""What an approved change leaves to decide in its own file is told as new, whichever checking pass sees it first, and
a new column found in old data can be decided on its page (brief AC, stages 1 and 7)."""
from __future__ import annotations

import pytest

from pipeline_agent import state as S
from pipeline_agent.lifecycle import Lifecycle
from tests.dashboard.test_ui import get, visible
from tests.dashboard.test_ui import system as pages        # noqa: F401  (fixture)
from tests.lifecycle.test_new_column import CHECK, _helmet
from tests.lifecycle.test_bikeshare_lifecycle import DAY


def after_a_changed_contract(s, monkeypatch):
    """The ordinary pass sees the file again because its contract changed; the file itself is the same."""
    monkeypatch.setattr(Lifecycle, "_old_and_unchanged", lambda self, src, period, parts: src == "rides" and period == DAY)
    return _helmet(s)


@pytest.mark.parametrize("status,backlog", [(S.APPLIED, 0), (S.VERIFYING, 0), (S.RESOLVED, 1)])
def test_it_does_not_depend_on_which_pass_came_first(pages, monkeypatch, status, backlog):  # noqa: F811
    s = pages
    iid = s.store.insert_incident(pipeline_id="trips", source_id="rides", check_id="schema.columns_changed", period=DAY, severity="warn",
                                  check_family="schema", expected={}, observed={}, files=(), fingerprint="x", backlog=False, reason="raised")
    s.store.update_incident(iid, status=status)
    assert after_a_changed_contract(s, monkeypatch)["backlog"] == backlog


def test_a_new_column_found_in_old_data_has_its_two_answers_on_its_page(pages, monkeypatch):  # noqa: F811
    s = pages
    inc = after_a_changed_contract(s, monkeypatch)
    assert inc["backlog"] and inc["check_id"] == CHECK
    page = get(s, f"/evidence/{inc['incident_id']}")[1]
    assert 'value="load_column"' in page and 'value="ignore_column"' in page
    assert "Ignore" not in visible(get(s, "/")[1])                    # and it still asks nobody by itself


def test_a_finding_being_worked_on_says_when_it_is_the_persons_again(pages):  # noqa: F811
    """It ends by itself, and the page says after how long at the latest."""
    s = pages
    i = s.store.insert_incident(pipeline_id="trips", source_id="rides", check_id="duplicates.row", period="2027-04-10", severity="warn",
                                files=["rides/rides_2027-04-10.csv"], status=S.HEALING, observed={"rows": 3})
    text = visible(get(s, f"/evidence/{i}")[1])
    assert "It closes by itself when nothing has to be changed" in text
    assert "no sign of work for 30 minutes" in text and "240 minutes in all" in text and "then it waits for you here" in text


def test_a_far_out_figure_names_the_button_that_is_there():
    from pipeline_agent import plain as P
    said = P.goes_away({"check_id": "result.far_out:seconds", "source_id": "warehouse.trips", "status": "escalated"})
    assert "Closing it says that figures up to this size are true" in said and "This is fine" not in said
