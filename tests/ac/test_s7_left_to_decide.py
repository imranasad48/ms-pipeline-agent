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
