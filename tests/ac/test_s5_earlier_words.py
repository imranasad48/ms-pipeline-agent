"""An entry of what was so earlier names only what was different then: every page that shows it takes it with any of its
parts absent. And a page that fails says in the service's log what failed (brief AC, stages 1 and 5). Invented data."""
from __future__ import annotations

import html

import pytest

from pipeline_agent.dashboard.ui import change as CH
from tests.ac.test_s5_source import source
from tests.dashboard.test_ui import get, system      # noqa: F401  (fixture)

ENTRIES = [({"weekday": 2}, "on Wednesdays"),
           ({"cadence": "weekly", "weekday": 2}, "coming weekly, on Wednesdays"),
           ({"cadence": "monthly"}, "coming monthly"),
           ({"path_pattern": "${DATA_ROOT}/in/old_{YYYY}{MM}{DD}.csv"}, "named “in/old_{YYYY}{MM}{DD}.csv”")]


@pytest.mark.parametrize("entry,said", ENTRIES)
def test_the_page_of_a_change_says_what_was_so_earlier(entry, said):
    text = " ".join(CH.differences(source(), source(earlier=[{"until": "2027-03-31", **entry}])))
    assert f"until 2027-03-31 it stays as it was: files {said}" in text


@pytest.mark.parametrize("entry,said", [ENTRIES[1], ENTRIES[3]])       # what a daily source can have been
def test_the_page_of_a_source_says_what_was_so_earlier(system, entry, said):      # noqa: F811
    s = system
    f = s.ws.contracts / "trips.yaml"
    doc = __import__("yaml").safe_load(f.read_text())
    next(x for x in doc["sources"] if x["id"] == "rides")["earlier"] = [{"until": "2026-12-31", **entry}]
    f.write_text(__import__("yaml").safe_dump(doc, sort_keys=False))
    code, text = get(s, "/data/in/rides")
    assert code == 200 and "Until 2026-12-31" in text and f"files {said}" in html.unescape(text), text[:300]


def test_a_page_that_fails_leaves_its_error_in_the_log(system, monkeypatch, capfd):      # noqa: F811
    from pipeline_agent.dashboard.ui import serve as UI

    def broken(*a, **k):
        raise KeyError("a_part_nobody_wrote")
    monkeypatch.setattr(UI, "get", broken)
    code, text = get(system, "/data/in/rides")
    err = capfd.readouterr().err
    assert code == 500 and "see the server log" in text
    assert "a_part_nobody_wrote" in err and "Traceback" in err and "in broken" in err
