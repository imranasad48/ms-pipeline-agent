"""Brief X3, stage 4: the setup conversation's Decide step asks what the person wants to see from the
data (3 to 6 questions written from the files, their own words, or "Skip for now"); the answer is
checked and recorded; after the build has loaded the tables, a dashboard is drafted from it (the
dashboard agent's stand-in here) and Home says so. Skipped: nothing is drafted, and the Dashboards
page says how to ask later."""
from __future__ import annotations

import json
import re
import sys
import time
from pathlib import Path

import pytest

from pipeline_agent.dashboards import agent as AG
from pipeline_agent.dashboards import definition as DD
from pipeline_agent.dashboards import grafana as GF
from pipeline_agent.setup import decisions as D
from tests.setup.rig import Fresh

STANDIN = str(Path(__file__).parents[1] / "dashboards" / "standin_agent.py")
FARES = {"title": "Rides", "sentence": "How the rides go.", "charts": [
    {"id": "c1", "title": "Fares", "sentence": "All fares together.", "table": "trips",
     "measure": {"kind": "sum", "column": "fare_eur"}, "kind": "number"},
    {"id": "c2", "title": "Rides a day", "sentence": "Rides each day.", "table": "trips",
     "measure": {"kind": "count"}, "group": {"by": "time", "column": "started_at", "grain": "day"}, "kind": "line"}]}


@pytest.fixture
def fresh(tmp_path, monkeypatch):
    monkeypatch.setattr(AG, "ARGV", [sys.executable, STANDIN])
    made = []

    def make(**kw):
        s = Fresh(tmp_path, **kw)
        made.append(s)
        return s
    yield make
    for s in made:
        s.stop()
    for m in [m for m in sys.modules if m == "trips" or m.startswith("trips.")]:
        sys.modules.pop(m, None)


def plain(html: str) -> str:
    return re.sub(r"\s+", " ", re.sub(r"<[^>]+>", " ", re.sub(r"(?s)<(script|style)\b.*?</\1>", " ", html)))


def _wait_drafted(s, timeout=60):
    end = time.monotonic() + timeout
    while time.monotonic() < end and (AG.drafting(s.ws.root) or not DD.all_(s.ws.root)):
        time.sleep(0.2)


def test_decide_asks_what_the_person_wants_to_see_with_questions_from_the_files(fresh):
    s = fresh()
    doc = s.decided()
    page = s.get("/setup")
    assert 'id="setup-see"' in page and "What do you want to see from this data?" in page
    sugg = D.see_suggestions(doc)
    assert 3 <= len(sugg) <= 6
    names = [t["name"].lower() for t in doc["plan"]["tables"]]
    assert all(any(n in q.lower() for n in names) for q in sugg)          # written from what was found
    for q in sugg:
        assert f'value="{q}"' in page
    assert 'name="see_text"' in page and "Skip for now" in page


def test_the_answer_is_checked_and_recorded(fresh):
    s = fresh()
    doc = s.decided()
    q = D.see_suggestions(doc)[0]
    s.post("/setup/decide", decisions="1", late="1h", twice="propose", new_column="ask", told_at_once="1",
           told_summary="1", summary_time="08:00", see_shown="1")
    assert "Say what you want to see from this data, or choose Skip for now." in s.flash()
    s.post("/setup/decide", decisions="1", late="1h", twice="propose", new_column="ask", told_at_once="1",
           told_summary="1", summary_time="08:00", see_shown="1", see_q=q, see_text="and the fares by week")
    see = s.doc()["decisions"]["see"]
    assert see == {"skip": False, "questions": [q], "text": "and the fares by week", "request": f"{q} and the fares by week"}
    said = [h for h in s.record() if h.get("what") == "What you want to see from this data"]
    assert said[0]["value"] == f"{q} and the fares by week" and said[0]["step"] == "Decide"
    [line] = [h for h in s.record() if h.get("what") == "Decided"]
    assert any(x.startswith("What I want to see:") for x in line["value"])


def test_after_the_build_a_dashboard_is_drafted_from_the_answer_and_home_says_so(fresh):
    s = fresh()
    doc = s.decided()
    AG.work_dir(s.ws.root).joinpath("standin.json").write_text(json.dumps({"answers": [FARES]}))
    q = D.see_suggestions(doc)[0]
    build = s.build(see_shown="1", see_q=q)
    assert build["tables"]["trips"]["status"] == "done"
    _wait_drafted(s)
    [d] = DD.all_(s.ws.root)
    assert d["status"] == "draft" and d["origin"] == "setup" and d["request"] == q and len(d["charts"]) == 2
    assert GF.published(s.ws.root) == []                                  # nothing in Grafana before Accept
    b = s.doc()["build"]
    assert b["dashboard"]["status"] == "ready" and b["dashboard"]["id"] == d["id"]
    home = s.get("/")
    assert f'data-low="{d["id"]}"' in home and "A dashboard is ready for you to look at" in plain(home)
    assert any("drafting a dashboard from what you said you want to see" in m["text"] for m in s.doc()["messages"])


def test_skipped_nothing_is_drafted_and_the_dashboards_page_says_how_to_ask(fresh):
    s = fresh()
    s.decided()
    AG.work_dir(s.ws.root).joinpath("standin.json").write_text(json.dumps({"answers": [FARES]}))
    build = s.build(see_shown="1", see_skip="1")
    assert build["tables"]["trips"]["status"] == "done"
    time.sleep(1)
    assert DD.all_(s.ws.root) == [] and not AG.drafting(s.ws.root)
    assert not (AG.work_dir(s.ws.root) / "standin_pids.txt").exists()     # the agent never ran
    said = [h for h in s.record() if h.get("what") == "What you want to see from this data"]
    assert said[0]["value"] == "Skipped for now"
    page = plain(s.get("/dashboards"))
    assert "you chose to skip this" in page and "Ask for a dashboard" in page
