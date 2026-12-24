"""Brief X4, stage 3: the setup conversation. Nothing is ticked by default and an answer always wins
over "Skip for now"; the Visualization card tells the truth; suggested questions are grammatical for
any table name; the real-world-problems card says nothing untrue while the plan is being worked out;
a new workspace takes this computer's time zone, shown in Decide and in Settings, and changeable."""
from __future__ import annotations

import re

import pytest

from pipeline_agent import notify_settings as NS
from pipeline_agent import workspace as W
from pipeline_agent.dashboards import questions as Q
from pipeline_agent.setup import decisions as D
from tests.setup.test_x3_stage4 import fresh, plain  # noqa: F401

FORM = dict(decisions="1", late="1h", twice="propose", new_column="ask", told_at_once="1", told_summary="1",
            summary_time="08:00", see_shown="1")


# ------------------------------------------------------------------ 3.1 the dashboard question
def test_nothing_is_ticked_by_default_and_continue_is_refused_with_one_plain_line(fresh):
    s = fresh()
    s.decided()
    page = s.get("/setup")
    box = re.search(r'id="setup-see".*?</section>', page, re.S).group(0)
    assert "checked" not in box                                            # not Skip, not a question
    s.post("/setup/decide", **FORM)
    assert s.flash() == "Say what you want to see from this data, or choose Skip for now."
    assert not (s.doc().get("confirmed") or {}).get("decide")


def test_a_typed_answer_wins_over_a_skip_flag_and_the_record_states_what_was_sent(fresh):
    s = fresh()
    doc = s.decided()
    q = D.see_suggestions(doc)[0]
    s.post("/setup/decide", **FORM, see_skip="1", see_text="which bikes need the most repairs")
    see = s.doc()["decisions"]["see"]
    assert see["skip"] is False and see["request"] == "which bikes need the most repairs"
    rec = s.record()
    said = [h for h in rec if h.get("what") == "What you want to see from this data"]
    assert said[0]["value"] == "which bikes need the most repairs"
    sent = [h for h in rec if h.get("what") == "What the form sent for what you want to see"][0]["value"]
    assert "own words “which bikes need the most repairs”" in sent and "Skip for now ticked" in sent
    assert "your answer was kept" in sent
    s.post("/setup/decide", **FORM, see_skip="1", see_q=q)                 # a ticked question wins too
    assert s.doc()["decisions"]["see"]["request"] == q
    s.post("/setup/decide", **FORM, see_skip="1")                          # Skip alone is a skip
    assert s.doc()["decisions"]["see"]["skip"] is True
    sent = [h for h in s.record() if h.get("what") == "What the form sent for what you want to see"][0]["value"]
    assert sent.startswith("Sent: no question ticked and no words of your own, Skip for now ticked") and "skipped" in sent
    s.post("/setup/go", step="3")                          # each step is its own screen (brief X6): back to it
    assert "checked" in re.search(r'name="see_skip"[^>]*>', s.get("/setup")).group(0)   # shown ticked once chosen


def test_the_page_script_makes_an_answer_and_skip_exclude_each_other():
    from pathlib import Path
    js = (Path(W.__file__).parent / "dashboard" / "static" / "app.js").read_text()
    part = js[js.index("setup-see"):]
    assert "answered()" in part and "skip.checked=false" in part and "x.disabled=on" in part


# ------------------------------------------------------------------ 3.2 Visualization
def test_the_visualization_card_says_what_is_true_and_power_bi_is_gone(fresh):
    s = fresh()
    t = plain(s.get("/setup"))
    assert "Dashboards are drawn in Grafana, which comes with the system" in t and "once your tables load" in t
    from pathlib import Path
    pkg = Path(W.__file__).parent
    for f in list(pkg.rglob("*.py")) + list(pkg.rglob("*.js")) + list(pkg.parent.joinpath("docs").rglob("*.md")):
        assert "power bi" not in f.read_text().lower(), f


# ------------------------------------------------------------------ 3.3 questions for any name
AWKWARD = ["Ride ledger", "Sheep", "Data", "Bus", "Person", "Analysis", "Status", "Criteria", "Fish stock_counts",
           "Inventory movements", "Batteries"]


def test_questions_are_grammatical_for_any_table_name_without_guessing_plurals():
    for name in AWKWARD:
        clean = " ".join(name.replace("_", " ").split())
        qs = [Q.per_week(name), Q.total_of("Ride minutes", name, True), Q.total_of("Cost", name, False),
              Q.average_of("Fare", name), Q.most_often("Station", name), Q.how_many(name)]
        for q in qs:
            assert q.endswith("?") and q[0].isupper() and "  " not in q and "_" not in q
            assert re.search(rf"\b(?:in|to) {re.escape(clean)}\b", q), q       # the name only after "in" / "to"
            assert not re.search(rf"\b{re.escape(clean.lower())}s\b", q.lower()), q   # never pluralised
            assert not re.search(r"\bhow many (?!records\b)", q.lower()), q
    assert Q.per_week("Ride ledger") == "How many records are added to Ride ledger each week?"
    assert Q.most_often("Station", "Ride ledger") == "Which station comes up most often in Ride ledger?"


def test_both_writers_of_questions_use_the_one_writer(fresh):
    s = fresh()
    doc = s.decided()
    for q in D.see_suggestions(doc):
        assert "How many ride ledger" not in q and re.search(r"\b(?:in|to) [A-Z]", q), q
    from pipeline_agent.dashboards import agent as AG
    cat = {"tables": {"t": {"name": "Ride ledger", "rows": 9, "columns": {
        "at": {"name": "At", "kind": "time"}, "m": {"name": "Ride minutes", "kind": "number"},
        "st": {"name": "Station", "kind": "text"}}}}}
    assert AG.suggestions(cat) == ["How many records are added to Ride ledger each week?",
                                   "What is the average of ride minutes in Ride ledger, and how does it change over time?",
                                   "Which station comes up most often in Ride ledger?"]


# ------------------------------------------------------------------ 3.4 true while shown
def test_the_problems_card_never_says_none_while_the_plan_is_still_being_worked_out(fresh):
    s = fresh()
    s.decided()
    s.post("/setup/decide", **FORM, see_skip="1")   # what it proposes is on the Preview screen (brief X6)
    with s.flow.session.change() as d:              # as the page is while the plan is being worked out
        d["plan"] = {}
    t = plain(s.get("/setup"))
    assert "I found none" not in t and "I am still looking for these in your data" in t
    with s.flow.session.change() as d:
        d["plan"] = {"tables": [], "alerts": [], "planned_at": "2026-01-01T00:00:00", "ok": True}
    assert "I found none in this data" in plain(s.get("/setup"))


# ------------------------------------------------------------------ 3.5 time zone
def test_a_new_workspace_takes_this_computer_s_zone_even_from_a_service_running_another(tmp_path, monkeypatch):
    import os
    here = os.path.realpath("/etc/localtime").split("zoneinfo/", 1)[-1]
    monkeypatch.setenv("TZ", "Pacific/Chatham")                # what a running service sets for its own workspace
    ws = W.init(tmp_path / "ws", tmp_path, git=False)
    assert ws.timezone == here and W.local_timezone() == here


def test_the_time_zone_is_shown_in_decide_and_in_settings_and_can_be_changed_there(fresh):
    s = fresh()
    s.decided()
    t = plain(s.get("/setup"))
    assert "Times are in UTC, this workspace's time zone" in t and "Settings › People" in t
    page = s.get("/settings?s=people")
    assert 'data-timezone="UTC"' in page and 'name="timezone"' in page
    s.post("/settings/timezone", timezone="Asia/Karachi")
    assert "Times are now shown in Asia/Karachi" in s.flash()
    assert W.load(s.ws.root).timezone == "Asia/Karachi" and s.svc.ws.timezone == "Asia/Karachi"
    assert 'data-timezone="Asia/Karachi"' in s.get("/settings?s=people")
    s.post("/settings/timezone", timezone="Mars/Olympus")
    assert "Not saved" in s.flash() and W.load(s.ws.root).timezone == "Asia/Karachi"
    log = NS.log_file(s.ws.root).read_text()
    assert '"setting": "timezone"' in log and '"after": "Asia/Karachi"' in log
    with pytest.raises(NS.SettingError):
        NS.change_timezone(s.ws.root, "", {})
    s.post("/settings/timezone", timezone="UTC")                # this process's zone back as the other tests expect
    assert s.svc.ws.timezone == "UTC"
