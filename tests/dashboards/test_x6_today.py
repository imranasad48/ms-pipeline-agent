"""One clock on dashboards (brief X6, stage 1, item 8; report fault 11): "today" in a chart is the
workspace's day when the chart is read, and today's date is never written into a new chart."""
from __future__ import annotations

import pytest

from pipeline_agent.dashboards import agent as AG
from pipeline_agent.dashboards import checks as CK
from pipeline_agent.dashboards import serve as DS
from pipeline_agent.runtime.storage import charts as C
from tests.dashboards.test_charts import catalog, chart, frame, live  # noqa: F401
from tests.storage.conftest import fake_project, make_storage  # noqa: F401


def before(day, op="<"):
    return chart(filters=[{"column": "started_at", "op": op, "value": day}])


def count(f, day):
    return int((f["started_at"].dt.strftime("%Y-%m-%d") < day).sum())


def test_today_is_worked_out_when_the_chart_is_read(live):
    cat, f = catalog(live), frame()
    for day in ("2026-10-15", "2026-11-05"):
        r = CK.run(before("today"), {**cat, "today": day}, live, drafting=True)
        assert r["passed"], r["reason"]
        assert r["rows"][0][0] == count(f, day)
    r = CK.run(before("today-7"), {**cat, "today": "2026-10-22"}, live)
    assert r["rows"][0][0] == count(f, "2026-10-15")
    share = chart(measure={"kind": "share", "where": {"column": "started_at", "op": "<", "value": "today"}})
    r = CK.run(share, {**cat, "today": "2026-10-15"}, live)
    assert r["passed"] and abs(r["rows"][0][0] - 100.0 * count(f, "2026-10-15") / len(f)) < 1e-6


def test_the_kept_rows_of_a_chart_that_says_today_are_not_kept_past_the_day(live, tmp_path):
    from pipeline_agent.dashboards import definition as D
    cat = catalog(live)
    D.save(tmp_path, {"id": "d-1", "title": "T", "sentence": "S.", "status": "live", "charts": [before("today")]})
    a = DS.chart_rows(tmp_path, live, {**cat, "today": "2026-10-15"}, "d-1", "c1")
    again = DS.chart_rows(tmp_path, live, {**cat, "today": "2026-10-15"}, "d-1", "c1")
    b = DS.chart_rows(tmp_path, live, {**cat, "today": "2026-11-05"}, "d-1", "c1")
    assert again["cached"] and not b["cached"] and a["rows"] != b["rows"]


def test_todays_date_as_a_fixed_date_is_refused_in_a_draft_only(live):
    cat = {**catalog(live), "today": "2026-10-15"}
    r = CK.run(before("2026-10-15"), cat, live, drafting=True)
    assert not r["passed"] and '"today"' in r["reason"]
    assert CK.run(before("2026-10-15"), cat, live)["passed"]                      # one that is live already still shows
    assert CK.run(before("2026-10-14"), cat, live, drafting=True)["passed"]       # a date that is not today's is a date


def test_the_drafter_is_told_the_workspaces_day():
    assert "2026-11-11" in AG._first_message("what is expired", None, None, "2026-11-11")


@pytest.mark.parametrize("said, day", [("today", "2026-03-01"), ("Today - 1", "2026-02-28"), ("today+30 days", "2026-03-31"),
                                       ("2026-03-01", None), ("yesterday", None), (None, None)])
def test_the_words_for_a_day(said, day):
    assert C.day_value(said, "2026-03-01") == day
