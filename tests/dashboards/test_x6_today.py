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


def test_the_day_of_a_time_is_the_workspaces_day_whether_its_offset_is_written_or_not(make_storage):  # noqa: F811
    """A delivery at 02:00 in Karachi is that day's, not the day before's (UTC): the assistant's October had
    1,350 deliveries where the data has 1,352."""
    import pandas as pd
    st = make_storage()
    times = ["2026-10-01T02:00:00+05:00", "2026-10-31T23:30:00+05:00", "2026-11-01T01:00:00+05:00", "2026-09-30T23:00:00+05:00",
             "2026-10-05T02:00:00", "2026-09-30T21:00:00Z", "2026-10-07", None]
    st.replace_table("drops", pd.DataFrame({"id": [str(i) for i in range(len(times))], "at": times,
                                            "loaded_at": ["2026-11-11T09:00:00+00:00"] * len(times)}), load_time_column="loaded_at")
    cat = {"tables": {"drops": {"name": "Drops", "rows": len(times), "columns": {
        "id": {"name": "Id", "kind": "text", "type": "string"}, "at": {"name": "At", "kind": "time", "type": "text"}}}},
        "links": [], "today": "2026-11-11", "timezone": "Asia/Karachi"}
    ch = {"title": "t", "sentence": "s", "table": "drops", "measure": {"kind": "count"}, "kind": "number"}
    october = [{"column": "at", "op": ">=", "value": "2026-10-01"}, {"column": "at", "op": "<=", "value": "2026-10-31"}]
    r = CK.run({**ch, "filters": october}, cat, st)
    assert r["rows"] == [[5]], r["reason"]
    r = CK.run({**ch, "kind": "bars", "group": {"by": "time", "column": "at", "grain": "month"},
                "filters": [{"column": "at", "op": "is not empty"}]}, cat, st)
    assert r["rows"] == [["2026-09-01", 1], ["2026-10-01", 5], ["2026-11-01", 1]], r["reason"]
    r = CK.run({**ch, "filters": october}, {**cat, "timezone": "UTC"}, st)
    assert r["rows"] == [[4]]                            # in UTC: 31 October 18:30 and 20:00, and the two without an offset
    assert CK.run({**ch, "filters": october}, {**cat, "timezone": "x'); DROP"}, st)["rows"] == [[4]]      # not a zone: UTC
