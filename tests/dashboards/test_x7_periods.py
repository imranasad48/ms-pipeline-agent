"""Brief X7, 1.2: a chart over time leaves out a first and last period the data does not cover whole, judged
from the data's own dates and the workspace's day, and says so; a dashboard a person accepted before
changes only through a draft that waits for them."""
from __future__ import annotations

import datetime as dt

import pandas as pd
import pytest

from pipeline_agent.dashboards import agent as AG
from pipeline_agent.dashboards import checks as CK
from pipeline_agent.dashboards import definition as D
from pipeline_agent.dashboards import grafana as GF
from pipeline_agent.dashboards import periods as PD
from pipeline_agent.dashboards import serve as DS
from tests.dashboard.test_ui import system  # noqa: F401
from tests.dashboards.test_charts import LTC, STAMP
from tests.storage.conftest import fake_project, make_storage  # noqa: F401

d = dt.date.fromisoformat


def days(a, b, step=1, skip=()):
    x, out = d(a), []
    while x <= d(b):
        if x.weekday() not in skip:
            out.append(x)
        x += dt.timedelta(days=step)
    return out


def edges(dates, grain):
    by = {}
    for x in dates:
        by.setdefault(PD.bucket_start(x, grain), []).append(x)
    return [(k, min(v), max(v)) for k, v in sorted(by.items())]


def judged(dates, grain, today, over=True):
    return PD.judge(edges(dates, grain), grain, d(today), over)


def test_the_half_weeks_at_both_ends_are_left_out():
    got = judged(days("2026-08-14", "2026-11-11"), "week", "2026-11-11")       # a Friday to a Wednesday
    assert (got["first"], got["last"]) == (d("2026-08-10"), d("2026-11-09"))
    assert got["range"] == (d("2026-08-17"), d("2026-11-08"))
    got = judged(days("2026-08-14", "2026-11-11"), "month", "2026-11-11")
    assert got["range"] == (d("2026-09-01"), d("2026-10-31"))


def test_whole_periods_at_the_ends_stay():
    got = judged(days("2026-08-17", "2026-11-08"), "week", "2026-11-11")
    assert not got["first"] and not got["last"] and got["range"] is None


def test_a_weekly_count_is_whole_when_its_day_has_come():
    """One count every Monday: a week that has its Monday is whole, although the week itself still runs."""
    got = judged(days("2026-08-17", "2026-11-09", 7), "week", "2026-11-11")
    assert not got["first"] and not got["last"]


def test_working_days_only_are_whole_weeks():
    got = judged(days("2026-08-17", "2026-11-06", skip=(5, 6)), "week", "2026-11-07")
    assert not got["first"] and not got["last"]
    got = judged(days("2026-08-19", "2026-11-04", skip=(5, 6)), "week", "2026-11-07")
    assert got["first"] and got["last"]


def test_a_day_that_is_not_over_is_left_out_and_one_that_is_over_stays():
    assert judged(days("2026-11-01", "2026-11-11"), "day", "2026-11-11", over=False)["last"] == d("2026-11-11")
    assert not judged(days("2026-11-01", "2026-11-11"), "day", "2026-11-11", over=True)["last"]


def test_dates_after_today_are_judged_by_the_data_alone():
    got = judged(days("2026-01-01", "2027-06-30"), "month", "2026-11-11")       # expiry dates, say
    assert not got["last"]


def test_when_nothing_would_be_left_all_is_shown_and_said():
    got = judged(days("2026-11-06", "2026-11-11"), "week", "2026-11-11")
    assert got["range"] is None and got["kept"] and "not complete" in PD.said(got, "week")


@pytest.fixture
def live(make_storage):  # noqa: F811
    st = make_storage()
    when = [x for x in days("2026-08-14", "2026-11-11") for _ in range(3)]
    st.replace_table("moves", pd.DataFrame({"id": [str(i) for i in range(len(when))], "day": [x.isoformat() for x in when],
                                            "kind": ["rare" if x.day == 20 else "usual" for x in when],
                                            LTC: [STAMP] * len(when)}), load_time_column=LTC)
    return st


def catalog(st):
    cols = {c: {"name": c.capitalize(), "kind": "time" if c == "day" else "text", "type": "text"} for c, _ in st.info("moves")["columns"] if c != LTC}
    return {"tables": {"moves": {"name": "Moves", "rows": st.info("moves")["rows"], "columns": cols}}, "links": [],
            "today": "2026-11-11", "today_over": True, "timezone": "Asia/Karachi"}


def weekly(**kw):
    return {"id": "c1", "title": "Moves week by week", "sentence": "How many.", "table": "moves", "measure": {"kind": "count"},
            "group": {"by": "time", "column": "day", "grain": "week"}, "kind": "line", **kw}


def test_a_new_draft_leaves_them_out_and_its_numbers_still_reconcile(live):
    doc = CK.try_dashboard({"title": "T", "sentence": "S.", "charts": [weekly()]}, catalog(live), live)
    assert not doc["dropped"], doc["dropped"]
    ch = doc["charts"][0]
    assert {r[1] for r in ch["checks"]["first_rows"]} == {21} and ch["checks"]["rows"] == 12       # 7 days of 3, no collapse
    assert ch["checks"]["span"] == ["2026-08-17", "2026-11-02"]
    said = ch["checks"]["left_out"]
    assert "10 August 2026" in said and "9 November 2026" in said and said.count(".") == 1


def test_a_filter_does_not_make_a_period_incomplete(live):
    """The rare rows are on one day a month: their weeks are whole, because the table covers them whole. Only
    the weeks the table itself does not cover are named."""
    ch = weekly(filters=[{"column": "kind", "op": "=", "value": "rare"}])
    doc = CK.try_dashboard({"title": "T", "sentence": "S.", "charts": [ch]}, catalog(live), live)
    assert doc["charts"][0]["checks"]["rows"] == 3
    assert doc["charts"][0]["checks"]["left_out"] == (
        "The first week (from 10 August 2026) and the last (from 9 November 2026) are left out, because the data does not cover them whole.")


def test_a_dashboard_accepted_before_is_served_as_it_was(live, tmp_path):
    D.save(tmp_path, {"id": "d-1", "title": "T", "sentence": "S.", "status": "live", "charts": [weekly()]})
    assert len(DS.chart_rows(tmp_path, live, catalog(live), "d-1", "c1")["rows"]) == 14
    D.save(tmp_path, {"id": "d-2", "title": "T", "sentence": "S.", "status": "live", "charts": [D.whole_periods(weekly())]})
    got = DS.chart_rows(tmp_path, live, catalog(live), "d-2", "c1", ("2026-08-01", "2026-11-11"))
    assert len(got["rows"]) == 12 and got["left_out"]
    got = DS.chart_rows(tmp_path, live, catalog(live), "d-2", "c1", ("2026-09-02", "2026-10-07"))      # cut by the range itself
    assert [r[0] for r in got["rows"]] == ["2026-09-07", "2026-09-14", "2026-09-21", "2026-09-28"]


def test_the_change_of_an_accepted_dashboard_waits_as_a_draft_and_is_offered_once(live, tmp_path):
    import types
    was = CK.try_dashboard({"title": "T", "sentence": "S.", "charts": [weekly()]}, catalog(live), live)["charts"][0]
    was["group"] = weekly()["group"]                                                   # as it was accepted
    D.save(tmp_path, {"id": "d-1", "title": "Moves", "sentence": "S.", "status": "live", "request": "moves", "charts": [was]})
    before = D.load(tmp_path, "d-1")
    ctx = types.SimpleNamespace(catalog=catalog(live), live=live)
    made = AG.offer_whole_periods(tmp_path, ctx=ctx)
    assert len(made) == 1 and made[0]["replaces"] == "d-1" and made[0]["status"] == "draft"
    assert D.load(tmp_path, "d-1") == before                                          # the live one is untouched
    assert AG.offer_whole_periods(tmp_path, ctx=ctx) == []                            # one draft waits already
    AG.discard(tmp_path, made[0]["id"], "The owner")
    assert AG.offer_whole_periods(tmp_path, ctx=ctx) == []                            # refused once: not asked again


def test_grafana_says_it_in_one_line_under_the_chart():
    ch = {**D.whole_periods(weekly()), "checks": {"rows": 12, "span": ["2026-08-17", "2026-11-02"]}}
    cat = {"tables": {"moves": {"name": "Moves", "columns": {"day": {"name": "Day"}}}}}
    old = GF.render({"id": "x", "title": "T", "charts": [weekly(checks=ch["checks"])]}, cat, "http://a", d("2026-11-11"))
    assert [p["type"] for p in old["panels"]] == ["timeseries"]
    got = GF.render({"id": "x", "title": "T", "charts": [ch, {**weekly(), "id": "c2", "checks": ch["checks"]}]}, cat, "http://a", d("2026-11-11"))
    text = next(p for p in got["panels"] if p["type"] == "text")
    line = next(p for p in got["panels"] if p["type"] == "timeseries")
    assert text["gridPos"]["x"] == line["gridPos"]["x"] and text["gridPos"]["y"] == line["gridPos"]["y"] + line["gridPos"]["h"]
    assert "does not cover whole" in text["options"]["content"] and "\n" not in text["options"]["content"]


def test_a_restart_never_draws_an_accepted_dashboard_anew(system, monkeypatch):  # noqa: F811
    """Seen on Hand test: a service start with a newer renderer changed what the owner had accepted."""
    from pipeline_agent.dashboards import grafana as GF
    root = system.ws.root
    AG_doc = {"id": "rides-1", "title": "Rides", "sentence": "s", "status": "draft", "charts": []}
    D.save(root, AG_doc)
    monkeypatch.setattr(GF, "render", lambda doc, *a, **k: {"uid": doc["id"], "drawn": "one", "links": []})
    AG.accept(root, "rides-1", "Ada")
    f = GF.dashboards_dir(root) / "rides-1.json"
    was = f.read_text()
    monkeypatch.setattr(GF, "render", lambda doc, *a, **k: {"uid": doc["id"], "drawn": "two", "links": []})
    AG.republish_all(root)
    assert f.read_text() == was
    f.unlink()                                                      # lost: put back as it was accepted
    AG.republish_all(root)
    assert f.read_text() == was


def test_the_line_under_a_chart_has_room_and_the_row_stays_level():
    """Seen in Grafana: one unit cut the text in half, and the neighbour's next panel slid up beside it."""
    wk = {"by": "time", "column": "d", "grain": "week", "whole": True}
    charts = [{"id": "a", "kind": "line", "group": wk}, {"id": "b", "kind": "bars", "group": {"by": "category", "column": "c"}},
              {"id": "c", "kind": "bars", "group": {"by": "category", "column": "c"}}]
    a, b, c = [pos for _, pos in GF.layout(charts)]
    assert GF.NOTE_H >= 2 and a["h"] + GF.NOTE_H == b["h"] and c["y"] == a["y"] + b["h"]
    assert GF._note(charts[0], 100, a)["gridPos"] == {"x": 0, "y": a["y"] + a["h"], "w": 12, "h": GF.NOTE_H}
