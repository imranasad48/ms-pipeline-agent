"""Brief X6, stage 5: a live dashboard's page is short, a cut chart says so, and Grafana draws no name or
figure over another, no day with a time, and no word cut off."""
from __future__ import annotations

import datetime as dt

import pytest

from pipeline_agent.dashboards import checks as CK
from pipeline_agent.dashboards import definition as D
from pipeline_agent.dashboards import fmt as F
from pipeline_agent.dashboards import grafana as GF
from pipeline_agent.dashboards import serve as DS
from tests.dashboards.test_charts import catalog, chart, live  # noqa: F401
from tests.dashboard.test_ui import get, system, visible  # noqa: F401
from tests.storage.conftest import fake_project, make_storage  # noqa: F401

CLOCK = dt.date(2026, 11, 11)
CAT = {"tables": {"sales": {"name": "Sales", "columns": {
    "shop": {"name": "Shop", "kind": "text"}, "heat": {"name": "Highest temperature (C)", "kind": "number"},
    "money": {"name": "Line value (PKR)", "kind": "number"}, "day": {"name": "Day sold", "kind": "time"}}}}}


def bars(names, values, **k):
    n = k.pop("n", len(names))
    return {"id": "c1", "title": "Spend by shop", "sentence": "S.", "table": "sales", "measure": {"kind": "sum", "column": "money"},
            "group": {"by": "category", "column": "shop", **({"top": k.pop("top")} if "top" in k else {})}, "kind": "bars",
            "checks": {"rows": n, "first_rows": [[a, b] for a, b in zip(names, values)][:8], **k}}


def panel(ch):
    return GF.render({"id": "t", "title": "T", "sentence": "S.", "charts": [ch, dict(ch, id="c2")]}, CAT, "x", CLOCK, "Asia/Karachi")["panels"][0]


def test_long_names_and_long_figures_lie_down_with_room_for_each_and_short_ones_stand():
    p = panel(bars([f"{x} Distribution Centre" for x in ("Lahore", "Islamabad", "Karachi", "Multan", "Faisalabad", "Peshawar")], [6, 5, 4, 3, 2, 1]))
    assert p["options"]["orientation"] == "horizontal" and p["options"]["xTickLabelRotation"] == 0
    p = panel(bars(["Lab A", "Lab B", "Lab C", "Lab D", "Lab E", "Lab F", "Lab G"], [1501936900.48] * 7))      # the figures are what is long
    assert p["options"]["orientation"] == "horizontal" and p["fieldConfig"]["defaults"]["decimals"] == 0
    assert p["fieldConfig"]["defaults"]["custom"]["axisSoftMax"] > 1501936900 * 1.15                          # the longest bar's figure is not cut
    p = panel(bars(["A", "B", "C"], [3, 2, 1]))
    assert p["options"]["orientation"] == "vertical" and p["options"]["showValue"] == "always"
    tall = panel(bars([f"A product with a long name {i}" for i in range(8)], range(8, 0, -1), n=20))
    assert tall["gridPos"]["h"] >= 20                                                                          # a line for every bar


def test_a_day_in_a_table_has_no_time_and_a_heading_is_neither_cut_nor_said_twice():
    ch = {"id": "c1", "title": "Warm days", "sentence": "S.", "table": "sales", "measure": {"kind": "max", "column": "heat"},
          "group": {"by": "time", "column": "day", "grain": "day"}, "kind": "table", "checks": {"rows": 2}}
    by = {o["matcher"]["options"]: {x["id"]: x["value"] for x in o["properties"]} for o in panel(ch)["fieldConfig"]["overrides"]}
    assert by["Day"]["unit"] == "time:D MMM YYYY" and by["Highest temperature (C)"]["custom.width"] >= 9 * len("Highest temperature (C)")
    month = panel({**ch, "group": {**ch["group"], "grain": "month"}})
    assert "time:MMM YYYY" in str(month["fieldConfig"]["overrides"])
    assert F.measure_heading({"table": "sales", "measure": {"kind": "avg", "column": "heat"}}, CAT) == "Average highest temperature (C)"
    assert F.measure_heading({"table": "sales", "measure": {"kind": "sum", "column": "money"}}, CAT) == "Total line value (PKR)"


def test_a_category_is_written_in_words_and_a_code_or_a_name_is_left_alone():
    assert [F.category(x) for x in ("goods_receipt", "pick", "VEH-006", "Lab A", "s1", None, 3)] == [
        "Goods receipt", "Pick", "VEH-006", "Lab A", "s1", None, 3]


def test_a_chart_cut_at_its_limit_says_so_and_one_that_shows_all_does_not(live):  # noqa: F811
    g = {"by": "category", "column": "station_id"}
    doc = CK.try_dashboard({"title": "T", "sentence": "S.", "charts": [
        chart(kind="bars", group={**g, "top": 3}), chart(kind="bars", group={**g, "top": 4}), chart(kind="bars", group=g)]}, catalog(live), live)
    assert [F.cut(c) for c in doc["charts"]] == ["the 3 largest of 4", "", ""]
    old = dict(doc["charts"][0], checks={"rows": 3})                      # drawn up before the number of groups was kept
    assert F.cut(old) == "the 3 largest"
    p = panel(bars(["a", "b"], [2, 1], top=2, groups=9))
    assert p["title"] == "Spend by shop (2 largest)" and "It shows only the 2 largest of 9." in p["description"]
    assert panel(bars(["a", "b"], [2, 1], top=2, groups=2))["title"] == "Spend by shop"


def test_a_week_of_a_share_runs_on_both_storages_and_grafana_gets_words(live, tmp_path, monkeypatch):  # noqa: F811
    """On BigQuery the zone's pattern was read as the name of a table a chart may not read."""
    cat = {**catalog(live), "timezone": "Asia/Karachi"}
    r = CK.run(chart(kind="line", measure={"kind": "share", "where": {"column": "rider", "op": "=", "value": "member"}},
                     group={"by": "time", "column": "started_at", "grain": "week"}), cat, live)
    assert r["passed"], r["reason"]
    text = {**cat, "tables": {**cat["tables"], "rides": {**cat["tables"]["rides"], "columns": {
        **cat["tables"]["rides"]["columns"], "started_at": {"name": "s", "kind": "time", "type": "text"}}}}}
    from pipeline_agent.runtime.storage.charts import compile_chart
    if live.chart_engine().dialect == "bigquery":
        sql = compile_chart(chart(kind="line", measure={"kind": "share", "where": {"column": "rider", "op": "=", "value": "member"}},
                                  group={"by": "time", "column": "started_at", "grain": "week"}), text, live.chart_engine()).sql
        live.select(sql, [("p0", "member")], ["rides"])
    ch = chart(kind="bars", group={"by": "category", "column": "rider"}, filters=[{"column": "rider", "op": "is not empty"}])
    D.save(tmp_path, {**CK.try_dashboard({"title": "T", "sentence": "S.", "charts": [ch]}, cat, live), "id": "d-1", "status": "live"})
    out = DS.chart_rows(tmp_path, live, cat, "d-1", "c1")
    assert [d["group"] for d in out["data"]] == ["Member", "Casual"] and [r[0] for r in out["rows"]] == ["member", "casual"]


@pytest.mark.parametrize("status", ["live", "draft"])
def test_a_live_dashboard_s_page_is_short_and_a_draft_shows_its_rows(system, status):  # noqa: F811
    s = system
    ch = {"id": "c1", "title": "Busiest docks", "sentence": "Where trips start.", "table": "trips", "measure": {"kind": "count"}, "kind": "table",
          "group": {"by": "category", "column": "dock_from", "top": 2},
          "checks": {"passed": True, "rows": 2, "groups": 7, "columns": ["group", "value"], "first_rows": [["North", 5], ["South", 4]]}}
    D.save(s.ws.root, {"id": "docks-abc123", "title": "Docks", "sentence": "Which docks are busy.", "status": status, "charts": [ch], "dropped": [],
                       "request": "busy docks", "made_by": "Ada", "made_at": "2026-11-10T09:00:00", "version": 2,
                       "revisions": [{"request": "only two", "by": "Ben", "at": "2026-11-10T10:00:00"}],
                       "accepted_by": "Ada", "accepted_at": "2026-11-10T11:00:00"})
    code, page = get(s, "/dashboards/docks-abc123")
    text = visible(page)
    assert code == 200 and "the 2 largest of 7" in text
    if status == "draft":
        assert 'id="previews"' not in page and 'id="lines"' not in page and "Accept" in text
        return
    before, fold = page.split('id="previews"')
    assert '<details class="card sect" id="previews">' in page                          # closed
    assert "North" not in visible(before) and "North" in visible(fold)
    top = visible(before)
    assert "Which docks are busy." in top and "All checks passed" in top and before.count("data-line=") == 1
    assert "Version 2 · in use" in top and "only two" in top and "Version 1" in top and "busy docks" in top
    assert before.index("Open in Grafana") < before.index(">Change<") and 'class="btn primary" href="http' in before


@pytest.mark.parametrize("big", [1501936900.48, 9.3, 17374, 3446653, 0.8, 50.56])
def test_the_last_number_of_the_axis_is_not_cut(big):
    """Brief X6 stage 7: "2,000,000,000" at the end of the axis was cut to "2,000,000"."""
    end = GF.axis_end(big * 1.3, 0.1)
    assert big * 1.3 <= end <= big * 1.3 * 1.41
    for step in (s * 10 ** e for e in range(-3, 10) for s in (1, 2, 2.5, 5)):
        if 3 <= end / step <= 5.5:                                       # the last round number has room for its second half
            assert end - (end // step) * step >= 0.099 * end, (end, step)
