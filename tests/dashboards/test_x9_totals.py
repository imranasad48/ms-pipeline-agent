"""Brief X9, E1: a running total is not added up over days, its changes only when they lead to it, and a chart asks
for the latest day the data has, not for a day by the clock. Local storage and the BigQuery stand-in."""
from __future__ import annotations

import datetime as dt

import pandas as pd
import pytest

from pipeline_agent.dashboards import checks as CK
from pipeline_agent.dashboards import serve as DS
from pipeline_agent.dashboards.catalog import kind_of
from pipeline_agent.detection import config as DC
from pipeline_agent.runtime.storage import charts as C
from tests.storage.conftest import fake_project, make_storage  # noqa: F401

LTC, STAMP = "loaded_at", "2026-11-11T09:00:00+00:00"
DAY0, DAYS = dt.date(2026, 3, 2), 40


def meters(renamed: bool) -> pd.DataFrame:
    """Water meters read every day: what each stands at, and what went through since the day before. ``renamed``:
    one meter carries a new name from the 20th day, and its first "used" is then all it stands at."""
    out = []
    for m in range(4):
        at, before = 100.0 * (m + 1), None
        for i in range(DAYS):
            name = f"m{m}" + ("-new" if renamed and m == 3 and i >= 20 else "")
            at += (i * 7 + m) % 5
            out.append((name, (DAY0 + dt.timedelta(days=i)).isoformat(), at, at - before[1] if before and before[0] == name else at,
                        20.0 + (i * 13 + m * 5) % 9))
            before = (name, at)
    f = pd.DataFrame(out, columns=["meter", "read_on", "stands_at", "used", "pressure"])
    return f.assign(**{LTC: STAMP})


def due() -> pd.DataFrame:
    return pd.DataFrame({"job": ["a", "b", "c"], "due_on": ["2026-04-01", "2026-04-10", "2026-05-01"], LTC: [STAMP] * 3})


@pytest.fixture(params=[False, True], ids=["one name", "renamed"])
def shop(request, make_storage):  # noqa: F811
    st = make_storage()
    st.replace_table("meters", meters(request.param), load_time_column=LTC)
    st.replace_table("due", due(), load_time_column=LTC)
    tables = {}
    for t, times, keys in (("meters", {"read_on"}, [["read_on", "meter"]]), ("due", {"due_on"}, [["job"]])):
        cols = {}
        for c, ty in st.info(t)["columns"]:
            if c != LTC:
                k, typ = kind_of(ty, c in times, [])
                cols[c] = {"name": c.replace("_", " "), "kind": k, "type": typ}
        tables[t] = {"name": t.title(), "rows": st.info(t)["rows"], "columns": cols, "keys": keys}
    cat = {"tables": tables, "links": [], "today": (DAY0 + dt.timedelta(days=DAYS)).isoformat(),      # its file has not come yet
           "limits": DC.load_config(workspace=False).get("running") or {}}
    return st, cat, request.param


def ch(col="used", filters=(), group=None, kind="number", table="meters", **m):
    return {"id": "c1", "title": "T", "sentence": "S.", "table": table, "measure": {"kind": "sum", "column": col, **m} if col else {"kind": "count"},
            "filters": [dict(zip(("column", "op", "value"), f)) for f in filters], "kind": kind, **({"group": group} if group else {})}


def test_the_changes_are_added_up_only_when_they_lead_to_the_running_total(shop):
    st, cat, renamed = shop
    for one in (ch(), ch(kind="bars", group={"by": "category", "column": "meter"})):
        r = CK.run(one, cat, st, drafting=True)
        assert r["passed"] is not renamed, r["reason"]
    if renamed:
        f = meters(True)
        last = f[f.read_on == f.read_on.max()].stands_at.sum()
        assert f"{f.used.sum():,.0f}" in r["reason"] and f"{last:,.0f}" in r["reason"] and '"latest"' in r["reason"]
    assert CK.run(ch(), cat, st)["passed"]                     # one a person accepted already still shows


def test_a_small_gap_between_the_changes_and_the_total_is_a_gap(shop):
    st, cat, renamed = shop
    if renamed:
        return
    f = meters(False)
    f.loc[(f.meter == "m0") & (f.read_on == DAY0.isoformat()), "used"] -= 1.0         # one of about a thousand
    f["stands_at"], f["used"] = f.stands_at + 1000.0, f.used + (f.read_on == DAY0.isoformat()) * 1000.0
    st.replace_table("meters", f, load_time_column=LTC)
    assert not CK.run(ch(), cat, st, drafting=True)["passed"]


def test_a_running_total_is_taken_on_one_day_or_drawn_by_day(shop):
    st, cat, _ = shop
    r = CK.run(ch("stands_at"), cat, st, drafting=True)
    assert not r["passed"] and "running total" in r["reason"]
    week = {"by": "time", "column": "read_on", "grain": "week"}
    assert not CK.run(ch("stands_at", group=week, kind="line"), cat, st, drafting=True)["passed"]
    assert CK.run(ch("stands_at", group={**week, "grain": "day"}, kind="line"), cat, st, drafting=True)["passed"]
    r = CK.run(ch("stands_at", [("read_on", "=", "latest")]), cat, st, drafting=True)
    f = meters(False)
    assert r["passed"] and r["rows"][0][0] == pytest.approx(f[f.read_on == f.read_on.max()].stands_at.sum())


def test_a_number_that_goes_up_and_down_is_added_up_as_before(shop):
    st, cat, _ = shop
    assert CK.run(ch("pressure"), cat, st, drafting=True)["passed"]
    assert CK.run(ch("used", group={"by": "time", "column": "read_on", "grain": "week"}, kind="line"), cat, st, drafting=True)["passed"]


def test_a_check_that_could_not_be_made_says_so(shop):
    st, cat, _ = shop
    t = {**cat["tables"]["meters"], "keys": []}
    r = CK.run(ch(), {**cat, "tables": {**cat["tables"], "meters": t}}, st, drafting=True)
    assert r["passed"] and "could not be checked" in r["checks"][-1]["detail"]


def test_the_latest_day_is_the_newest_the_data_has_whatever_the_clock_says(shop):
    st, cat, _ = shop
    f, last = meters(False), DAY0 + dt.timedelta(days=DAYS - 1)
    r = CK.run(ch("pressure", [("read_on", "=", "latest")]), cat, st, drafting=True)
    assert r["passed"] and r["rows"][0][0] == pytest.approx(f[f.read_on == last.isoformat()].pressure.sum())
    assert f"{last.day} April 2026" in r["left_out"]                # the page says which day that is
    r = CK.run(ch(None, [("read_on", ">", "latest-7")]), cat, st, drafting=True)
    assert r["rows"][0][0] == 7 * 4
    share = {**ch(None), "measure": {"kind": "share", "where": {"column": "read_on", "op": "=", "value": "latest"}}}
    assert CK.run(share, cat, st, drafting=True)["rows"][0][0] == pytest.approx(100.0 / DAYS)


def test_a_day_that_is_still_to_come_is_not_the_latest(shop):
    st, cat, _ = shop                                              # the workspace's day is 11 April
    assert CK.run(ch(None, [("due_on", "=", "latest")], table="due"), cat, st, drafting=True)["rows"][0][0] == 1
    assert CK.run(ch(None, [("due_on", "<", "latest")], table="due"), cat, st, drafting=True)["rows"][0][0] == 1


def test_a_new_chart_does_not_ask_for_yesterday_by_the_clock(shop):
    st, cat, _ = shop
    for said in ("today", "today-1"):
        r = CK.run(ch("pressure", [("read_on", "=", said)]), cat, st, drafting=True)
        assert not r["passed"] and '"latest"' in r["reason"]
    late = {**cat, "today": "2026-04-10"}
    assert CK.run(ch(None, [("due_on", "=", "today")], table="due"), late, st, drafting=True)["passed"]     # days to come: the clock is meant
    assert CK.run(ch("pressure", [("read_on", "=", "today-2")]), cat, st)["passed"]                         # accepted already


def test_the_kept_rows_of_a_chart_on_the_latest_day_are_not_kept_past_the_day():
    assert C.uses_today(ch("pressure", [("read_on", "=", "latest")]))
    assert [C.latest_back(x) for x in ("latest", " Latest - 7 days", "latest+1", "2026-01-01", None)] == [0, 7, None, None, None]
    assert DS.uses_today is C.uses_today


def test_the_catalog_knows_what_identifies_a_row_and_the_numbers_are_the_workspaces_own(tmp_path, monkeypatch):
    import types

    from pipeline_agent import workspace as W
    from pipeline_agent.dashboard.ui import relmap as RM
    from pipeline_agent.dashboards import catalog as DK
    (tmp_path / "d").mkdir()
    ws = W.init(tmp_path / "ws", data_root=tmp_path / "d", name="acme")
    ws.thresholds.write_text(ws.thresholds.read_text().replace("moves_min: 30\n", "moves_min: 12\n"))
    monkeypatch.setattr(RM, "links", lambda w: {"points": []})
    live = types.SimpleNamespace(info=lambda t: {"columns": [("meter", "TEXT"), ("read_on", "TEXT")], "rows": 1}, head=lambda t, n: None)
    contract = {"checks": [{"type": "unique", "params": {"columns": ["read_on", "meter"]}}, {"type": "row_count", "params": {}}]}
    w = types.SimpleNamespace(ws=ws, tables=[{"table": "meters", "name": "Meters", "pipeline_id": "p"}], contracts={"p": contract},
                              column_name=lambda k, t, c: c)
    cat = DK.build(w, live)
    assert cat["tables"]["meters"]["keys"] == [["read_on", "meter"]] and cat["limits"]["moves_min"] == 12
