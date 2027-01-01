"""Brief AC2, stage 2: a fixed rule knows which figures may be added, averaged or counted once more, and it is asked after
every load. Invented data: a library's visits and the members' cards, whose numbers begin again every year."""
from __future__ import annotations

import json
import statistics

import pandas as pd
import pytest

from pipeline_agent import plain
from pipeline_agent.dashboards import again as AG
from pipeline_agent.dashboards import catalog as DC
from pipeline_agent.dashboards import checks as CK
from pipeline_agent.dashboards.catalog import kind_of
from pipeline_agent.dashboards import definition as D
from pipeline_agent.dbt import engine as E
from tests.dashboard.test_ui import get, system, visible  # noqa: F401
from tests.storage.conftest import fake_project, make_storage  # noqa: F401

STAMP = "2027-03-05T09:00:00+00:00"
RAW = {"sources": [{"id": "visits", "expected_schema": {"card": "int64", "desk": "string", "hours": "float64", "fee": "float64"}, "path_pattern": "v"},
                   {"id": "desks", "expected_schema": {"desk": "string", "seats": "int64"}, "path_pattern": "d"}]}


# ------------------------------------------------------------------ what kind of figure a column is, from the query
def made(tmp_path, sql, columns):
    from pipeline_agent.dbt import figures as FG
    eng = E.DuckEngine({}, "p", tmp_path / "e")
    return FG.made(sql, RAW, [[c, "float64"] for c in columns], lambda q: eng._helper({"op": "do", "steps": [{"parse": q}]})["parse"])


SQL = """with r as (select _period as day, desk, hours, row_number() over (partition by _period, desk order by hours) as rn,
  count(*) over (partition by _period, desk) as n from "c"."visits"),
mid as (select day, desk, avg(hours) as typical from r where rn in (cast(floor((n + 1) / 2.0) as int), cast(floor((n + 2) / 2.0) as int)) group by day, desk),
s as (select _period as day, desk, count(*) as visits, count(distinct card) as members, sum(fee) as money, avg(hours) as mean_hours,
  max(hours) as longest, sum(case when fee is null then 1 else 0 end) as free from "c"."visits" group by _period, desk)
select s.day, s.desk, s.visits, s.members, round(s.money, 2) as money, cast(s.mean_hours as double) as mean_hours, coalesce(mid.typical, 0) as typical, s.longest,
  s.free * 100.0 / nullif(s.visits, 0) as free_share, s.money / 100 as hundreds, d.seats, s.visits + s.free as both_counts
from s left join mid on mid.day = s.day and mid.desk = s.desk left join "c"."desks" d on d.desk = s.desk"""


def test_the_kind_of_every_figure_is_read_from_the_query(tmp_path):
    want = {"day": "row", "desk": "row", "visits": "total", "members": "different", "money": "total", "mean_hours": "average", "typical": "middle",
            "longest": "least", "free_share": "rate", "hundreds": "total", "seats": "row", "both_counts": "total"}
    got = made(tmp_path, SQL, list(want))
    assert {c: d["how"] for c, d in got.items()} == want
    assert got["typical"]["of"] == ["visits", "hours"] and got["members"]["of"] == ["visits", "card"] and got["day"]["of"] == ["visits", "_period"]


@pytest.mark.parametrize("sql, want", [
    ('select median(hours) as x from "c"."visits"', "middle"),
    ('select quantile_cont(hours, 0.5) as x from "c"."visits"', "middle"),
    ('select max(m) as x from (select desk, avg(hours) as m from "c"."visits" group by desk) t', "average"),      # carried on, it stays what it is
    ('select sum(m) as x from (select desk, avg(hours) as m from "c"."visits" group by desk) t', "several"),
    ('select avg(case when p in (2, 3) then hours end) as x from (select hours, case when hours is not null then row_number() over (order by hours) end as p '
     'from "c"."visits") t', "middle"),
    ('select fee / hours as x from "c"."visits"', "row"),                                                              # of one row: may be averaged
    ('select fee as x from "c"."visits" union all select seats from "c"."desks"', "row"),
    ('select sum(hours) over (partition by desk) as x from "c"."visits"', None),                                       # not followed: nothing is said
    ('select (select count(*) from "c"."desks") as x from "c"."visits"', None)])
def test_other_ways_of_writing_it(tmp_path, sql, want):
    assert (made(tmp_path, sql, ["x"]).get("x") or {}).get("how") == want


# ------------------------------------------------------------------ the rule, on both storages
def visits(years) -> pd.DataFrame:
    """One row per card number and year; the numbers begin again every year."""
    return pd.DataFrame([(y, f"{y}-06-{1 + n % 20:02d}", n, "AB"[n % 3 == 0], float(n * n % 17 + (30 if n > 27 else 0))) for y in years for n in range(1, 31)],
                        columns=["year", "on_day", "card", "desk", "hours"])


@pytest.fixture
def library(make_storage):  # noqa: F811
    def build(years=(2025, 2026)):
        v = visits(years)
        d = v.groupby(["on_day", "desk"], as_index=False).agg(typical=("hours", "median"), visits=("hours", "size"))
        st = make_storage()
        tables = {}
        for t, f, keys, facts in (
                ("visits", v, [["year", "card"]], {"card": {"made": "row", "of": ["cards", "card"], "within": ["year"]}, "hours": {"made": "row", "of": ["cards", "hours"]},
                                                  "year": {"made": "row", "of": ["cards", "_period"]}}),
                ("days", d, [["on_day", "desk"]], {"typical": {"made": "middle", "of": ["cards", "hours"]}, "visits": {"made": "total"}})):
            st.replace_table(t, f.assign(loaded_at=STAMP), load_time_column="loaded_at")
            cols = {}
            for c, ty in st.info(t)["columns"]:
                if c != "loaded_at":
                    k, typ = kind_of(ty, c == "on_day", [])
                    cols[c] = {"name": c.replace("_", " "), "kind": k, "type": typ, **facts.get(c, {})}
            tables[t] = {"name": t.title(), "rows": len(f), "columns": cols, "keys": keys}
        return st, {"tables": tables, "links": [], "today": "2027-01-01", "limits": {}}, v, d
    return build


def ch(table, kind, column, group=None, filters=(), **more):
    return {"id": "c1", "title": "T", "sentence": "S.", "table": table, "measure": {"kind": kind, "column": column, **more},
            "kind": "bars" if group else "number", "filters": [dict(zip(("column", "op", "value"), f)) for f in filters],
            **({"group": {"by": "category", "column": group}} if group else {})}


@pytest.mark.parametrize("drafting", [True, False])
def test_a_middle_value_is_not_averaged_or_added(library, drafting):
    st, cat, v, d = library()
    how = {"drafting": drafting, "after_load": not drafting}
    for kind in ("avg", "sum", "median"):
        for group in (None, "desk"):
            r = CK.run(ch("days", kind, "typical", group), cat, st, **how)
            assert not r["passed"] and "a middle value already" in r["reason"] and "'visits', column 'hours'" in r["reason"], (kind, group, r["reason"])
            assert "'visits'" not in AG.for_reader(r["reason"])
    assert CK.run(ch("days", "max", "typical", "desk"), cat, st, **how)["passed"]                   # the highest of them is what it says
    assert CK.run(ch("days", "sum", "visits", "desk"), cat, st, **how)["passed"]                    # counts add up
    assert CK.run(ch("days", "avg", "visits", "desk"), cat, st, **how)["passed"]                    # so many visits a day
    one = CK.run(ch("days", "avg", "typical", "desk", [("on_day", "=", "2025-06-04")]), cat, st, **how)
    assert one["passed"], one["reason"]                                                             # one row in each bar: only shown


def test_the_middle_value_is_worked_out_from_the_rows(library):
    st, cat, v, _ = library()
    r = CK.run(ch("visits", "median", "hours", "desk"), cat, st, drafting=True)
    assert r["passed"], r["reason"]
    assert dict(r["rows"]) == {k: statistics.median(g.hours) for k, g in v.groupby("desk")} and r["total"] == statistics.median(v.hours)
    r = CK.run(ch("visits", "median", "hours", None, [("year", "=", 2026)]), cat, st)
    assert r["passed"] and r["rows"] == [[statistics.median(v[v.year == 2026].hours)]]


def test_a_number_that_begins_again_is_counted_with_what_it_belongs_to(library):
    st, cat, v, _ = library()
    r = CK.run(ch("visits", "count_distinct", "card", "desk"), cat, st)
    assert not r["passed"] and "another row, counted here as one" in r["reason"] and "['year']" in r["reason"]
    r = CK.run(ch("visits", "count_distinct", "card", "desk") | {"measure": {"kind": "count_distinct", "column": "card", "with": ["year"]}}, cat, st)
    assert r["passed"] and dict(r["rows"]) == dict(v.groupby("desk").size())
    assert CK.run(ch("visits", "count_distinct", "card", "year"), cat, st)["passed"]                # within one year the number is enough
    assert CK.run(ch("visits", "count_distinct", "card", None, [("year", "=", 2026)]), cat, st)["passed"]
    assert CK.run(ch("visits", "count_distinct", "desk"), cat, st)["passed"]


def test_what_a_number_belongs_to_comes_from_the_declarations():
    from pipeline_agent.detection.manifest import compile_source

    def spec(**more):
        return compile_source({"id": "cards", "format": "csv", "path_pattern": "${DATA_ROOT}/c_{YYYY}-{MM}-{DD}.csv", "unique": [["card"]],
                               "schedule": {"cadence": "daily", "period": "filename", "available_after_hours": 24}, "expected_schema": {"card": "int64"}, **more})
    cols = {"card": {"made": "row", "of": ["cards", "card"], "kind": "number"}, "year": {"made": "row", "of": ["cards", "_period"], "kind": "number"},
            "word": {"made": "row", "of": ["cards", "word"], "kind": "text"}}
    key = [["year", "card", "word"]]
    assert AG.parts_of(key, cols, {"cards": spec()}) == {"card": ["year"]}
    assert AG.parts_of(key, cols, {"cards": spec(delivery="snapshot", max_unchanged_periods="learned")}) == {}    # the same record, sent again
    assert AG.parts_of(key, cols, {"cards": spec()}, {("cards", "card")}) == {}                      # another source knows it by this number
    assert AG.parts_of([["card"]], cols, {"cards": spec()}) == {}                                     # it names a row alone
    assert AG.parts_of([["card", "word"]], cols, {"cards": spec()}) == {}                             # entries of one card


def test_a_chart_of_one_delivery_says_which_one_or_follows_the_newest(library):
    """A chart fixed to the year of the first file goes on showing that year when the next has come."""
    st, cat, v, _ = library()
    def year(value, sentence="Visits by desk."):
        return {**ch("visits", "count", None, "desk", [("year", "=", value)]), "measure": {"kind": "count"}, "sentence": sentence}
    for drafting, value, sentence, right in ((True, 2026, "Visits by desk.", False), (True, 2026, "Visits by desk in 2026.", True), (True, "latest", "Visits by desk.", True),
                                             (False, 2025, "Visits by desk.", False), (False, 2026, "Visits by desk.", True), (False, 2025, "Visits in 2025.", True)):
        r = CK.run(year(value, sentence), cat, st, drafting=drafting, after_load=not drafting)
        assert r["passed"] is right, (value, sentence, r["reason"])
        if not right:
            assert "does not say so" in r["reason"] and '"latest"' not in AG.for_reader(r["reason"])
    assert dict(CK.run(year("latest"), cat, st)["rows"]) == dict(v[v.year == 2026].groupby("desk").size())


# ------------------------------------------------------------------ asked again after every load
def test_a_chart_that_is_wrong_since_a_load_is_not_shown_and_told_until_it_is_right(system, monkeypatch):  # noqa: F811
    from pipeline_agent.dashboards import agent as DA
    from pipeline_agent.dashboards import grafana as GF
    from pipeline_agent.dbt import derived as DV
    s = system
    fares = {"id": "c1", "title": "Fares", "sentence": "All fares together.", "table": "trips", "measure": {"kind": "sum", "column": "fare_eur"}, "kind": "number"}
    rides = {"id": "c2", "title": "Rides a day", "sentence": "Rides each day.", "table": "trips", "measure": {"kind": "count"}, "kind": "line",
             "group": {"by": "time", "column": "started_at", "grain": "day"}}
    D.save(s.ws.root, {"id": "trips-1", "title": "Trips", "sentence": "How they go.", "status": "draft", "charts": [fares, rides]})
    DA.accept(s.ws.root, "trips-1", "Ada")
    f = GF.dashboards_dir(s.ws.root) / "trips-1.json"

    def load():                                                    # what a load leaves: another state of the tables
        s.svc._dashboards_key = None
        DC._KEPT.clear()
        s.svc.deliver_alerts()
        s.svc.life.apply_run_health("trips", DA.findings(s.ws.root, "trips"), sources=("warehouse.trips",))
        return {p["title"]: p for p in json.loads(f.read_text())["panels"] if p.get("title")}
    accepted = load()
    assert accepted["Fares"]["type"] == "stat" and DA.state(s.ws.root) == {}
    monkeypatch.setattr(DV, "of", lambda *a: {"made": {"fare_eur": {"how": "average"}}})       # what the table holds is another figure now
    now = load()
    assert now["Fares"]["type"] == "text" and "Not shown" in now["Fares"]["options"]["content"] and "an average already" in now["Fares"]["options"]["content"]
    assert now["Rides a day"] == accepted["Rides a day"]
    [inc] = s.store.incidents("check_id LIKE 'run_health.chart_not_right%'")
    assert inc["status"] != "resolved" and "“Fares” of the dashboard “Trips” is not right with the data of now" in plain.seen(inc)
    assert "once the chart is right" in plain.not_settled(inc) and "its schedule" not in visible(get(s, "/")[1])
    code, _ = get(s, "/reporting/dashboards/trips-1/charts/c1")
    assert code != 200                                              # no figure leaves the system
    page = visible(get(s, "/dashboards/trips-1")[1])
    assert "Not shown since" in page and "Ask for a change" in page and "“Fares”" in visible(get(s, "/")[1])
    monkeypatch.undo()
    assert load() == accepted and DA.state(s.ws.root) == {}
    assert s.store.incident(inc["incident_id"])["status"] == "resolved"


def test_a_storage_that_does_not_answer_says_nothing_about_a_chart(library):
    st, cat, _, _ = library()

    class Gone:
        def __getattr__(self, name):
            return getattr(st, name)

        def select(self, *a, **k):
            raise OSError("the storage is busy")
    r = CK.run(ch("visits", "count", None) | {"measure": {"kind": "count"}}, cat, Gone())
    assert not r["passed"] and r["unasked"]
    assert not CK.run(ch("days", "avg", "typical"), cat, st)["unasked"]
