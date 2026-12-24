"""Dashboards, stage 2 of brief X3: a chart is a structured definition, the storage layer writes its
one read-only SELECT, and fixed checks decide whether it may be shown. Every test that takes
``make_storage`` runs on the local backend and on the BigQuery stand-in (tests/storage/fake_bigquery.py)."""
from __future__ import annotations

import datetime as dt
import json

import pandas as pd
import pytest

from pipeline_agent import guarantees as G
from pipeline_agent.dashboard import query as Q
from pipeline_agent.dashboards import checks as CK
from pipeline_agent.dashboards import definition as D
from pipeline_agent.dashboards import serve as DS
from pipeline_agent.dashboards.catalog import kind_of
from pipeline_agent.runtime.storage import charts as C
from tests.storage.conftest import fake_project, make_storage  # noqa: F401  (the fixtures, both backends)

LTC = "loaded_at"
STAMP = "2026-11-11T09:00:00+00:00"
MEMBERS = ["member", "casual", "member", "member", "casual", "member", "casual", "member", None, "member"]


def rides():
    n = 40
    return pd.DataFrame({
        "ride_id": [f"r{i}" for i in range(n)],
        "station_id": [f"s{i % 4}" for i in range(n)],
        "started_at": pd.to_datetime([dt.datetime(2026, 10, 1, 8) + dt.timedelta(days=i * 1.5, hours=i % 5)
                                      for i in range(n)]),
        "minutes": [float(5 + (i * 7) % 23) for i in range(n)],
        "rider": [MEMBERS[i % 10] for i in range(n)],
        "empty": [None] * n,
        LTC: [STAMP] * n})


def stations():
    return pd.DataFrame({"station_id": ["s0", "s1", "s2", "s3"], "city": ["Oslo", "Oslo", "Bergen", "Tromsø"],
                         LTC: [STAMP] * 4})


@pytest.fixture
def live(make_storage):
    st = make_storage()
    st.replace_table("rides", rides(), load_time_column=LTC)
    st.replace_table("stations", stations(), load_time_column=LTC)
    st.replace_table("secret", pd.DataFrame({"x": ["no"], LTC: [STAMP]}), load_time_column=LTC)
    return st


def catalog(st) -> dict:
    """What dashboards/catalog.py works out, for these two tables (the contract says started_at is a time)."""
    out = {}
    for t, times in (("rides", {"started_at"}), ("stations", set())):
        info = st.info(t)
        cols = {}
        for c, ty in info["columns"]:
            if c == LTC:
                continue
            k, typ = kind_of(ty, c in times, [])
            cols[c] = {"name": c.replace("_", " "), "kind": k, "type": typ}
        out[t] = {"name": t.title(), "rows": info["rows"], "columns": cols}
    return {"tables": out, "links": [{"from": "rides", "column": "station_id", "to": "stations",
                                      "to_column": "station_id", "why": ""}]}


def chart(**k) -> dict:
    base = {"id": "c1", "title": "Rides", "sentence": "How many rides there were.", "table": "rides",
            "measure": {"kind": "count"}, "kind": "number"}
    base.update(k)
    return base


def frame():
    f = rides()
    f["started_at"] = pd.to_datetime(f["started_at"])
    return f


# ------------------------------------------------------------------ what an independent computation says
def independent(ch: dict) -> list:
    """The chart's numbers worked out with pandas, from the frames themselves (no SQL)."""
    f = frame().merge(stations(), on="station_id", how="left") if ch.get("joins") else frame()
    f = f.rename(columns={"city": "stations.city"})
    for flt in ch.get("filters") or []:
        f = f[f[flt["column"]] == flt["value"]]
    m = ch["measure"]

    def measure(g):
        k = m["kind"]
        if k == "count":
            return len(g)
        if k == "share":
            w = m["where"]
            return 100.0 * (g[w["column"]] == w["value"]).sum() / len(g)
        col = g[m["column"]]
        if m.get("times"):
            col = col * g[m["times"]]
        return {"count_distinct": col.nunique, "sum": col.sum, "avg": col.mean, "min": col.min, "max": col.max}[k]()
    g = ch.get("group")
    if not g:
        return [[measure(f)]]
    if g["by"] == "time":
        t = f[g["column"]]
        key = {"day": t.dt.strftime("%Y-%m-%d"),
               "week": (t - pd.to_timedelta(t.dt.weekday, unit="D")).dt.strftime("%Y-%m-%d"),
               "month": t.dt.strftime("%Y-%m-01")}[g["grain"]]
        return [[k, measure(x)] for k, x in sorted(f.groupby(key), key=lambda kv: kv[0])]
    out = [[k, measure(x)] for k, x in f.groupby(f[g["column"]].astype(str))]
    out.sort(key=lambda r: (-r[1], r[0]))
    return out[: g.get("top") or len(out)]


CHARTS = [
    chart(),
    chart(measure={"kind": "count_distinct", "column": "station_id"}),
    chart(measure={"kind": "sum", "column": "minutes"}, group={"by": "time", "column": "started_at", "grain": "month"},
          kind="line"),
    chart(measure={"kind": "avg", "column": "minutes"}, group={"by": "time", "column": "started_at", "grain": "week"},
          kind="line"),
    chart(measure={"kind": "count"}, group={"by": "time", "column": "started_at", "grain": "day"}, kind="bars"),
    chart(measure={"kind": "max", "column": "minutes"}, group={"by": "category", "column": "station_id"}, kind="bars"),
    chart(measure={"kind": "min", "column": "minutes"}, group={"by": "category", "column": "station_id", "top": 2},
          kind="table"),
    chart(measure={"kind": "share", "where": {"column": "rider", "op": "=", "value": "member"}}),
    chart(measure={"kind": "share", "where": {"column": "rider", "op": "=", "value": "casual"}},
          group={"by": "category", "column": "station_id"}, kind="bars"),
    chart(measure={"kind": "count"}, group={"by": "category", "column": "stations.city"}, joins=["stations"],
          kind="bars"),
    chart(measure={"kind": "sum", "column": "minutes"}, filters=[{"column": "station_id", "op": "=", "value": "s1"}]),
    chart(measure={"kind": "sum", "column": "minutes", "times": "minutes"}, group={"by": "category", "column": "station_id"},
          kind="bars"),
]


@pytest.mark.parametrize("i", range(len(CHARTS)))
def test_every_kind_of_chart_passes_its_checks_and_gives_the_numbers_an_independent_computation_gives(live, i):
    ch = CHARTS[i]
    r = CK.run(ch, catalog(live), live)
    assert r["passed"], r["checks"]
    assert [c["id"] for c in r["checks"]] == [k for k, _ in CK.CHECKS]
    want = independent(ch)
    got = r["rows"]
    assert len(got) == len(want), (got, want)
    for g, w in zip(got, want):
        assert [str(x) for x in g[:-1]] == [str(x) for x in w[:-1]]
        assert g[-1] == pytest.approx(w[-1])


def test_the_query_is_written_by_the_compiler_and_carries_no_value_of_the_definition(live):
    sneaky = "s1'; DROP TABLE rides; --"
    q = C.compile_chart(chart(filters=[{"column": "station_id", "op": "=", "value": sneaky}]), catalog(live),
                        live.chart_engine())
    assert sneaky not in q.sql and "DROP" not in q.sql
    assert ("p0", sneaky) in q.params
    assert q.sql.lstrip().upper().startswith("SELECT") and ";" not in q.sql
    r = CK.run(chart(filters=[{"column": "station_id", "op": "=", "value": sneaky}]), catalog(live), live)
    assert not r["passed"] and r["checks"][-1]["id"] == "filled"     # no ride matched: nothing to show
    assert live.info("rides")["rows"] == 40                      # nothing was changed


@pytest.mark.parametrize("bad,why", [
    (chart(table="nope"), "is not a ready table"),
    (chart(table="secret"), "is not a ready table"),
    (chart(measure={"kind": "sum", "column": "rider"}), "holds text, not number"),
    (chart(measure={"kind": "avg", "column": "nope"}), "there is no column 'nope'"),
    (chart(group={"by": "time", "column": "rider", "grain": "day"}, kind="line"), "not time"),
    (chart(kind="line"), "needs a grouping"),
    (chart(joins=["secret"]), "does not point to 'secret'"),
    (chart(measure={"kind": "share"}), "a share needs a condition"),
    (chart(kind="pie"), "is not a kind of chart"),
    (chart(measure={"kind": "sql", "column": "x"}), "is not a measure"),
])
def test_a_chart_that_is_not_valid_is_dropped_with_its_reason_and_nothing_runs(live, make_storage, bad, why):
    before = list(make_storage.project.jobs)
    r = CK.run(bad, catalog(live), live)
    assert not r["passed"] and why in r["reason"]
    assert [c["id"] for c in r["checks"]] == ["valid"] and r["sql"] == ""
    assert make_storage.project.jobs == before                    # not one query was sent


def test_a_measure_whose_column_is_entirely_empty_is_not_shown(live):
    cat = catalog(live)
    r = CK.run(chart(measure={"kind": "count_distinct", "column": "empty"}), cat, live)
    assert not r["passed"] and r["checks"][-1]["id"] == "filled"


def test_a_chart_with_no_row_is_not_shown(live):
    r = CK.run(chart(group={"by": "category", "column": "rider"}, kind="bars",
                     filters=[{"column": "station_id", "op": "=", "value": "nowhere"}]), catalog(live), live)
    assert not r["passed"] and r["checks"][-1]["id"] == "runs" and "no row" in r["reason"]


@pytest.mark.parametrize("kind,total,groups,ok", [
    ("count", [40, 40], [3, 40, 5, 20, 0, 40], True),
    ("count", [40, 40], [3, 39, 5, 20, 0, 40], False),            # the groups do not add up to the total
    ("count", [41, 41], [1, 41, 41, 41, 0, 41], False),           # more than the table's rows
    ("sum", [10.5, 3], [2, 10.5, 4.0, 6.5, 0, 3], True),
    ("sum", [10.5, 3], [2, 11.5, 4.0, 7.5, 0, 3], False),
    ("min", [2.0, 9], [3, 9.0, 2.0, 4.0, 0, 9], True),
    ("min", [1.0, 9], [3, 9.0, 2.0, 4.0, 0, 9], False),
    ("max", [4.0, 9], [3, 9.0, 2.0, 4.0, 0, 9], True),
    ("avg", [5.0, 4], [2, 9.0, 3.0, 6.0, 20.0, 4], True),         # (3*2 + 7*2)/4 = 5
    ("avg", [6.0, 4], [2, 9.0, 3.0, 6.0, 20.0, 4], False),
    ("share", [50.0, 4], [2, 100.0, 0.0, 100.0, 200.0, 4], True),
    ("share", [120.0, 4], [1, 120.0, 120.0, 120.0, 480.0, 4], False),
    ("count_distinct", [4, 40], [3, 6, 1, 4, 0, 40], True),
    ("count_distinct", [4, 40], [3, 6, 1, 5, 0, 40], False),      # a group has more than the whole
    ("count_distinct", [7, 40], [3, 6, 1, 4, 0, 40], False),      # the groups together have fewer
])
def test_the_numbers_must_reconcile(kind, total, groups, ok):
    ch = {"measure": {"kind": kind}}
    passed, detail = CK.reconcile(ch, total, [40, 40], groups)
    assert passed is ok, detail


def test_a_count_over_the_table_rows_or_a_share_outside_0_to_100_never_passes_ungrouped():
    assert not CK.reconcile({"measure": {"kind": "count"}}, [41, 41], [40, 40], None)[0]
    assert not CK.reconcile({"measure": {"kind": "share"}}, [100.5, 4], [40, 40], None)[0]
    assert CK.reconcile({"measure": {"kind": "share"}}, [100.0, 4], [40, 40], None)[0]


def test_a_check_that_fails_on_the_real_rows_drops_the_chart(live, monkeypatch):
    """The reconciliation check sees the rows the storage gives: a storage that gives a wrong total
    (a stand-in for any engine fault) gets the chart dropped, not shown."""
    real = live.select

    def wrong(sql, params, tables, **k):
        out = real(sql, params, tables, **k)
        if "COUNT(*) AS n_groups" in sql:
            out["rows"] = [[out["rows"][0][0], (out["rows"][0][1] or 0) + 1, *out["rows"][0][2:]]]
        return out
    monkeypatch.setattr(live, "select", wrong)
    r = CK.run(CHARTS[4], catalog(live), live)
    assert not r["passed"] and r["checks"][-1]["id"] == "reconciles"


def test_the_draft_keeps_the_charts_that_pass_and_lists_the_others_with_their_reason(live):
    doc = {"title": "Rides", "sentence": "Rides.", "charts": [CHARTS[0], chart(id="c2", measure={"kind": "sum", "column": "rider"})]}
    out = CK.try_dashboard(doc, catalog(live), live)
    assert [c["id"] for c in out["charts"]] == ["c1"]
    assert out["charts"][0]["checks"]["passed"] and out["charts"][0]["checks"]["first_rows"] == [[40]]
    [d] = out["dropped"]
    assert d["chart"]["id"] == "c2" and "holds text" in d["reason"]


# ------------------------------------------------------------------ only the live ready layer, read-only
def test_the_local_select_reads_only_the_tables_it_names_and_changes_nothing(make_storage, live):
    if make_storage.backend != "local":
        pytest.skip("the local file's own guard")
    with pytest.raises(PermissionError):
        live.select('SELECT * FROM "secret"', [], ["rides"])
    for bad in ('DELETE FROM "rides"', 'DROP TABLE "rides"', "ATTACH DATABASE ':memory:' AS x",
                'UPDATE "rides" SET minutes = 0', 'CREATE TABLE z (a)'):
        with pytest.raises(Exception):
            live.select(bad, [], ["rides"])
    assert live.info("rides")["rows"] == 40 and "z" not in live.tables()


def test_the_bigquery_select_names_only_live_tables_runs_a_dry_run_first_and_is_labelled(make_storage, live):
    if make_storage.backend != "bigquery":
        pytest.skip("the warehouse's own guard")
    with pytest.raises(PermissionError):
        live.select("SELECT * FROM `fake-project.pa_ws_live.secret`", [], ["rides"])
    with pytest.raises(PermissionError):
        live.select("SELECT * FROM `fake-project.pa_ws_test.rides`", [], ["rides"])
    jobs = make_storage.project.jobs
    n = len(jobs)
    assert CK.run(CHARTS[2], catalog(live), live)["passed"]
    mine = jobs[n:]
    assert mine[0][0] == "select-dry" and mine[1][0] == "select"          # a dry run, then the query
    assert all(j[3] == {"pa_actor": "dashboards"} for j in mine)


def test_on_bigquery_a_chart_that_would_scan_more_than_100_mb_is_refused_before_it_runs(make_storage, live):
    if make_storage.backend != "bigquery":
        pytest.skip("only a warehouse bills what it scans")
    make_storage.project.scan_bytes = 150 * 1000 * 1000
    n = len(make_storage.project.jobs)
    r = CK.run(CHARTS[2], catalog(live), live)
    assert not r["passed"] and r["checks"][-1]["id"] == "scan" and "150.0 MB" in r["reason"]
    assert [j[0] for j in make_storage.project.jobs[n:]] == ["select-dry"]          # nothing was run
    assert CK.MAX_SCAN_BYTES == 100 * 1000 * 1000


# ------------------------------------------------------------------ the definition
def test_the_definition_has_no_field_for_sql_and_at_most_ten_charts():
    fields = set(D.SCHEMA["properties"]["charts"]["items"]["properties"])
    assert not any("sql" in f or "query" in f for f in fields)
    assert D.SCHEMA["properties"]["charts"]["maxItems"] == D.MAX_CHARTS == 10
    assert "at most 10 charts" in " ".join(D.errors({"title": "t", "sentence": "s", "charts": [{}] * 11}, {}))
    assert D.errors({"title": "", "sentence": "s", "charts": []}, {}) == ["the dashboard has no title",
                                                                       "the dashboard has no chart"]


def test_the_guarantees_say_charts_are_checked_and_ai_never_writes_their_query():
    said = {t: (d, w) for t, d, w in G.NEVER}
    d, w = said["Show a chart whose numbers it has not checked"]
    assert f"{len(CK.CHECKS)} fixed checks" in d
    for _, check in CK.CHECKS:
        assert check.lower() in w.lower()
    assert "Use AI to write the query behind a chart" in said
    assert "compile_chart" in said["Use AI to write the query behind a chart"][1]


def test_a_time_column_kept_as_text_is_still_a_time_column():
    assert kind_of("TEXT", True, []) == ("time", "text")                  # the contract says so
    assert kind_of("TEXT", False, ["2026-11-11", "2026-11-12T08:00:00"]) == ("time", "text")
    assert kind_of("TEXT", False, ["2026-11-11", "soon"]) == ("text", "text")
    assert kind_of("DATETIME", False, []) == ("time", "datetime")
    assert kind_of("REAL", False, []) == ("number", "real")


# ------------------------------------------------------------------ serving one chart's rows
def _dash(root, status="draft", charts=None):
    doc = {"id": "rides-abc123", "title": "Rides", "sentence": "Rides.", "status": status,
           "charts": charts or [CHARTS[2], dict(CHARTS[5], id="c2")]}
    return D.save(root, doc)


def test_a_chart_is_served_cached_until_its_table_is_loaded_again_and_logged_as_the_dashboards(live, tmp_path):
    DS.forget_identities()
    root = tmp_path / "ws"
    _dash(root)
    log = tmp_path / "query_log.db"
    cat = catalog(live)
    one = DS.chart_rows(root, live, cat, "rides-abc123", "c1", log_db=log)
    assert not one["cached"] and one["columns"] == ["group", "value"] and one["data"][0]["group"] == "2026-10-01"
    again = DS.chart_rows(root, live, cat, "rides-abc123", "c1", log_db=log)
    assert again["cached"] and again["rows"] == one["rows"]
    live.replace_table("rides", rides().head(10), load_time_column=LTC)               # the next load
    DS.forget_identities()
    fresh = DS.chart_rows(root, live, catalog(live), "rides-abc123", "c1", log_db=log)
    assert not fresh["cached"] and fresh["rows"] != one["rows"]
    people = Q.load_log(log)
    assert people["rows"] == [] and people["totals"]["dashboards"] == 2 and people["totals"]["system"] == 2


def test_a_time_range_narrows_a_chart_over_time(live, tmp_path):
    DS.forget_identities()
    root = tmp_path / "ws"
    _dash(root)
    out = DS.chart_rows(root, live, catalog(live), "rides-abc123", "c1", DS.day_range("2026-10-01", "2026-10-31"))
    assert [r[0] for r in out["rows"]] == ["2026-10-01"]
    with pytest.raises(ValueError):
        DS.day_range("2026-10-31", "2026-10-01")
    with pytest.raises(ValueError):
        DS.day_range("yesterday", "2026-10-01")


def test_only_a_draft_or_a_live_dashboard_is_served(live, tmp_path):
    root = tmp_path / "ws"
    _dash(root, status="removed")
    with pytest.raises(DS.NotServed):
        DS.chart_rows(root, live, catalog(live), "rides-abc123", "c1")
    _dash(root, status="live")
    with pytest.raises(DS.NotServed):
        DS.chart_rows(root, live, catalog(live), "rides-abc123", "nope")
    with pytest.raises(DS.NotServed):
        DS.chart_rows(root, live, catalog(live), "../../etc", "c1")
    assert DS.chart_rows(root, live, catalog(live), "rides-abc123", "c2")["kind"] == "bars"
    assert json.loads(json.dumps(DS.cache_state(root), default=str))[0]["chart"] == "c2"
