"""Brief AC, stage 1: rows in = rows out for every table, or the difference is listed with its rule and count."""
from __future__ import annotations

import pytest

from pipeline_agent.dbt import engine as E
from pipeline_agent.dbt import flow as FL
from pipeline_agent.runtime import metadata as M
from tests.bikeshare.world import D
from tests.dbt.test_x9_new_rows import loaded       # noqa: F401  (fixture)


@pytest.fixture
def shop(tmp_path):
    """100 sales, 20 of them void, of shops 0 to 3; shop 1 is written twice, 2 and 3 are unknown, 9 sold nothing."""
    eng = E.DuckEngine({}, "p", tmp_path / "e")

    def do(steps):
        return eng._helper({"op": "do", "steps": steps})
    do([{"sql": "create schema cleaned"},
        {"sql": "create table cleaned.sales as select i as id, i % 4 as shop, i as amount, "
                "case when i % 5 = 0 then 'void' else 'ok' end as state from range(100) t(i)"},
        {"sql": "create table cleaned.shops as select * from (values (0,'a'),(1,'b'),(1,'bb'),(9,'z')) v(shop, name)"}])

    def flow(sql):
        got = FL.follow(sql, do, lambda qs: {k: v["rows"][0][0] for k, v in do([{"ask": k, "sql": q} for k, q in qs.items()]).items()},
                        lambda _s, t: t)
        got["said"] = [(w["kind"], w["rows"]) for w in FL.words(got)]
        return got
    return flow


@pytest.mark.parametrize("sql, rows, said", [
    ("select id from cleaned.sales where state <> 'void'", 80, [("in", 100), ("out", 20)]),
    ("select s.id, n.name from cleaned.sales s join cleaned.shops n on n.shop = s.shop", 75,
     [("in", 100), ("out", 50), ("more", 25), ("note", 1)]),
    ("select s.id, n.name from cleaned.sales s left join cleaned.shops n on n.shop = s.shop", 125, [("in", 100), ("more", 25), ("note", 1)]),
    ("select shop, sum(amount) as t from cleaned.sales group by 1 having sum(amount) > 1200", 3, [("in", 100), ("one", 96), ("out", 1)]),
    ("select distinct state from cleaned.sales", 2, [("in", 100), ("out", 98)]),
    ("select id from cleaned.sales order by id limit 7", 7, [("in", 100), ("out", 93)]),
    ("select id from cleaned.sales qualify row_number() over (partition by shop order by id) = 1", 4, [("in", 100), ("out", 96)]),
    ("with a as (select * from cleaned.sales where id < 10) select id from a union all select id from a where shop = 0", 13,
     [("in", 100), ("out", 90), ("out", 7)]),
    ("select id from cleaned.sales", 100, [("in", 100)])])
def test_every_row_that_is_not_in_the_table_is_counted_with_its_rule(shop, sql, rows, said):
    got = shop(sql)
    assert (got["rows"], got["said"]) == (rows, said)


def test_the_rule_is_said_in_the_words_of_the_query_and_a_group_by_its_column(shop):
    a = FL.words(shop("select shop, count(*) as n from cleaned.sales where state <> 'void' group by 1"))
    assert "void" in a[1]["rule"] and "one row for each shop" in a[2]["text"]


def test_what_cannot_be_followed_is_said(shop):
    assert "way this system does not follow" in shop("select s.id from cleaned.sales s positional join cleaned.shops n")["why"]


def test_every_load_keeps_where_its_rows_went_whole_and_with_new_rows_only(loaded):    # noqa: F811
    r = loaded
    st = M.storage(r.loc.warehouse)
    first = FL.flow_of(st, "trips")
    r.arrive(D(5))
    assert r.run()["ok"]
    then = FL.flow_of(st, "trips")
    for doc in (first, then):
        assert "why" not in doc, doc
    assert then["run_id"] != first["run_id"] and then["rows"] == len(r.table("ready", "trips")[1])
    [read] = [s for s in then["steps"] if s["what"] == "read" and s["table"] == "rides"]
    assert read["before"] == len(r.table("cleaned", "rides")[1])


# ------------------------------------------------------------------ the page
from tests.dashboard.test_ui import get, leaks, system, visible       # noqa: E402,F401  (fixture)

FLOW = {"rows": 0, "steps": [
    {"step": "", "what": "read", "table": "rides", "before": 500, "after": 500},
    {"step": "kept", "what": "where", "before": 500, "after": 460, "rule": "minutes >= 0"}]}


def _page(s):
    code, html = get(s, "/data/trips")
    assert code == 200
    return html, visible(html)


def _keep(s, doc):
    from pipeline_agent.dashboard import health_data as HD
    M.storage(s.ws.warehouse).execute([FL.record("trips", "r", doc, "2027-05-01T09:00:00+00:00")], ddl=FL.DDL)
    HD.clear_cache()


def test_the_tables_page_lists_what_became_of_its_rows(system):       # noqa: F811
    held = system.ws.storage.read(lambda c: c.execute('SELECT COUNT(*) FROM "trips"').fetchone()[0], tables=["trips"])
    html, said = _page(system)
    assert 'data-rows="balanced"' in html and f"{held:,} rows in the table" in said and "delivered by Rides" in said
    _keep(system, {**FLOW, "rows": held})
    html, said = _page(system)
    assert "40 rows left out: a condition of the table" in said and "minutes &gt;= 0" in html and 'data-rows="balanced"' in html
    assert not leaks(html), leaks(html)


def test_books_that_do_not_balance_or_could_not_be_kept_are_said(system):                       # noqa: F811
    _keep(system, {**FLOW, "rows": 460})
    html, said = _page(system)
    assert 'data-rows="open"' in html and "The rows do not add up" in said
    _keep(system, {"why": "it is not a plain query"})
    html, said = _page(system)
    assert 'data-rows="open"' in html and "could not be counted: it is not a plain query" in said
