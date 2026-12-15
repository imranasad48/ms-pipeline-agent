"""The rules a model or a custom check's query must keep before anything is built from it."""
from __future__ import annotations

import pytest

from pipeline_agent.generation.dbt_rules import macros, query_problems
from tests.dbt.rig import FIX

MAY = {"cleaned_rides", "cleaned_dock_feed"}


def problems(sql: str) -> list:
    return query_problems("models/t.sql", sql, MAY, macros())


def test_the_fixture_model_and_check_keep_the_rules():
    assert problems((FIX / "trips" / "models" / "trips.sql").read_text()) == []
    q = (FIX / "trips" / "tests" / "capacity_known_when_dock_observed_that_day.sql").read_text()
    assert query_problems("tests/x.sql", q, MAY | {"trips"}, macros()) == []


def test_the_platform_macros_are_allowed_and_no_others():
    ok = "select {{ pa_strip('r.ride_ref') }} as ride_ref, cast(minutes as {{ pa_type('int64') }}) m " \
         "from {{ ref('cleaned_rides') }} r where {{ pa_matches('r.bike_ref', '^B[0-9]+$') }}"
    assert problems(ok) == []
    assert "pa_cleaned" not in macros() and {"pa_strip", "pa_type", "pa_try", "pa_matches"} <= macros()
    bad = problems("select * from {{ ref('cleaned_rides') }} where {{ run_query('drop table x') }}")
    assert any("is not allowed" in p for p in bad)
    assert any("pa_cleaned" in p for p in problems(
        "select * from {{ ref('cleaned_rides') }} union all {{ pa_cleaned('rides', {}) }}"))


@pytest.mark.parametrize("sql, why", [
    ("select * from {{ ref('cleaned_bikes') }}", "is not a table this pipeline may read"),
    ("select * from {{ source('pa_raw', 'rides') }}", "is not allowed"),
    ("select * from raw.rides", "names no schema or dataset"),
    ("select 1 as x", "reads no table"),
    ("{% set x = 1 %} select * from {{ ref('cleaned_rides') }}", "template blocks"),
    ("select * from {{ ref('cleaned_rides') }}; drop table trips", "no `;`"),
    ("create table t as select * from {{ ref('cleaned_rides') }}", "one select"),
    ("select minutes::int from {{ ref('cleaned_rides') }}", "`::` casts"),
    ("select try_cast(minutes as int) from {{ ref('cleaned_rides') }}", "pa_try"),
    ("select regexp_replace(ride_ref, 'a', 'b') from {{ ref('cleaned_rides') }}", "regexp functions"),
    ("select date_trunc('day', started_at) from {{ ref('cleaned_rides') }}", "date arithmetic"),
    ("select string_agg(ride_ref, ',') from {{ ref('cleaned_rides') }}", "pa_string_agg"),
    ("select trim(ride_ref) as r from {{ ref('cleaned_rides') }}", "pa_strip"),
    ("select rtrim(ride_ref) as r from {{ ref('cleaned_rides') }}", "pa_strip"),
    ("select * from {{ ref('cleaned_rides') }} qualify row_number() over (order by 1) = 1", "qualify"),
    ("select {{ env_var('PA_DBT_TOKEN') }} as t from {{ ref('cleaned_rides') }}", "is not allowed"),
])
def test_what_a_model_may_not_do(sql, why):
    got = problems(sql)
    assert any(why in p for p in got), got


def test_a_word_in_a_comment_or_a_text_is_not_a_statement():
    sql = "-- create table: not here\nselect 'delete from; x::y' as note, r.* from {{ ref('cleaned_rides') }} r"
    assert problems(sql) == []
