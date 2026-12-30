"""Which functions always give the same answer is asked of the engine, also of those it defines by others: a table is not
built again from everything because of one (brief AC, stage 6)."""
from __future__ import annotations

import pytest

from pipeline_agent.dbt import engine as E



@pytest.fixture
def engine(tmp_path):
    return E.DuckEngine({}, "t", tmp_path / "rule")


def read(eng, sql=""):
    return eng._helper({"op": "do", "steps": [{"parse": {"q": sql or "select 1"}}]})["parse"]


def test_a_function_defined_by_others_is_as_steady_as_they_are(engine):
    fixed = set(read(engine)["fixed"])
    assert {"nullif", "fdiv", "split_part", "lower"} <= fixed
    assert not fixed & {"random", "now", "uuid", "nextval"}
    assert not fixed & {"current_user", "current_catalog"}           # they tell of the session, whatever they are made of
