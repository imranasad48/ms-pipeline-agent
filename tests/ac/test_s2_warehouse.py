"""Stage 2: what a build in a warehouse reads back. A warehouse lists the rows of its tables; of a view it lists none
and refuses. The first load of a table read its rows through a view, so no table was ever loaded there."""
from __future__ import annotations

import json
import re
from types import SimpleNamespace as N

import pytest

from pipeline_agent.contracts import kinds as K
from pipeline_agent.dbt.areas import WarehouseArea


class Warehouse:
    """Tables and views by name. As the real one: a view has no rows to list."""

    def __init__(self):
        self.tables, self.views, self.listed = {}, {}, []

    def run(self, sql):
        m = re.fullmatch(r"create or replace (table|view) `p\.r\.(\w+)` as (.*)", sql)
        what, name, body = m.groups()
        if what == "view":
            self.views[name] = body
        else:
            self.tables[name] = self._of(re.search(r"from `p\.r\.(\w+)`", body)[1])
        return {}

    def _of(self, name):
        return self.tables[name] if name in self.tables else self._of(re.search(r"from `p\.r\.(\w+)`", self.views[name])[1])

    def rows(self, name):
        if name in self.views:
            raise RuntimeError("400: Cannot list a table of type VIEW.")
        self.listed.append(name)
        yield from self.tables[name]


@pytest.fixture
def area():
    api = Warehouse()
    st = N(project="p", dataset="r", prefix="b__", api=api, kind_of_type=lambda t: {"INT64": "int64"}.get(t, "string"),
           info=lambda t: {"columns": [["a", "INT64"], ["b", "STRING"]], "view": f"b__{t}" in api.views})
    a = object.__new__(WarehouseArea)
    a.eng, a.api, a.table = N(builds={K.READY: st, K.CLEANED: st}, dialect="bigquery"), api, "things"
    a.billed = {"queries": 0, "bytes_processed": 0, "bytes_billed": 0}
    api.tables["b__things"] = [(1, "x"), (2, None)]
    return a


def test_the_rows_of_a_view_are_written_out_before_they_are_listed(area, tmp_path):
    area.run(area.view_of("will", "things", f"select * from {area.name('ready', 'things')}"))
    assert area.file("will", "things", tmp_path / "f") == 2
    assert [json.loads(x) for x in (tmp_path / "f").read_text().splitlines()] == [[1, "x"], [2, None]]


def test_a_table_is_listed_as_it_is(area, tmp_path):
    assert area.file("ready", "things", tmp_path / "f") == 2
    assert area.api.listed == ["b__things"] and area.billed["queries"] == 0


def test_the_warehouse_says_which_of_its_tables_are_views():
    from pipeline_agent.runtime.storage.bigquery import GoogleApi
    api = object.__new__(GoogleApi)
    api.ref = N(table=lambda n: n)
    for kind, view in (("VIEW", True), ("TABLE", False)):
        t = N(schema=[], num_rows=None, num_bytes=None, created=None, modified=None, expires=None, table_type=kind)
        api.client = N(get_table=lambda _n, t=t: t)
        assert api.get_table("x")["view"] is view
