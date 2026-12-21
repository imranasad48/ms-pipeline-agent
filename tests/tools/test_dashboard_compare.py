"""tools/dashboard_compare.py reads the live tables through the storage's own reader (brief X4: it ran
on a LOCAL workspace only; supply_chain's tables are on BigQuery), and asks only for the tables a chart
names."""
from __future__ import annotations

import importlib.util
from pathlib import Path

import pandas as pd

from pipeline_agent.runtime.storage.local import LocalStorage

TOOL = Path(__file__).resolve().parents[2] / "tools" / "dashboard_compare.py"


def _tool():
    spec = importlib.util.spec_from_file_location("dashboard_compare", TOOL)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def test_the_independent_side_reads_a_local_table_through_the_storage(tmp_path):
    st = LocalStorage(tmp_path / "live.db")
    st.replace_table("orders", pd.DataFrame({"warehouse": ["A", "A", "B"], "late": [1, 0, 1]}))
    dc = _tool()
    ch = {"table": "orders", "measure": {"kind": "count"}, "group": {"by": "text", "column": "warehouse"}}
    assert dc.independent(dc.table_reader(st), ch, None, []) == [["A", 2.0], ["B", 1.0]]


def test_a_storage_that_does_not_read_in_place_is_asked_for_the_chart_s_table_by_name():
    asked = []

    class Remote:                                   # a warehouse read through a checked copy (BigQuery)
        def read(self, fn, tables=(), timeout_s=30.0):
            import sqlite3
            asked.append(tuple(tables))
            con = sqlite3.connect(":memory:")
            pd.DataFrame({"warehouse": ["A", "B", "B"]}).to_sql("orders", con, index=False)
            return fn(con)

    dc = _tool()
    ch = {"table": "orders", "measure": {"kind": "count"}, "group": {"by": "text", "column": "warehouse"}}
    assert dc.independent(dc.table_reader(Remote()), ch, None, []) == [["B", 2.0], ["A", 1.0]]
    assert asked == [("orders",)]
