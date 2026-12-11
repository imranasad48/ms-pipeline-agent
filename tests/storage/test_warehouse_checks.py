"""The warehouse checks (runtime/storage/watch.py), on both backends: every change made to a live
table from outside a load is found, with its evidence; nothing a load does is a finding."""
from __future__ import annotations

import sqlite3

import pytest

from pipeline_agent.runtime.storage import CHECK
from pipeline_agent.runtime.storage import watch as W
from tests.storage.test_storage_contract import frame


def load(st, parts, table="t"):
    """A full load of the table by period, as a pipeline does it."""
    import pandas as pd
    whole = pd.concat([parts[p] for p in sorted(parts)], ignore_index=True)
    return st.replace_table(table, whole, [["CREATE TABLE IF NOT EXISTS _pa_x (v TEXT)", []],
                                           ["INSERT INTO _pa_x VALUES (?)", [CHECK]]], parts, "loaded_at")


def loaded(make_storage):
    st = make_storage("live")
    load(st, {"p1": frame(3, 0), "p2": frame(3, 10), "p3": frame(2, 20)})
    return st


def change(make_storage, st, rows_fn=None, columns=None, drop=False, table="t"):
    """A change made from outside the system: rows_fn(list of rows) -> rows; columns: "add" or "drop"."""
    if make_storage.backend == "bigquery":
        proj = make_storage.project
        if drop:
            del proj.datasets["pa_ws_live"]["tables"][table]
            return
        if columns == "add":
            proj.tamper("pa_ws_live", table, schema_fn=lambda s, r: (s + [("extra", "STRING")], [x + ("e",) for x in r]))
        elif columns == "drop":
            proj.tamper("pa_ws_live", table, schema_fn=lambda s, r: (s[:-1], [x[:-1] for x in r]))
        else:
            proj.tamper("pa_ws_live", table, rows_fn=rows_fn)
        return
    con = sqlite3.connect(st.path)
    with con:
        if drop:
            con.execute(f'DROP TABLE "{table}"')
        elif columns == "add":
            con.execute(f'ALTER TABLE "{table}" ADD COLUMN extra TEXT')
        elif columns == "drop":
            con.execute(f'ALTER TABLE "{table}" DROP COLUMN loaded_at')
        else:
            cols = [r[1] for r in con.execute(f'PRAGMA table_info("{table}")')]
            rows = rows_fn([tuple(r) for r in con.execute(f'SELECT * FROM "{table}" ORDER BY rowid')])
            con.execute(f'DELETE FROM "{table}"')
            con.executemany(f'INSERT INTO "{table}" VALUES ({",".join("?" * len(cols))})', rows)
    con.close()


def examine(st, table="t", full=True):
    exp = W.expectations(st)[table]
    look = W.cheap(st, table, exp)
    deep = W.full(st, table, exp, st.periods(table), look.get("identity")) if (look["present"] and full) else None
    return look, deep, W.findings(table, "pid", exp, look, deep)


def kinds(fs):
    return sorted(f["check_id"] for f in fs)


def test_a_load_records_what_the_table_holds(make_storage):
    st = loaded(make_storage)
    exp = W.expectations(st)["t"]
    assert exp["rows"] == 8 and exp["identity"] == st.identity("t")
    assert [c for c, _ in exp["columns"]] == list(frame(1).columns)
    look, deep, fs = examine(st)
    assert look["suspicious"] == [] and deep["same"] and fs == []
    load(st, {"p1": frame(3, 0), "p2": frame(4, 30)})                       # a later load: still nothing
    assert examine(st)[2] == [] and W.expectations(st)["t"]["rows"] == 7


def test_a_load_of_periods_records_too(make_storage):
    st = loaded(make_storage)
    st.replace_periods("t", {"p2": frame(5, 40)}, st.identity("t"), [], "loaded_at")
    assert W.expectations(st)["t"]["rows"] == 10
    assert examine(st)[2] == []


def test_rows_deleted_are_found_with_their_period(make_storage):
    st = loaded(make_storage)
    change(make_storage, st, rows_fn=lambda r: r[:3] + r[5:])               # two rows of p2 gone
    look, deep, fs = examine(st)
    assert "rows" in look["suspicious"]
    assert W.CONTENT in kinds(fs)
    c = next(f for f in fs if f["check_id"] == W.CONTENT)["observed"]
    assert c["missing"] == {"p2": 2} and c["missing_rows"] == 2 and c["extra_rows"] == 0
    if make_storage.backend == "bigquery":
        assert W.OUTSIDE in kinds(fs)


def test_rows_added_are_found_with_a_sample(make_storage):
    st = loaded(make_storage)
    change(make_storage, st, rows_fn=lambda r: r + [r[0]])
    _, _, fs = examine(st)
    c = next(f for f in fs if f["check_id"] == W.CONTENT)["observed"]
    assert c["extra_rows"] == 1 and c["missing_rows"] == 0 and c["sample"][0]["id"] == "r0"


def test_one_value_changed_with_the_same_count_is_found(make_storage):
    st = loaded(make_storage)

    def edit(rows):
        r = list(rows[4])
        r[1] = 999                                                          # qty of one row of p2
        return rows[:4] + [tuple(r)] + rows[5:]
    change(make_storage, st, rows_fn=edit)
    look, deep, fs = examine(st)
    assert look["rows"] == 8
    c = next(f for f in fs if f["check_id"] == W.CONTENT)["observed"]
    assert c["changed_rows"] == 1 and c["missing"] == {"p2": 1} and c["sample"][0]["qty"] == 999
    if make_storage.backend == "bigquery":
        assert "identity" in look["suspicious"]                             # the cheap tier is suspicious at once


def test_a_period_duplicated_or_replaced_by_another_is_found(make_storage):
    st = loaded(make_storage)
    change(make_storage, st, rows_fn=lambda r: r + r[3:6])                  # p2 twice
    c = next(f for f in examine(st)[2] if f["check_id"] == W.CONTENT)["observed"]
    assert c["extra_rows"] == 3 and c["missing_rows"] == 0
    st = loaded(make_storage)
    change(make_storage, st, rows_fn=lambda r: r[:3] + r[:3] + r[6:])        # p2 replaced by p1's rows
    c = next(f for f in examine(st)[2] if f["check_id"] == W.CONTENT)["observed"]
    assert c["missing"] == {"p2": 3} and c["extra_rows"] == 3


@pytest.mark.parametrize("how", ["add", "drop"])
def test_a_column_added_or_dropped_is_found_by_the_cheap_tier(make_storage, how):
    st = loaded(make_storage)
    change(make_storage, st, columns=how)
    look, deep, fs = examine(st, full=False)
    assert "columns" in look["suspicious"]
    f = next(f for f in fs if f["check_id"] == W.COLUMNS)["observed"]
    assert (f["added"] == ["extra"]) if how == "add" else (f["removed"] == ["loaded_at"])


def test_a_table_deleted_is_found_and_an_expired_one_is_not(make_storage):
    st = loaded(make_storage)
    change(make_storage, st, drop=True)
    exp = W.expectations(st)["t"]
    look = W.cheap(st, "t", exp)
    assert not look["present"]
    assert kinds(W.findings("t", "pid", exp, look, None)) == [W.MISSING]
    assert W.findings("t", "pid", exp, look, None, expired=True) == []


def test_the_table_replaced_by_an_outside_load_is_found(make_storage):
    st = loaded(make_storage)
    change(make_storage, st, rows_fn=lambda r: r[::-1])                     # same rows, written again
    look, deep, fs = examine(st)
    if make_storage.backend == "bigquery":
        assert kinds(fs) == [W.OUTSIDE]                                     # changed, though its rows are the same
        assert "exactly the rows the loads wrote" in fs[0]["observed"]["text"]
    else:
        assert deep["same"]                                                 # local: the same rows are the same table


def test_a_findings_text_says_what_a_person_needs(make_storage):
    st = loaded(make_storage)
    change(make_storage, st, rows_fn=lambda r: r[:3] + r[5:])
    f = next(f for f in examine(st)[2] if f["check_id"] == W.CONTENT)
    text = f["observed"]["text"]
    assert "holds 6 row(s); its loads wrote 8" in text and "p2: 2" in text
    assert f["source_id"] == "table.t" and f["family"] == "warehouse"


@pytest.fixture
def on_bigquery(tmp_path, fake_project):
    """Only a remote warehouse has a read copy and counts its calls."""
    from tests.storage.conftest import Maker
    return Maker("bigquery", tmp_path / "warehouse", fake_project)


def test_the_read_copy_that_differs_from_the_warehouse_is_found(on_bigquery):
    make_storage = on_bigquery
    st = loaded(make_storage)
    st.rows("t")                                                            # the copy is in step
    con = sqlite3.connect(st.companion)
    with con:
        con.execute('DELETE FROM "t" WHERE id=\'r0\'')
    con.close()
    _, deep, fs = examine(st)
    assert kinds(fs) == [W.COPY] and deep["copy"]["only_warehouse"] == 1


def test_the_cheap_tier_on_bigquery_is_one_metadata_call_and_no_job(on_bigquery, monkeypatch):
    make_storage = on_bigquery
    st = loaded(make_storage)
    jobs = list(make_storage.project.jobs)
    calls = []
    inner = type(st.api._inner)
    for name in ("get_table", "rows", "load", "row_level_allowed", "list_tables"):
        real = getattr(inner, name)
        monkeypatch.setattr(inner, name, lambda self, *a, _n=name, _r=real, **k: (calls.append(_n), _r(self, *a, **k))[1])
    look = W.cheap(st, "t", W.expectations(st)["t"])
    assert look["calls"] == 1 and calls == ["get_table"]                   # one metadata call
    assert make_storage.project.jobs == jobs                                # no load job, no query
