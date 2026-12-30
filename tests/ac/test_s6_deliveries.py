"""A load of deliveries (storage/changes.py): from files, all together or not at all, on both backends."""
from __future__ import annotations

import json

import pytest

from pipeline_agent.runtime.storage import Changed
from pipeline_agent.runtime.storage import watch as WC
from tests.storage.conftest import fake_project, make_storage  # noqa: F401

COLS = [["name", "string"], ["n", "string"], ["_period", "string"], ["_row", "int64"]]
ORDER = ["name", "n", "_period", "_row", "later"]


@pytest.fixture
def st(make_storage, tmp_path):  # noqa: F811
    return make_storage("live")


def put(tmp_path, st, parts, marks, columns=COLS, expect=None):
    out = []
    for p, rows in parts.items():
        f = tmp_path / f"{p}.jsonl"
        f.write_text("".join(json.dumps(r) + "\n" for r in rows))
        out.append([p, f, len(rows)])
    return st.take_deliveries("t", columns, ORDER, out, marks, expect=expect)


def held(st):
    cols, rows = st.fetch("t")
    return cols, sorted(rows, key=lambda r: json.dumps(r))


def as_written(st):
    """The check every table gets: what is there is what the loads recorded."""
    exp = WC.expectations(st)["t"]
    deep = WC.full(st, "t", exp, st.periods("t"), st.identity("t"))
    assert deep["comparable"] and deep["same"] and deep["fingerprint"] == exp["fingerprint"], deep
    assert exp["identity"] == st.identity("t")
    assert (deep.get("copy") or {"same": True})["same"]


def test_deliveries_come_are_replaced_and_leave(st, tmp_path):
    a = [["x", "1", "a", 0], ["x", "1", "a", 0], ["y", None, "a", 1]]
    assert put(tmp_path, st, {"a": a, "b": [["z", "2", "b", 0]]}, {"a": "A", "b": "B"}) == 4
    as_written(st)
    assert st.parts("t") == {"a": [3, "A"], "b": [1, "B"]}
    assert put(tmp_path, st, {"c": [["w", "3", "c", 0]]}, {"c": "C"}, expect=st.identity("t")) == 5
    as_written(st)
    assert put(tmp_path, st, {"a": [["x", "9", "a", 0]], "b": []}, {"a": "A2"}, expect=st.identity("t")) == 2
    as_written(st)
    assert held(st)[1] == [("w", "3", "c", 0), ("x", "9", "a", 0)]
    assert st.parts("t") == {"a": [1, "A2"], "c": [1, "C"]}


def test_a_new_column_changes_no_row_that_is_there(st, tmp_path):
    put(tmp_path, st, {"a": [["x", "1", "a", 0]], "b": [["y", "2", "b", 0]]}, {"a": "A", "b": "B"})
    wide = [*COLS, ["later", "string"]]
    assert put(tmp_path, st, {"c": [["z", "3", "c", 0, "new"]]}, {"c": "C"}, wide, st.identity("t")) == 3
    as_written(st)
    assert held(st) == ([c for c, _ in wide], [("x", "1", "a", 0, None), ("y", "2", "b", 0, None), ("z", "3", "c", 0, "new")])
    assert st.parts("t") == {"a": [1, "A"], "b": [1, "B"], "c": [1, "C"]}
    put(tmp_path, st, {"a": [["x", "5", "a", 0]]}, {"a": "A2"}, wide, st.identity("t"))
    as_written(st)
    wider = [*wide, ["even_later", "string"]]
    put(tmp_path, st, {"b": [["y", "6", "b", 0]]}, {"b": "B2"}, wider, st.identity("t"))
    as_written(st)
    assert held(st)[1] == [("x", "5", "a", 0, None, None), ("y", "6", "b", 0, None, None), ("z", "3", "c", 0, "new", None)]


def test_all_or_nothing(st, tmp_path):
    put(tmp_path, st, {"a": [["x", "1", "a", 0]]}, {"a": "A"})
    before, ident = held(st), st.identity("t")
    with pytest.raises(Changed):
        put(tmp_path, st, {"b": [["y", "2", "b", 0]]}, {"b": "B"}, expect="something else")
    f = tmp_path / "short.jsonl"
    f.write_text('["y", "2", "b", 0]\n')
    if st.capabilities.row_level:                       # the warehouse was written already: the record says no more than that
        with pytest.raises(Changed):
            st.take_deliveries("t", COLS, ORDER, [["b", f, 2]], {"b": "B"}, expect=ident)
        with pytest.raises(Changed):
            st.take_deliveries("t", COLS, ORDER, [["b", f, 2]], {"b": "B"}, expect=None)
    assert held(st) == before and st.identity("t") == ident
    as_written(st)
