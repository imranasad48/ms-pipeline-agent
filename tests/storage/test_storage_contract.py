"""The contract every storage backend must keep (pipeline_agent/runtime/storage).

Each test runs on the local backend and on the BigQuery backend (against the in-memory stand-in,
tests/storage/fake_bigquery.py: no network). A backend added later passes this file or it is not a
backend. The BigQuery backend is checked against the real service by `pa storage test`.
"""
from __future__ import annotations

import datetime as dt
import math

import pandas as pd
import pytest

from pipeline_agent.runtime.storage import ALL, CHECK, Changed
from pipeline_agent.runtime.storage import types as T

LTC = "loaded_at"
STAMP = "2026-08-14T09:30:00+00:00"


def frame(n=3, start=0, stamp=STAMP):
    """A table with one column of every contract type, and the load-time column."""
    i = range(start, start + n)
    return pd.DataFrame({
        "id": [f"r{k}" for k in i],
        "qty": pd.Series([k * 10 for k in i], dtype="int64"),
        "price": [1.5 + k for k in i],
        "active": [k % 2 == 0 for k in i],
        "day": [dt.date(2026, 8, 1 + k % 28) for k in i],
        "seen_at": pd.to_datetime([f"2026-08-14 0{k % 10}:00:00" for k in i]),
        "note": [None if k % 3 == 0 else f"n {k} é" for k in i],
        LTC: [stamp] * n})


def canonical(fr):
    return sorted(tuple(T.cell(v) for v in rec) for rec in fr.itertuples(index=False, name=None))


def stored(st, table="t"):
    got = st.rows(table)
    return None if got is None else sorted(got[1], key=repr)


def expect(*frames):
    return sorted((r for f in frames for r in canonical(f)), key=repr)


# ------------------------------------------------------------------ the type mapping
EXPECTED_TYPES = {
    "local": {"id": "TEXT", "qty": "INTEGER", "price": "REAL", "active": "INTEGER", "day": "TEXT",
              "seen_at": "TEXT", "note": "TEXT", LTC: "TEXT"},
    "bigquery": {"id": "STRING", "qty": "INT64", "price": "FLOAT64", "active": "BOOL", "day": "DATE",
                 "seen_at": "DATETIME", "note": "STRING", LTC: "TIMESTAMP"},
}


def test_every_contract_type_has_a_type_in_every_backend():
    contract_types = ("string", "int64", "float64", "bool", "date", "datetime")     # docs/contract.md
    for name, mapping in T.MAPPINGS.items():
        assert set(contract_types) <= set(mapping), name
        assert set(mapping) == set(T.KINDS), name
    assert T.LOCAL == {"string": "TEXT", "int64": "INTEGER", "float64": "REAL", "bool": "INTEGER",
                       "date": "TEXT", "datetime": "TEXT", "timestamp": "TEXT"}
    assert T.BIGQUERY == {"string": "STRING", "int64": "INT64", "float64": "FLOAT64", "bool": "BOOL",
                          "date": "DATE", "datetime": "DATETIME", "timestamp": "TIMESTAMP"}


def test_a_built_column_takes_its_contract_type_from_the_table():
    assert dict(T.kinds(frame(), LTC)) == {"id": "string", "qty": "int64", "price": "float64", "active": "bool",
                                           "day": "date", "seen_at": "datetime", "note": "string", LTC: "timestamp"}
    # text that looks like a date stays text: nothing declares a destination column a date
    assert T.kind_of(pd.Series(["2026-08-14", "2026-08-15"])) == "string"
    # a load-time column that does not read back exactly as an instant is kept as text
    assert T.kind_of(pd.Series(["2026-08-14 09:30"]), load_time=True) == "string"
    # an integer column with a gap is a number column in pandas, and is stored as one
    assert T.kind_of(pd.Series([1, None, 3])) == "float64"


def test_the_storage_states_the_types_it_stores(make_storage):
    st = make_storage()
    want = EXPECTED_TYPES[make_storage.backend]
    assert dict(st.column_types(frame(), LTC)) == want
    st.replace_table("t", frame(), load_time_column=LTC)
    assert dict(st.info("t")["columns"]) == want


def test_values_read_back_as_their_canonical_values(make_storage):
    st = make_storage()
    fr = frame(7)
    fr.loc[2, "price"] = math.nan
    fr.loc[3, "price"] = math.inf
    assert st.replace_table("t", fr, load_time_column=LTC) == 7
    assert stored(st) == expect(fr)
    cols, rows = st.fetch("t")                       # from the warehouse itself, not a copy
    assert cols == list(fr.columns)
    assert sorted(rows, key=repr) == expect(fr)
    one = dict(zip(cols, next(r for r in rows if r[0] == "r1")))
    assert one == {"id": "r1", "qty": 10, "price": 2.5, "active": 0, "day": "2026-08-02",
                   "seen_at": "2026-08-14 01:00:00", "note": "n 1 é", LTC: STAMP}
    assert next(r for r in rows if r[0] == "r2")[2] is None and next(r for r in rows if r[0] == "r3")[2] is None


def test_an_empty_table_can_be_loaded(make_storage):
    st = make_storage()
    assert st.replace_table("t", frame(0), load_time_column=LTC) == 0
    assert st.info("t")["rows"] == 0 and stored(st) == []
    assert [c for c, _ in st.info("t")["columns"]] == list(frame(0).columns)


# ------------------------------------------------------------------ replacing a table
def test_replacing_a_table_is_whole_or_nothing(make_storage, fake_project):
    st = make_storage()
    st.replace_table("t", frame(3), load_time_column=LTC)
    before, ident = stored(st), st.identity("t")
    bad = frame(2).rename(columns={"note": "no te"})
    with pytest.raises(ValueError):
        st.replace_table("t", bad, load_time_column=LTC)
    assert stored(st) == before and st.identity("t") == ident
    fake_project.fail_next_load = "backend error"         # the warehouse fails the job itself

    def boom(con, ranges, check):
        raise RuntimeError("the load state could not be written")
    with pytest.raises(Exception):
        st.replace_table("t", frame(5), record=boom if st.capabilities.atomic_run_record else None,
                         load_time_column=LTC)
    assert stored(st) == before


def test_the_load_state_is_written_with_the_table(make_storage):
    st = make_storage()
    st.write(lambda con: None, ddl="CREATE TABLE IF NOT EXISTS _pa_note (k TEXT PRIMARY KEY, v TEXT)")
    seen = {}

    def record(con, periods, check):
        seen.update(periods=periods, check=check)
        con.execute("INSERT OR REPLACE INTO _pa_note VALUES ('t', ?)", (check,))
    parts = {"2026-08-01": frame(2, 0), "2026-08-02": frame(3, 2)}
    whole = pd.concat(list(parts.values()), ignore_index=True)
    assert st.replace_table("t", whole, record, parts, LTC) == 5
    assert {p: r["rows"] for p, r in seen["periods"].items()} == {"2026-08-01": 2, "2026-08-02": 3}
    assert seen["check"] == st.identity("t") != "absent"
    assert st.read(lambda con: con.execute("SELECT v FROM _pa_note").fetchone()[0]) == seen["check"]
    assert sorted(st.period_rows("t", "2026-08-02")["id"]) == ["r2", "r3", "r4"]
    # the same load state as statements: what a process that does not write the file sends
    st.replace_table("t", whole, [["INSERT OR REPLACE INTO _pa_note VALUES ('s', ?)", [CHECK]]], parts, LTC)
    assert st.read(lambda con: con.execute("SELECT v FROM _pa_note WHERE k='s'").fetchone()[0]) == st.identity("t")
    recorded = st.periods("t")
    assert {p: r["rows"] for p, r in recorded.items()} == {"2026-08-01": 2, "2026-08-02": 3}
    assert recorded["2026-08-02"]["fingerprint"] == seen["periods"]["2026-08-02"]["fingerprint"]


def test_identity_tells_a_table_that_changed_or_is_gone(make_storage):
    st = make_storage()
    assert st.identity("t") == "absent" and st.info("t") is None and st.rows("t") is None
    st.replace_table("t", frame(3), load_time_column=LTC)
    a = st.identity("t")
    assert a != "absent" and st.identity("t") == a
    st.replace_table("t", frame(4), load_time_column=LTC)
    assert st.identity("t") != a
    assert st.tables() == ["t"]
    st.drop_table("t")
    assert st.identity("t") == "absent" and st.tables() == [] and st.rows("t") is None


# ------------------------------------------------------------------ loading by period
def load_two_periods(st):
    state = {}

    def record(con, periods, check):
        state["periods"] = {**state.get("periods", {}), **periods}
        state["check"] = check
    parts = {"p1": frame(2, 0), "p2": frame(3, 2)}
    st.replace_table("t", pd.concat(list(parts.values()), ignore_index=True), record, parts, LTC)
    return parts, state, record


def test_a_new_period_is_added_and_the_others_are_left_alone(make_storage, fake_project):
    st = make_storage()
    parts, state, record = load_two_periods(st)
    fake_project.jobs.clear()
    new = frame(4, 5)
    assert st.replace_periods("t", {"p3": new}, state["check"], record, LTC) == 9
    assert stored(st) == expect(parts["p1"], parts["p2"], new)
    assert state["periods"]["p3"]["rows"] == 4 and state["check"] == st.identity("t")
    if not st.capabilities.row_level:                 # no row-level statement exists: one append job
        assert [j[0] for j in fake_project.jobs] == ["append"]


def test_a_changed_period_is_replaced_and_the_others_are_left_alone(make_storage, fake_project):
    st = make_storage()
    parts, state, record = load_two_periods(st)
    fake_project.jobs.clear()
    again = frame(1, 40)
    assert st.replace_periods("t", {"p1": again}, state["check"], record, LTC) == 4
    assert stored(st) == expect(parts["p2"], again)
    cols, rows = st.fetch("t")
    assert sorted(rows, key=repr) == expect(parts["p2"], again)
    assert state["periods"]["p1"]["rows"] == 1 and list(st.period_rows("t", "p1")["id"]) == ["r40"]
    assert sorted(st.period_rows("t", "p2")["id"]) == ["r2", "r3", "r4"]
    if not st.capabilities.row_level:                 # the whole table is replaced by one job
        assert [j[0] for j in fake_project.jobs] == ["replace"]
    # an emptied period leaves nothing behind
    st.replace_periods("t", {"p1": frame(0)}, state["check"], record, LTC)
    assert stored(st) == expect(parts["p2"])


def test_a_period_load_refuses_a_table_that_is_not_as_planned(make_storage):
    st = make_storage()
    parts, state, record = load_two_periods(st)
    planned = state["check"]
    st.replace_table("t", frame(6), load_time_column=LTC)          # someone else loaded meanwhile
    before = stored(st)
    with pytest.raises(Changed):
        st.replace_periods("t", {"p3": frame(1, 9)}, planned, record, LTC)
    assert stored(st) == before
    other = frame(1, 9).drop(columns=["note"])
    with pytest.raises(Changed):
        st.replace_periods("t", {"p3": other}, st.identity("t"), None, LTC)
    assert stored(st) == before


# ------------------------------------------------------------------ the run record
def test_the_run_record_is_written_and_read_through_the_storage(make_storage):
    st = make_storage()
    assert not st.exists()
    with pytest.raises(FileNotFoundError):
        st.read(lambda con: 1)
    st.write(lambda con: con.execute("INSERT INTO _pa_x VALUES (1)"), ddl="CREATE TABLE IF NOT EXISTS _pa_x (a)")
    assert st.exists()
    assert st.read(lambda con: con.execute("SELECT COUNT(*) FROM _pa_x").fetchone()[0]) == 1
    st.replace_table("t", frame(3), load_time_column=LTC)
    # one read sees the run record and the destination tables together
    got = st.read(lambda con: (con.execute("SELECT COUNT(*) FROM _pa_x").fetchone()[0],
                               con.execute('SELECT COUNT(*), MAX("loaded_at") FROM t').fetchone()), tables=ALL)
    assert got == (1, (3, STAMP))
    assert st.size_bytes() is not None


def test_what_the_backend_can_do_is_stated_not_guessed(make_storage):
    caps = make_storage().capabilities
    assert {type(v) for v in (caps.row_level, caps.atomic_run_record, caps.reads_in_place, caps.tables_expire)} == {bool}
    assert len(caps.plain()) == 4 and all(s.endswith(".") for s in caps.plain())
    facts = make_storage().facts()
    assert facts["capabilities"] == caps.plain() and "private_key" not in repr(facts)


def test_an_address_names_the_same_storage_again(make_storage):
    from pipeline_agent.runtime.storage import address_text, open_storage
    st = make_storage("test", scope="try1")
    st.replace_table("t", frame(2), load_time_column=LTC)
    again = open_storage(address_text(st.address))
    assert type(again) is type(st) and stored(again) == expect(frame(2))
    assert again.identity("t") == st.identity("t")


# ------------------------------------------------------------------ the two areas
def test_a_try_in_the_test_area_leaves_live_byte_for_byte_unchanged(make_storage):
    """What a rejected or failed proposal did: loads in its own scope of the test area, a
    comparison with live, then the scope is cleaned. Live is exactly as it was throughout."""
    from pipeline_agent.runtime.storage import workspace as SW
    live = make_storage("live")
    live.write(lambda con: con.execute("INSERT INTO _pa_x VALUES (1)"), ddl="CREATE TABLE IF NOT EXISTS _pa_x (a)")
    live.replace_table("t", frame(5), load_time_column=LTC)
    live.rows("t")                                     # the read copy (where there is one) is settled
    before = make_storage.live_state()

    trial = make_storage("test", scope="proposal_1__patched")
    trial.replace_table("t", frame(6), load_time_column=LTC)
    assert make_storage.live_state() == before          # the proof ran: live untouched
    diff = SW.compare(trial, live, "t", ignore=(LTC,), key=["id"])
    assert (diff["test_rows"], diff["live_rows"], diff["added"], diff["removed"], diff["changed"]) == (6, 5, 1, 0, 0)
    with pytest.raises(Exception):                      # a failing proof
        trial.replace_table("t", frame(2).rename(columns={"id": "i d"}), load_time_column=LTC)
    trial.destroy()                                     # rejected: the scope is cleaned
    assert not trial.exists() and trial.identity("t") == "absent"
    assert make_storage.live_state() == before
    assert stored(live) == expect(frame(5))


def test_a_test_table_is_compared_with_live_in_plain_words(make_storage):
    from pipeline_agent.runtime.storage import workspace as SW
    live, trial = make_storage("live"), make_storage("test", scope="s")
    base = frame(5)
    live.replace_table("t", base, load_time_column=LTC)
    same = SW.compare(make_storage("test", scope="none"), live, "t")
    assert same["test_rows"] is None and "no table" in same["text"]
    changed = base.copy()
    changed.loc[1, "qty"] = 999                         # one row changed
    changed = pd.concat([changed.iloc[:4], frame(2, 10)], ignore_index=True)   # one removed, two added
    changed["extra"] = "x"                              # one column added
    trial.replace_table("t", changed.drop(columns=["note"]), load_time_column=LTC)   # one column removed
    d = SW.compare(trial, live, "t", ignore=(LTC,), key=["id"])
    assert (d["added"], d["removed"], d["changed"], d["same"]) == (2, 1, 1, 3)
    assert d["columns_added"] == ["extra"] and d["columns_removed"] == ["note"] and not d["identical"]
    assert "6 row(s); live has 5" in d["text"] and "extra" in d["text"] and "note" in d["text"]
    trial.replace_table("t", frame(5, stamp="2026-09-01T00:00:00+00:00"), load_time_column=LTC)
    again = SW.compare(trial, live, "t", ignore=(LTC,), key=["id"])
    assert again["identical"] and "exactly the same" in again["text"]
    first = SW.compare(trial, make_storage("test", scope="empty"), "t")
    assert first["live_rows"] is None and "approving creates it" in first["text"]


# ------------------------------------------------------------------ a period is what its rows are
def rebuild_in_another_order(st, table="t"):
    """What re-fetching or rebuilding the table (or its read copy) does: the same rows, at other
    places. Where the file holds a copy of a warehouse, the copy is renumbered from 1 as a fetch
    numbers it; where it holds the table itself, the rows change places among the same row numbers
    (a reader cannot tell the table changed from its identity)."""
    import sqlite3
    con = sqlite3.connect(st.record_file)
    try:
        cols = [r[1] for r in con.execute(f'PRAGMA table_info("{table}")')]
        rows = con.execute(f'SELECT rowid, * FROM "{table}" ORDER BY rowid').fetchall()
        ids = [r[0] for r in rows] if st.capabilities.reads_in_place else list(range(1, len(rows) + 1))
        vals = [r[1:] for r in reversed(rows)]
        con.execute(f'DELETE FROM "{table}"')
        names = ", ".join(f'"{c}"' for c in cols)
        con.executemany(f'INSERT INTO "{table}" (rowid, {names}) VALUES ({",".join("?" * (len(cols) + 1))})',
                        [(i, *v) for i, v in zip(ids, vals)])
        con.commit()
    finally:
        con.close()


def test_a_period_is_found_by_what_its_rows_are_not_where_they_sit(make_storage):
    """W2: a read copy fetched again numbered its rows anew under the places the loads had
    recorded. The next load of one period then kept that period's old rows beside its new ones
    (a table that grew with every run), or took out another period's rows (the right count, the
    wrong rows). A period is now found by its rows' content: no reordering, re-fetch or rebuild of
    the file can make a load keep old rows or take another period's."""
    st = make_storage()
    parts = {"p1": frame(2, 0), "p2": frame(3, 2), "p3": frame(2, 5)}
    state = {}

    def record(con, periods, check):
        state["check"] = check
    st.replace_table("t", pd.concat(list(parts.values()), ignore_index=True), record, parts, LTC)
    p1b = frame(3, 20)
    st.replace_periods("t", {"p1": p1b}, state["check"], record, LTC)      # p1's rows now sit at the end
    assert stored(st) == expect(p1b, parts["p2"], parts["p3"])
    rebuild_in_another_order(st)
    p1c = frame(1, 30)
    st.replace_periods("t", {"p1": p1c}, state["check"], record, LTC)      # W2's first interleaving: p1 twice
    assert stored(st) == expect(p1c, parts["p2"], parts["p3"])
    assert sorted(st.fetch("t")[1], key=repr) == expect(p1c, parts["p2"], parts["p3"])
    rebuild_in_another_order(st)
    p2b = frame(2, 40)
    st.replace_periods("t", {"p2": p2b}, state["check"], record, LTC)      # W2's second: another period's rows
    assert stored(st) == expect(p1c, p2b, parts["p3"])
    assert sorted(st.fetch("t")[1], key=repr) == expect(p1c, p2b, parts["p3"])
    assert sorted(st.period_rows("t", "p3")["id"]) == ["r5", "r6"]
    assert {p: v["rows"] for p, v in st.periods("t").items()} == {"p1": 1, "p2": 2, "p3": 2}


def test_periods_with_the_same_rows_each_keep_their_own(make_storage):
    """Two periods that loaded equal rows each own their number of them: replacing one takes out
    exactly its own."""
    st = make_storage()
    same = frame(2, 0)
    parts = {"p1": same, "p2": same.copy(), "p3": frame(1, 9)}
    state = {}

    def record(con, periods, check):
        state["check"] = check
    st.replace_table("t", pd.concat(list(parts.values()), ignore_index=True), record, parts, LTC)
    rebuild_in_another_order(st)
    st.replace_periods("t", {"p1": frame(1, 50)}, state["check"], record, LTC)
    assert stored(st) == expect(frame(1, 50), same, parts["p3"])


def test_a_period_load_refuses_a_table_that_lost_its_rows(make_storage, fake_project):
    """Rows of a period taken out of the table where the load cannot see it by the table's identity
    (the same row numbers hold other values): the load refuses and loads nothing; the next run
    rebuilds the table in full."""
    import sqlite3
    st = make_storage()
    parts = {"p1": frame(2, 0), "p2": frame(2, 2)}
    state = {}

    def record(con, periods, check):
        state["check"] = check
    st.replace_table("t", pd.concat(list(parts.values()), ignore_index=True), record, parts, LTC)
    if st.capabilities.reads_in_place:
        con = sqlite3.connect(st.record_file)
        con.execute("UPDATE t SET qty = qty + 1 WHERE id = 'r0'")       # same row numbers, other values
        con.commit()
        con.close()
        assert st.identity("t") == state["check"]
    else:
        fake_project.tamper("pa_ws_live", "t", lambda rows: [r for r in rows if r[0] != "r0"] + [
            tuple(("r0x" if i == 0 else v) for i, v in enumerate(next(r for r in rows if r[0] == "r0")))])
        state["check"] = st.identity("t")
    before = sorted(st.fetch("t")[1], key=repr)
    with pytest.raises(Changed):
        st.replace_periods("t", {"p1": frame(1, 9)}, state["check"], record, LTC)
    assert sorted(st.fetch("t")[1], key=repr) == before
