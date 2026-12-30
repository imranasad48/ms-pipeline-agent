"""Brief AC, stage 6: a rule that sets rows aside judges the new rows and no others, a load adds only those, and no
load holds a whole table in memory."""
from __future__ import annotations

import json

import numpy as np
import pytest

from pipeline_agent.dbt import aside as AS
from pipeline_agent.dbt import onlynew as ON
from pipeline_agent.runtime.storage import open_storage
from tests.bikeshare.world import D
from tests.dbt.test_dbt_quarantine import _quarantine, _ref_rule
from tests.dbt.test_x9_new_rows import Rig, same_as_a_full_rebuild, work

TWICE = {"id": "delivered_twice", "source": "rides", "rule": "repeated", "max_fraction": 0.9}
LONG = {"id": "too_long", "source": "rides", "rule": "out_of_range", "column": "minutes", "max": 70, "max_fraction": 0.9}
NOWHERE = {"id": "no_such_dock", "source": "rides", "rule": "orphan", "column": "dock_from",
           "parent": [{"source": "dock_feed", "column": "dock_id"}], "max_fraction": 0.9}


@pytest.fixture
def judged(monkeypatch):
    """What each load's rules looked at: [{source: rows}]"""
    seen, real = [], AS.Judge.run

    def run(self):
        got = real(self)
        seen.append(got["judged"])
        return got
    monkeypatch.setattr(AS.Judge, "run", run)
    return seen


def ruled(tmp_path, *rules, days=5, before=None):
    r = Rig(tmp_path, days=days)
    if before:
        before(r)
    r.edit(lambda raw: raw.update(quarantine=list(rules)))
    _ref_rule(r, list(rules))
    res = r.run()
    assert res["ok"], res["errors"]
    return r


def with_rows_of(r, day, other, n):
    """The file of ``day`` begins with ``n`` rows that ``other`` delivered."""
    r.rewrite_rides(day, lambda rows: rows.__setitem__(slice(0, 0), [dict(x) for x in r.source.ride_rows(other)[:n]]))


def aside(r) -> list:
    return [(x[0], x[4], json.loads(x[6])["ride_ref"]) for x in _quarantine(r)]


def test_with_a_rule_that_sets_rows_aside_a_load_still_adds_only_its_new_rows(tmp_path, judged):
    r = ruled(tmp_path, LONG)
    first = work(r)["rows_read"]
    for day in (5, 6):
        r.arrive(D(day))
        res = r.run()
        assert res["ok"], res["errors"]
        w = work(r)
        assert w["how"] in (ON.RL.APPEND, ON.RL.KEYS) and w["same"] == 1 and w["rows_read"] < first / 2, w
        assert judged[-1] == {"rides": len(r.source.ride_rows(D(day)))}
        assert same_as_a_full_rebuild(r)
    long = {x["ride_ref"] for d in range(7) for x in r.source.ride_rows(D(d)) if x["minutes"] > 70}
    assert long and {x[2] for x in aside(r)} == long
    assert [(x[0], x[1], x[4], x[6]) for x in _quarantine(r)] == [(x[0], x[1], x[4], x[6]) for x in _quarantine(r, r.ref.warehouse)]


def test_a_repeated_row_is_found_without_reading_the_earlier_files_again(tmp_path, judged):
    r = ruled(tmp_path, TWICE)
    r.arrive(D(5))
    with_rows_of(r, D(5), D(1), 12)
    res = r.run()
    assert res["ok"], res["errors"]
    w = work(r)
    assert w["how"] in (ON.RL.APPEND, ON.RL.KEYS) and w["same"] == 1
    assert judged[-1] == {"rides": len(r.source.ride_rows(D(5))) + 12}
    assert len(aside(r)) == 12 and "record 1 of" in _quarantine(r)[0][2]
    assert same_as_a_full_rebuild(r)
    assert [(x[0], x[2], x[4], x[6]) for x in _quarantine(r)] == [(x[0], x[2], x[4], x[6]) for x in _quarantine(r, r.ref.warehouse)]


def test_an_earlier_file_that_comes_late_and_holds_the_first_copy_changes_what_was_decided(tmp_path, judged):
    def before(r):
        r.path("rides", D(2)).unlink()
        r.path("dock_feed", D(2)).unlink()
        with_rows_of(r, D(4), D(2), 10)
    r = ruled(tmp_path, TWICE, before=before)
    assert aside(r) == []
    r.arrive(D(2))
    res = r.run()
    assert res["ok"], res["errors"]
    w = work(r)
    assert w["how"] in (ON.RL.REBUILD, "whole") and "set other rows of earlier deliveries of rides aside" in w["why"]
    assert len(aside(r)) == 10 and same_as_a_full_rebuild(r)


def test_a_key_that_is_known_later_brings_its_rows_back(tmp_path):
    def before(r):
        r.rewrite_rides(D(1), lambda rows: [x.update(dock_from="DK-NEW") for x in rows[:3]])
    r = ruled(tmp_path, NOWHERE, before=before)
    assert len(aside(r)) == 3
    r.arrive(D(5))
    assert r.run()["ok"] and work(r)["how"] in (ON.RL.APPEND, ON.RL.KEYS)       # nothing that was decided changed
    recs = r.source.dock_records(D(6))
    r.source.write_docks(D(6), [*recs, {**recs[-1], "dock_id": "DK-NEW"}])
    r.arrive(D(6))
    res = r.run()
    assert res["ok"], res["errors"]
    assert "set other rows of earlier deliveries of rides aside" in work(r)["why"]
    assert aside(r) == [] and same_as_a_full_rebuild(r)


def test_a_file_delivered_again_is_judged_again_and_leaves_no_old_decision(tmp_path, judged):
    r = ruled(tmp_path, LONG, before=lambda r: r.rewrite_rides(D(1), lambda rows: [x.update(minutes=99) for x in rows[:4]]))
    n = len(aside(r))
    r.rewrite_rides(D(1), lambda rows: [x.update(minutes=9) for x in rows])
    res = r.run()
    assert res["ok"], res["errors"]
    assert judged[-1] == {"rides": len(r.source.ride_rows(D(1)))}
    assert len(aside(r)) <= n - 4 and same_as_a_full_rebuild(r)


@pytest.mark.parametrize("way", ["the first load", "only the new rows", "a rule that sets rows aside"])
def test_no_load_reads_a_whole_table_into_memory(tmp_path, monkeypatch, way):
    """``fetch`` and ``replace_table`` hold every row of a table at once: a load may use neither."""
    r = Rig(tmp_path, days=4)
    if way == "a rule that sets rows aside":
        r.edit(lambda raw: raw.update(quarantine=[LONG]))
    if way != "the first load":
        assert r.run()["ok"]
        r.arrive(D(4))
    Local = type(open_storage(r.loc.warehouse))

    def no(*a, **k):
        raise AssertionError("a whole table was read into memory")
    for name in ("fetch", "replace_table"):
        monkeypatch.setattr(Local, name, no)
    res = r.run()
    assert res["ok"], res["errors"]


def test_the_first_of_equal_rows_is_found_whatever_file_it_is_in():
    rng = np.random.default_rng(7)
    files = [[{"a": int(x), "b": None if x % 3 else "x"} for x in rng.integers(0, 40, n)] for n in (30, 0, 25, 60)]
    c, first, want = AS.Contents(), {}, []
    for i, rows in enumerate(files):
        c.add(f"f{i}", b"".join(AS.content(x) for x in rows))
        for n, x in enumerate(rows):
            want.append(first.setdefault((x["a"], x["b"]), (f"f{i}", n)))
    assert [c.place(int(p)) for p in c.firsts()] == want
