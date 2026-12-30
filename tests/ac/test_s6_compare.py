"""Brief AC, stage 6: two builds of a table are compared without holding either of them in memory, with the same answer."""
from __future__ import annotations

import random
import sqlite3

import pytest

from pipeline_agent.runtime.storage import open_storage
from pipeline_agent.runtime.storage import rowkeys as RK
from pipeline_agent.runtime.storage import samerows as SR
from pipeline_agent.runtime.storage import workspace as SW


def rows_of(rng, n):
    return [(rng.choice("abcdef"), rng.randint(0, 9), rng.choice([None, 0.1 + 0.2, 0.3, 1.0, 2.0, rng.random()])) for _ in range(n)]


@pytest.mark.parametrize("seed", range(6))
def test_the_answer_is_the_one_of_holding_both_against_each_other(seed, monkeypatch):
    rng = random.Random(seed)
    a = rows_of(rng, 300)
    b = [r for r in a if rng.random() > 0.2] + rows_of(rng, 40)
    b = [(x, y, None if z is None else z * (1 + 1e-15) if isinstance(z, float) else z) for x, y, z in b]
    rng.shuffle(b)
    want = tuple(sorted(map(repr, x)) for x in SR.unmatched(a, b))
    monkeypatch.setattr(SR, "AT_ONCE", 25)                        # in many parts
    left = ([], [])

    def each(p, q):
        left[0].extend(p)
        left[1].extend(q)
    got = SR.differences(lambda fn: fn(iter(a)), lambda fn: fn(iter(b)), each)
    assert (got["a"], got["b"], got["only_a"], got["only_b"]) == (len(a), len(b), len(want[0]), len(want[1]))
    assert tuple(sorted(map(repr, x)) for x in left) == want


def table(path, ddl, rows):
    con = sqlite3.connect(path)
    con.execute(f"CREATE TABLE t ({ddl})")
    con.executemany(f"INSERT INTO t VALUES ({','.join('?' * len(rows[0]))})", rows)
    con.commit()
    con.close()
    return open_storage(path)


def test_a_table_is_compared_without_being_read_as_a_whole(tmp_path, monkeypatch):
    live = table(tmp_path / "live.db", "id INTEGER, name TEXT, amount REAL", [(i, f"n{i}", i / 2) for i in range(50)])
    test = table(tmp_path / "test.db", "id INTEGER, name TEXT, amount REAL, more TEXT",
                 [(i, f"n{i}" if i != 7 else "other", i / 2, None) for i in range(1, 53)])
    for s in (type(live),):
        for name in ("rows", "fetch"):
            monkeypatch.setattr(s, name, lambda *a, **k: pytest.fail("a whole table was read into memory"))
    got = SW.compare(test, live, "t", key=["id"])
    assert (got["test_rows"], got["live_rows"], got["added"], got["removed"], got["changed"], got["same"]) == (52, 50, 3, 1, 1, 48)
    assert got["columns_added"] == got["columns_empty"] == ["more"] and not got["identical"]
    [f] = got["figures"]
    assert (f["column"], f["total_live"], f["total_test"], f["new_rows"], f["above"]) == ("amount", 612.5, 689.0, 4, 3)


def test_keys_taken_from_a_table_say_how_many_were_not_there():
    have = RK.stream([(i % 5,) for i in range(12)], ["INTEGER"])
    left, missing = RK.minus(have, [RK.key((0,))] * 4 + [RK.key((1,)), RK.key((77,))])
    assert missing == 2 and len(left) == 12 - 4 and sorted(left.tolist()) == sorted(
        RK.key((x,)) for x in [1, 1, 2, 2, 3, 3, 4, 4])
