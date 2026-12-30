"""Brief AC, stage 7: steps of time that are missing, and a lasting change in the mix of a category's values."""
from __future__ import annotations

import datetime as dt
import random

import pytest

from pipeline_agent import plain as P
from pipeline_agent.detection.checks import lasting as LA
from pipeline_agent.detection.config import load_config
from tests.ac.test_s3_promises import LAST, Rig

CFG = load_config(workspace=False)


def steps(rig, i):
    return {k: v for k, v in rig.found(i).items() if k.startswith("series.steps_missing")}


def test_hours_without_a_record_are_told_though_no_series_is_declared(tmp_path):
    rig = Rig(tmp_path)
    rig.history()
    rig.put(LAST)
    assert steps(rig, LAST) == {}
    rig.put(LAST, [r for r in rig.rows(LAST) if not 6 <= int(r["at"][11:13]) < 15])
    [f] = steps(rig, LAST).values()
    [d] = f["observed"]["per_file"].values()
    assert d["missing"] == 9 and d["of"] == 24
    said = P.seen({**f, "observed_json": f["observed"], "expected_json": f["expected"]})
    assert "every hour" in said and "9 of 24" in said and "06:00" in said and "14:00" in said


def test_what_the_source_always_leaves_out_is_ordinary(tmp_path):
    rig = Rig(tmp_path)
    at_night = lambda i, rows: [r for r in rows if int(r["at"][11:13]) >= 5]                       # noqa: E731
    rig.history(at_night)
    rig.put(LAST, at_night(0, rig.rows(LAST)))
    assert steps(rig, LAST) == {}


def test_moments_that_come_as_they_come_have_no_step(tmp_path):
    rig, rnd = Rig(tmp_path), random.Random(4)
    as_it_comes = lambda i, rows: [{**r, "at": f"{rig.day(i)}T{rnd.randrange(24):02d}:{rnd.randrange(60):02d}:00"} for r in rows]    # noqa: E731
    rig.history(as_it_comes)
    rig.put(LAST, as_it_comes(LAST, rig.rows(LAST))[:12])
    assert steps(rig, LAST) == {}


def test_the_hour_a_clock_change_leaves_out_is_not_missing():
    assert not LA._exists(dt.datetime(2027, 3, 28, 1, 30), "Europe/London")
    assert LA._exists(dt.datetime(2027, 3, 28, 2, 30), "Europe/London") and LA._exists(dt.datetime(2027, 3, 28, 1, 30), None)


# ------------------------------------------------------------------ the mix
def mix(good, bad, n=200):
    return {"good": int(n * good), "bad": int(n * bad), "open": n - int(n * good) - int(n * bad)}


def test_a_lasting_change_is_told_once_at_its_own_delivery_and_is_the_usual_mix_later():
    before = [(f"a{i}", mix(0.60 + 0.01 * (i % 3), 0.2)) for i in range(10)]
    after = [(f"b{i}", mix(0.20 + 0.01 * (i % 3), 0.2)) for i in range(12)]
    assert list(LA.changes(before + after, CFG)) == ["b0"]
    back = [("c0", mix(0.6, 0.2))]
    assert list(LA.changes(before + after + back, CFG)) == ["b0", "c0"]                   # the old mix is a change now


def test_one_odd_delivery_does_not_become_what_is_usual():
    files = [(f"a{i}", mix(0.6, 0.2)) for i in range(10)] + [("odd", mix(0.1, 0.8)), *((f"n{i}", mix(0.6, 0.2)) for i in range(3)), ("odd2", mix(0.1, 0.8))]
    assert list(LA.changes(files, CFG)) == ["odd", "odd2"]


@pytest.mark.parametrize("seed", range(5))
def test_chance_and_an_ordinary_up_and_down_are_not_told(seed):
    rnd, files = random.Random(seed), []
    for i in range(60):
        p = 0.5 + 0.08 * rnd.uniform(-1, 1)
        n = rnd.randrange(50, 400)
        a = sum(rnd.random() < p for _ in range(n))
        files.append((f"f{i}", {"x": a, "y": n - a}))
    assert LA.changes(files, CFG) == {}


def drawn(rnd, weights, n):
    from collections import Counter
    return dict(Counter(rnd.choices("abcdef", weights, k=n)))


@pytest.mark.parametrize("rows,least", [(90, 30), (150, 40), (400, 40)])      # ninety rows: chance alone moves one in seven
def test_chance_is_counted_once_so_a_lasting_change_is_told_in_files_of_few_rows_too(rows, least):
    """Three rows in ten move to another value and stay there. The files before it were moved by chance as well: asked
    for on top of theirs, no file of few rows ever stands out, and once taken for usual it hides the ones after it."""
    usual, later = (50, 20, 12, 8, 6, 4), (20, 20, 42, 8, 6, 4)
    told = early = twice = 0
    for seed in range(40):
        rnd = random.Random(seed)
        files = [(f"a{i:02d}", drawn(rnd, usual, rows)) for i in range(20)] + [(f"b{i:02d}", drawn(rnd, later, rows)) for i in range(12)]
        got = list(LA.changes(files, CFG))
        told += any(f in ("b00", "b01") for f in got)
        early += any(f.startswith("a") for f in got)
        twice += len([f for f in got if f.startswith("b")]) > 1
    assert told >= least and early == 0 and twice <= 2, (told, early, twice)       # one change is told once, but for chance


def test_a_changed_mix_is_a_finding_in_words(tmp_path):
    rig = Rig(tmp_path)
    many = lambda i, rows: [{**r, "no": f"{r['no']}-{k}"} for k in range(4) for r in rows]          # noqa: E731
    rig.history(many)
    other = lambda i: [{**r, "code": "north" if k % 4 else r["code"]} for k, r in enumerate(many(i, rig.rows(i)))]     # noqa: E731
    rig.put(LAST, other(LAST))
    f = rig.found(LAST)["mix.changed:code"]
    said = P.seen({**f, "observed_json": f["observed"], "expected_json": f["expected"]})
    assert "“north”" in said and "instead of 25%" in said and "96 rows" in said
    rig.put(LAST + 1, other(LAST + 1))
    assert not any(k.startswith("mix.") for k in rig.found(LAST + 1))
