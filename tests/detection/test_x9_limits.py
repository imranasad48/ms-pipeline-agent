"""Brief X9, stage C: an accepted value moves a limit to itself and no further, falls and rises are judged by the
source's own ups and downs, and what is unusual but valid is told as one line (never a finding)."""
from __future__ import annotations

import datetime as dt
import random

import pytest
import yaml

from pipeline_agent import state as S
from pipeline_agent.detection import watch
from pipeline_agent.detection.checks.volume_nulls import band_for
from tests.detection.test_x8_limits import ROWS, AMOUNT, Src, life, unit      # noqa: F401  (life: a fixture)


def limits(s, i):
    lo, hi, _ = band_for(s.spec, s.ctx(), f"in/s_{s.day(i)}.csv")
    return lo, hi


def steady(s, n=40, level=1000, width=0.03, seed=1):
    rnd = random.Random(seed)
    for i in range(n):
        s.put(i, round(level * (1 + rnd.uniform(-width, width))))


# ------------------------------------------------------------------ C2
@pytest.mark.parametrize("odd, side", [(3, "low"), (2600, "high")])
def test_an_accepted_value_moves_its_own_limit_to_itself_and_leaves_the_other(tmp_path, odd, side):
    s = Src(tmp_path)
    steady(s)
    s.put(40, odd)
    s.put(41, 1000)
    s.learn(20)
    lo, hi = limits(s, 41)
    assert ROWS in s.found(40)
    s.accept(40, ROWS)
    assert ROWS not in s.found(40)
    assert limits(s, 41) == ((odd, hi) if side == "low" else (lo, odd))


def test_many_accepted_small_deliveries_do_not_let_a_hundredfold_one_pass(tmp_path):
    s = Src(tmp_path)
    steady(s, 60)
    for i in range(60, 72):
        s.put(i, 2 + i % 3)
    s.put(72, 100_000)
    s.learn(20)
    lo, hi = limits(s, 60)
    for i in range(60, 72):
        s.accept(i, ROWS)
    assert ROWS in s.found(72) and limits(s, 72)[1] <= hi


def test_a_start_from_nothing_is_a_change_of_level_and_no_yearly_rhythm(tmp_path):
    s = Src(tmp_path)
    for i in range(8):
        s.put(i, 1)
    for i in range(8, 8 + 125):
        s.put(i, 1000 + i % 7)
    s.learn(20)
    assert max(limits(s, i)[1] for i in range(60, 133)) < 2000


# ------------------------------------------------------------------ C3
def test_the_same_fall_is_a_finding_where_it_is_unlike_the_source_and_none_where_it_is_like_it(tmp_path):
    calm, lively = Src(tmp_path), None
    steady(calm, 40)
    calm.put(40, 700)
    calm.learn(20)
    (tmp_path / "b").mkdir()
    lively = Src(tmp_path / "b")
    rnd = random.Random(4)
    for i in range(40):
        lively.put(i, round(1000 * rnd.choice([0.55, 0.75, 1.0, 1.3, 1.7])))
    lively.put(40, 500)
    lively.learn(20)
    assert ROWS in calm.found(40) and ROWS not in lively.found(40)


def test_a_rise_is_judged_like_a_fall(tmp_path):
    s = Src(tmp_path)
    steady(s, 60, level=1000, width=0.03)
    for i, n in ((10, 1500), (11, 1480)):                   # two high ones long ago set no limit for ever
        s.put(i, n)
    s.put(60, 1450)
    s.learn(20)
    assert ROWS in s.found(60)


def test_every_number_of_the_limits_can_be_set_for_one_source(tmp_path):
    from pipeline_agent.detection import config as C
    base = C._yaml(C.DEFAULTS_FILE)
    assert C.validate_thresholds({"sources": {"sales": {"limits": {"notable_k": 9, "level_window": 4}}}}, base) == []
    assert all(isinstance(v, (int, float, dict)) for v in base["limits"].values())


def test_a_new_workspace_carries_every_fixed_number_with_its_reason(tmp_path):
    from pipeline_agent import workspace as W
    from pipeline_agent.detection import config as C
    (tmp_path / "d").mkdir()
    ws = W.init(tmp_path / "ws", data_root=tmp_path / "d", name="acme")
    text = ws.thresholds.read_text()
    doc, base = yaml.safe_load(text), C._yaml(C.DEFAULTS_FILE)
    assert C.validate_thresholds(doc, base) == []
    assert doc["defaults"] == {k: base[k] for k in C.STARTER}
    for section in ("limits", "loading"):
        for name in base[section]:
            [line] = [ln for ln in text.splitlines() if ln.startswith(f"#   {name}:")]
            assert len(line.split("#")[-1].strip()) > 15, line
    before = C.load_config(workspace=False, thresholds=None)
    after = C.load_config(workspace=ws)
    assert all(before[k] == after[k] for k in C.STARTER)          # the same checks as without them


# ------------------------------------------------------------------ C4
def notes_of(s, i):
    class M:
        sources, references = [s.spec], []
    key = ("sales", watch.period_key(s.spec, s.day(i)))
    out = watch.run_pass([M], s.ctx(), None, dt.datetime.combine(s.day(i), dt.time(23)), only_units={key})
    assert not out["errors"]
    [u] = out["units"]
    return [(n["kind"], n["column"]) for n in u["notes"]], [f["check_id"] for f in u["findings"]]


def test_an_unusual_delivery_inside_its_limits_is_worth_knowing_and_no_finding(tmp_path):
    s = Src(tmp_path)
    rnd = random.Random(7)
    for i in range(50):
        s.put(i, round(1000 * (1 + rnd.uniform(-0.15, 0.15))))
    s.put(50, 655)                                                    # inside the limits (644), below its ups and downs (664)
    s.put(51, 1000)
    s.learn(20)
    assert notes_of(s, 50) == ([("rows_low", "")], [])
    assert notes_of(s, 51) == ([], [])                                  # a step back to the usual is none


def test_a_fault_is_not_told_a_second_time_as_worth_knowing(tmp_path):
    s = Src(tmp_path)
    steady(s, 40)
    s.put(40, 100)
    s.learn(20)
    kinds, found = notes_of(s, 40)
    assert ROWS in found and kinds == []


def test_the_largest_value_so_far_is_worth_knowing_once(tmp_path):
    s = Src(tmp_path)
    for i in range(30):
        s.put(i, 100, top=100.0 + i % 5)
    s.put(30, 100, top=110.0)
    s.put(31, 100, top=110.0)
    s.learn(20)
    assert notes_of(s, 30) == ([("value_high", "amount")], []) and notes_of(s, 31) == ([], [])
    s.put(32, 100, top=4000.0)
    kinds, found = notes_of(s, 32)
    assert AMOUNT in found and kinds == []


NOTE = {"kind": "rows_low", "column": "", "file": "f", "value": 420, "usual": 990, "before": 1000, "deliveries": 40}


def test_it_costs_no_job_no_hold_and_no_finding_and_the_first_history_is_not_told(life):
    from pipeline_agent import worth
    lc, w = life
    lc.apply_pass({"units": [unit(w, 0, notes=[NOTE])], "partial": True})
    assert worth.all_notes(w.db) == []                                   # what the source came with is no news
    out = lc.apply_pass({"units": [unit(w, 3, cause="data", notes=[NOTE])], "partial": True})
    [n] = worth.told(w.db, w.root)
    assert (n["source_id"], n["period"], n["kind"]) == ("counts", w.day(3), "rows_low")
    assert not (out.raised or out.heal_jobs or out.alerts) and lc.held() == {} and lc.store.incidents("1=1", ()) == []
    lc.apply_pass({"units": [unit(w, 3, cause="data", files="g", notes=[])], "partial": True})
    assert worth.all_notes(w.db) == []                                   # the file came again and is an ordinary one


def test_a_kind_can_be_switched_off_and_is_still_counted(life):
    from pipeline_agent import worth
    lc, w = life
    lc.apply_pass({"units": [unit(w, 0)], "partial": True})
    lc.apply_pass({"units": [unit(w, 3, cause="data", notes=[NOTE])], "partial": True})
    assert worth.switch(w.root, "rows_low", False, "a person") and not worth.switch(w.root, "rows_low", False, "a person")
    assert worth.told(w.db, w.root) == [] and worth.counts(w.db) == {"rows_low": 1}
    assert [h["by"] for h in worth.history(w.root)] == ["a person"]
    worth.switch(w.root, "rows_low", True, "a person")
    assert len(worth.told(w.db, w.root)) == 1
    with pytest.raises(ValueError):
        worth.switch(w.root, "no such kind", False, "a person")


def test_the_line_says_the_numbers_of_the_record():
    from pipeline_agent import worth
    title, text = worth.says({**NOTE, "period": "2027-03-01"}, "Sales")
    assert title == "Fewer rows than usual" and "420 rows" in text and "about 990" in text and "58% fewer" in text
    assert "nothing was held or changed" in text


def test_the_record_of_an_accepted_value_says_how_far_it_moves_which_limit(tmp_path):
    from pipeline_agent import normal
    inc = {"incident_id": "i", "source_id": "s", "check_id": "volume.row_count", "period": "2027-03-01", "files": ["f.csv"],
           "expected_json": '{"rows_per_file": {"min": 940, "max": 1100}}', "observed_json": '{"per_file_rows": {"f.csv": 12}}'}
    rec = normal.accept(tmp_path, inc, "a person", "a small one")
    text = normal.says(rec)
    assert "lower limit was 940" in text and "down to 12, no further" in text and "1,100" not in text
    many = normal.says(normal.accept(tmp_path, {**inc, "check_id": "value_range.out_of_bounds:price", "expected_json": '{"min": 1, "max": 1100}', "observed_json":
                       '{"per_file": {"f.csv": {"examples": [1500.0, 1200.0]}}}'}, "a person", "x"))
    assert "upper limit was 1,100" in many and "up to 1,500, no further" in many
    assert normal.says(normal.accept(tmp_path, {**inc, "check_id": "nulls.spike:a", "expected_json": '{"max_null_rate": 0.1}'},
                                     "a person", "x")) == ""
