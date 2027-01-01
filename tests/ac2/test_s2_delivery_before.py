"""Brief AC2, stage 2: every delivery is put beside the ones before it, from the second one on. Invented data: a shop's
numbered sales (tests/detection/test_x8_limits.py)."""
from __future__ import annotations

import pytest

from pipeline_agent import worth as WO
from pipeline_agent.detection import notable
from pipeline_agent.detection.engine import check_source, profile_source
from tests.detection.test_x8_limits import AMOUNT, ROWS, Src                     # noqa: F401

NOTE = "nulls.spike:note"


def shop(tmp_path, *deliveries, learned=0, **over):
    s = Src(tmp_path, **over)
    for i, d in enumerate(deliveries):
        s.put(i, **{"rows": 200, **d})
    if learned:
        s.learn(learned)
    return s


def test_a_column_that_comes_empty_is_told_at_the_second_delivery(tmp_path):
    s = shop(tmp_path, {}, {"empty": 1.0}, learned=1)
    f = s.found(1)[NOTE]
    assert f.observed["per_file"] == {f"in/s_{s.day(1)}.csv": {"null_rate": 1.0, "rows": 200}} and f.expected["max_null_rate"] < 1
    assert NOTE not in s.found(0)


def test_and_when_wide_limits_would_let_it_pass(tmp_path):
    shares = [0.3, 0.9, 0.5, 0.96, 0.4, 0.92, 0.6, 0.93, 0.35, 0.9]
    s = shop(tmp_path, *[{"empty": x} for x in shares], {"empty": 0.93}, {"empty": 1.0}, learned=8)
    assert NOTE not in s.found(10) and NOTE in s.found(11)


def test_it_is_told_until_somebody_says_it_may_be_so(tmp_path):
    s = shop(tmp_path, {}, {"empty": 1.0}, {"empty": 1.0}, learned=1)
    assert NOTE in s.found(1) and NOTE in s.found(2)
    s.accept(1, NOTE)
    assert NOTE not in s.found(1) and NOTE not in s.found(2)


def test_a_column_that_never_had_values_or_often_has_none_is_not_told(tmp_path):
    never = shop(tmp_path, {"empty": 1.0}, {"empty": 1.0}, learned=1)
    assert NOTE not in never.found(1)
    (tmp_path / "b").mkdir()
    often = shop(tmp_path / "b", *[{"empty": float(x)} for x in (0, 1, 0, 1, 0, 1, 1)], learned=1)
    assert NOTE not in often.found(6)


def test_a_mostly_empty_column_in_a_short_file_may_be_empty_by_chance(tmp_path):
    s = shop(tmp_path, {"empty": 0.9}, {"rows": 12, "empty": 1.0}, learned=1)
    assert NOTE not in s.found(1)


@pytest.mark.parametrize("empty, told", [(0.6, True), (0.3, False)])
def test_a_share_of_empty_values_that_breaks_is_told_while_nothing_is_learned(tmp_path, empty, told):
    s = shop(tmp_path, {"empty": 0.1}, {"empty": 0.15}, {"empty": empty}, learned=2)
    assert (NOTE in s.found(2)) is told


def test_a_smaller_rise_is_worth_knowing_while_nothing_is_learned(tmp_path):
    from pipeline_agent import worth
    s = shop(tmp_path, {"empty": 0.0}, {"empty": 0.05}, {"empty": 0.2}, {"empty": 0.2}, {"empty": 0.08}, learned=2)
    told = []
    for i in range(5):
        ctx = s.ctx()
        found = check_source(s.spec, s.day(i), ctx)
        assert NOTE not in {f.check_id for f in found}
        told.append([n for n in notable.of_delivery(s.spec, ctx, profile_source(s.spec, s.day(i), ctx), found) if n["kind"] == "more_empty"])
    assert [len(x) for x in told] == [0, 0, 1, 0, 0]                 # once: the delivery after it has this one before it
    title, text = worth.says({**told[2][0], "period": s.day(2)}, "Shop")
    assert title == "More empty values than so far" and "(20% now, 5% in the one before)" in text and "nothing was held" in text


@pytest.mark.parametrize("rows, told", [(50, True), (700, True), (100, False), (500, False)])
def test_a_number_of_rows_that_breaks_is_told_at_the_second_delivery(tmp_path, rows, told):
    s = shop(tmp_path, {}, {"rows": rows}, learned=1)
    found = s.found(1)
    assert (ROWS in found) is told
    if told:
        assert found[ROWS].expected["usual_rows"] == 200


def test_a_size_that_was_there_before_and_small_numbers_are_no_break(tmp_path):
    s = shop(tmp_path, {}, {"rows": 700}, {}, {"rows": 700}, learned=1)
    assert ROWS not in s.found(2) and ROWS not in s.found(3)
    (tmp_path / "b").mkdir()
    few = shop(tmp_path / "b", {"rows": 3}, {"rows": 11}, learned=1)
    assert ROWS not in few.found(1)


def test_once_limits_are_learned_they_judge_the_number_of_rows(tmp_path):
    rows = [100, 110, 90, 105, 95, 100, 108, 700]
    s = shop(tmp_path, *[{"rows": n} for n in rows], learned=7)
    assert s.found(7)[ROWS].expected["rows_per_file"]["max"] < 300


# ------------------------------------------------------------------ a column no table loads
class Beside(Src):
    """The same files with one more column, which the declaration does not name."""

    def more(self, i, value):
        p = self.tmp / "in" / f"s_{self.day(i)}.csv"
        lines = p.read_text().splitlines()
        p.write_text("\n".join([lines[0] + ",tint", *(ln + "," + value(k) for k, ln in enumerate(lines[1:]))]) + "\n")


def lines_of(tmp_path, *values):
    s = Beside(tmp_path)
    for i, v in enumerate(values):
        s.put(i, 200)
        if v is not None:
            s.more(i, v)
    s.learn(1)
    out = []
    for i in range(len(values)):
        ctx = s.ctx()
        found = check_source(s.spec, s.day(i), ctx)
        out.append([n for n in notable.of_delivery(s.spec, ctx, profile_source(s.spec, s.day(i), ctx), found) if n["kind"].startswith("unread")])
    return out


full, bare = (lambda k: "red"), (lambda k: "")


def test_it_is_told_once_when_it_comes_without_values(tmp_path):
    first, second, third = lines_of(tmp_path, full, bare, bare)
    assert first == [] and third == [] and second[0]["columns"] == ["tint"]
    title, text = WO.says({**second[0], "period": "2027-01-11"}, "Sales")
    assert title == "A column no table uses lost its values" and "tint: 100% are empty, before 0%" in text


def test_it_is_told_once_when_it_stops_coming(tmp_path):
    first, second, third = lines_of(tmp_path, full, None, None)
    assert first == third == [] and [n["kind"] for n in second] == ["unread_stopped"]
    assert "stopped coming" in WO.says({**second[0], "period": "2027-01-11"}, "Sales")[0]


def test_a_few_more_empty_values_are_nothing(tmp_path):
    assert lines_of(tmp_path, full, lambda k: "" if k % 10 == 0 else "red") == [[], []]
