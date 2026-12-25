"""Brief X8, stage E: a complete file without a final line break is read (E2), names with the day or the month first
are read when they are certain (E3), and files that come once a week are not called daily (E4)."""
from __future__ import annotations

import datetime as dt

import pytest

from pipeline_agent.detection import readers as R
from pipeline_agent.setup import survey as SV

BASE = dt.date(2027, 3, 1)                                 # a Monday


def look(root, tmp_path):
    (tmp_path / "contracts").mkdir(exist_ok=True)
    return SV.survey(root, tmp_path / "contracts")


def files(root, names, body="berth,tons\nA1,10\n"):
    root.mkdir(parents=True, exist_ok=True)
    for n in names:
        (root / n).write_text(body)


# ------------------------------------------------------------------ E2
def read(raw: bytes, tmp_path, others=()):
    from types import SimpleNamespace
    folder = tmp_path / "in"
    folder.mkdir(exist_ok=True)
    for n, b in others:
        (folder / n).write_bytes(b)
    p = folder / "tide_2027-03-04.csv"
    p.write_bytes(raw)
    spec = SimpleNamespace(reader={}, formats={}, expected_schema={"berth": "string", "day": "date", "tons": "float64"})
    return R._read_csv(raw, spec, p)


def test_a_complete_file_without_a_last_line_break_is_read(tmp_path):
    cols, rows, status, why = read(b"berth,day,tons\nA1,2027-03-04,10.5\nA2,2027-03-04,7.25", tmp_path)
    assert status == "ok", why
    assert len(rows) == 2 and rows[-1]["tons"] == "7.25"


def test_a_file_cut_inside_its_last_row_is_still_refused(tmp_path):
    assert read(b"berth,day,tons\nA1,2027-03-04,10.5\nA2,2027-0", tmp_path)[2] == "truncated"
    assert read(b"berth,tons,day\nA1,10.5,2027-03-04\nA2,7.25,2027-0", tmp_path)[2] == "truncated"


def test_where_the_other_files_end_with_a_line_break_a_missing_one_is_a_cut(tmp_path):
    before = [(f"tide_2027-03-0{i}.csv", b"berth,day,tons\nA1,2027-03-01,1.0\n") for i in (1, 2, 3)]
    assert read(b"berth,day,tons\nA1,2027-03-04,10.5\nA2,2027-03-04,7.2", tmp_path, before)[2] == "truncated"


# ------------------------------------------------------------------ E3
@pytest.mark.parametrize("fmt, first", [("%d-%m-%Y", "day"), ("%m-%d-%Y", "month")])
def test_names_with_the_year_last_are_read_when_the_set_makes_the_order_certain(tmp_path, fmt, first):
    root = tmp_path / "data"
    days = [BASE + dt.timedelta(days=i) for i in range(20)]             # days above 12 are among them
    files(root, [f"tide_{d.strftime(fmt)}.csv" for d in days])
    got = look(root, tmp_path)
    assert not got["unreadable"], got["unreadable"]
    (src,) = got["sources"]
    assert src["files"] == 20 and src["cadence"] == "daily"
    assert [x.replace("-", "") for x in src["date_range"]] == ["20270301", "20270320"]


def test_names_that_could_be_either_are_refused_with_the_true_reason(tmp_path):
    root = tmp_path / "data"
    files(root, [f"tide_0{i}-03-2027.csv" for i in range(1, 8)])
    got = look(root, tmp_path)
    assert not got["sources"]
    (why,) = [u["why"] for u in got["unreadable"]]
    assert "which number is the day and which the month" in why and "a year but no day" not in why


def test_a_pattern_with_the_day_first_gives_each_file_its_day_in_order(tmp_path):
    from pipeline_agent.contracts import periods as P
    root = tmp_path / "data"
    files(root, ["tide_01-04-2027.csv", "tide_30-03-2027.csv", "tide_31-03-2027.csv"])
    got = P.list_matches("tide_{DD}-{MM}-{YYYY}.csv", root)
    assert look(root, tmp_path)["sources"][0]["date_range"] == ("2027-03-30", "2027-04-01")
    assert [f for f, _ in got] == ["tide_30-03-2027.csv", "tide_31-03-2027.csv", "tide_01-04-2027.csv"]


# ------------------------------------------------------------------ E4
def test_files_that_come_on_one_weekday_are_weekly(tmp_path):
    root = tmp_path / "data"
    files(root, [f"tide_{BASE + dt.timedelta(weeks=i)}.csv" for i in range(5)])
    assert look(root, tmp_path)["sources"][0]["cadence"] == "weekly"


def test_files_of_every_day_stay_daily(tmp_path):
    root = tmp_path / "data"
    files(root, [f"tide_{BASE + dt.timedelta(days=i)}.csv" for i in range(5)])
    assert look(root, tmp_path)["sources"][0]["cadence"] == "daily"
