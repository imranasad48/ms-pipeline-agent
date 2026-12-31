"""Brief AC2, stage 1: one long text in one cell keeps no table from loading, and a file that cannot be cut into rows and
cells is a finding about that file, not a check that breaks. Invented data: sales of a shop with a note on each."""
from __future__ import annotations

import csv
import sqlite3
import sys

import pytest

from pipeline_agent.detection.readers import _read_csv
from pipeline_agent.generation import validate as V
from tests.dbt import three_tables as TT

LONG = "a very long note; " * 12_000                       # 216,000 characters: more than the library's own limit


class Spec:
    reader, aliases, expected_schema, formats = {}, {}, {"no": "int64", "note": "string"}, {}


def test_a_long_text_is_read_whole():
    cols, recs, status, why = _read_csv(f'no,note\n1,"{LONG}"\n2,short\n'.encode(), Spec)
    assert (status, len(recs), recs[0]["note"] == LONG) == ("ok", 2, True), why


@pytest.mark.parametrize("note", [LONG, "short"])
def test_a_quote_that_never_ends_is_told_and_no_row_is_lost_in_silence(note):
    text = f'no,note\n1,fine\n2,"{note}\n3,short\n4,short\n'
    _, recs, status, why = _read_csv(text.encode(), Spec)
    assert (status, recs) == ("unreadable", []) and "a quote opened in row 2 is never closed" in why
    assert _read_csv(text.rstrip("\n").encode(), Spec)[2] == "truncated"


@pytest.mark.parametrize("text,rows", [('no,note\n1,"a\nb"\n', 1), ("no,note\n1,x\n2,y\n", 2), ("no,note\n", 0), ('no,note\n1,"he said ""no"""\n', 1)])
def test_a_file_in_order_is_read_as_before(text, rows):
    _, recs, status, _ = _read_csv(text.encode(), Spec)
    assert (status, len(recs)) == ("ok", rows)


def test_what_the_library_cannot_read_is_said_of_the_file():
    had = csv.field_size_limit()
    try:
        csv.field_size_limit(5)
        _, _, status, why = _read_csv(b"no,note\n1,longer than that\n", Spec)
    finally:
        csv.field_size_limit(had)
    assert status == "unreadable" and "cannot be read as rows and cells" in why


def test_the_table_loads_with_the_long_text_in_it(tmp_path):
    """The whole load: raw, cleaned and ready."""
    TT.build(tmp_path)
    TT.deliver(tmp_path / "data", 0)
    f = next((tmp_path / "data" / "sales").rglob("*.csv"))
    rows = list(csv.reader(f.open(newline="")))
    shop = rows[0].index("shop")
    rows[1][shop] = LONG.strip()
    with f.open("w", newline="") as fh:
        csv.writer(fh, lineterminator="\n").writerows(rows)
    got = V.run_staged(tmp_path, "shops", tmp_path / "data", [], sys.executable)
    assert all(v == "pass" for v in got["results"].values()), got["errors"]
    db = next(p for p in tmp_path.rglob("*.db") if "ready" in p.name or _has(p, "shops"))
    assert sqlite3.connect(db).execute("select max(length(shop)) from shops").fetchone()[0] == len(LONG.strip())


def _has(p, table) -> bool:
    with sqlite3.connect(p) as con:
        return bool(con.execute("select 1 from sqlite_master where name=? and type='table'", (table,)).fetchone())
