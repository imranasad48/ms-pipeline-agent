"""Brief X9, C4 on the pages: what is unusual but valid is one quiet line, and a kind of it can be turned off."""
from __future__ import annotations

import datetime as dt
import json
import sqlite3

from pipeline_agent import digest as DG
from tests.dashboard.test_ui import get, post, system  # noqa: F401  (a fixture)

NOTE = {"value": 420, "usual": 990, "before": 1000}


def _keep(s):
    with sqlite3.connect(s.store.path) as con:
        con.execute("INSERT INTO notes (source_id, period, kind, col, data_json, at) VALUES (?,?,?,?,?,?)",
                    ("trips_raw", "2026-05-04", "rows_low", "", json.dumps(NOTE), dt.datetime.now().isoformat(timespec="seconds")))


def test_it_is_a_line_in_activity_and_in_the_summary_and_never_asks_for_anything(system):  # noqa: F811
    s = system
    home, needs, jobs = get(s, "/")[1], len(s.store.incidents()), len(s.store.jobs())
    _keep(s)
    page = get(s, "/activity?show=worth")[1]
    assert "Worth knowing" in page and "420 rows" in page and "58% fewer" in page
    assert ("needs you" in home.lower()) == ("needs you" in get(s, "/")[1].lower())
    assert (len(s.store.incidents()), len(s.store.jobs())) == (needs, jobs)
    items = DG.collect(s.ws, s.store)
    assert [x for x in items["worth"]["new"]] and not [x for x in items["waiting"]["new"] if "420" in x["text"]]


def test_a_kind_is_turned_off_on_the_rules_page_and_the_page_says_how_many_were_recorded(system):  # noqa: F811
    s = system
    _keep(s)
    rules = get(s, "/rules")[1]
    assert "Fewer rows than usual" in rules and "Do not tell me" in rules
    code, *_ = post(s, "/policy/worth", kind="rows_low", told="0", decided_by="a person")
    assert code == 303
    assert "420 rows" not in get(s, "/activity?show=worth")[1]
    assert "Tell me again" in get(s, "/rules")[1]
    post(s, "/policy/worth", kind="rows_low", told="1", decided_by="a person")
    assert "420 rows" in get(s, "/activity?show=worth")[1]
