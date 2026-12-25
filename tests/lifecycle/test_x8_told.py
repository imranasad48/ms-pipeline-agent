"""Brief X8, stage B: every business event is counted and the newest are told (B1); no sentence contradicts the
state of the loads (B3)."""
from __future__ import annotations

import datetime as dt
import sqlite3

import pytest

from pipeline_agent import business as B
from pipeline_agent import feed as F
from pipeline_agent import plain as P
from pipeline_agent.runtime import metadata as M
from tests.dashboard.test_ui import get, system, visible  # noqa: F401  (fixture)
from tools.ui_checks import untrue

ME = {"decided_by": "Noor", "decided_via": "test", "decided_at": "2027-04-28T09:00:00"}
NOW = dt.datetime(2027, 4, 28, 12)
RULE = {"id": "late", "name": "Came late", "kind": "limit", "table": "arrivals", "column": "late", "direction": "above",
        "limit": {"value": 0}, "per": ["ref"], "date": "day", "message": "{ref} came late.", "treatment": "record"}


def more(s, days, per_day=2):
    con = sqlite3.connect(s.ws.warehouse)
    with con:
        con.execute("CREATE TABLE IF NOT EXISTS arrivals (ref TEXT, day TEXT, late INTEGER)")
        con.executemany("INSERT INTO arrivals VALUES (?,?,1)", [(f"R{d:02d}-{k}", f"2027-03-{d:02d}", ) for d in days for k in range(per_day)])
    con.close()


@pytest.fixture
def few(monkeypatch):
    monkeypatch.setattr(B, "MAX_ALERTS_PER_RULE", 6)


def evaluate(s):
    return B.run(s.store, s.ws.root, s.ws.warehouse, NOW)


def test_past_the_limit_the_newest_are_told_and_every_event_is_counted(system, few):
    s = system
    more(s, range(1, 3))
    B.add_rule(s.ws.root, RULE, s.ws.warehouse, NOW, ME)
    evaluate(s)                                                        # 4 events, all listed
    more(s, range(3, 9))                                               # 12 more: 16 in all
    out = evaluate(s)
    told = {a["day"] for a in out["raised"]}
    assert told == {"2027-03-06", "2027-03-07", "2027-03-08"}          # the newest, not the oldest
    more(s, [9])
    assert {a["day"] for a in evaluate(s)["raised"]} == {"2027-03-09"}   # an event past the limit is still told
    assert B.counts(s.ws.incidents_db)["open"] == 18                   # and all of them counted
    kept = B.alerts(s.ws.incidents_db, status="open", limit=10 ** 6)
    assert len(kept) + B.beyond(s.ws.incidents_db)["late"] == 18
    n = len(kept)
    for path in ("/rules?tab=business&s=alerts", "/activity?show=business", "/activity?show=business&rule=late"):
        assert f"the newest {n} of 18" in visible(get(s, path)[1]), path
    assert "18 open" in visible(get(s, "/rules?tab=business")[1])


def test_the_email_counts_the_events_that_are_not_listed(system, few):
    s = system
    more(s, [1])
    B.add_rule(s.ws.root, RULE, s.ws.warehouse, NOW, ME)
    evaluate(s)
    more(s, range(2, 12))                                              # 20 new, 6 kept one by one
    evaluate(s)
    sent = [r["payload_json"] for r in s.store.query("SELECT payload_json FROM alert_intents WHERE group_id LIKE 'notice:ba-new:%'")]
    assert len(sent) == 1 and "Came late (20)" in sent[0] and "Only the newest 6 are listed one by one" in sent[0], sent


def test_what_left_the_data_closes_also_past_the_limit_and_a_person_can_close_them_all(system, few):
    s = system
    more(s, range(1, 9))
    B.add_rule(s.ws.root, RULE, s.ws.warehouse, NOW, ME)
    evaluate(s)
    con = sqlite3.connect(s.ws.warehouse)
    with con:
        con.execute("DELETE FROM arrivals WHERE day='2027-03-08'")
    con.close()
    assert evaluate(s)["closed"] == 2
    assert B.counts(s.ws.incidents_db)["open"] == 14
    assert s.svc.close_business_alerts([], "late", "dealt with") == 14
    assert B.counts(s.ws.incidents_db).get("open", 0) == 0
    evaluate(s)
    assert B.beyond(s.ws.incidents_db) == {}                           # closed stays closed


# ------------------------------------------------------------------ B3
def ago(minutes) -> str:
    return (dt.datetime.now(dt.timezone.utc) - dt.timedelta(minutes=minutes)).replace(microsecond=0).isoformat()


STATES = {"failed": dict(status="failed", error="ConnectionError: gone", finished_at="now"),
          "waits for its second try": dict(status="failed", error="RuntimeError: x", finished_at="now"),
          "being tried again": dict(status="running", again=True)}


@pytest.mark.parametrize("state", sorted(STATES))
def test_no_page_says_a_sentence_the_loads_contradict(system, state):
    s, how = system, dict(STATES[state])
    db = s.ws.warehouse
    M.update_run(db, "trips", M.latest_run(db, "trips")["run_id"], started_at=ago(60))
    new_column(s)
    recorded(s)
    M.start_run(db, "trips", "arrival__2", contract_version=1, origin="airflow", table="trips")
    if how.pop("again", False):
        M.update_run(db, "trips", "arrival__2", status="failed", error="RuntimeError: x", finished_at=ago(1))
        M.next_try(db, "trips", "arrival__2", "extract")
    else:
        M.update_run(db, "trips", "arrival__2", **{**how, "finished_at": M.utc_now()})
    failed = M.latest_run(db, "trips")["status"] == "failed"
    names = [("Trips", "failed" if failed else "running")]
    facts = [{"name": n, "last_load": st, "pending": True} for n, st in names]
    for path in ("/", "/data", "/activity", "/activity?show=handled", "/health", "/health/storage"):
        code, html = get(s, path)
        assert code == 200 and untrue(visible(html), facts) == [], path


def new_column(s):
    insert(s, "schema.new_column", "schema", "open", "", 1)


def recorded(s):
    insert(s, "volume.row_count", "volume_nulls", "resolved", "recorded", 0)


def insert(s, check, family, status, resolution, needs):
    now = dt.datetime.now().isoformat(timespec="seconds")
    row = {"incident_id": f"i-{check}", "pipeline_id": "trips", "source_id": "rides", "check_id": check, "check_family": family,
           "severity": "warn", "period": "2027-03-01", "occurrence": 1, "fingerprint": "f", "status": status, "reason": "x",
           "resolution": resolution, "needs_human": needs, "detected_at": now, "updated_at": now, "resolved_at": now if resolution else None,
           "observed_json": '{"column": "helmet", "columns": ["helmet"]}', "expected_json": "{}", "affected_files_json": "[]"}
    have = {r["name"]: r for r in s.store.query("PRAGMA table_info(incidents)")}
    with s.store.tx() as con:
        cols = [c for c in row if c in have]
        rest = [c for c, r in have.items() if r["notnull"] and r["dflt_value"] is None and c not in cols]
        con.execute(f"INSERT INTO incidents ({', '.join(cols + rest)}) VALUES ({', '.join('?' * (len(cols) + len(rest)))})",
                    [row[c] for c in cols] + ["" for _ in rest])


def test_what_was_recorded_only_says_whether_its_data_was_loaded(tmp_path):
    db = tmp_path / "wh.db"
    inc = {"pipeline_id": "p", "detected_at": dt.datetime.now().isoformat(), "resolution": "recorded", "reason": ""}
    assert F.loaded(inc, F.last_loads(db)) is None
    M.start_run(db, "p", "r1", contract_version=1, origin="airflow", table="p")
    M.update_run(db, "p", "r1", status="failed", error="SourceError: x", finished_at=M.utc_now())
    assert F.loaded(inc, F.last_loads(db)) is False
    assert "not in the table yet" in P.handled(inc, False)[1] and "loaded as delivered" not in P.handled(inc, False)[1]
    M.start_run(db, "p", "r2", contract_version=1, origin="airflow", table="p")
    M.update_run(db, "p", "r2", status="succeeded", finished_at=(dt.datetime.now(dt.timezone.utc) + dt.timedelta(seconds=2)).isoformat())
    assert F.loaded(inc, F.last_loads(db)) is True and "loaded as delivered" in P.handled(inc, True)[1]
