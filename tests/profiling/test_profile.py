"""`pa profile` on the bike-share fixture (nothing in it is shared with the supply-chain data):
the facts generation is driven by are measured from the files, the same way every time."""
from __future__ import annotations

import json
import shutil

import pytest

from pipeline_agent.profiling.profile import profile_sources, render_markdown
from tests.bikeshare.world import CONTRACTS, Bikeshare


@pytest.fixture(scope="module")
def doc(tmp_path_factory):
    root = tmp_path_factory.mktemp("bs")
    w = Bikeshare(root / "data").build()
    (w.root / "ledger" / "answer_key.csv").write_text("never read")
    contracts = root / "contracts"
    shutil.copytree(CONTRACTS, contracts)
    (contracts / "trips.yaml").unlink()                    # profile the trips sources as if new
    d = profile_sources(["ledger/rides_*.csv", "stations/dock_feed_*.json", "audits/maintenance_*.xlsx",
                         "fleet_register", "telemetry"], w.root, contracts, ("answer_key.*",))
    again = profile_sources(["ledger/rides_*.csv", "stations/dock_feed_*.json", "audits/maintenance_*.xlsx",
                             "fleet_register", "telemetry"], w.root, contracts, ("answer_key.*",))
    return {s["key"]: s for s in d["sources"]}, d, again


def test_deterministic(doc):
    _, d, again = doc
    assert json.dumps(d, sort_keys=True, default=str) == json.dumps(again, sort_keys=True, default=str)


def test_csv_files_names_cadence_and_arrival(doc):
    rides = doc[0]["ledger/rides_*.csv"]
    assert rides["format"] == "csv" and rides["reader"]["suggested_options"] == {"delimiter": ";"}
    assert rides["files"]["path_pattern"] == "${DATA_ROOT}/ledger/rides_{YYYY}{MM}{DD}.csv"
    assert rides["files"]["count"] == 57                   # the restricted file is never listed
    assert rides["periods"]["suggests"].startswith("daily") and rides["periods"]["missing_days"] == 0
    assert rides["arrival"]["hours_after"]["median"] == 27
    assert rides["candidate_keys"][0]["columns"] == ["ride_ref"]
    types = {c["name"]: c["type"] for c in rides["columns"]}
    assert types == {"ride_ref": "string", "bike_ref": "string", "dock_from": "string", "dock_to": "string",
                     "started_at": "datetime", "minutes": "int64", "fare_eur": "float64"}
    started = next(c for c in rides["columns"] if c["name"] == "started_at")
    assert started["within_file_period"] == "100.0% of values"
    assert rides["delivery"]["reading"].endswith("(incremental)")


def test_json_envelope_paths(doc):
    feed = doc[0]["stations/dock_feed_*.json"]
    assert feed["reader"]["suggested_options"] == {"records_path": "payload.docks"}
    env = {e["path"]: e for e in feed["reader"]["envelope"]}
    assert env["meta.count"]["kind"].startswith("integer equal to the number of records")
    assert env["meta.span.from"]["relative_to_period"] == "0.0h after the period start"
    assert env["meta.span.to"]["relative_to_period"] == "24.0h after the period start"


def test_xlsx_sheet_header_and_weekly_arrival(doc):
    rep = doc[0]["audits/maintenance_*.xlsx"]
    assert rep["reader"]["suggested_options"] == {"sheet": "Repairs", "header_row": 2}
    assert rep["periods"]["granularity"] == "week" and rep["arrival"]["arrival_weekday"] == {"Monday": 9}
    assert [c["name"] for c in rep["columns"]] == ["Bike Ref", "Issue", "Cost EUR", "Fixed On"]


def test_contract_source_id_selector_and_declared_in(doc):
    reg = doc[0]["ref/registry.sqlite#bikes"]
    assert reg["format"] == "sqlite" and reg["reader"]["suggested_options"] == {"table": "bikes"}
    assert reg["declared_in"][0]["source_id"] == "fleet_register"
    assert reg["declared_in"][0]["declaration"]["reader"] == {"table": "bikes"}


def test_series_and_references(doc):
    tele = next(s for k, s in doc[0].items() if k.startswith("telemetry"))
    s = tele["series_candidates"][0]
    assert (s["entity_column"], s["time_column"], s["median_interval_minutes"]) == ("bike_ref", "ping_time", 15.0)
    rides = doc[0]["ledger/rides_*.csv"]
    refs = {(r["column"], r["parent"], r["parent_column"]): r for r in rides["references"]}
    reg = refs[("bike_ref", "ref/registry.sqlite#bikes", "bike_ref")]
    assert reg["parent_is"] == "a source profiled here, declared as fleet_register"
    assert reg["parent_column_unique_within_each_file"] and reg["child_values_inside"] == "100.0%"
    assert ("dock_from", "stations/dock_feed_*.json", "dock_id") in refs
    assert "## ledger/rides_*.csv" in render_markdown(doc[1])


def test_keys_are_measured_per_date_across_hourly_pages(tmp_path):
    """A column unique in every hourly file but repeated across the hours of one day is not a key:
    the duplicates check reads one date's files together, and so does the profile."""
    root = tmp_path / "data" / "feed"
    root.mkdir(parents=True)
    n = 0
    for day in range(1, 5):
        for hour in range(6):
            rows = [{"event": (n := n + 1), "ticket": f"T{day}-{i}", "at": f"2026-03-0{day}T{hour:02d}:10:00"}
                    for i in range(3)]                    # the same 3 tickets every hour of the day
            (root / f"pages_2026-03-0{day}T{hour:02d}.json").write_text(json.dumps({"items": rows}))
    d = profile_sources(["feed/pages_*.json"], tmp_path / "data", None)
    s = d["sources"][0]
    assert s["periods"]["granularity"] == "hour"
    assert s["reader"]["sampled_files"] == 18              # three whole days
    assert [k["columns"] for k in s["candidate_keys"]] == [["event"]]
    assert all(k["unique_within_each_date"] for k in s["candidate_keys"])


def test_a_sources_own_key_is_never_a_reference_child(tmp_path):
    """Every header id appears on its lines, so header.id lies inside lines.header_id: that is the
    lines pointing at the header, not the header pointing at its lines."""
    import sqlite3
    root = tmp_path / "data"
    (root / "app").mkdir(parents=True)
    con = sqlite3.connect(root / "app" / "app.db")
    con.execute("create table headers (header_id text, kind text)")
    con.execute("create table lines (line_id text, header_id text, qty integer)")
    con.executemany("insert into headers values (?, ?)", [(f"H{i}", "ab"[i % 2]) for i in range(12)])
    con.executemany("insert into lines values (?, ?, ?)", [(f"L{i}", f"H{i % 12}", i) for i in range(40)])
    con.commit()
    con.close()
    d = profile_sources(["app/app.db#headers", "app/app.db#lines"], root, None)
    by = {s["key"]: s for s in d["sources"]}
    assert not [r for r in by["app/app.db#headers"]["references"] if r["column"] == "header_id"]
    assert [(r["column"], r["parent_column"]) for r in by["app/app.db#lines"]["references"]] == [
        ("header_id", "header_id")]
