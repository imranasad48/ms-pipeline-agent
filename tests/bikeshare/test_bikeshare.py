"""The second synthetic dataset (tests/bikeshare/world.py): nothing in it is shared with the
supply-chain data, and nothing in the package was changed for it. Hand-written v2 contracts
(tests/fixtures/bikeshare/contracts) validate against it; `pa learn` copes with its contaminated
history; every check family is quiet on its good periods and fires on a seeded problem."""
from __future__ import annotations

import datetime as dt
import json
import re
import shutil
import sqlite3

import pytest
import yaml

from pipeline_agent import workspace as W
from pipeline_agent.cli import main as pa
from pipeline_agent.contracts.datacheck import validate_workspace
from pipeline_agent.detection import config as C
from pipeline_agent.detection import learn as L
from pipeline_agent.detection.checks.context import Context
from pipeline_agent.detection.engine import run_date
from pipeline_agent.detection.manifest import load_manifests
from pipeline_agent.detection.status import ACTIVE, WARMING, status_table
from tests.bikeshare.world import (CONTAMINATION, CONTRACTS, START, TEST_DAY, Bikeshare, D)

NOW = dt.datetime(2027, 5, 1, tzinfo=dt.timezone.utc)
BAD_DATES = {d for _, d, _ in CONTAMINATION}


def _setup(root):
    w = Bikeshare(root / "data").build()
    cfg = C.load_config(workspace=False)
    manifests = load_manifests(CONTRACTS, cfg)
    return w, cfg, manifests


@pytest.fixture(scope="module")
def learned(tmp_path_factory):
    """Learned once from the contaminated history (the same bytes every build)."""
    w, cfg, ms = _setup(tmp_path_factory.mktemp("learn"))
    return L.learn(ms, Context(w.root, w.warehouse, cfg, now=NOW))


@pytest.fixture
def world(tmp_path, learned):
    w, cfg, ms = _setup(tmp_path)
    cfg["learned"] = learned
    return w, cfg, ms


def _ids(world, day=TEST_DAY) -> set:
    w, cfg, ms = world
    return {(i.source_id, i.check_id) for i in run_date(ms, day, Context(w.root, w.warehouse, cfg, now=NOW))}


# ------------------------------------------------------------------ contracts
def test_contracts_validate_against_the_data(tmp_path):
    w = Bikeshare(tmp_path / "data").build()
    errors, warnings, lines = validate_workspace(CONTRACTS, w.root)
    assert (errors, warnings) == ([], [])
    assert {ln.split()[0] for ln in lines if ln.startswith("  ")} == {
        "rides", "dock_feed", "fleet_register", "telemetry", "repairs", "safety_reports"}


def _workspace(tmp_path):
    w = Bikeshare(tmp_path / "data").build()
    ws = W.init(tmp_path / "ws", w.root, name="bikes", timezone="UTC", git=False,
                extra={"warehouse": str(w.warehouse)})
    for p in CONTRACTS.glob("*.yaml"):
        shutil.copy(p, ws.contracts / p.name)
    return w, ws


def test_pa_contracts_validate_and_pa_learn_on_a_workspace(tmp_path, capsys):
    w, ws = _workspace(tmp_path)
    assert pa(["--workspace", str(ws.root), "contracts", "validate", "--all"]) == 0
    assert "VALID: 0 error(s), 0 warning(s)" in capsys.readouterr().out
    assert pa(["--workspace", str(ws.root), "learn"]) == 0
    out = capsys.readouterr().out
    assert re.search(r"\bactive {2,}", out)                 # the status table's state cells:
    assert not re.search(r"\bwarming up {2,}", out)         # nothing still warming up
    doc = yaml.safe_load((ws.learned / "rides.yaml").read_text())
    pv = doc["provenance"]
    assert pv["date_span"] == [str(START), str(TEST_DAY)] and pv["periods_read"] == 57
    assert doc["values"]["row_count"]["method"].startswith("robust extremes")


def test_pa_contracts_validate_fails_loudly(tmp_path, capsys):
    w, ws = _workspace(tmp_path)
    raw = yaml.safe_load((ws.contracts / "trips.yaml").read_text())
    raw["sources"][0]["path_pattern"] = "${DATA_ROOT}/ledger/rides_{YYYY}-{MM}-{DD}.csv"   # wrong form
    raw["sources"][1]["reader"]["records_path"] = "payload.stations"                         # wrong path
    raw["sources"][1]["colour"] = "blue"                                                     # unknown field
    (ws.contracts / "trips.yaml").write_text(yaml.safe_dump(raw, sort_keys=False))
    assert pa(["--workspace", str(ws.root), "contracts", "validate", "--all"]) == 1
    assert "unknown field 'colour'" in capsys.readouterr().out
    del raw["sources"][1]["colour"]
    (ws.contracts / "trips.yaml").write_text(yaml.safe_dump(raw, sort_keys=False))
    assert pa(["--workspace", str(ws.root), "contracts", "validate", "trips"]) == 1
    out = capsys.readouterr().out
    assert "rides: no file under" in out and "dock_feed:" in out and "payload.stations" in out


# ------------------------------------------------------------------ learning on a contaminated history
def test_learn_sets_the_contamination_aside(learned):
    v = {sid: d["values"] for sid, d in learned.items()}
    rides = v["rides"]
    assert rides["row_count"]["set_aside"] == ["ledger/rides_20270321.csv"]        # the partial file
    assert rides["row_count"]["min"] >= 24                                           # not 3
    fare = rides["value_ranges"]["columns"]["fare_eur"]
    assert fare["max"] < 20 and fare["set_aside"] == ["ledger/rides_20270311.csv"]  # cents set aside
    assert rides["null_rates"]["rates"]["dock_to"] == 0.0                            # one 60% day: median
    battery = v["telemetry"]["value_ranges"]["columns"]["battery_v"]
    assert battery["min"] > 30 and battery["set_aside"] == ["telemetry/2027/03/16/pings.jsonl"]
    docks = v["dock_feed"]["closed_sets"]["columns"]["dock_id"]
    assert "DK-1O5" not in docks["values"] and docks["dropped_rare"] == 1 and docks["closed"]
    assert v["telemetry"]["series"]["interval_minutes"] == 15.0
    assert v["telemetry"]["series"]["always_on_entities"] == ["B01", "B02", "B03", "B04"]
    assert v["safety_reports"]["row_count"]["set_aside"] == []                       # 1..3 rows: noise


def test_status_warming_up_then_active(tmp_path, learned):
    w, cfg, ms = _setup(tmp_path)
    before = {(sid, fam): st for sid, fam, st, _ in status_table(cfg, ms)}
    assert before[("rides", "volume")] == WARMING and before[("telemetry", "series")] == WARMING
    cfg["learned"] = learned
    after = {(sid, fam): st for sid, fam, st, _ in status_table(cfg, ms)}
    assert WARMING not in after.values()
    for key in [("rides", "volume"), ("rides", "referential"), ("rides", "closed_sets"),
                ("telemetry", "series"), ("repairs", "value_range"), ("safety_reports", "freshness"),
                ("dock_feed", "out_of_order"), ("fleet_register", "duplicates")]:
        assert after[key] == ACTIVE, key
    few = {sid: {**d, "values": {k: {**x, "periods": 2} for k, x in d["values"].items()}}
           for sid, d in learned.items()}
    cfg2 = C.load_config(workspace=False)
    cfg2["learned"] = few                                     # too few periods: back to warming up
    st = {(sid, fam): s for sid, fam, s, _ in status_table(cfg2, ms)}
    assert st[("rides", "volume")] == WARMING and st[("fleet_register", "volume")] == ACTIVE


def test_good_periods_are_quiet_and_the_contaminated_ones_are_still_caught(world):
    fired = {}
    day = START
    while day <= TEST_DAY:
        fired[day] = _ids(world, day)
        day += dt.timedelta(days=1)
    assert {d: s for d, s in fired.items() if d not in BAD_DATES and s} == {}
    assert fired[D(10)] == {("rides", "value_range.out_of_bounds:fare_eur")}
    assert fired[D(20)] == {("rides", "volume.row_count")}
    assert fired[D(15)] == {("telemetry", "value_range.out_of_bounds:battery_v"),
                            ("telemetry", "series.flatline:battery_v")}        # a constant -1 run
    # a dock id typed with a letter O: unknown, and one edit from exactly one known dock
    assert fired[D(30)] == {("dock_feed", "referential.unknown_value:dock_id"),
                            ("dock_feed", "hygiene.near_miss:dock_id")}
    assert fired[D(40)] == {("rides", "nulls.spike:dock_to")}


# ------------------------------------------------------------------ one seeded problem per family
def _rides(w):
    return w.ride_rows(TEST_DAY)


def seed_missing(w):
    w.path("rides", TEST_DAY).unlink()


def seed_late(w):
    w.stamp("rides", TEST_DAY, hours=27 + 6)


def seed_silence(w):
    for back in range(0, 10):
        w.path("safety_reports", TEST_DAY - dt.timedelta(days=back)).unlink(missing_ok=True)


def seed_truncated(w):
    w.write_docks(TEST_DAY, count=60)


def seed_rename(w):
    w.write_rides(TEST_DAY, header=["ride_ref", "bike_ref", "dock_from", "dock_to", "started_at",
                                    "minutes", "fare"])


def seed_sheet(w):
    w.write_repairs(TEST_DAY, sheet="Sheet1")


def seed_volume(w):
    rows = _rides(w)
    extra = [{**r, "ride_ref": r["ride_ref"] + f"x{k}"} for k in range(3) for r in rows]
    w.write_rides(TEST_DAY, sorted(rows + extra, key=lambda r: r["started_at"]))


def seed_nulls(w):
    rows = _rides(w)
    for k, r in enumerate(rows):
        if k % 2:
            r["bike_ref"] = ""
    w.write_rides(TEST_DAY, rows)


def seed_duplicates(w):
    rows = _rides(w)
    w.write_rides(TEST_DAY, sorted(rows + rows[:2], key=lambda r: r["started_at"]))


def seed_stale(w):
    w.write_rides(TEST_DAY, w.ride_rows(TEST_DAY - dt.timedelta(days=1)))


def seed_out_of_window(w):
    rows = w.pings(TEST_DAY)
    rows[-1]["ping_time"] = f"{TEST_DAY + dt.timedelta(days=1)}T00:10:00"
    w.write_telemetry(TEST_DAY, rows)


def seed_out_of_order(w):
    w.write_rides(TEST_DAY, _rides(w)[::-1])


def seed_unit_change(w):
    rows = _rides(w)
    for r in rows:
        r["fare_eur"] = round(r["fare_eur"] * 100, 2)
    w.write_rides(TEST_DAY, rows)


def seed_orphan(w):
    rows = _rides(w)
    rows[3]["bike_ref"] = "B99"
    w.write_rides(TEST_DAY, rows)


def seed_unknown_value(w):
    rows = _rides(w)
    rows[5]["dock_to"] = "DK-999"
    w.write_rides(TEST_DAY, rows)


def seed_padded_identifier(w):               # a text column with no reference and no vocabulary
    rows = _rides(w)
    rows[2]["ride_ref"] += " "
    rows[9]["ride_ref"] = "\u00a0" + rows[9]["ride_ref"]
    w.write_rides(TEST_DAY, rows)


def seed_padded_key(w):
    rows = _rides(w)
    rows[3]["bike_ref"] += "  "
    w.write_rides(TEST_DAY, rows)


def seed_drift_in_a_vocabulary(w):           # no reference, no declared closed set: the learned vocabulary
    rows = w.repair_rows(TEST_DAY)
    rows[0][1] = {"brake pads": "Brake_Pads"}.get(rows[0][1], rows[0][1].upper())
    w.write_repairs(TEST_DAY, rows)


def seed_drift_in_a_closed_set(w):
    rows = _rides(w)
    rows[5]["dock_to"] = rows[5]["dock_to"].lower().replace("-", " ")
    w.write_rides(TEST_DAY, rows)


def seed_near_miss_key(w):
    rows = _rides(w)
    rows[4]["dock_from"] = rows[4]["dock_from"].replace("DK-", "DX-")
    w.write_rides(TEST_DAY, rows)


def seed_gap(w):
    w.write_telemetry(TEST_DAY, [r for r in w.pings(TEST_DAY)
                                 if not (r["bike_ref"] == "B01" and "10:00" <= r["ping_time"][11:16] < "14:00")])


def seed_flatline(w):
    rows = w.pings(TEST_DAY)
    n = 0
    for r in rows:
        if r["bike_ref"] == "B02" and r["ping_time"][11:13] >= "09" and n < 12:
            r["battery_v"] = 39.5
            n += 1
    w.write_telemetry(TEST_DAY, rows)


def seed_table_gone(w):
    con = sqlite3.connect(w.warehouse)
    con.execute("DROP TABLE safety_log")
    con.commit()
    con.close()


SEEDED = [
    (seed_missing, {("rides", "freshness.missing_file")}),
    (seed_late, {("rides", "freshness.late_file")}),
    (seed_silence, {("safety_reports", "freshness.silence")}),
    (seed_truncated, {("dock_feed", "freshness.truncated_file"), ("rides", "checks.waits:dock_from")}),
    (seed_rename, {("rides", "schema.renamed:fare_eur->fare")}),
    (seed_sheet, {("repairs", "schema.sheet_renamed")}),
    (seed_volume, {("rides", "volume.row_count")}),
    (seed_nulls, {("rides", "nulls.spike:bike_ref")}),
    (seed_duplicates, {("rides", "duplicates.key:ride_ref")}),
    # yesterday's rides re-sent: stale, and (by construction) every start time is outside today
    (seed_stale, {("rides", "stale.identical_to_previous"), ("rides", "ordering.out_of_window:started_at")}),
    (seed_out_of_window, {("telemetry", "ordering.out_of_window:ping_time")}),
    (seed_out_of_order, {("rides", "ordering.non_monotonic:started_at")}),
    (seed_unit_change, {("rides", "value_range.out_of_bounds:fare_eur")}),
    (seed_orphan, {("rides", "referential.orphan:bike_ref->fleet_register.bike_ref")}),
    (seed_unknown_value, {("rides", "referential.unknown_value:dock_to")}),
    (seed_padded_identifier, {("rides", "hygiene.padding:ride_ref")}),
    # a padded key is also, as delivered, not a key of the parent
    (seed_padded_key, {("rides", "hygiene.padding:bike_ref"),
                       ("rides", "referential.orphan:bike_ref->fleet_register.bike_ref")}),
    (seed_drift_in_a_vocabulary, {("repairs", "hygiene.format_drift:issue")}),
    (seed_drift_in_a_closed_set, {("rides", "hygiene.format_drift:dock_to"),
                                  ("rides", "referential.unknown_value:dock_to")}),
    (seed_near_miss_key, {("rides", "hygiene.near_miss:dock_from"),
                          ("rides", "referential.orphan:dock_from->dock_feed.dock_id")}),
    (seed_gap, {("telemetry", "series.cadence_gap")}),
    (seed_flatline, {("telemetry", "series.flatline:battery_v")}),
    (seed_table_gone, {("warehouse.safety_log", "run_health.table_missing")}),
]


def test_the_test_day_is_clean(world):
    assert _ids(world) == set()


def test_hygiene_findings_carry_the_rule_that_selects_their_rows(world):
    from pipeline_agent.contracts import rowrules as RR
    w, cfg, ms = world
    rows = _rides(w)
    rows[2]["ride_ref"] += " "
    good = (rows[4]["dock_from"], rows[5]["dock_to"])
    rows[4]["dock_from"] = rows[4]["dock_from"].replace("DK-", "DX-")
    rows[5]["dock_to"] = rows[5]["dock_to"].lower()
    w.write_rides(TEST_DAY, rows)
    found = {i.check_id: i for i in run_date(ms, TEST_DAY, Context(w.root, w.warehouse, cfg, now=NOW))
             if i.check_family == "hygiene"}
    seen = {k: json.loads(i.observed_json) for k, i in found.items()}
    rules = {k: o["row_rule"] for k, o in seen.items()}
    assert rules == {"hygiene.padding:ride_ref": {"rule": "padded", "column": "ride_ref"},
                     "hygiene.near_miss:dock_from": {"rule": "variant", "column": "dock_from",
                                                     "of": {rows[4]["dock_from"]: good[0]}},
                     "hygiene.format_drift:dock_to": {"rule": "variant", "column": "dock_to",
                                                      "of": {rows[5]["dock_to"]: good[1]}}}
    recs = [dict(r) for r in rows]
    assert list(RR.select(rules["hygiene.padding:ride_ref"], recs)) == [2]
    assert list(RR.select(rules["hygiene.near_miss:dock_from"], recs)) == [4]
    assert list(RR.select(rules["hygiene.format_drift:dock_to"], recs)) == [5]
    # the counterfactual read is the value as it should have been written
    fixed, _ = RR.counterfactual(rules["hygiene.near_miss:dock_from"], recs, list(recs[0]))
    assert fixed[4]["dock_from"] == good[0]
    fixed, _ = RR.counterfactual(rules["hygiene.padding:ride_ref"], recs, list(recs[0]))
    assert fixed[2]["ride_ref"] == rows[2]["ride_ref"].strip()
    [per] = seen["hygiene.padding:ride_ref"]["per_file"].values()
    assert per == {"padded": 1, "of": len(rows), "examples": [rows[2]["ride_ref"]]}


def test_one_edit_and_fold():
    from pipeline_agent.detection.checks.hygiene import Known, fold, one_edit
    assert one_edit("DK-105", "DK-1O5") and one_edit("DK-105", "DK-15") and one_edit("DK-105", "DK-1005")
    assert one_edit("DK-105", "DK-150") and not one_edit("DK-105", "DK-105") and not one_edit("DK-105", "DK-2O5")
    assert fold("Brake_Pads ") == fold("brake pads") == fold("BRAKE-PADS") != fold("brake pad")
    k = Known({"DK-101", "DK-102", "DK-103"})
    assert k.classify(["dk 101", "DK-1O1", "DK-104", "DK-102 "], 4) == ({"dk 101": "DK-101"}, {"DK-1O1": "DK-101"})
    # one edit from several known values is not a slip of any one of them; short values are never judged
    assert Known({"B01", "B02"}).classify(["B0l"], 4) == ({}, {})
    assert Known({"AB-11", "AB-12"}).classify(["AB-13"], 4) == ({}, {})


@pytest.mark.parametrize("seed,expected", SEEDED, ids=[s.__name__[5:] for s, _ in SEEDED])
def test_each_family_fires_on_a_seeded_problem(world, seed, expected):
    seed(world[0])
    assert _ids(world) == expected
