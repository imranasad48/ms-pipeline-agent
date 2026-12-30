"""Brief AC, stage 5: folders of one source are a column, a date is read as the contract says it is written, and a moment
without a zone is read by the clock of its source, in the storage engine. Invented data."""
from __future__ import annotations

import datetime as dt
import shutil

import pytest
import yaml

from pipeline_agent.detection.manifest import compile_source
from pipeline_agent.ledger import places
from tests.ac.test_s2_columns import layer, load
from tests.dbt.three_tables import together
from tests.healing.x8_world import World, edit

HEAD = ["Item", "Done on", "Seen at"]
SQL = ("select site, Item as item, {{ pa_date('Done_on') }} as done, {{ pa_instant('Seen_at', 'counts') }} as seen "
       "from {{ ref('cleaned_counts') }}\n")


@pytest.fixture
def w(tmp_path):
    w = World(tmp_path, days=0, pids=("places",))
    f = w.root / "contracts" / "shared" / "sources.yaml"
    [src] = yaml.safe_load(f.read_text())["sources"]
    pattern = src["path_pattern"].replace("${DATA_ROOT}/", "${DATA_ROOT}/{site}/")
    edit(f, lambda d: d["sources"][0].update(
        path_pattern=pattern, parts={"site": ["north", "south"]}, time_zone="Europe/Paris",
        written_as={"Done on": ["DD/MM/YYYY"]},
        expected_schema={"site": "string", "Item": "string", "Done on": "date", "Seen at": "datetime"}))
    p = w.root / "contracts" / "places.yaml"
    raw = yaml.safe_load(p.read_text())
    raw["validation_checks"] = [{"id": "one", "type": "unique", "description": "one row per item and place", "params": {"columns": ["site", "item", "seen"]}}]
    p.write_text(yaml.safe_dump({**raw, "zones": "stated"}, sort_keys=False))
    (w.root / "pipelines" / "places" / "models" / "places.sql").write_text(SQL)
    w.name = pattern.replace("${DATA_ROOT}/", "")
    return w


def put(w, site, n, *rows):
    y, m, d = w.day(n).split("-")
    p = w.tmp / "data" / w.name.format(site=site, YYYY=y, MM=m, DD=d)
    p.parent.mkdir(parents=True, exist_ok=True)
    p.write_text("\n".join(",".join(r) for r in [HEAD, *rows]) + "\n")


def test_folders_dates_and_moments_are_read_by_the_contract(w):
    put(w, "north", 0, ["a", "03/04/2027", "2027-01-15 08:00:00"], ["b", "31/12/2026", "2027-07-15 08:00:00"])
    put(w, "south", 0, ["a", "04/03/2027", "2027-01-15T08:00:00Z"])
    load(w, "r1")
    raw = layer(w, "raw")
    assert {(r["site"], r["Item"], r["Done_on"]) for r in raw} == {("north", "a", "03/04/2027"), ("north", "b", "31/12/2026"),
                                                                   ("south", "a", "04/03/2027")}       # raw: as delivered
    got = {(r["site"], r["item"]): (str(r["done"])[:10], str(r["seen"])) for r in layer(w, "ready", "places")}
    assert {k: v[0] for k, v in got.items()} == {("north", "a"): "2027-04-03", ("north", "b"): "2026-12-31", ("south", "a"): "2027-03-04"}
    at = {k: dt.datetime.fromisoformat(v[1]).astimezone(dt.timezone.utc).strftime("%H:%M") for k, v in got.items()}
    assert at == {("north", "a"): "07:00", ("north", "b"): "06:00", ("south", "a"): "08:00"}, got    # winter, summer, said by itself


def test_a_clock_nobody_knows_is_not_made_an_instant(w):
    edit(w.root / "contracts" / "shared" / "sources.yaml", lambda d: d["sources"][0].update(time_zone="unknown"))
    put(w, "north", 0, ["a", "03/04/2027", "2027-01-15 08:00:00"])
    for d in ("contracts", "pipelines"):
        shutil.copytree(w.root / d, w.tmp / d)
    [(code, text)] = together(w.tmp, "r1", pids=("places",)).values()
    assert code != 0 and "does not say whose clock" in text


def test_a_folder_the_contract_does_not_know_is_not_taken_in(w):
    put(w, "north", 0, ["a", "03/04/2027", "2027-01-15 08:00:00"])
    put(w, "west", 0, ["a", "03/04/2027", "2027-01-15 08:00:00"])
    spec = compile_source(yaml.safe_load((w.root / "contracts" / "shared" / "sources.yaml").read_text())["sources"][0])
    got = {p.rel.split("/")[0]: p.kind for p in places({"counts": spec}, w.data)}
    assert got["west"] == "unplaced" and got["north"] != "unplaced"


def test_a_moment_counted_from_1970_and_a_time_between_two_clock_times(w):
    (w.root / "pipelines" / "places" / "models" / "places.sql").write_text(
        "select site, Item as item, Seen_at as seen, {{ pa_from_unix('1751961600123', 'milliseconds') }} as world, "
        "{{ pa_from_unix('1751961600', 'seconds', 'counts') }} as here, {{ pa_date(pa_from_unix('1735689600', 'seconds')) }} as day, "
        "{{ pa_from_unix('9e30') }} as none_such, {{ pa_seconds_between('Seen_at', \"'2027-01-15T08:01:30'\") }} as apart "
        "from {{ ref('cleaned_counts') }}\n")
    edit(w.root / "contracts" / "shared" / "sources.yaml", lambda d: d["sources"][0].update(time_zone="unknown"))
    put(w, "north", 0, ["a", "03/04/2027", "2027-01-15 08:00:00"])
    load(w, "r1")
    [r] = layer(w, "ready", "places")
    assert (r["world"], str(r["day"])[:10], r["none_such"], r["apart"]) == ("2025-07-08T08:00:00.123+00:00", "2025-01-01", None, 90)
    assert r["here"] == "2025-07-08T08:00:00.000+00:00"                    # nobody knows the clock: world time, and it says so
    edit(w.root / "contracts" / "shared" / "sources.yaml", lambda d: d["sources"][0].update(time_zone="Europe/Paris"))
    load(w, "r2")
    assert layer(w, "ready", "places")[0]["here"] == "2025-07-08T10:00:00.000+02:00"
