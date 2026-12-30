"""The raw layer: a source is landed exactly as delivered, by the machinery every load uses
(brief T1, part 1). Both backends (the stand-in of tests/storage/fake_bigquery.py: no network)."""
from __future__ import annotations

import csv
import dataclasses
import json

import pytest
import yaml

from pipeline_agent.runtime.landing import Landing
from pipeline_agent.runtime.storage import bigquery as BQ
from pipeline_agent.runtime.storage import open_storage
from pipeline_agent.runtime.storage import watch as WC
from tests.bikeshare.world import CONTRACTS, HISTORY_DAYS, D
from tests.runtime.test_incremental import Rig

META = ["_source_file", "_period", "_row", "_delivery"]


def source(pid: str, sid: str) -> dict:
    raw = yaml.safe_load((CONTRACTS / f"{pid}.yaml").read_text())
    return next(s for s in raw["sources"] if s["id"] == sid)


@pytest.fixture(params=["local", "bigquery"])
def raw(request, tmp_path, fake_project):
    """(rig, the raw storage, run): a data root that fills up and a raw layer on one backend."""
    rig = Rig(tmp_path, days=HISTORY_DAYS)
    if request.param == "bigquery":
        st = BQ.BigQueryStorage("fake-project", "pa_ws_raw_live", tmp_path / "bigquery_live.raw.db", "EU", "", 60)
        st.ensure()
    else:
        st = open_storage(tmp_path / "warehouse.raw.db")
    loc = dataclasses.replace(rig.loc, warehouse=st.address)
    n = [0]

    def run(sid="rides", pid="trips", request=None):
        n[0] += 1
        rig.log = []
        return Landing(source(pid, sid), request).land(f"land{n[0]:03d}", loc, log=rig.log.append)
    return rig, st, run


def delivered(rig, day) -> list:
    with open(rig.path("rides", day), newline="") as f:
        return list(csv.reader(f, delimiter=";"))


def test_a_source_lands_exactly_as_delivered(raw):
    rig, st, run = raw
    out = run()
    cols, rows = st.fetch("rides")
    assert cols == ["ride_ref", "bike_ref", "dock_from", "dock_to", "started_at", "minutes", "fare_eur"] + META
    want = []
    for n in range(HISTORY_DAYS):
        head, *body = delivered(rig, D(n))
        want += [tuple(r) for r in body]
    data = sorted(r[:7] for r in rows)
    # every value is the text of the file: nothing typed (a number is its digits), nothing dropped;
    # an empty CSV cell is an empty value, as the reader delivers it
    assert data == sorted(tuple(v if v != "" else None for v in r) for r in want) or data == sorted(want)
    assert all(isinstance(v, str) or v is None for r in rows for v in r[:7])
    assert out["rows"] == len(want) == len(rows)
    # which delivery and which period a row came from
    by_file = {r[7] for r in rows}
    assert by_file == {f"ledger/rides_{D(n):%Y%m%d}.csv" for n in range(HISTORY_DAYS)}
    assert {r[8] for r in rows} == {D(n).isoformat() for n in range(HISTORY_DAYS)}
    assert all(len(r[10]) == 40 for r in rows)                          # the file's content digest
    one = sorted(r[9] for r in rows if r[8] == D(0).isoformat())
    assert one == list(range(len(one)))                                 # the row's place in its file


def test_raw_is_loaded_by_period_and_watched_like_any_table(raw):
    rig, st, run = raw
    run()
    before = st.periods("rides")
    assert sorted(before) == [D(n).isoformat() for n in range(HISTORY_DAYS)]
    rig.arrive(D(HISTORY_DAYS))                                         # a new day: only it is loaded
    out = run()
    assert out["plan"]["kind"] == "periods" and out["plan"]["periods"] == [D(HISTORY_DAYS).isoformat()]
    rig.rewrite_rides(D(3), lambda rows: rows.pop())                    # a day delivered again, one row fewer
    out = run()
    assert out["plan"]["periods"] == [D(3).isoformat()]
    now = st.periods("rides")
    assert now[D(3).isoformat()]["rows"] == before[D(3).isoformat()]["rows"] - 1
    assert now[D(5).isoformat()]["fingerprint"] == before[D(5).isoformat()]["fingerprint"]
    assert run()["plan"]["kind"] == "none"                              # nothing new: nothing is loaded
    # the record the warehouse checks compare a table with is written for raw as for any table
    exp = WC.expectations(st)["rides"]
    assert exp["rows"] == st.info("rides")["rows"] and WC.full(st, "rides", exp, st.periods("rides"))["same"]


def test_raw_keeps_what_the_layers_above_will_refuse(raw):
    rig, st, run = raw

    def spoil(rows):
        rows[0]["minutes"] = "many"                                     # not a number
        rows[1]["ride_ref"] = ""                                        # a key missing
        rows.append(dict(rows[2]))                                      # a row twice
    rig.rewrite_rides(D(2), spoil)
    out = run()
    cols, rows = st.fetch("rides")
    day = [r for r in rows if r[8] == D(2).isoformat()]
    assert "many" in {r[5] for r in day}
    assert len(day) == len(delivered(rig, D(2))) - 1 and out["rows"] == len(rows)
    assert len({r[:7] for r in day}) == len(day) - 1                    # the duplicate is there, twice


def test_a_new_column_is_landed_and_a_line_that_cannot_be_parsed_is_a_row(raw):
    rig, st, run = raw
    run()
    rows = rig.source.ride_rows(D(4))
    for r in rows:
        r["helmet"] = "yes"
    rig.source.write_rides(D(4), rows, header=list(rows[0]))
    rig.arrive(D(4), ("rides",))
    run()
    cols, got = st.fetch("rides")
    assert cols[:7] == ["ride_ref", "bike_ref", "dock_from", "dock_to", "started_at", "minutes", "fare_eur"]
    helmet = cols.index("helmet")                                       # added after the columns that were there: no row is written again
    assert helmet == len(cols) - 1
    assert {r[helmet] for r in got if r[cols.index("_period")] == D(4).isoformat()} == {"yes"}
    assert {r[helmet] for r in got if r[cols.index("_period")] != D(4).isoformat()} == {None}

    # a format read line by line: the line no reader can parse is kept, with its text
    (rig.root / "telemetry").mkdir(exist_ok=True)
    for n in range(3):
        src = rig.source.path("telemetry", D(n))
        dst = rig.root / src.relative_to(rig.source.root)
        dst.parent.mkdir(parents=True, exist_ok=True)
        dst.write_bytes(src.read_bytes())
    bad = rig.root / rig.source.path("telemetry", D(1)).relative_to(rig.source.root)
    lines = bad.read_text().splitlines()
    lines[2] = '{"bike_ref": "B01", "battery_v": '
    bad.write_text("\n".join(lines) + "\n")
    out = run("telemetry", "fleet")
    cols, got = st.fetch("telemetry")
    assert cols[-1] == "_unparsed"
    broken = [r for r in got if r[-1] is not None]
    assert [(r[cols.index("_row")], r[-1]) for r in broken] == [(3, '{"bike_ref": "B01", "battery_v": ')]
    assert all(v is None for v in broken[0][:cols.index("_source_file")])
    assert out["rows"] == len(got) == sum(len(p.read_text().splitlines()) for p in
                                          (rig.root / "telemetry").rglob("*.jsonl"))
    typed = json.loads(lines[0])
    first = next(r for r in got if r[cols.index("_period")] == D(1).isoformat() and r[cols.index("_row")] == 0)
    assert all(isinstance(v, str) or v is None for v in first[:cols.index("_source_file")])
    assert first[cols.index("bike_ref")] == typed["bike_ref"]
