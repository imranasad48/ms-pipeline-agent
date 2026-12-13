"""Rows set aside by rule on a dbt pipeline (brief T2, part 2): the same rules, evaluated by the
same code as on a Python pipeline, on the rows as delivered; the rows a rule selects are left out
of what the pipeline's models read, kept in _pa_quarantine with their reason and original values,
and bounded: past the bound nothing loads. The Python pipeline over the same files is the reference."""
from __future__ import annotations

import json

import yaml

from pipeline_agent.runtime import metadata as M
from tests.bikeshare.world import D
from tests.dbt.rig import DbtRig
from tests.dbt.test_dbt_pipeline import same_as_python
from tests.runtime.test_incremental import LTC

DAYS = 4
RULE = {"id": "negative_minutes", "source": "rides", "rule": "out_of_range", "column": "minutes",
        "min": 0, "max_fraction": 0.2}


def _ref_rule(rig, rules):
    """The same rule on the Python reference (its own contract)."""
    p = rig.ref_contracts / "trips.yaml"
    raw = yaml.safe_load(p.read_text())
    raw["quarantine"] = rules
    p.write_text(yaml.safe_dump(raw, sort_keys=False))


def _quarantine(rig, db=None):
    return sorted(rig.q("SELECT rule_id, rule, reason, source_id, source_file, period, original FROM _pa_quarantine "
                        "WHERE pipeline_id='trips'", db=db), key=repr)


def _negative(rig, day, n):
    def spoil(rows):
        for r in rows[:n]:
            r["minutes"] = -5
    rig.rewrite_rides(day, spoil)


def test_rows_a_rule_selects_are_set_aside_on_a_dbt_pipeline_as_on_a_python_one(tmp_path):
    rig = DbtRig(tmp_path, days=DAYS)
    _negative(rig, D(1), 2)
    res = rig.run()                                                  # no rule: the bad rows block
    assert res["results"]["step:load"] == "skipped" and res["results"]["validate:minutes_not_negative"] == "fail"

    rig.edit(lambda raw: raw.update(quarantine=[RULE]))
    res = rig.run()
    assert res["results"]["step:load"] == "pass", res.get("errors")
    assert res["results"]["validate:quarantine_bound:negative_minutes"] == "pass"
    assert res["results"]["validate:minutes_not_negative"] == "pass"
    q = _quarantine(rig)
    assert [r[:2] for r in q] == [("negative_minutes", "out_of_range")] * 2
    assert all("is outside min 0" in r[2] and r[3] == "rides" for r in q)
    assert {json.loads(r[6])["ride_ref"] for r in q} == {r["ride_ref"] for r in rig.source.ride_rows(D(1))[:2]}
    run = M.latest_run(rig.loc.warehouse, "trips")
    assert [(o["rule_id"], o["rows"], o["within_bound"]) for o in run["quarantine"]] == [("negative_minutes", 2, 1)]
    assert len(M.quarantine_rows(rig.loc.warehouse, "trips")) == 2

    # the Python pipeline with the same rule over the same files: the same table, the same rows aside
    _ref_rule(rig, [RULE])
    assert same_as_python(rig)
    assert [r[:4] + (json.loads(r[6])["ride_ref"],) for r in q] == \
        [r[:4] + (json.loads(r[6])["ride_ref"],) for r in _quarantine(rig, rig.ref.warehouse)]
    assert len(rig.table("raw", "rides")[1]) == \
        sum(len(rig.source.ride_rows(D(d))) for d in range(DAYS))    # raw keeps every delivered row


def test_past_its_bound_a_rule_stops_the_run_and_nothing_loads(tmp_path):
    rig = DbtRig(tmp_path, days=DAYS)
    rig.edit(lambda raw: raw.update(quarantine=[RULE]))
    assert rig.run()["results"]["step:load"] == "pass"
    before = rig.table("ready", "trips")
    _negative(rig, D(1), len(rig.source.ride_rows(D(1))) // 2)
    res = rig.run()
    assert res["results"]["validate:quarantine_bound:negative_minutes"] == "fail"
    assert res["results"]["step:load"] == "skipped"
    msg = next(c["message"] for c in res["checks"] if c["check_id"] == "quarantine_bound:negative_minutes")
    assert "above its bound of 20.0%" in msg and "too many to contain" in msg
    assert rig.table("ready", "trips") == before
    assert _quarantine(rig) == []


def test_a_rule_that_selects_nothing_changes_nothing(tmp_path):
    rig = DbtRig(tmp_path, days=DAYS)
    assert rig.run()["results"]["step:load"] == "pass"
    plain = rig.table("ready", "trips", without=(LTC,))
    rig.edit(lambda raw: raw.update(quarantine=[RULE]))
    res = rig.run()
    assert res["results"]["step:load"] in ("pass", "skipped")
    assert rig.table("ready", "trips", without=(LTC,)) == plain and _quarantine(rig) == []


def test_the_rows_set_aside_keep_the_values_the_reader_gives_as_on_a_python_pipeline(tmp_path):
    """A JSON source whose reader gives numbers: the originals kept for the rows set aside are what a
    Python pipeline keeps (the shared reader's values), not the text the raw layer stores (brief T2:
    seen as a CONTAIN whose quarantine "is not exactly the damaged records" on the supply-chain copy)."""
    rig = DbtRig(tmp_path, days=DAYS)
    recs = rig.source.dock_records(D(1))
    for r in recs[:2]:
        r["free_slots"] = -1
    rig.source.write_docks(D(1), recs)
    rig.arrive(D(1), ("dock_feed",))
    rule = {"id": "negative_slots", "source": "dock_feed", "rule": "out_of_range", "column": "free_slots",
            "min": 0, "max_fraction": 0.5}
    rig.edit(lambda raw: raw.update(quarantine=[rule]))
    res = rig.run()
    assert res["results"]["step:load"] == "pass", res.get("errors")
    _ref_rule(rig, [rule])
    assert same_as_python(rig)
    mine, ref = _quarantine(rig), _quarantine(rig, rig.ref.warehouse)
    assert len(mine) == 2 and [r[:4] + (r[6],) for r in mine] == [r[:4] + (r[6],) for r in ref]
    assert json.loads(mine[0][6])["free_slots"] == -1                # a number, as the reader gives it
