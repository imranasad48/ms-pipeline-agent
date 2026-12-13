"""A declared other name of a column (`aliases` in a source's declaration, brief T2): the contract
says it once, and every reader honours it: the Python reader, a dbt pipeline's landing and cleaned
table, and detection's schema check. Without it nothing changes."""
from __future__ import annotations

import yaml

from pipeline_agent.contracts.schema import validate_contract
from tests.bikeshare.world import D
from tests.dbt.rig import DbtRig
from tests.runtime.test_incremental import LTC

DAYS = 3


def _rename(rig, day):
    p = rig.path("rides", day)
    p.write_text(p.read_text().replace("fare_eur", "fare", 1))


def _alias(raw):
    next(s for s in raw["sources"] if s["id"] == "rides")["aliases"] = {"fare_eur": ["fare"]}


def test_the_contract_says_what_an_alias_may_be(tmp_path):
    rig = DbtRig(tmp_path, days=1)
    raw = yaml.safe_load((rig.contracts / "trips.yaml").read_text())
    _alias(raw)
    assert validate_contract(raw) == []
    rides = next(s for s in raw["sources"] if s["id"] == "rides")
    for bad, said in (({"nope": ["x"]}, "is not a column"), ({"fare_eur": ["minutes"]}, "is itself a declared column"),
                      ({"fare_eur": []}, "non-empty list"), ({"fare_eur": ["x"], "minutes": ["x"]}, "already an alias")):
        rides["aliases"] = bad
        assert said in " ".join(validate_contract(raw)), (bad, validate_contract(raw))


def test_a_renamed_column_is_read_by_its_declared_other_name_by_dbt_and_python_alike(tmp_path):
    rig = DbtRig(tmp_path, days=DAYS)
    assert rig.run()["ok"]
    clean = rig.table("ready", "trips", without=(LTC,))
    _rename(rig, D(1))
    res = rig.run()                                                 # no alias: refused at landing
    assert res["results"]["step:extract"] == "fail" and "has no column 'fare_eur'" in res["errors"]["step:extract"]
    rig.edit(_alias)
    res = rig.run()
    assert res["ok"], res["errors"]
    assert rig.table("ready", "trips", without=(LTC,)) == clean     # the same table as before the rename
    rig.edit_contract = None
    p = rig.ref_contracts / "trips.yaml"                            # the Python pipeline, the same declaration
    raw = yaml.safe_load(p.read_text())
    _alias(raw)
    p.write_text(yaml.safe_dump(raw, sort_keys=False))
    ref = rig.run(rig.ref)
    assert ref["ok"], ref["errors"]
