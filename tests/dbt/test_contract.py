"""What the strict validator accepts and refuses of a dbt pipeline's contract (docs/contract.md)."""
from __future__ import annotations

import yaml

from pipeline_agent.contracts import kinds as K
from pipeline_agent.contracts.schema import validate_contract
from tests.runtime.test_incremental import FIX


def contract(**changes) -> dict:
    raw = yaml.safe_load((FIX / "trips.yaml").read_text())
    raw["kind"] = "dbt"
    raw["destination"].pop("mode", None)
    raw.update(changes)
    return raw


def errors(raw) -> str:
    return "\n".join(validate_contract(raw))


def test_a_dbt_contract_is_a_runtime_contract_with_a_kind():
    raw = contract()
    assert validate_contract(raw) == []
    assert K.is_dbt(raw) and K.tables(raw) == {"raw": ["rides", "dock_feed"], "cleaned": ["rides", "dock_feed"],
                                               "ready": ["trips"]}
    raw = contract(models={"cleaned": ["rides", "dock_feed"], "ready": ["trips", "trips_by_day"]})
    assert validate_contract(raw) == [] and K.tables(raw)["ready"] == ["trips", "trips_by_day"]
    python = yaml.safe_load((FIX / "trips.yaml").read_text())
    assert not K.is_dbt(python) and K.tables(python) == {"raw": [], "cleaned": [], "ready": ["trips"]}


def test_what_a_dbt_contract_may_not_say():
    assert "kind: must be one of python, dbt" in errors(contract(kind="spark"))
    assert "models.ready: must name the destination table" in errors(contract(models={"ready": ["other"]}))
    assert "models.staging: unknown layer" in errors(contract(models={"staging": ["x"]}))
    assert "is named twice" in errors(contract(models={"cleaned": ["trips"], "ready": ["trips"]}))
    raw = contract()
    raw["destination"]["mode"] = "incremental"
    assert "a dbt pipeline builds whole tables" in errors(raw)
    # brief T2: a dbt pipeline may set rows aside by rule like a Python one, under the same rules
    ok = contract(quarantine=[{"id": "q", "source": "rides", "rule": "null", "column": "dock_to", "max_fraction": 0.5}])
    assert "quarantine" not in errors(ok), errors(ok)
    bad = contract(quarantine=[{"id": "q", "source": "rides", "rule": "null", "column": "dock_to"}])
    assert "quarantine[0]: missing required field 'max_fraction'" in errors(bad)
    python = yaml.safe_load((FIX / "trips.yaml").read_text())
    python["models"] = {"ready": ["trips"]}
    assert "models: only for a dbt pipeline" in errors(python)
    doc = yaml.safe_load((FIX.parent / "contracts" / "fleet.yaml").read_text())     # not a runtime contract
    doc["kind"] = "dbt"
    assert "kind: only for runtime contracts" in errors(doc)
