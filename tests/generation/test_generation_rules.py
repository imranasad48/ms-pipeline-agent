"""Three generation rules: an identifier is never a closed set (profile + contract validator), a
derived value never replaces a source field under the source's name, and the report of sources
declared by more than one contract."""
from __future__ import annotations

import shutil
from pathlib import Path

import pytest
import yaml

from pipeline_agent.contracts import schema as S
from pipeline_agent.contracts.datacheck import check_source
from pipeline_agent.detection.manifest import compile_source
from pipeline_agent.generation.validate import validate_staged
from pipeline_agent.profiling.profile import profile_sources
from pipeline_agent.runtime.checks import derived_under_source_names
from tests.bikeshare.world import CONTRACTS, Bikeshare

FIX = Path(__file__).parents[1] / "fixtures" / "bikeshare" / "runtime"


@pytest.fixture(scope="module")
def world(tmp_path_factory):
    root = tmp_path_factory.mktemp("rules")
    w = Bikeshare(root / "data").build()
    contracts = root / "contracts"
    shutil.copytree(CONTRACTS, contracts)
    (contracts / "trips.yaml").unlink()
    return w, contracts


def _trips() -> dict:
    return yaml.safe_load((FIX / "trips.yaml").read_text())


def _source(raw: dict, sid: str) -> dict:
    return next(s for s in raw["sources"] if s["id"] == sid)


# ------------------------------------------------------------------ (a) the profile
def test_profile_never_offers_an_identifier_as_a_closed_set(world):
    w, contracts = world
    d = profile_sources(["ledger/rides_*.csv", "stations/dock_feed_*.json", "fleet_register"], w.root, contracts)
    rides = next(s for s in d["sources"] if s["key"] == "ledger/rides_*.csv")
    ids = {i["column"]: i["why"] for i in rides["identifier_columns"]}
    assert ids["ride_ref"].startswith("key") and ids["bike_ref"].startswith("reference child")
    # bike_ref has few distinct values, each seen often: by counts alone it would be a candidate
    bike = next(c for c in rides["columns"] if c["name"] == "bike_ref")
    assert bike["distinct"] <= 30 and bike["non_null"] >= 5 * bike["distinct"]
    assert not set(rides["closed_set_candidates"]) & set(ids)
    assert "dock_to" in rides["closed_set_candidates"]                  # a real category still is


def test_profile_marks_a_near_unique_column(tmp_path):
    root = tmp_path / "data"
    (root / "calls").mkdir(parents=True)
    for d in range(1, 9):                        # 12 rows a day; 11 distinct agents (one repeats): not a key
        rows = [f"T{d:02d}{i:02d},A{min(i, 10):02d},{'in' if i % 2 else 'out'}" for i in range(12)]
        (root / "calls" / f"calls_2027-03-{d:02d}.csv").write_text("ticket,agent,direction\n" + "\n".join(rows) + "\n")
    [prof] = profile_sources(["calls/calls_*.csv"], root, None)["sources"]
    agent = next(c for c in prof["columns"] if c["name"] == "agent")
    assert agent["distinct"] == 11 and agent["non_null"] == 96 and "near_unique_within_file" in agent
    why = {i["column"]: i["why"] for i in prof["identifier_columns"]}
    assert why["agent"].startswith("near-unique") and why["ticket"].startswith("key")
    assert prof["closed_set_candidates"] == ["direction"]


# ------------------------------------------------------------------ (a) the contract validator
def test_validator_rejects_a_key_in_closed_sets():
    raw = _trips()
    assert S.validate_contract(raw) == []
    _source(raw, "rides")["closed_sets"] = ["dock_to", "ride_ref"]      # unique: [[ride_ref]]
    errs = S.validate_contract(raw)
    assert len(errs) == 1 and "'ride_ref' is this source's key" in errs[0] and "never a closed set" in errs[0]


def test_validator_rejects_a_reference_child_in_closed_sets_even_across_contracts():
    fleet = yaml.safe_load((CONTRACTS / "fleet.yaml").read_text())
    safety = yaml.safe_load((CONTRACTS / "safety.yaml").read_text())
    raw = _trips()
    base = {"fleet.yaml": fleet, "safety.yaml": safety}
    assert S.validate_set({**base, "trips.yaml": raw}) == []
    _source(raw, "rides")["closed_sets"] = ["dock_to", "bike_ref"]      # references: rides.bike_ref -> fleet
    assert S.validate_contract(raw) == []                               # not visible in one source alone
    errs = S.validate_set({**base, "trips.yaml": raw})
    assert len(errs) == 1 and "trips.yaml: sources.rides.closed_sets" in errs[0]
    assert "'bike_ref' is the child of a reference" in errs[0]
    # the reference may live in another contract than the closed set
    other = {"contract_version": 2, "pipeline_id": "audit", "sources": [dict(_source(_trips(), "rides"))],
             "references": [{"child": {"source": "rides", "column": "dock_to"},
                             "parent": [{"source": "dock_feed", "column": "dock_id"}]}],
             "destination": dict(raw["destination"], table="audit")}
    errs = S.validate_set({**base, "trips.yaml": _trips(), "audit.yaml": other})
    assert any("'dock_to' is the child of a reference" in e for e in errs)


def test_validator_rejects_a_near_unique_closed_set_against_the_data(world):
    w, _ = world
    raw = _trips()
    assert check_source(compile_source(_source(raw, "rides")), w.root)[0] == []
    del _source(raw, "rides")["unique"]                                 # not declared as the key: only the
    _source(raw, "rides")["closed_sets"] = ["ride_ref"]                 # data can tell
    assert S.validate_contract(raw) == []
    errs, _ = check_source(compile_source(_source(raw, "rides")), w.root)
    assert len(errs) == 1 and "closed_sets names ride_ref" in errs[0] and "identifier is never a closed set" in errs[0]


def _stage(tmp_path, raw: dict, code: str | None = None) -> Path:
    st = tmp_path / "st"
    (st / "contracts").mkdir(parents=True)
    (st / "contracts" / "trips.yaml").write_text(yaml.safe_dump(raw, sort_keys=False))
    shutil.copytree(FIX / "pipelines" / "trips", st / "pipelines" / "trips", ignore=shutil.ignore_patterns("__pycache__"))
    if code is not None:
        (st / "pipelines" / "trips" / "pipeline.py").write_text(code)
    return st


def test_a_stale_contract_is_not_copied_by_its_replacement_neighbour(world, tmp_path):
    """Two contracts share a source that one of them declares against the rule: the replacement of
    the other declares it correctly, is told the neighbour must follow, and is not asked to copy it."""
    w, contracts = world
    ws = tmp_path / "contracts"
    shutil.copytree(contracts, ws)
    stale = _trips()
    stale["pipeline_id"], stale["destination"]["table"] = "trips_by_bike", "trips_by_bike"
    _source(stale, "rides")["closed_sets"] = ["dock_to", "bike_ref"]
    (ws / "trips_by_bike.yaml").write_text(yaml.safe_dump(stale, sort_keys=False))
    assert S.stale_contracts({"trips_by_bike.yaml": stale}) == {"trips_by_bike.yaml"}
    rep = validate_staged(_stage(tmp_path, _trips()), "trips", ws, w.root, run=False)
    assert rep.errors == [], rep.errors
    assert any("trips_by_bike.yaml shares a source" in x and "Replace that pipeline next" in x for x in rep.warnings)
    copied = _trips()                                                    # copying the stale declaration is refused
    _source(copied, "rides")["closed_sets"] = ["dock_to", "bike_ref"]
    rep = validate_staged(_stage(tmp_path / "2", copied), "trips", ws, w.root, run=False)
    assert any("'bike_ref' is the child of a reference" in e for e in rep.errors)
    # a valid neighbour is still compared: a shared source must be identical
    good = _trips()
    good["pipeline_id"], good["destination"]["table"] = "trips_by_bike", "trips_by_bike"
    (ws / "trips_by_bike.yaml").write_text(yaml.safe_dump(good, sort_keys=False))
    differs = _trips()
    _source(differs, "rides")["critical_columns"] = ["ride_ref"]
    rep = validate_staged(_stage(tmp_path / "3", differs), "trips", ws, w.root, run=False)
    assert any("declared differently" in e for e in rep.errors)


# ------------------------------------------------------------------ (b) derived values
def test_a_derived_value_under_a_source_fields_name_fails_generation_validation(world, tmp_path):
    w, contracts = world
    rep = validate_staged(_stage(tmp_path, _trips()), "trips", contracts, w.root, source_names=True)
    assert rep.ok, rep.text()                                            # the fixture keeps source values
    code = (FIX / "pipelines" / "trips" / "pipeline.py").read_text()
    old = 'rides = sources.read("rides", with_file=True)'
    assert old in code
    derived = code.replace(old, old + '\n    rides["minutes"] = rides["minutes"] * 60 + 7        # seconds, kept as "minutes"')
    st = _stage(tmp_path / "2", _trips(), derived)
    rep = validate_staged(st, "trips", contracts, w.root, source_names=True)
    mine = [e for e in rep.errors if "derived value under a source field's name" in e]
    assert len(mine) == 1 and "minutes:" in mine[0] and "not in rides.minutes" in mine[0] and "own column name" in mine[0]
    assert validate_staged(st, "trips", contracts, w.root).ok            # healing's apply does not apply this rule


def test_derived_under_source_names_compares_values_not_types():
    import pandas as pd

    class Src:
        ids = ["s"]
        as_read = {"s": {}}

        def schema(self, sid):
            return {"qty": "int64", "day": "date", "price": "float64", "code": "string"}

        def read_as_transform(self, sid):
            return pd.DataFrame({"qty": ["1", "2", "3"], "day": ["2027-03-01", "2027-03-02", "2027-03-03"],
                                 "price": ["1.50", "2.00", "3.25"], "code": [" a", "b", "c"]})

    same = pd.DataFrame({"qty": [1, 2, 3, 3], "day": pd.to_datetime(["2027-03-01", "2027-03-02", "2027-03-03",
                                                                      "2027-03-03"]),
                         "price": [1.5, 2.0, 3.25, 3.25], "code": ["a", "b", "c", "c"], "total": [9, 9, 9, 9],
                         "ingested_at": ["x"] * 4})
    assert derived_under_source_names(same, Src(), "ingested_at") == []   # typed, repeated, extra columns: fine
    summed = same.assign(qty=[6, 6, 6, 6], code=["A", "B", "C", "C"])
    out = {d["column"]: d for d in derived_under_source_names(summed, Src(), "ingested_at")}
    assert set(out) == {"qty", "code"} and out["qty"]["differing"] == 1 and out["code"]["examples"] == ["A", "B", "C"]


# ------------------------------------------------------------------ (c) the report
def test_shared_sources_report():
    a, b = _trips(), _trips()
    b["pipeline_id"] = "other"
    fleet = yaml.safe_load((CONTRACTS / "fleet.yaml").read_text())
    rows = S.shared_sources({"trips.yaml": a, "other.yaml": b, "fleet.yaml": fleet})
    assert [(r["source"], r["contracts"], r["identical"]) for r in rows] == [
        ("dock_feed", ["other.yaml", "trips.yaml"], True), ("rides", ["other.yaml", "trips.yaml"], True)]
    _source(b, "rides")["closed_sets"] = []
    _source(b, "rides")["observed"] = {"anything": 1}                    # `observed` is never compared
    rows = {r["source"]: r for r in S.shared_sources({"trips.yaml": a, "other.yaml": b})}
    assert rows["rides"]["identical"] is False and rows["rides"]["differing_fields"] == ["closed_sets"]
    assert rows["dock_feed"]["identical"] is True


def test_pa_contracts_shared_prints_the_report(tmp_path, capsys, monkeypatch):
    from pipeline_agent import cli
    from pipeline_agent import workspace as W
    (tmp_path / "d").mkdir()
    ws = W.init(tmp_path / "ws", tmp_path / "d", name="x", timezone="UTC", git=False)
    monkeypatch.delenv(W.ENV_VAR, raising=False)
    a, b = _trips(), _trips()
    b["pipeline_id"] = "other"
    _source(b, "dock_feed")["critical_columns"] = []
    (ws.contracts / "trips.yaml").write_text(yaml.safe_dump(a))
    (ws.contracts / "other.yaml").write_text(yaml.safe_dump(b))
    assert cli.main(["--workspace", str(ws.root), "contracts", "shared"]) == 0
    out = capsys.readouterr().out
    assert "2 of 2 source(s) are declared by more than one contract" in out
    assert "other, trips: DISAGREE on critical_columns" in out and "other, trips: identical" in out
