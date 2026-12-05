"""A source used by more than one pipeline is declared once (contracts/shared.py): the converter,
the validator's rules, generation reusing what exists, replacing a pipeline, and healing."""
from __future__ import annotations

import json
import shutil
import sys
from pathlib import Path

import pytest
import yaml

from pipeline_agent.contracts import schema as S
from pipeline_agent.contracts import shared as SH
from pipeline_agent.detection import config as C
from pipeline_agent.detection.manifest import ContractError, load_manifests
from pipeline_agent.detection.watch import config_hash
from pipeline_agent.generation import job as G
from pipeline_agent.generation.validate import validate_staged
from tests.bikeshare.world import CONTRACTS, Bikeshare

FIX = Path(__file__).parent / "fixtures" / "bikeshare" / "runtime"


def _trips() -> dict:
    return yaml.safe_load((FIX / "trips.yaml").read_text())


def _by_bike() -> dict:
    """A second pipeline that reads the same rides and dock feed."""
    raw = _trips()
    raw["pipeline_id"], raw["destination"]["table"] = "trips_by_bike", "trips_by_bike"
    raw["brief"] = "Rides per bike."
    return raw


@pytest.fixture
def ws(tmp_path):
    """Contracts as they were written before: trips and trips_by_bike both declare rides and dock_feed."""
    w = Bikeshare(tmp_path / "data").build()
    contracts = tmp_path / "ws" / "contracts"
    shutil.copytree(CONTRACTS, contracts)
    shutil.copy(FIX / "trips.yaml", contracts / "trips.yaml")
    text = (FIX / "trips.yaml").read_text().replace("pipeline_id: trips", "pipeline_id: trips_by_bike").replace(
        "table: trips,", "table: trips_by_bike,")
    (contracts / "trips_by_bike.yaml").write_text(text)
    return w, contracts


# ------------------------------------------------------------------ the validator
def test_two_declarations_of_the_same_source_are_rejected_even_when_identical(ws):
    _, contracts = ws
    with pytest.raises(ContractError) as e:
        load_manifests(contracts)
    errs = e.value.errors
    assert len(errs) == 2 and all("also declared in trips.yaml" in x and "a source is declared once" in x for x in errs)
    assert {x.split(":")[1].strip() for x in errs} == {"sources.rides", "sources.dock_feed"}


def test_the_same_files_under_another_id_are_rejected():
    a, b = _trips(), _by_bike()
    for s in b["sources"]:
        s["id"] += "_again"
    b["references"] = []
    b["validation_checks"] = []
    fleet = yaml.safe_load((CONTRACTS / "fleet.yaml").read_text())
    errs = S.validate_set({"trips.yaml": a, "by_bike.yaml": b, "fleet.yaml": fleet})
    assert len(errs) == 2 and all("declares the same files as source" in x for x in errs)
    assert any("trips.yaml: sources.rides: declares the same files as source 'rides_again' (by_bike.yaml)" in x
               for x in errs)
    b["sources"][0]["path_pattern"] = "${DATA_ROOT}/elsewhere/rides_{YYYY}{MM}{DD}.csv"
    assert len(S.validate_set({"trips.yaml": a, "by_bike.yaml": b, "fleet.yaml": fleet})) == 1


def test_a_reference_to_a_source_nothing_declares_and_a_broken_shared_file_are_errors(ws):
    _, contracts = ws
    assert SH.convert(contracts)["errors"] == []
    load_manifests(contracts)
    p = contracts / "trips.yaml"
    p.write_text(p.read_text().replace("{shared: rides}", "{shared: no_such}"))
    with pytest.raises(ContractError, match="references shared source 'no_such', which shared/sources.yaml does not"):
        load_manifests(contracts)
    p.write_text(p.read_text().replace("{shared: no_such}", "{shared: rides}"))
    load_manifests(contracts)
    sh = SH.path(contracts)
    sh.write_text(sh.read_text().replace("format: csv", "format: parquet-ish"))
    with pytest.raises(ContractError, match=r"shared/sources.yaml: sources.rides.format"):
        load_manifests(contracts)


# ------------------------------------------------------------------ the converter
def test_the_converter_moves_each_double_declaration_and_nothing_a_reader_sees_changes(ws):
    w, contracts = ws
    cfg = C.load_config(workspace=False)
    solo = {p.name: SH.load(p) for p in contracts.glob("*.yaml")}
    before = {}
    for name in ("trips.yaml", "trips_by_bike.yaml"):          # each contract on its own is valid; the set is not
        other = contracts.parent / "one" / name
        other.parent.mkdir(exist_ok=True)
        for q in contracts.glob("*.yaml"):
            if q.name not in ("trips.yaml", "trips_by_bike.yaml") or q.name == name:
                shutil.copy(q, other.parent / q.name)
        ms = load_manifests(other.parent)
        before.update({s.source_id: (s.fingerprint, config_hash(cfg, s)) for m in ms for s in m.sources})
        (other.parent / name).unlink()
    assert SH.convert(contracts, dry_run=True)["moved"] == {"dock_feed": ["trips.yaml", "trips_by_bike.yaml"],
                                                            "rides": ["trips.yaml", "trips_by_bike.yaml"]}
    assert not SH.path(contracts).exists()                      # a dry run writes nothing
    out = SH.convert(contracts)
    assert out["errors"] == [] and len(out["files"]) == 3
    text = (contracts / "trips.yaml").read_text()
    assert "  - {shared: rides}\n  - {shared: dock_feed}\nreferences:" in text and "path_pattern" not in text
    assert "# Runtime contract" in text                          # the rest of the file is as it was written
    shared = SH.path(contracts).read_text()
    assert "# YYYYMMDD" in shared and "a differently shaped envelope" in shared      # the declaration's own comments
    assert {p.name: SH.load(p) for p in contracts.glob("*.yaml")} == solo
    ms = load_manifests(contracts)                              # the set validates now
    after = {s.source_id: (s.fingerprint, config_hash(cfg, s)) for m in ms for s in m.sources}
    assert after == before                                      # learned values and unit evidence are keyed by these
    assert SH.convert(contracts) == {"moved": {}, "errors": [], "files": []}        # idempotent


def test_the_converter_does_not_decide_between_declarations_that_differ(ws):
    _, contracts = ws
    p = contracts / "trips_by_bike.yaml"
    p.write_text(p.read_text().replace("critical_columns: [ride_ref, bike_ref]", "critical_columns: [ride_ref]"))
    before = {q.name: q.read_text() for q in contracts.glob("*.yaml")}
    out = SH.convert(contracts)
    assert out["moved"] == {} and len(out["errors"]) == 1
    assert "'rides' is declared differently in trips_by_bike.yaml than in trips.yaml (critical_columns)" in out["errors"][0]
    assert {q.name: q.read_text() for q in contracts.glob("*.yaml")} == before and not SH.path(contracts).exists()


def test_pa_contracts_share(ws, capsys, monkeypatch):
    from pipeline_agent import cli
    from pipeline_agent import workspace as W
    w, contracts = ws
    wsp = W.init(contracts.parent.parent / "w2", w.root, name="x", timezone="UTC", git=False)
    monkeypatch.delenv(W.ENV_VAR, raising=False)
    for p in contracts.glob("*.yaml"):
        shutil.copy(p, wsp.contracts / p.name)
    assert cli.main(["--workspace", str(wsp.root), "contracts", "share", "--dry-run"]) == 0
    assert "dry run: nothing written" in capsys.readouterr().out and not SH.path(wsp.contracts).exists()
    assert cli.main(["--workspace", str(wsp.root), "contracts", "share"]) == 0
    out = capsys.readouterr().out
    assert "rides: declared once in shared/sources.yaml; referenced from trips, trips_by_bike" in out
    assert "the contracts validate" in out
    assert cli.main(["--workspace", str(wsp.root), "contracts", "shared"]) == 0
    out = capsys.readouterr().out
    assert "2 shared source(s)" in out and "read by trips, trips_by_bike" in out
    assert "0 of 6 source(s) are declared by more than one contract" in out


# ------------------------------------------------------------------ generation
def _job(tmp_path, raw_text: str, name="job") -> Path:
    jd = tmp_path / name
    st = jd / "staging"
    (st / "contracts").mkdir(parents=True)
    (st / "contracts" / "trips_by_bike.yaml").write_text(raw_text)
    shutil.copytree(FIX / "pipelines" / "trips", st / "pipelines" / "trips_by_bike",
                    ignore=shutil.ignore_patterns("__pycache__"))
    p = st / "pipelines" / "trips_by_bike" / "pipeline.py"
    p.write_text(p.read_text().replace('Pipeline("trips")', 'Pipeline("trips_by_bike")'))
    (jd / "request.json").write_text(json.dumps({"pipeline_id": "trips_by_bike", "kind": "generate"}))
    return jd


def test_generation_reuses_a_declaration_another_contract_holds_and_the_install_shares_it(ws, tmp_path):
    w, contracts = ws
    by_bike = (contracts / "trips_by_bike.yaml").read_text()
    (contracts / "trips_by_bike.yaml").unlink()                 # the workspace has trips only; by_bike is new
    load_manifests(contracts)
    root = contracts.parent
    (root / "pipelines").mkdir()
    # the agent declared rides again, and not quite as trips declares it
    jd = _job(tmp_path, by_bike.replace("critical_columns: [ride_ref, bike_ref]", "critical_columns: [ride_ref]"))
    for m in ("trips_by_bike", "trips_by_bike.pipeline"):
        sys.modules.pop(m, None)
    rep = G.validate(jd, root, w.root, run=True)
    assert rep.ok, rep.errors
    assert any("source rides: already declared in contracts/trips.yaml; it becomes a shared source" in ln
               for ln in rep.lines)
    assert any("source rides: the existing declaration is reused; the staged one differed in critical_columns "
               "and was not taken" in ln for ln in rep.lines)
    staged = (jd / "staging" / "contracts" / "trips_by_bike.yaml").read_text()
    assert "- {shared: rides}" in staged and "- {shared: dock_feed}" in staged and "path_pattern" not in staged
    assert set(SH.declarations(jd / "staging" / "contracts")) == {"rides", "dock_feed"}
    trips_before = (contracts / "trips.yaml").read_text()
    resolved_before = SH.load(contracts / "trips.yaml")
    assert not SH.path(contracts).exists()                      # nothing in the workspace changed yet
    written = G.install(jd, root, "trips_by_bike")
    assert {"contracts/shared/sources.yaml", "contracts/trips.yaml", "contracts/trips_by_bike.yaml"} <= set(written)
    ms = {m.pipeline_id: m for m in load_manifests(contracts)}  # valid as a set, one declaration
    assert ms["trips"].sources[0].fingerprint == ms["trips_by_bike"].sources[0].fingerprint
    assert SH.load(contracts / "trips.yaml") == resolved_before and "{shared: rides}" in (contracts / "trips.yaml").read_text()
    assert SH.declarations(contracts)["rides"]["critical_columns"] == ["ride_ref", "bike_ref"]   # the existing one
    # a third pipeline: the shared declaration is there, nothing moves
    third = by_bike.replace("trips_by_bike", "trips_by_dock")
    jd3 = tmp_path / "job3"
    shutil.copytree(jd, jd3)
    shutil.rmtree(jd3 / "staging" / "contracts")
    (jd3 / "staging" / "contracts").mkdir()
    (jd3 / "staging" / "contracts" / "trips_by_dock.yaml").write_text(third)
    lines = SH.reuse(jd3 / "staging" / "contracts" / "trips_by_dock.yaml", contracts)
    assert sorted(lines) == ["source dock_feed: the existing declaration is reused",
                             "source rides: the existing declaration is reused"]
    # undoing the install puts the workspace back exactly
    assert "contracts/trips.yaml" in G.uninstall(jd, root)
    assert (contracts / "trips.yaml").read_text() == trips_before and not SH.path(contracts).exists()
    assert not (contracts / "trips_by_bike.yaml").exists()
    load_manifests(contracts)
    for m in ("trips_by_bike", "trips_by_bike.pipeline"):
        sys.modules.pop(m, None)


def test_replacing_a_pipeline_never_leaves_the_contract_set_invalid(ws, tmp_path):
    """Before: a replacement that declared a shared source differently made the set invalid until
    the other pipeline was replaced too. Now each pipeline holds a reference, so there is nothing
    to disagree about, and a staged contract cannot change the shared declaration."""
    w, contracts = ws
    assert SH.convert(contracts)["errors"] == []
    load_manifests(contracts)
    root = contracts.parent
    (root / "pipelines").mkdir()
    # the replacement of trips_by_bike declares rides its own way
    own = (FIX / "trips.yaml").read_text().replace("pipeline_id: trips", "pipeline_id: trips_by_bike").replace(
        "table: trips,", "table: trips_by_bike,").replace("critical_columns: [ride_ref, bike_ref]",
                                                         "critical_columns: [ride_ref]")
    jd = _job(tmp_path, own)
    (jd / "request.json").write_text(json.dumps({"pipeline_id": "trips_by_bike", "kind": "replace"}))
    for m in ("trips_by_bike", "trips_by_bike.pipeline"):
        sys.modules.pop(m, None)
    rep = G.validate(jd, root, w.root, run=False)
    assert rep.ok, rep.errors
    assert "- {shared: rides}" in (jd / "staging" / "contracts" / "trips_by_bike.yaml").read_text()
    load_manifests(contracts)                                   # valid while the job is staged ...
    G.install(jd, root, "trips_by_bike")
    ms = load_manifests(contracts)                              # ... and after the install
    assert {s.source_id for m in ms if m.pipeline_id == "trips_by_bike" for s in m.sources} == {"rides", "dock_feed"}
    assert SH.declarations(contracts)["rides"]["critical_columns"] == ["ride_ref", "bike_ref"]
    # a staged copy of the shared file that changes a declaration is refused
    st = jd / "staging" / "contracts"
    sh = SH.path(st)
    sh.write_text(sh.read_text().replace("critical_columns: [ride_ref, bike_ref]", "critical_columns: [ride_ref]"))
    rep = validate_staged(jd / "staging", "trips_by_bike", contracts, w.root, replacing="trips_by_bike", run=False)
    assert any("the declaration of rides differs from the workspace's" in e and "not changed by one pipeline's job"
               in e for e in rep.errors)
    for m in ("trips_by_bike", "trips_by_bike.pipeline"):
        sys.modules.pop(m, None)
