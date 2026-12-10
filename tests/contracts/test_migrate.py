"""`pa contracts migrate`: the destination becomes storage-neutral; nothing else in a contract changes."""
import hashlib
import json
import shutil
from pathlib import Path

import yaml

from pipeline_agent.contracts import migrate as MG
from pipeline_agent.contracts import schema as CS
from pipeline_agent.contracts import shared as SH

FIX = Path(__file__).resolve().parents[1] / "fixtures" / "bikeshare" / "contracts"
OLD_INLINE = 'destination: {type: sqlite, table: \\1, path: "${WAREHOUSE_DB}",'


def old_form(text: str) -> str:
    """A contract of today written the way contracts were written before."""
    import re
    out, n = re.subn(r"destination: \{table: (\w+),", OLD_INLINE, text)
    assert n == 1, text
    return out


def folder(tmp_path) -> Path:
    d = tmp_path / "contracts"
    shutil.copytree(FIX, d)
    for p in d.glob("*.yaml"):
        p.write_text(old_form(p.read_text()))
    return d


def valid(p: Path) -> list:
    return CS.validate_contract(SH.resolve(yaml.safe_load(p.read_text()), SH.declarations(p.parent)))


def test_the_schema_refuses_a_destination_that_says_where_the_table_is_kept(tmp_path):
    d = folder(tmp_path)
    for p in d.glob("*.yaml"):
        errs = valid(p)
        assert any(e.startswith("destination.type") and "pa contracts migrate" in e for e in errs), errs
        assert any(e.startswith("destination.path") for e in errs)


def test_migration_removes_only_type_and_path_and_every_other_character_stays(tmp_path):
    d = folder(tmp_path)
    log = tmp_path / "history" / "contract_migrations.jsonl"
    names = sorted(p.name for p in d.glob("*.yaml"))
    recs = MG.migrate(d, log, actor="someone")
    assert [r["file"] for r in recs] == names and all(r["done"] and not r["why_not"] for r in recs)
    for p in d.glob("*.yaml"):
        assert p.read_text() == (FIX / p.name).read_text()          # exactly the contract as written today
        assert valid(p) == []
    [entry] = [json.loads(ln) for ln in log.read_text().splitlines()]
    assert entry["by"] == "someone" and entry["migration"] == MG.NAME
    assert [f["file"] for f in entry["files"]] == names
    for f in entry["files"]:
        assert f["after"] == hashlib.sha256((d / f["file"]).read_bytes()).hexdigest() != f["before"]


def test_running_it_again_changes_nothing_and_records_nothing(tmp_path):
    d = folder(tmp_path)
    log = tmp_path / "history" / "contract_migrations.jsonl"
    MG.migrate(d, log)
    before = {p.name: p.read_bytes() for p in d.glob("*.yaml")}
    logged = log.read_text()
    assert MG.migrate(d, log) == []
    assert {p.name: p.read_bytes() for p in d.glob("*.yaml")} == before and log.read_text() == logged


def test_a_dry_run_reports_and_writes_nothing(tmp_path):
    d = folder(tmp_path)
    before = {p.name: p.read_bytes() for p in d.glob("*.yaml")}
    recs = MG.migrate(d, tmp_path / "log.jsonl", check=True)
    assert len(recs) == len(before) and not any(r["done"] for r in recs) and all(r["after"] for r in recs)
    assert {p.name: p.read_bytes() for p in d.glob("*.yaml")} == before and not (tmp_path / "log.jsonl").exists()


def test_every_way_a_destination_is_written():
    block = "a: 1\ndestination:\n  type: sqlite\n  table: t   # the table\n  path: \"${WAREHOUSE_DB}\"\n  mode: incremental\n\nb: 2\n"
    assert MG.neutral_text(block) == "a: 1\ndestination:\n  table: t   # the table\n  mode: incremental\n\nb: 2\n"
    inline = "destination: {path: \"a, b\", table: t, type: sqlite, load_time_column: loaded_at}\nb: 2\n"
    assert MG.neutral_text(inline) == "destination: {table: t, load_time_column: loaded_at}\nb: 2\n"
    many = "destination: {type: sqlite, table: t,\n              path: p, mode: full_refresh}\n"
    assert yaml.safe_load(MG.neutral_text(many)) == {"destination": {"table": "t", "mode": "full_refresh"}}


def test_a_contract_it_cannot_rewrite_safely_is_left_alone_and_said(tmp_path):
    d = folder(tmp_path)
    odd = d / "trips.yaml"
    odd.write_text(odd.read_text().replace("contract_version: 2", "contract_version: 1"))   # not valid afterwards
    was = odd.read_bytes()
    recs = {r["file"]: r for r in MG.migrate(d, tmp_path / "log.jsonl")}
    assert not recs["trips.yaml"]["done"] and "not valid" in recs["trips.yaml"]["why_not"]
    assert odd.read_bytes() == was
    assert all(r["done"] for n, r in recs.items() if n != "trips.yaml")
