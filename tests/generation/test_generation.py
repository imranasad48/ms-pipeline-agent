"""Generation jobs end to end with fake agents (no LLM): the bike-share fixture's runtime pipeline is
staged, validated (file set, contract set, data, code rules, a runtime run with every check),
installed and run; replace keeps the old version serving until the new one passed; remove takes
everything out; the validator's refusals are specific."""
from __future__ import annotations

import json
import shutil
import sqlite3
import sys
import types
from pathlib import Path

import pytest
import yaml

from pipeline_agent.dashboard.jobs import GenConfig, JobManager
from pipeline_agent.generation import job as G
from pipeline_agent.generation.validate import code_rules, validate_staged
from pipeline_agent.runtime.dag import dag_file_text
from tests.bikeshare.world import CONTRACTS, Bikeshare
from tests.dashboard.fake_airflow import FakeAirflow

FIX = Path(__file__).parents[1] / "fixtures" / "bikeshare" / "runtime"
AGENT = Path(__file__).with_name("copy_agent.py")
SOURCES = ["ledger/rides_*.csv", "stations/dock_feed_*.json"]
PROMPT = "Rides, one row per ride, with the capacity of the start dock observed that day."


def _src(tmp: Path) -> Path:
    """The fake agent's material: the fixture's runtime contract and module."""
    d = tmp / "agent_src"
    (d / "pipelines").mkdir(parents=True)
    shutil.copy(FIX / "trips.yaml", d / "trips.yaml")
    shutil.copytree(FIX / "pipelines" / "trips", d / "pipelines" / "trips", ignore=shutil.ignore_patterns("__pycache__"))
    return d


@pytest.fixture
def bs(tmp_path):
    w = Bikeshare(tmp_path / "data").build()
    ws = tmp_path / "ws"
    (ws / "contracts").mkdir(parents=True)
    (ws / "pipelines").mkdir()
    for name in ("fleet.yaml", "safety.yaml"):                 # trips is generated anew
        shutil.copy(CONTRACTS / name, ws / "contracts" / name)
    wh = ws / "warehouse" / "wh.db"
    wh.parent.mkdir()
    src = _src(tmp_path)
    cfg = GenConfig(repo_root=ws, data_root=w.root, warehouse=wh, jobs_dir=ws / "state" / "jobs",
                    history=ws / "history" / "generation_history.jsonl",
                    generator=[sys.executable, str(AGENT), "--from", str(src)], time_limit_s=120,
                    kill_grace_s=1, airflow_warehouse=wh, airflow_poll_s=0.02, restricted_files=("answer_key.*",))
    af = FakeAirflow(ws, w.root, wh)
    af.restricted = ("answer_key.*",)
    for m in ("trips", "trips.pipeline"):
        sys.modules.pop(m, None)
    yield types.SimpleNamespace(world=w, ws=ws, wh=wh, cfg=cfg, af=af, src=src, tmp=tmp_path)
    for m in ("trips", "trips.pipeline"):
        sys.modules.pop(m, None)


def form(pid="trips", sources=SOURCES, prompt=PROMPT):
    return {"pipeline_id": [pid], "source": list(sources), "prompt": [prompt]}


def _q(db, sql):
    con = sqlite3.connect(db)
    try:
        return con.execute(sql).fetchall()
    finally:
        con.close()


def _files(ws: Path) -> dict:
    return {p.relative_to(ws).as_posix(): p.read_bytes() for top in ("pipelines", "contracts")
            for p in sorted((ws / top).rglob("*")) if p.is_file() and "__pycache__" not in p.parts}


def test_bikeshare_runtime_pipeline_through_the_generation_job(bs):
    m = JobManager(bs.cfg, bs.af)
    jid = m.submit(form())
    job = m.wait(jid, 120)
    assert job["status"] == "succeeded", job["error"] + m.read_log(jid, 0, whole_lines=False)[0][-3000:]
    st = bs.cfg.jobs_dir / jid / "staging"
    prof = json.loads((st / "context" / "profile.json").read_text())
    assert [s["key"] for s in prof["sources"]] == SOURCES                 # the agent decided from this
    assert sorted(p.name for p in (st / "context" / "contracts").iterdir()) == ["fleet.yaml", "safety.yaml"]
    ids = [c["check_id"] for c in job["checks"]]
    assert ids == ["one_row_per_ride", "ride_ref_unique", "keys_present", "table_columns", "minutes_not_negative",
                   "started_at_iso", "start_dock_observed", "capacity_known_when_dock_observed_that_day"]
    assert all(c["passed"] for c in job["checks"])
    assert job["validation_run"]["rows_written"] > 0
    assert (bs.ws / "pipelines" / "trips_dag.py").read_text() == dag_file_text("trips")
    written, given = (yaml.safe_load(p.read_text()) for p in (bs.ws / "contracts" / "trips.yaml", FIX / "trips.yaml"))
    zones = {s["id"]: s.pop("time_zone", None) for s in written["sources"]}        # nobody has said it: the contract says so (brief AC, stage 5)
    assert written == given and zones["rides"] == "unknown"
    rows = _q(bs.wh, "SELECT COUNT(*) FROM trips")[0][0]
    assert rows == job["rows_loaded"] == job["validation_run"]["rows_written"]
    assert _q(bs.wh, "SELECT status, checks_total, checks_failed FROM _pa_runs WHERE pipeline_id='trips'") == [
        ("succeeded", 8, 0)]
    log = m.read_log(jid, 0, whole_lines=False)[0]
    assert "answer_key" not in log
    h = json.loads(bs.cfg.history.read_text().splitlines()[-1])
    assert (h["pipeline_id"], h["kind"], h["outcome"], h["prompt"]) == ("trips", "generate", "succeeded", PROMPT)


def test_code_rules_refuse_and_nothing_is_installed(bs):
    bs.cfg.generator = bs.cfg.generator + ["--break", "open"]
    before = _files(bs.ws)
    m = JobManager(bs.cfg, bs.af)
    job = m.wait(m.submit(form()), 120)
    assert job["status"] == "failed" and "open() is not allowed" in job["error"], job["error"]
    assert _files(bs.ws) == before and not bs.wh.exists()


def test_replace_keeps_the_old_version_serving_until_the_new_one_passed(bs):
    m = JobManager(bs.cfg, bs.af)
    assert m.wait(m.submit(form()), 120)["status"] == "succeeded"
    installed, rows = _files(bs.ws), _q(bs.wh, "SELECT * FROM trips ORDER BY ride_ref")
    # a replacement whose run fails a check: validation refuses it, nothing changes
    y = yaml.safe_load((bs.src / "trips.yaml").read_text())
    y["validation_checks"].append({"id": "too_few", "type": "row_count", "params": {"max": 3}})
    (bs.src / "trips.yaml").write_text(yaml.safe_dump(y, sort_keys=False))
    job = m.wait(m.submit({"pipeline_id": ["trips"]}, kind="replace"), 120)   # sources and prompt default
    assert job["status"] == "failed" and "check too_few failed" in job["error"], job["error"]
    assert job["sources"] == SOURCES and job["prompt"] == PROMPT and job["previous_table"] == "trips"
    assert _files(bs.ws) == installed and _q(bs.wh, "SELECT * FROM trips ORDER BY ride_ref") == rows
    # a replacement that passes but fails in Airflow: installed, run fails, old files restored
    y["validation_checks"].pop()
    y["version"] = 2
    (bs.src / "trips.yaml").write_text(yaml.safe_dump(y, sort_keys=False))
    bs.af.outcome = "failed"
    job = m.wait(m.submit({"pipeline_id": ["trips"]}, kind="replace"), 120)
    assert job["status"] == "failed" and "failed at task" in job["error"]
    assert job["restored"] == ["contracts/trips.yaml", "pipelines/trips", "pipelines/trips_dag.py"]
    assert _files(bs.ws) == installed and _q(bs.wh, "SELECT * FROM trips ORDER BY ride_ref") == rows
    assert bs.af.paused["trips"] is False                          # the previous version runs again
    # and one that passes and runs: the new contract is live, same table
    bs.af.outcome = "success"
    job = m.wait(m.submit({"pipeline_id": ["trips"]}, kind="replace"), 120)
    assert job["status"] == "succeeded", job["error"]
    assert yaml.safe_load((bs.ws / "contracts" / "trips.yaml").read_text())["version"] == 2
    assert job["rows_loaded"] == len(rows)
    kinds = [json.loads(x)["kind"] for x in bs.cfg.history.read_text().splitlines()]
    assert kinds == ["generate", "replace", "replace", "replace"]


def test_replace_must_keep_the_table(bs):
    m = JobManager(bs.cfg, bs.af)
    assert m.wait(m.submit(form()), 120)["status"] == "succeeded"
    y = yaml.safe_load((bs.src / "trips.yaml").read_text())
    y["destination"]["table"] = "trips_v2"
    (bs.src / "trips.yaml").write_text(yaml.safe_dump(y, sort_keys=False))
    job = m.wait(m.submit({"pipeline_id": ["trips"]}, kind="replace"), 120)
    assert job["status"] == "failed" and "keeps the destination table 'trips'" in job["error"]


def test_remove_takes_dag_files_and_table_out_and_records_it(bs):
    m = JobManager(bs.cfg, bs.af)
    assert m.wait(m.submit(form()), 120)["status"] == "succeeded"
    job = m.wait(m.submit_remove("trips"), 30)
    assert job["status"] == "succeeded", job["error"]
    assert not any((bs.ws / rel).exists() for rel in G.own_files("trips"))
    assert (bs.cfg.jobs_dir / job["job_id"] / "removed" / "contracts" / "trips.yaml").exists()
    assert "trips" not in {r[0] for r in _q(bs.wh, "SELECT name FROM sqlite_master WHERE type='table'")}
    assert ("delete", "trips") in bs.af.calls and ("pause", "trips") in bs.af.calls
    h = json.loads(bs.cfg.history.read_text().splitlines()[-1])
    assert (h["pipeline_id"], h["kind"], h["outcome"]) == ("trips", "remove", "removed")
    assert sorted(p.name for p in (bs.ws / "contracts").iterdir()) == ["fleet.yaml", "safety.yaml"]


def test_validator_errors_are_specific(bs, tmp_path):
    st = tmp_path / "st"
    (st / "contracts").mkdir(parents=True)
    (st / "pipelines" / "trips").mkdir(parents=True)
    y = yaml.safe_load((FIX / "trips.yaml").read_text())
    del y["orchestration"]
    y["validation_checks"] = [{"id": "c", "description": "x"}]
    (st / "contracts" / "trips.yaml").write_text(yaml.safe_dump(y))
    (st / "pipelines" / "trips" / "pipeline.py").write_text("import os\n")
    (st / "pipelines" / "trips_dag.py").write_text("x")
    rep = validate_staged(st, "trips", bs.ws / "contracts", bs.world.root, ("answer_key.*",))
    text = "\n".join(rep.errors)
    assert "the platform writes the DAG file" in text and "orchestration" in text
    assert "import os is not allowed" in text and "exactly one Pipeline('trips')" in text
    assert rep.run is None                                             # no test run with errors
    # a shared source declared differently than in the other contracts
    y = yaml.safe_load((FIX / "trips.yaml").read_text())
    y["sources"].append(dict(yaml.safe_load((CONTRACTS / "fleet.yaml").read_text())["sources"][0], format="csv"))
    (st / "contracts" / "trips.yaml").write_text(yaml.safe_dump(y))
    (st / "pipelines" / "trips_dag.py").unlink()
    rep = validate_staged(st, "trips", bs.ws / "contracts", bs.world.root, ("answer_key.*",), run=False)
    assert any("declared" in e for e in rep.errors), rep.errors


def test_code_rules():
    ok = 'from pipeline_agent.runtime import Pipeline\nimport pandas as pd\npipeline = Pipeline("p")\n\n' \
         '@pipeline.transform\ndef t(sources):\n    return sources.read("s")\n'
    assert code_rules(ok, "p", set()) == []
    bad = ok + '\nX = "/opt/pa/data/x.csv"\nimport subprocess\n\n@pipeline.check("c2")\ndef c(t, s):\n    return t\n'
    errs = "\n".join(code_rules(bad, "p", {"c1"}))
    assert "looks like a path" in errs and "import subprocess" in errs
    assert "'c1' is declared in the contract but no @pipeline.check" in errs and "@pipeline.check('c2') has no" in errs
    assert any("read_csv" in e for e in code_rules(ok + "import pandas\npandas.read_csv('x')\n", "p", set()))


def test_the_self_test_accepts_a_second_pipeline_over_sources_another_pipeline_declares(bs, capsys):
    """The agent's self-test does what the platform's validation does first: a source another
    contract declares is referenced, not declared again (else no such pipeline could pass it)."""
    from pipeline_agent.generation import __main__ as GM
    m = JobManager(bs.cfg, bs.af)
    assert m.wait(m.submit(form()), 120)["status"] == "succeeded"
    jd = bs.tmp / "job2"
    jd.mkdir()
    req = {"kind": "generate", "pipeline_id": "trips2", "sources": SOURCES, "prompt": PROMPT}
    st = G.prepare(jd, req, bs.ws, bs.world.root, ("answer_key.*",))
    text = (FIX / "trips.yaml").read_text().replace("pipeline_id: trips", "pipeline_id: trips2").replace(
        "table: trips", "table: trips2")
    (st / "contracts" / "trips2.yaml").write_text(text)             # the sources declared in full, as trips has them
    code = (FIX / "pipelines" / "trips" / "pipeline.py").read_text().replace('Pipeline("trips")', 'Pipeline("trips2")')
    (st / "pipelines" / "trips2" / "pipeline.py").write_text(code)
    for mod in ("trips2", "trips2.pipeline"):
        sys.modules.pop(mod, None)
    rc = GM.main(["selftest", "--staging", str(st)])
    out = capsys.readouterr().out
    assert rc == 0, out
    assert "shared sources:" in out and "PASSED" in out
    staged = yaml.safe_load((st / "contracts" / "trips2.yaml").read_text())
    assert {"shared": "rides"} in staged["sources"]                 # referenced now, declared once
