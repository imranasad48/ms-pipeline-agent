"""Generation of a dbt pipeline, and conversion of a Python pipeline into one, end to end with a
stand-in for the agent (no LLM): staged, validated in the test area, installed and run through
(fake) Airflow; a conversion is accepted only when its table is the Python pipeline's table and
every old check passed, and nothing is switched before a person approves."""
from __future__ import annotations

import shutil
import sqlite3
import sys
import types
from pathlib import Path

import pytest
import yaml

from pipeline_agent.dashboard.jobs import GenConfig, JobManager, Refused
from pipeline_agent.dbt import project as P
from tests.bikeshare.world import CONTRACTS, Bikeshare
from tests.dashboard.fake_airflow import FakeAirflow
from tests.dbt.rig import FIX, as_dbt
from tests.generation.test_generation import AGENT as PY_AGENT
from tests.generation.test_generation import PROMPT, SOURCES, _files, _src, form

PY_FIX = Path(__file__).parents[1] / "fixtures" / "bikeshare" / "runtime"
DBT_AGENT = Path(__file__).with_name("copy_dbt_agent.py")
LTC = "ingested_at"

# a job's time limit here. A conversion compares the two pipelines on a dozen variants of the files as
# well (dbt/messy.py), two loads each: minutes on a machine that is running the rest of the suite.
WAIT = 1200


def _dbt_src(tmp: Path) -> Path:
    d = tmp / "dbt_src"
    d.mkdir()
    raw = yaml.safe_load((PY_FIX / "trips.yaml").read_text())
    as_dbt(raw)
    (d / "trips.yaml").write_text(yaml.safe_dump(raw, sort_keys=False))
    shutil.copytree(FIX / "trips", d / "trips", ignore=shutil.ignore_patterns("__pycache__", "pipeline.py"))
    return d


@pytest.fixture
def bs(tmp_path):
    w = Bikeshare(tmp_path / "data").build()
    ws = tmp_path / "ws"
    (ws / "contracts").mkdir(parents=True)
    (ws / "pipelines").mkdir()
    for name in ("fleet.yaml", "safety.yaml"):
        shutil.copy(CONTRACTS / name, ws / "contracts" / name)
    wh = ws / "warehouse" / "wh.db"
    wh.parent.mkdir()
    src = _dbt_src(tmp_path)
    cfg = GenConfig(repo_root=ws, data_root=w.root, warehouse=wh, jobs_dir=ws / "state" / "jobs",
                    history=ws / "history" / "generation_history.jsonl",
                    generator=[sys.executable, str(DBT_AGENT), "--from", str(src)], time_limit_s=300,
                    kill_grace_s=1, airflow_warehouse=wh, airflow_poll_s=0.02, restricted_files=("answer_key.*",))
    af = FakeAirflow(ws, w.root, wh)
    af.restricted = ("answer_key.*",)
    for m in ("trips", "trips.pipeline"):
        sys.modules.pop(m, None)
    yield types.SimpleNamespace(world=w, ws=ws, wh=wh, cfg=cfg, af=af, src=src, tmp=tmp_path)
    for m in ("trips", "trips.pipeline"):
        sys.modules.pop(m, None)


def dbt_form(**kw):
    return {**form(), "pipeline_kind": ["dbt"], **kw}


def _rows(db) -> list:
    con = sqlite3.connect(db)
    try:
        cols = [r[1] for r in con.execute("PRAGMA table_info(trips)") if r[1] != LTC]
        return [cols] + sorted(con.execute(f"SELECT {', '.join(cols)} FROM trips").fetchall(), key=repr)
    finally:
        con.close()


def _log(m, jid) -> str:
    return m.read_log(jid, 0, whole_lines=False)[0]


def _python_installed(bs) -> JobManager:
    """The workspace with the Python pipeline generated, installed and loaded."""
    py = GenConfig(**{**bs.cfg.__dict__, "generator": [sys.executable, str(PY_AGENT), "--from", str(_src(bs.tmp))]})
    m = JobManager(py, bs.af)
    job = m.wait(m.submit(form()), WAIT)
    assert job["status"] == "succeeded", job["error"]
    for mod in ("trips", "trips.pipeline"):
        sys.modules.pop(mod, None)
    return JobManager(bs.cfg, bs.af)


def test_a_dbt_pipeline_through_the_generation_job(bs):
    m = JobManager(bs.cfg, bs.af)
    jid = m.submit(dbt_form())
    job = m.wait(jid, WAIT)
    assert job["status"] == "succeeded", job["error"] + _log(m, jid)[-3000:]
    assert job["pipeline_kind"] == "dbt" and job["rows_loaded"] > 0
    ids = [c["check_id"] for c in job["checks"]]
    assert {"ride_ref_unique", "capacity_known_when_dock_observed_that_day", "raw.rides.lines_parsed",
            "cleaned.dock_feed.types_hold"} <= set(ids) and all(c["passed"] for c in job["checks"])
    # what is in the workspace: the contract, the one fixed line, the models and the custom check's query
    assert (bs.ws / "pipelines" / "trips" / "pipeline.py").read_text() == P.pipeline_file_text("trips")
    assert (bs.ws / "pipelines" / "trips" / "models" / "trips.sql").is_file()
    assert yaml.safe_load((bs.ws / "contracts" / "trips.yaml").read_text())["kind"] == "dbt"
    assert (bs.ws / "pipelines" / "trips_dag.py").is_file()
    st = bs.cfg.jobs_dir / jid / "staging"
    assert not (st / "context" / "previous").exists()


def test_a_model_that_names_a_place_is_refused_and_nothing_is_installed(bs):
    bs.cfg.generator = bs.cfg.generator + ["--break", "place"]
    before = _files(bs.ws)
    m = JobManager(bs.cfg, bs.af)
    job = m.wait(m.submit(dbt_form()), WAIT)
    assert job["status"] == "failed" and "names no schema or dataset" in job["error"], job["error"]
    assert _files(bs.ws) == before and not bs.wh.exists()


def test_a_python_job_cannot_bring_a_dbt_contract(bs):
    m = JobManager(bs.cfg, bs.af)
    job = m.wait(m.submit(form()), WAIT)                             # asked for a Python pipeline
    assert job["status"] == "failed" and "must not say `kind: dbt`" in job["error"], job["error"]


def test_a_conversion_is_proven_equal_and_switches_only_when_a_person_approves(bs):
    m = _python_installed(bs)
    before, table = _files(bs.ws), _rows(bs.wh)
    jid = m.submit(dbt_form(convert=["1"]), kind="replace")
    job = m.wait(jid, WAIT)
    assert job["status"] == "succeeded", job["error"] + _log(m, jid)[-3000:]
    conv = job["conversion"]
    assert conv["equal"] and conv["rows"] == conv["rows_existing"] == len(table) - 1 and conv["checks"] == 8
    assert conv["compared_with"] == "the live table" and job["awaiting_approval"] and not job["installed"]
    from pipeline_agent.dbt import messy as MS
    assert [r["kind"] for r in conv["messy"]] == ["unchanged", *MS.KINDS] and all(r["agree"] for r in conv["messy"])
    # (the fixture's text is in capitals already: that variant changes nothing, and the log says so)
    assert [r["kind"] for r in conv["messy"] if not r["rows_changed"]] == ["unchanged", "upper"], conv["messy"]
    assert "upper      agree: both load the same 514 row(s) [no row changed" in _log(m, jid)
    assert _files(bs.ws) == before and _rows(bs.wh) == table       # nothing switched: the Python pipeline serves
    log = _log(m, jid)
    assert "equal to the live table" in log and f"pa pipelines convert trips --approve {jid}" in log
    # the contract the conversion staged is the old one, as dbt: nobody wrote it
    st = bs.cfg.jobs_dir / jid / "staging"
    old = yaml.safe_load((bs.ws / "contracts" / "trips.yaml").read_text())
    new = yaml.safe_load((st / "contracts" / "trips.yaml").read_text())
    assert new["kind"] == "dbt" and "mode" not in new["destination"]
    assert new["validation_checks"] == old["validation_checks"] and new["sources"] == old["sources"]
    # a person approves: the dbt pipeline is installed and loads the same table
    for mod in ("trips", "trips.pipeline"):
        sys.modules.pop(mod, None)
    sid = m.submit_switch(jid)
    sw = m.wait(sid, WAIT)
    assert sw["status"] == "succeeded", sw["error"] + _log(m, sid)[-3000:]
    assert sw["switch_of"] == jid and sw["installed"] and sw["actor"]
    assert yaml.safe_load((bs.ws / "contracts" / "trips.yaml").read_text())["kind"] == "dbt"
    assert (bs.ws / "pipelines" / "trips" / "pipeline.py").read_text() == P.pipeline_file_text("trips")
    assert _rows(bs.wh) == table
    assert (bs.cfg.jobs_dir / sid / "backup" / "pipelines" / "trips" / "pipeline.py").is_file()   # the Python one is kept
    with pytest.raises(Refused, match="dbt pipeline already"):
        m.submit_switch(jid)


def test_a_conversion_that_builds_another_table_is_refused(bs):
    m = _python_installed(bs)
    before = _files(bs.ws)
    bs.cfg.generator = bs.cfg.generator + ["--break", "wrong"]
    m = JobManager(bs.cfg, bs.af)
    jid = m.submit(dbt_form(convert=["1"]), kind="replace")
    job = m.wait(jid, WAIT)
    assert job["status"] == "failed" and "the table is not the live table" in job["error"], job["error"]
    assert "the values differ in: minutes" in _log(m, jid)
    assert _files(bs.ws) == before
    with pytest.raises(Refused, match="did not pass"):
        m.submit_switch(jid)


def test_a_conversion_that_differs_only_on_messy_data_is_refused(bs):
    """The model takes a dock's latest observation and leaves a missing time to the engine; pandas
    sorts a missing time last, so the Python pipeline takes that record. Every delivered record has
    its time, so the table equals live; on the variant with a value absent the two part."""
    m = _python_installed(bs)
    before = _files(bs.ws)
    bs.cfg.generator = bs.cfg.generator + ["--break", "messy"]
    m = JobManager(bs.cfg, bs.af)
    jid = m.submit(dbt_form(convert=["1"]), kind="replace")
    job = m.wait(jid, WAIT)
    log = _log(m, jid)
    assert job["status"] == "failed", log[-3000:]
    assert "on messy data (missing: one value absent) the two pipelines disagree" in job["error"], job["error"]
    assert "the table equals the live table" in log                # the files as delivered did not show it
    assert "the Python pipeline loads" in job["error"] and "the dbt pipeline refuses the files" in job["error"]
    assert _files(bs.ws) == before
    with pytest.raises(Refused, match="did not pass"):
        m.submit_switch(jid)


def test_a_conversion_may_not_touch_the_contract(bs):
    m = _python_installed(bs)
    bs.cfg.generator = bs.cfg.generator + ["--break", "contract"]
    m = JobManager(bs.cfg, bs.af)
    job = m.wait(m.submit(dbt_form(convert=["1"]), kind="replace"), WAIT)
    assert job["status"] == "failed" and "must not be changed" in job["error"], job["error"]


def test_only_an_existing_python_pipeline_is_converted(bs):
    m = JobManager(bs.cfg, bs.af)
    with pytest.raises(Refused):
        m.submit(dbt_form(convert=["1"]), kind="replace")          # there is no trips yet
    assert m.wait(m.submit(dbt_form()), WAIT)["status"] == "succeeded"
    for mod in ("trips", "trips.pipeline"):
        sys.modules.pop(mod, None)
    with pytest.raises(Refused, match="dbt pipeline already"):
        m.submit(dbt_form(convert=["1"]), kind="replace")


def test_the_self_test_of_a_conversion_compares_with_a_run_of_the_python_pipeline(bs, tmp_path):
    """What the agent runs in its sandbox (no live storage): both pipelines on the same files."""
    from pipeline_agent.generation import job as G
    from pipeline_agent.generation.validate import validate_staged
    _python_installed(bs)
    jd = tmp_path / "job"
    jd.mkdir()
    req = {"kind": "replace", "pipeline_id": "trips", "sources": SOURCES, "prompt": PROMPT, "pipeline_kind": "dbt",
           "convert": True}
    st = G.prepare(jd, req, bs.ws, bs.world.root, ("answer_key.*",))
    assert (st / "context" / "previous" / "pipeline.py").is_file()
    for sub in ("models", "tests"):
        for p in (bs.src / "trips" / sub).glob("*.sql"):
            shutil.copy(p, st / "pipelines" / "trips" / sub / p.name)

    def selftest():
        for mod in ("trips", "trips.pipeline"):
            sys.modules.pop(mod, None)
        return validate_staged(st, "trips", st / "context" / "contracts", bs.world.root, ("answer_key.*",),
                               kind="dbt", previous=st / "context" / "previous")
    rep = selftest()
    assert rep.ok, rep.text()
    assert rep.conversion["equal"] and "built now from the same files" in rep.conversion["compared_with"]
    model = st / "pipelines" / "trips" / "models" / "trips.sql"
    model.write_text(model.read_text().replace("r.fare_eur,", "cast(r.minutes as {{ pa_type('string') }}) as fare_eur,"))
    rep = selftest()
    assert not rep.ok and "column fare_eur is string; in the existing table it is float" in rep.text(), rep.text()


def test_removing_a_dbt_pipeline_drops_the_raw_and_cleaned_tables_nothing_reads_any_more(bs):
    from pipeline_agent.runtime.storage import open_storage
    m = JobManager(bs.cfg, bs.af)
    assert m.wait(m.submit(dbt_form()), WAIT)["status"] == "succeeded"
    ready = open_storage(bs.wh)
    assert ready.sibling("raw").tables() == ready.sibling("cleaned").tables() == ["dock_feed", "rides"]
    jid = m.submit_remove("trips")
    assert m.wait(jid, 120)["status"] == "succeeded", _log(m, jid)[-2000:]
    assert "trips" not in ready.tables()
    assert ready.sibling("raw").tables() == [] and ready.sibling("cleaned").tables() == []
    assert "dropped raw table 'rides'" in _log(m, jid)


def test_a_conversion_may_reuse_an_earlier_conversion_of_the_same_pipeline_without_an_agent(bs):
    """Brief T2: the conversion of a copy of a workspace takes the files an earlier conversion's agent
    wrote, only when it started from the same Python pipeline and contract; the files are then judged,
    proven equal and wait for a person's approval exactly as an agent's would."""
    m = _python_installed(bs)
    first = m.wait(m.submit(dbt_form(convert=["1"]), kind="replace"), WAIT)
    assert first["status"] == "succeeded", first["error"]
    earlier = bs.cfg.jobs_dir / first["job_id"]
    bs.cfg.generator = [sys.executable, "-c", "import sys; print('FINAL STATUS: FAILED: no agent may run'); sys.exit(1)"]
    m = JobManager(bs.cfg, bs.af)
    before, table = _files(bs.ws), _rows(bs.wh)
    jid = m.submit(dbt_form(convert=["1"], reuse=[str(earlier)]), kind="replace")
    job = m.wait(jid, WAIT)
    assert job["status"] == "succeeded", job["error"] + _log(m, jid)[-3000:]
    assert f"reused the files of conversion {first['job_id']}" in _log(m, jid)
    assert job["conversion"]["equal"] and job["awaiting_approval"] and not job["installed"]
    assert _files(bs.ws) == before and _rows(bs.wh) == table       # waits for a person, as any conversion
    st, ost = bs.cfg.jobs_dir / jid / "staging", earlier / "staging"
    assert (st / "pipelines" / "trips" / "models").exists()
    assert sorted(p.name for p in (st / "pipelines" / "trips" / "models").rglob("*.sql")) == \
        sorted(p.name for p in (ost / "pipelines" / "trips" / "models").rglob("*.sql"))
    # another version of the Python pipeline: the earlier files are not taken
    py = bs.ws / "pipelines" / "trips" / "pipeline.py"
    py.write_text(py.read_text() + "\n# changed since\n")
    job = m.wait(m.submit(dbt_form(convert=["1"], reuse=[str(earlier)]), kind="replace"), WAIT)
    assert job["status"] == "failed" and "converted another version of trips" in job["error"], job["error"]
    with pytest.raises(Refused, match="Only a conversion"):
        m.submit(dbt_form(reuse=[str(earlier)]), kind="replace")


def test_the_way_back_restores_the_python_pipeline_proven_equal_and_approved(bs):
    """Brief T2: from a dbt pipeline back to the Python pipeline its switch replaced, from that switch's
    backup; the contract must be the one the dbt contract was made from, the table is proven equal to
    live, and nothing changes until a person approves."""
    m = _python_installed(bs)
    py_files, table = _files(bs.ws), _rows(bs.wh)
    with pytest.raises(Refused, match="no way back"):
        m.submit({**form(), "back": ["1"]}, kind="replace")
    conv = m.wait(m.submit(dbt_form(convert=["1"]), kind="replace"), WAIT)
    assert conv["status"] == "succeeded", conv["error"]
    for mod in ("trips", "trips.pipeline"):
        sys.modules.pop(mod, None)
    sw = m.wait(m.submit_switch(conv["job_id"]), WAIT)
    assert sw["status"] == "succeeded" and sw["installed"], sw["error"]
    dbt_files = _files(bs.ws)
    bs.cfg.generator = [sys.executable, "-c", "import sys; print('FINAL STATUS: FAILED: no agent may run'); sys.exit(1)"]
    m = JobManager(bs.cfg, bs.af)
    jid = m.submit({**form(), "back": ["1"]}, kind="replace")
    job = m.wait(jid, WAIT)
    log = _log(m, jid)
    assert job["status"] == "succeeded", job["error"] + log[-3000:]
    assert "the way back: the pipeline switch " + sw["job_id"] in log
    assert job["conversion"]["equal"] and job["awaiting_approval"] and not job["installed"]
    assert _files(bs.ws) == dbt_files and _rows(bs.wh) == table          # nothing changes before approval
    for mod in ("trips", "trips.pipeline"):
        sys.modules.pop(mod, None)
    back = m.wait(m.submit_switch(jid), WAIT)
    assert back["status"] == "succeeded" and back["installed"], back["error"] + _log(m, back["job_id"])[-3000:]
    assert _files(bs.ws) == py_files and _rows(bs.wh) == table           # the Python pipeline, the same table
    assert "kind" not in yaml.safe_load((bs.ws / "contracts" / "trips.yaml").read_text())
    with pytest.raises(Refused, match="Python pipeline already"):
        m.submit_switch(jid)
