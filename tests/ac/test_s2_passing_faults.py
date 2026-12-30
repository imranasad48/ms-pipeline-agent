"""A fault of the storage that passes is not a fault of the pipeline: a file read through an old memory of it is read
again from the disk, and a first load that the storage stopped is started once more instead of being written again."""
from __future__ import annotations

import hashlib
import sqlite3
import time

import pytest

from pipeline_agent import sqlite_read as SR
from pipeline_agent.dashboard import airflow as AF
from pipeline_agent.dashboard.jobs import JobManager
from pipeline_agent.runtime import settle as SE
from pipeline_agent.setup import build as B
from tests.dashboard.test_generate import form, gen, gw  # noqa: F401


def test_a_file_seen_through_old_pages_is_read_again_from_the_disk(tmp_path, monkeypatch):
    db = tmp_path / "w.db"
    con = sqlite3.connect(db)
    con.execute("CREATE TABLE t (a)")
    con.execute("INSERT INTO t VALUES (7)")
    con.commit()
    con.close()
    old, real = {"pages": True}, SR._direct

    def stale(*a):
        if old["pages"]:
            raise sqlite3.DatabaseError("database disk image is malformed")
        return real(*a)
    monkeypatch.setattr(SR, "_direct", stale)
    monkeypatch.setattr(SR, "_snapshot", lambda p, fn: stale(p, fn, 1.0))
    monkeypatch.setattr(SR, "_forget", lambda paths: old.update(pages=False))
    assert SR.read(db, lambda c: c.execute("SELECT a FROM t").fetchone()[0], timeout_s=3) == 7


def test_the_copy_is_the_file(tmp_path):
    src = tmp_path / "a.bin"
    src.write_bytes(bytes(range(256)) * 9001)                        # no multiple of a page
    SR._forget([src, tmp_path / "gone"])
    SR._copy(src, tmp_path / "b.bin")
    assert (tmp_path / "b.bin").read_bytes() == src.read_bytes()
    with pytest.raises(FileNotFoundError):
        SR._copy(tmp_path / "gone", tmp_path / "c.bin")


@pytest.mark.parametrize("error, yes", [
    ("WarehouseUnavailable: /x/raw.db: no consistent read within 60s (database disk image is malformed)", True),
    ("StorageUnavailable: the storage does not answer", True),
    ("BuildFailed: dbt could not build things: Binder Error", False), ("KeyError: 'customer_id'", False),
    ("ValidationFailed: 3 rows without a key", False), ("", False)])
def test_what_passes_and_what_does_not(error, yes):
    assert SE.passing(error) is yes


def runs(gw, monkeypatch, error):  # noqa: F811
    """The first run ends as ``error`` says; a later one as the pipeline is."""
    real, seen = gw.af.trigger, []

    def trigger(dag_id, run_id, *a, **k):
        seen.append(run_id)
        gw.af.outcome = "failed" if len(seen) == 1 else "success"
        return real(dag_id, run_id, *a, **k)
    monkeypatch.setattr(gw.af, "trigger", trigger)
    monkeypatch.setattr(SE, "run_of", lambda db, pid, rid: {"error": error})
    m = JobManager(gw.cfg, gw.af)
    return m.wait(m.submit(form()), 60), seen


def test_a_first_load_the_storage_stopped_is_started_once_more(gw, monkeypatch):  # noqa: F811
    job, seen = runs(gw, monkeypatch, "WarehouseUnavailable: no consistent read within 60s")
    assert job["status"] == "succeeded", job["error"]
    assert len(seen) == 2 and seen[1] == f"{seen[0]}__again" == job["airflow_run_id"]


def test_a_first_load_the_pipeline_stopped_is_not(gw, monkeypatch):  # noqa: F811
    job, seen = runs(gw, monkeypatch, "KeyError: 'customer_id'")
    assert job["status"] == "failed" and len(seen) == 1


def test_a_stop_of_the_service_is_not_told_as_a_cancel_by_a_person(gw):  # noqa: F811
    for service_stops, status in ((True, "interrupted"), (False, "cancelled")):
        gw.af.outcome = "hang"
        m = JobManager(gw.cfg, gw.af)
        jid = m.submit(form())
        end = time.monotonic() + 30
        while (m.get(jid) or {}).get("status") != "orchestrating" and time.monotonic() < end:
            time.sleep(0.05)
        m.cancel(jid, **({"service_stops": True} if service_stops else {}))
        job = m.wait(jid, 60)
        assert job["status"] == status and ("by the user" in job["error"]) is (not service_stops), job["error"]


def test_a_storage_that_stops_it_twice_is_named_and_the_pipeline_is_not_to_blame(gw, monkeypatch):  # noqa: F811
    gw.af.outcome = "failed"
    monkeypatch.setattr(SE, "run_of", lambda db, pid, rid: {"error": "WarehouseUnavailable: it does not answer"})
    m = JobManager(gw.cfg, gw.af)
    job = m.wait(m.submit(form()), 60)
    assert job["status"] == "failed" and job["storage_fault"] is True
    assert "it does not answer" in B.reason(job["error"])


@pytest.mark.parametrize("error", ["The Airflow run failed at task 'load'. What it recorded: BadRequest: cannot list it",
                                   "The service was stopped while this was running."])
def test_the_reason_a_build_failed_is_not_told_as_an_unreachable_scheduler(error):
    assert "could not be reached" not in B.explain(error)[0]


def test_nothing_runs_until_the_container_sees_what_was_installed(gw, monkeypatch):  # noqa: F811
    left = [["thing.yaml"], ["thing.yaml"], []]
    monkeypatch.setattr(gw.af, "unseen", lambda dag_id: gw.af._rec("unseen") or left.pop(0), raising=False)
    m = JobManager(gw.cfg, gw.af)
    job = m.wait(m.submit(form()), 60)
    assert job["status"] == "succeeded", job["error"]
    names = [c[0] for c in gw.af.calls]
    assert names.count("unseen") == 3 and max(i for i, n in enumerate(names) if n == "unseen") < names.index("parse")


def test_files_the_container_never_sees_are_named_and_nothing_is_run(gw, monkeypatch):  # noqa: F811
    monkeypatch.setattr(AF, "SEEN_WITHIN_S", 0.2)
    monkeypatch.setattr(gw.af, "unseen", lambda dag_id: ["thing.yaml"], raising=False)
    m = JobManager(gw.cfg, gw.af)
    job = m.wait(m.submit(form()), 60)
    assert job["status"] == "failed" and "thing.yaml" in job["error"] and job["storage_fault"] is True
    assert not [c for c in gw.af.calls if c[0] in ("parse", "trigger")]


def test_what_the_container_holds_is_compared_with_what_is_installed(tmp_path, monkeypatch):
    (tmp_path / "pipelines" / "p").mkdir(parents=True)
    (tmp_path / "contracts").mkdir()
    for name in ("pipelines/p_dag.py", "pipelines/p/model.sql", "contracts/p.yaml"):
        (tmp_path / name).write_text(name)
    af = AF.AirflowCLI(tmp_path / "airflow", tmp_path / "pipelines")
    there = {}
    monkeypatch.setattr(af, "_py", lambda script, *paths: {p: there.get(p) for p in paths})
    assert af.unseen("p") == ["p_dag.py", "model.sql", "p.yaml"]

    def sha(name):
        return hashlib.sha256((tmp_path / name).read_bytes()).hexdigest()
    there.update({"/opt/airflow/dags/pipelines/p_dag.py": sha("pipelines/p_dag.py"),
                  "/opt/airflow/dags/pipelines/p/model.sql": sha("pipelines/p/model.sql"),
                  "/opt/pa/workspace/contracts/p.yaml": "an older one"})
    assert af.unseen("p") == ["p.yaml"]
    there["/opt/pa/workspace/contracts/p.yaml"] = sha("contracts/p.yaml")
    assert af.unseen("p") == []


@pytest.mark.parametrize("kind,error,own", [("dbt", "OSError: [Errno 7] too long", True), ("dbt", "DbtFailed: model x: no column y", False),
                                            ("python", "KeyError: 'customer_id'", False)])
def test_a_program_of_the_system_that_broke_is_no_reason_to_write_a_table_again(gw, monkeypatch, kind, error, own):  # noqa: F811
    """A dbt table holds a contract and queries, no program: a program that broke was the system's own."""
    m = JobManager(gw.cfg, gw.af)
    jid = m.submit(form())
    assert m.wait(jid, 60)["status"] == "succeeded"
    pid = m.get(jid)["pipeline_id"]
    m._update(jid, pipeline_kind=kind)
    gw.af.outcome = "failed"
    monkeypatch.setattr(SE, "run_of", lambda db, p, rid: {"error": error})
    res = m._orchestrate(jid, pid, "one_more", time.monotonic() + 30, gw.wh)
    assert not res["ok"] and bool(m.get(jid).get("storage_fault")) == own
    assert ("a fault of the system" in B.explain(res["error"])[0]) == (error.split(":")[0] in ("OSError", "KeyError"))
