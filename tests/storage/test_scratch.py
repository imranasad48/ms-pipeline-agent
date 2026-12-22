"""A scratch copy of a workspace (the evaluation makes them) has its own two areas, on the same
kind of storage, and removing the copy never removes anything of the workspace it was copied from."""
from __future__ import annotations

import pandas as pd
import pytest
import yaml

from pipeline_agent import workspace as W
from pipeline_agent.runtime.storage import open_storage
from pipeline_agent.runtime.storage import workspace as SW

PROJECT = "fake-project"


def make(tmp_path, name, storage=None):
    (tmp_path / "data").mkdir(exist_ok=True)
    ws = W.init(tmp_path / name, tmp_path / "data", name=name, timezone="UTC", git=False)
    if storage:
        cfg = yaml.safe_load((ws.root / "workspace.yaml").read_text())
        cfg["storage"] = storage
        (ws.root / "workspace.yaml").write_text(yaml.safe_dump(cfg, sort_keys=False))
        ws = W.load(ws.root)
    return ws


def frame(n=3):
    return pd.DataFrame({"k": list(range(n)), "v": [f"v{i}" for i in range(n)]})


def test_a_scratch_copy_never_carries_the_dataset_names_of_the_workspace(tmp_path, fake_project):
    real = make(tmp_path, "real", {"backend": "bigquery", "bigquery": {
        "project": PROJECT, "location": "EU", "live_dataset": "pa_real_live", "test_dataset": "pa_real_test",
        "expiry_days": 60.0}})
    block = SW.scratch_settings(real.cfg)
    assert block == {"backend": "bigquery", "bigquery": {"project": PROJECT, "location": "EU", "expiry_days": 60.0}}
    copy = make(tmp_path, "copy_one", block)
    cfg = SW.config(copy)["bigquery"]
    assert (cfg["live_dataset"], cfg["test_dataset"]) == ("pa_copy_one_live", "pa_copy_one_test")
    assert SW.scratch_settings(real.cfg, "local") == {"backend": "local", "bigquery": {
        "project": PROJECT, "location": "EU", "expiry_days": 60.0}}
    with pytest.raises(ValueError, match="not connected to a BigQuery project"):
        SW.scratch_settings({"storage": {"backend": "local"}}, "bigquery")


def test_removing_a_scratch_copy_removes_its_two_datasets_and_refuses_the_originals(tmp_path, fake_project):
    real = make(tmp_path, "real", {"backend": "bigquery", "bigquery": {"project": PROJECT}})
    copy = make(tmp_path, "copy_one", SW.scratch_settings(real.cfg))
    for ws in (real, copy):
        SW.ensure_areas(ws)
        SW.live(ws).replace_table("t", frame())
        SW.test(ws, "try1").replace_table("t", frame(2))
    assert set(fake_project.datasets) == {"pa_real_live", "pa_real_test", "pa_copy_one_live", "pa_copy_one_test"}
    before = {d: fake_project.snapshot(d) for d in ("pa_real_live", "pa_real_test")}
    assert SW.remove_areas(copy, real) == ["pa_copy_one_live", "pa_copy_one_test"]
    assert set(fake_project.datasets) == {"pa_real_live", "pa_real_test"}
    assert {d: fake_project.snapshot(d) for d in before} == before
    assert SW.remove_areas(copy, real) == []                            # nothing left: nothing to do
    with pytest.raises(RuntimeError, match="belongs to the workspace this was copied from"):
        SW.remove_areas(real, real)
    assert {d: fake_project.snapshot(d) for d in before} == before


def test_a_scratch_warehouse_file_is_the_file_itself_or_a_scope_of_the_test_area(tmp_path, fake_project):
    local = make(tmp_path, "loc")
    st = SW.beside(local, tmp_path / "gt" / "a.db", "gt_a")
    st.replace_table("t", frame())
    assert (tmp_path / "gt" / "a.db").exists() and st.rows("t")[1] and fake_project.datasets == {}

    cloud = make(tmp_path, "cloud", {"backend": "bigquery", "bigquery": {"project": PROJECT}})
    SW.ensure_areas(cloud)
    st = SW.beside(cloud, tmp_path / "gt" / "b.db", "gt b")
    st.replace_table("t", frame())
    assert "gt_b__t" in fake_project.datasets["pa_cloud_test"]["tables"]
    assert fake_project.datasets["pa_cloud_live"]["tables"] == {}
    again = open_storage(st.address)                                    # another process opens it by its address
    assert len(again.rows("t")[1]) == 3
    st.destroy()
    assert fake_project.datasets["pa_cloud_test"]["tables"] == {}


def test_a_local_warehouse_is_copied_in_one_step_and_a_cloud_one_says_it_cannot(tmp_path, fake_project):
    local = make(tmp_path, "loc")
    a, b = SW.beside(local, tmp_path / "a.db", "a"), SW.beside(local, tmp_path / "b.db", "b")
    a.replace_table("t", frame())
    b.replace_table("old", frame(1))
    assert a.clone_to(b) is True
    assert b.tables() == a.tables() and b.rows("t") == a.rows("t")
    assert SW.beside(local, tmp_path / "none.db", "n").clone_to(b) is False     # nothing to copy

    cloud = make(tmp_path, "cloud", {"backend": "bigquery", "bigquery": {"project": PROJECT}})
    SW.ensure_areas(cloud)
    c, d = SW.beside(cloud, tmp_path / "c.db", "c"), SW.beside(cloud, tmp_path / "d.db", "d")
    c.replace_table("t", frame())
    assert c.clone_to(d) is False and a.clone_to(d) is False and d.tables() == []


def test_two_processes_bringing_the_same_read_copy_up_to_date_take_turns(tmp_path):
    """A reader's refresh and a load both rebuild a table of the companion file. Each build used to
    be committed before its swap, so one could drop or swap in the other's half-built table
    ("no such table: <table>__pa_build")."""
    import sqlite3
    import threading
    from pipeline_agent.runtime.storage.local import BUILD_SUFFIX, build_and_swap
    db = tmp_path / "copy.db"
    sqlite3.connect(db).close()
    errors, done = [], []

    def builder(n):
        try:
            for i in range(25):
                con = sqlite3.connect(db, timeout=30)
                try:
                    f = pd.DataFrame({"k": list(range(400)), "v": [f"{n}"] * 400})
                    build_and_swap(con, "t", '"k" INTEGER, "v" TEXT', ["k", "v"], f, None, lambda c, r: None, shared=True)
                finally:
                    con.close()
            done.append(n)
        except Exception as e:                                # noqa: BLE001
            errors.append(repr(e))
    threads = [threading.Thread(target=builder, args=(n,)) for n in range(4)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    assert errors == [] and sorted(done) == [0, 1, 2, 3]
    con = sqlite3.connect(db)
    assert con.execute('SELECT COUNT(*), COUNT(DISTINCT v) FROM t').fetchone() == (400, 1)       # one builder's table, whole
    assert not con.execute("SELECT 1 FROM sqlite_master WHERE name=?", ("t" + BUILD_SUFFIX,)).fetchone()


def cloud(tmp_path, name="cloud"):
    ws = make(tmp_path, name, {"backend": "bigquery", "bigquery": {"project": PROJECT}})
    SW.ensure_areas(ws)
    return ws


def test_one_writer_of_the_read_copy_at_a_time_also_across_a_shared_folder(tmp_path, fake_project, monkeypatch):
    """SQLite's locks are not seen between this machine and the Airflow containers, so the two
    sides must never both write the companion. Inside a container nothing writes it: a load runs
    its BigQuery job and SENDS what it did; the service applies it. No lock or turn file exists."""
    import os
    from pipeline_agent import internal_api as IA
    from pipeline_agent.runtime.storage import CHECK, owner
    ws = cloud(tmp_path)
    st = SW.live(ws)
    st.replace_table("t", frame())                                      # this machine, no service: it writes
    sent = []
    apply = IA.storage_call

    class Service:                                                      # the service's side of the internal API
        def post(self, path, body):
            sent.append((path, body["file"]))
            os.environ.pop("PA_IN_CONTAINER", None)                     # (it runs on this machine)
            try:
                return apply(ws, path.rsplit("/", 1)[1], body)
            finally:
                os.environ["PA_IN_CONTAINER"] = "1"
    monkeypatch.setenv("PA_IN_CONTAINER", "1")
    monkeypatch.setattr(owner, "_client", lambda storage: Service())
    real_connect, opened = type(st.copy).connect, []

    def connect(self):                                                  # who opens the file to write it
        opened.append(os.environ.get("PA_IN_CONTAINER"))
        return real_connect(self)
    monkeypatch.setattr(type(st.copy), "connect", connect)
    in_container = SW.live(ws)
    assert not in_container.writes_here()
    in_container.execute([], ddl="CREATE TABLE IF NOT EXISTS _pa_x (a)")
    in_container.replace_table("t", frame(5), [["INSERT INTO _pa_x VALUES (?)", [CHECK]]])
    in_container.note("t", "seen", "from a container")
    with pytest.raises(Exception):
        in_container.write(lambda con: None)                            # no direct write at all
    # its own statement; the load: what it is about to write (brief X5), then what it did; the note
    assert [p for p, _ in sent] == ["/internal/storage/write", "/internal/storage/write", "/internal/storage/land",
                                    "/internal/storage/write"]
    assert {f for _, f in sent} == {"bigquery_live.db"}
    assert opened and set(opened) == {None}                             # only the service's side opened it
    monkeypatch.delenv("PA_IN_CONTAINER")
    assert len(st.rows("t")[1]) == 5
    assert st.read(lambda con: con.execute("SELECT a FROM _pa_x").fetchone()[0]) == st.identity("t")
    assert not list(tmp_path.rglob("*.turn"))
    with pytest.raises(ValueError):                                     # only this workspace's record files
        IA.storage_for(ws, "../../elsewhere.db")


def test_a_read_copy_that_lost_a_table_fetches_it_again(tmp_path, fake_project):
    """The copy's record said the table was there and unchanged, so nothing fetched it and every
    reader was told "no such table" although the warehouse had it."""
    import sqlite3
    st = SW.live(cloud(tmp_path))
    st.replace_table("t", frame())
    con = sqlite3.connect(st.companion)
    con.execute('DROP TABLE "t"')                                       # what two colliding writers left
    con.commit()
    con.close()
    assert st.read(lambda c: c.execute('SELECT COUNT(*) FROM "t"').fetchone()[0], tables=["t"]) == 3
    assert st.presence(["t"])["t"]["present"]


def test_a_copy_fetched_again_is_still_right_for_every_period(tmp_path, fake_project):
    """A fetch numbers the copy's rows anew. A load used to find a period at the place it had
    recorded, which then held other rows: it kept the period's old rows beside the new ones (a
    live table that grew with every run). A period is now found by what its rows are, so a load
    after a fetch replaces exactly that period's rows."""
    import sqlite3
    from pipeline_agent.runtime.storage import bigquery as BQ
    st = SW.live(cloud(tmp_path))
    seen = {}
    p1, p2 = frame(), frame().assign(v=["a", "b", "c"])
    st.replace_table("t", pd.concat([p1, p2]), lambda con, periods, ident: seen.update(i=ident), {"p1": p1, "p2": p2})
    con = sqlite3.connect(st.companion)
    con.execute('DROP TABLE "t"')
    con.commit()
    con.close()
    BQ._CHECKED.clear()
    assert st.refresh(["t"], max_age=0) == {"t": "fetched"}
    assert st.identity("t") == seen["i"]                                 # the same table: nothing to rebuild
    BQ._CHECKED.clear()
    assert st.refresh(["t"], max_age=0) == {"t": "same"}                # and it is not fetched over and over
    new = frame().assign(v=["x", "y", "z"])
    st.replace_periods("t", {"p1": new}, seen["i"], lambda con, periods, ident: seen.update(i=ident))
    assert sorted(r[1] for r in st.rows("t")[1]) == ["a", "b", "c", "x", "y", "z"]
    assert sorted(r[1] for r in st.fetch("t")[1]) == ["a", "b", "c", "x", "y", "z"]


def test_a_reader_that_fetches_while_a_load_is_between_its_two_writes_changes_nothing(tmp_path, fake_project,
                                                                                      monkeypatch):
    """W2's interleaving: the load had written BigQuery and not yet its copy, a reader fetched the
    table into the copy, and the next load of a period then kept the period's old rows. The reader
    still fetches (it is a copy); the load lands after it, and the next load is still exact."""
    import threading
    import tests.storage.fake_bigquery as FB
    from pipeline_agent.runtime.storage import bigquery as BQ
    from tests.storage.test_storage_contract import frame
    ws = cloud(tmp_path)
    st, reader = SW.live(ws), SW.live(ws)
    state = {}

    def record(con, periods, ident):
        state["i"] = ident
    parts = {"p1": frame(2, 0), "p2": frame(3, 2), "p3": frame(2, 5)}
    st.replace_table("t", pd.concat(list(parts.values()), ignore_index=True), record, parts)
    real_rows = FB.FakeApi.rows
    monkeypatch.setattr(FB.FakeApi, "rows", lambda self, name: iter(list(real_rows(self, name))[::-1]))
    real, got, jobs = st.api.get_table, [], fake_project.jobs

    def get_table(name):
        if jobs and jobs[-1][0] == "replace" and not got:               # BigQuery is written, the copy is not yet
            BQ._CHECKED.clear()
            t = threading.Thread(target=lambda: got.append(reader.refresh(["t"], max_age=0)))
            t.start(); t.join()
        return real(name)
    monkeypatch.setattr(st.api, "get_table", get_table)
    jobs.clear()
    st.replace_periods("t", {"p1": frame(3, 20)}, state["i"], record)
    monkeypatch.setattr(st.api, "get_table", real)
    assert got == [{"t": "fetched"}]
    st.replace_periods("t", {"p1": frame(1, 30)}, st.identity("t"), record)
    want = sorted(["r30", "r2", "r3", "r4", "r5", "r6"])
    assert sorted(r[0] for r in st.fetch("t")[1]) == want
    BQ._CHECKED.clear()
    assert sorted(r[0] for r in reader.rows("t")[1]) == want
