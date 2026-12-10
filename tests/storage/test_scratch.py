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
    """SQLite's locks are not seen between this machine and the Airflow containers; the turn is a
    file that must not exist, which is."""
    import os
    import threading
    import time
    from pipeline_agent.runtime.storage import StorageUnavailable
    from pipeline_agent.runtime.storage import bigquery as BQ
    st = SW.live(cloud(tmp_path))
    inside, overlaps = [], []

    def writer(n):
        for _ in range(20):
            with BQ.Turn(st.companion):
                inside.append(n)
                if len(inside) > 1:
                    overlaps.append(tuple(inside))
                time.sleep(0.002)
                inside.remove(n)
    threads = [threading.Thread(target=writer, args=(n,)) for n in range(5)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    assert overlaps == [] and not BQ.Turn(st.companion).path.exists()

    with st.turn():                                                     # the same writer may take it again
        with st.turn():
            st.note("t", "seen", "nested")
        assert st.turn().path.exists()
    assert not st.turn().path.exists()

    left = st.turn().path                                               # a writer that died left its turn behind
    left.write_text("gone")
    monkeypatch.setattr(BQ, "TURN_WAIT_S", 0.3)
    got = []
    t = threading.Thread(target=lambda: got.append(_try(st)))
    t.start(); t.join()
    assert got == ["unavailable"] and left.exists()                     # a live writer's turn is respected
    old = time.time() - BQ.TURN_STALE_S - 5
    os.utime(left, (old, old))
    st.replace_table("t", frame())                                      # an old one is taken over
    assert not left.exists() and len(st.rows("t")[1]) == 3


def _try(st):
    from pipeline_agent.runtime.storage import StorageUnavailable
    try:
        st.note("t", "seen", "x")
        return "written"
    except StorageUnavailable:
        return "unavailable"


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


def test_a_copy_fetched_again_is_not_trusted_for_its_row_numbers(tmp_path, fake_project):
    """A fetch numbers the copy's rows anew; the place a load recorded for each period then points
    at other rows. The next load of one period left the period's old rows beside the new ones (a
    live table that grew with every run). The table's identity now says the rows were renumbered:
    a load of periods refuses, and the plan, seeing another identity, builds the whole table."""
    import sqlite3
    from pipeline_agent.runtime.storage import Changed
    from pipeline_agent.runtime.storage import bigquery as BQ
    st = SW.live(cloud(tmp_path))
    seen = {}
    st.replace_table("t", pd.concat([frame(), frame()]), lambda con, ranges, ident: seen.update(r=dict(ranges), i=ident),
                     {"p1": frame(), "p2": frame()})
    assert st.identity("t") == seen["i"]
    con = sqlite3.connect(st.companion)
    con.execute('DROP TABLE "t"')
    con.commit()
    con.close()
    BQ._CHECKED.clear()
    assert st.refresh(["t"], max_age=0) == {"t": "fetched"}
    assert st.identity("t") != seen["i"] and st.identity("t").startswith(seen["i"])
    BQ._CHECKED.clear()
    assert st.refresh(["t"], max_age=0) == {"t": "same"}                # and it is not fetched over and over
    with pytest.raises(Changed):
        st.replace_periods("t", {"p1": frame()}, {p: v[:2] for p, v in seen["r"].items()}, seen["i"])
    assert len(st.rows("t")[1]) == 6
    st.replace_table("t", pd.concat([frame(), frame()]), lambda con, ranges, ident: seen.update(r=dict(ranges), i=ident),
                     {"p1": frame(), "p2": frame()})
    assert st.identity("t") == seen["i"]                                # a whole load is trusted again
    st.replace_periods("t", {"p1": frame()}, {p: v[:2] for p, v in seen["r"].items()}, seen["i"])
    assert len(st.rows("t")[1]) == 6


def test_a_reader_does_not_fetch_a_table_a_load_is_still_writing(tmp_path, fake_project, monkeypatch):
    """The load has written BigQuery and not yet its copy: to a reader that looks exactly like a
    copy that is behind. It fetched, renumbering the rows under the load. A load holds the turn
    from its first write to its last; the reader waits, looks again, and otherwise uses the copy."""
    import threading
    from pipeline_agent.runtime.storage import bigquery as BQ
    ws = cloud(tmp_path)
    st, reader = SW.live(ws), SW.live(ws)
    st.replace_table("t", frame())
    monkeypatch.setattr(BQ, "BUSY_WAIT_S", 0.2)
    fetched = []
    monkeypatch.setattr(type(reader), "_fetch_into_copy", lambda self, t, info: fetched.append(t))
    real, got = st.api.get_table, []
    state = {"n": 0}

    def get_table(name):                                                 # the load's look at what it wrote
        state["n"] += 1
        if state["n"] == 1:                                              # BigQuery is written, the copy is not yet
            BQ._CHECKED.clear()
            t = threading.Thread(target=lambda: got.append(reader.refresh(["t"], max_age=0)))
            t.start(); t.join()
        return real(name)
    monkeypatch.setattr(st.api, "get_table", get_table)
    st.replace_table("t", frame(5))
    assert got == [{"t": "busy"}] and fetched == []
    BQ._CHECKED.clear()
    assert reader.refresh(["t"], max_age=0) == {"t": "same"} and fetched == []
    assert len(reader.rows("t")[1]) == 5
