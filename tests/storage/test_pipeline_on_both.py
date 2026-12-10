"""One pipeline, the same files, both backends: the table BigQuery ends up holding is, value for
value, the table the local storage holds, through first load, new periods, a corrected period and
a table that went missing (the stand-in in tests/storage/fake_bigquery.py: no network)."""
from __future__ import annotations

import dataclasses

from pipeline_agent.runtime.storage import bigquery as BQ
from pipeline_agent.runtime.storage import open_storage
from tests.bikeshare.world import HISTORY_DAYS, D
from tests.runtime.test_incremental import LTC, Rig


def table_of(address, table):
    cols, rows = open_storage(address).fetch(table)
    keep = [i for i, c in enumerate(cols) if c != LTC]
    return [cols[i] for i in keep], sorted((tuple(r[i] for i in keep) for r in rows), key=repr)


def rig_on_bigquery(tmp_path):
    rig = Rig(tmp_path, days=HISTORY_DAYS)                  # one day is still to arrive
    bq = BQ.BigQueryStorage("fake-project", "pa_ws_live", tmp_path / "bigquery_live.db", "EU", "", 60)
    bq.ensure_dataset()
    rig.loc = dataclasses.replace(rig.loc, warehouse=bq.address)
    return rig, bq


def same_as_local_rebuild(rig) -> bool:
    open_storage(rig.ref.warehouse).destroy()
    assert rig.run(rig.ref)["ok"]
    return table_of(rig.loc.warehouse, rig.pid) == table_of(rig.ref.warehouse, rig.pid)


def test_an_incremental_pipeline_loads_the_same_table_into_bigquery(tmp_path, fake_project):
    rig, bq = rig_on_bigquery(tmp_path)
    res = rig.run()
    assert res["ok"], res["errors"]
    assert same_as_local_rebuild(rig)
    assert dict(bq.info(rig.pid)["columns"])[LTC] == "TIMESTAMP"
    assert [j[0] for j in fake_project.jobs] == ["replace"]            # the first load: one job

    fake_project.jobs.clear()                                           # a new day arrives: appended
    rig.arrive(D(HISTORY_DAYS))
    res = rig.run()
    assert res["ok"], res["errors"]
    assert any("a new period is appended" in line for line in rig.log)
    assert [j[0] for j in fake_project.jobs] == ["append"] and same_as_local_rebuild(rig)

    fake_project.jobs.clear()                                           # a day is delivered again, corrected
    rig.rewrite_rides(D(3), lambda rows: rows.pop())
    res = rig.run()
    assert res["ok"], res["errors"]
    assert [j[0] for j in fake_project.jobs] == ["replace"] and same_as_local_rebuild(rig)

    fake_project.jobs.clear()                                           # nothing new: nothing is sent
    assert rig.run()["ok"] and fake_project.jobs == []

    # the run record is read through the storage, like the local one
    run = __import__("pipeline_agent.runtime.metadata", fromlist=["x"]).latest_run(rig.loc.warehouse, rig.pid)
    assert run["status"] == "succeeded" and run["rows_written"] == bq.info(rig.pid)["rows"]


def test_a_table_that_expired_is_rebuilt_by_the_next_run(tmp_path, fake_project):
    rig, bq = rig_on_bigquery(tmp_path)
    assert rig.run()["ok"]
    before = table_of(rig.loc.warehouse, rig.pid)
    fake_project.advance_days(61)                                       # past what a project without billing keeps
    assert bq.identity(rig.pid) == "absent"
    assert bq.rows(rig.pid) is None                                     # the read copy does not pretend
    assert [e["event"] for e in bq.log()] == ["gone"]
    res = rig.run()
    assert res["ok"], res["errors"]
    assert any("not as the last load left it" in line for line in rig.log)
    assert table_of(rig.loc.warehouse, rig.pid) == before
    info = fake_project.api("fake-project", "pa_ws_live", "EU").get_table(rig.pid)
    assert info["expires_ms"] > fake_project.now_ms + 59 * 86_400_000


def test_every_load_moves_the_expiry_out_as_far_as_the_project_allows(tmp_path, fake_project):
    rig, bq = rig_on_bigquery(tmp_path)
    assert rig.run()["ok"]
    fake_project.advance_days(30)
    rig.arrive(D(HISTORY_DAYS))
    assert rig.run()["ok"]
    left_days = (bq.info(rig.pid)["expires"] - fake_project.now_ms) / 86_400_000
    assert 59 < left_days <= 60


def test_a_table_changed_outside_the_system_is_fetched_again(tmp_path, fake_project):
    rig, bq = rig_on_bigquery(tmp_path)
    assert rig.run()["ok"]
    n = bq.rows(rig.pid)[1].__len__()
    api = fake_project.api("fake-project", "pa_ws_live", "EU")
    schema = api.get_table(rig.pid)["schema"]
    first = next(iter(api.rows(rig.pid)))
    api.load(rig.pid, schema, [tuple(v.isoformat() if hasattr(v, "isoformat") else v for v in first)], replace=True)
    assert len(bq.rows(rig.pid)[1]) == 1 != n                           # the copy follows the warehouse
    res = rig.run()                                                     # and the next run puts the table right
    assert res["ok"] and any("not as the last load left it" in line for line in rig.log)
    assert same_as_local_rebuild(rig) and len(bq.rows(rig.pid)[1]) == n


def test_a_connection_that_drops_during_a_load_is_tried_again_and_no_row_is_loaded_twice(tmp_path, fake_project,
                                                                                           monkeypatch):
    monkeypatch.setattr(BQ, "RETRY_WAITS", (0.0, 0.0, 0.0))
    rig, bq = rig_on_bigquery(tmp_path)
    fake_project.drops[:] = ["before", "before"]                       # the first load: dropped twice, then through
    res = rig.run()
    assert res["ok"], res["errors"]
    assert [j[0] for j in fake_project.jobs] == ["replace"] and same_as_local_rebuild(rig)

    fake_project.jobs.clear()                                           # a new day: the append arrives, its answer
    rig.arrive(D(HISTORY_DAYS))                                         # does not; the rows are not sent again
    fake_project.drops[:] = ["after"]
    res = rig.run()
    assert res["ok"], res["errors"]
    assert [j[0] for j in fake_project.jobs] == ["append"] and same_as_local_rebuild(rig)

    fake_project.jobs.clear()                                           # a replacement whose answer is lost is
    rig.rewrite_rides(D(3), lambda rows: rows.pop())                    # simply sent again: the same table
    fake_project.drops[:] = ["after"]
    res = rig.run()
    assert res["ok"], res["errors"]
    assert [j[0] for j in fake_project.jobs] == ["replace", "replace"] and same_as_local_rebuild(rig)


def test_a_connection_that_stays_down_fails_the_load_and_the_next_run_loads_it(tmp_path, fake_project, monkeypatch):
    monkeypatch.setattr(BQ, "RETRY_WAITS", (0.0, 0.0, 0.0))
    rig, bq = rig_on_bigquery(tmp_path)
    fake_project.drops[:] = ["before"] * 4
    res = rig.run()
    assert not res["ok"] and "ConnectionError" in str(res["errors"]) and fake_project.jobs == []
    res = rig.run()
    assert res["ok"], res["errors"]
    assert same_as_local_rebuild(rig)


def test_what_was_asked_wrongly_is_not_tried_again(fake_project):
    assert BQ.is_transient(ConnectionError("x")) and BQ.is_transient(TimeoutError())
    assert not BQ.is_transient(ValueError("x")) and not BQ.is_transient(RuntimeError("Not found: Table t"))
