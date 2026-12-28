"""Brief X9, stage B: a load takes in only the new rows, and the table equals a full rebuild after every one."""
from __future__ import annotations

import os
import signal
import sqlite3
import sys

import pytest

from pipeline_agent.dbt import compare as CP
from pipeline_agent.dbt import onlynew as ON
from pipeline_agent.runtime import child
from pipeline_agent.runtime import metadata as M
from pipeline_agent.runtime.holds import Held
from pipeline_agent.runtime.storage import open_storage
from pipeline_agent.runtime.storage import watch as WC
from tests.bikeshare.world import D
from tests.dbt.rig import DbtRig


def same_as_a_full_rebuild(r) -> bool:
    """The table against the Python pipeline built from every file, and each layer against its own record."""
    open_storage(r.ref.warehouse).destroy()
    assert r.run(r.ref)["ok"]
    cols, rows = open_storage(r.ref.warehouse).fetch("trips")
    keep = [i for i, c in enumerate(cols) if c != "ingested_at"]
    want = ([cols[i] for i in keep], sorted((tuple(x[i] for i in keep) for x in rows), key=repr))
    for layer, t in (("raw", "rides"), ("cleaned", "rides"), ("ready", "trips")):
        st = r.layer(layer)
        assert WC.full(st, t, WC.expectations(st)[t], st.periods(t))["same"], (layer, t)
    return r.table("ready", "trips", without=("ingested_at",)) == want


class Rig(DbtRig):
    def pipeline(self):
        """The pipeline as the scheduler's task loads it."""
        from pipeline_agent.runtime.dag import pipeline_object
        while str(self.py_pipes) in sys.path:
            sys.path.remove(str(self.py_pipes))
        if str(self.pipes) not in sys.path:
            sys.path.insert(0, str(self.pipes))
        for m in [m for m in sys.modules if m.split(".")[0] == "trips"]:
            del sys.modules[m]
        return pipeline_object("trips")


def work(r) -> dict:
    return ON.work_of(M.storage(r.loc.warehouse), "trips")


@pytest.fixture
def loaded(tmp_path):
    r = Rig(tmp_path, days=5)
    assert r.run()["ok"]
    return r


def test_a_new_day_reads_and_writes_only_its_own_rows(loaded):
    r = loaded
    all_of_it = work(r)["rows_read"]
    r.arrive(D(5))
    res = r.run()
    assert res["ok"], res["errors"]
    w = work(r)
    assert w["how"] in (ON.RL.APPEND, ON.RL.KEYS) and w["rows_removed"] == 0 and w["same"] == 1
    assert w["rows_read"] < all_of_it / 2                                 # not the history again
    assert same_as_a_full_rebuild(r)


def test_a_day_delivered_again_makes_the_table_whole_again(loaded):
    r = loaded
    r.arrive(D(5))
    assert r.run()["ok"]
    r.rewrite_rides(D(1), lambda rows: rows.pop())
    assert r.run()["ok"]
    w = work(r)
    assert w["how"] == ON.RL.REBUILD and "changed or were replaced" in w["why"] and w["rows_removed"] >= 1
    assert same_as_a_full_rebuild(r)


def test_a_model_that_changed_makes_the_table_whole_again(loaded):
    r = loaded
    [model] = (r.pipes / "trips" / "models").glob("trips.sql")
    model.write_text(model.read_text().rstrip() + "\n-- another version\n")
    r.arrive(D(5))
    assert r.run()["ok"]
    assert work(r)["how"] in (ON.RL.REBUILD, "whole") and same_as_a_full_rebuild(r)


def test_a_table_that_was_changed_from_outside_is_not_built_on(loaded):
    r = loaded
    con = sqlite3.connect(r.loc.warehouse)
    con.execute("DELETE FROM trips WHERE rowid IN (SELECT rowid FROM trips LIMIT 2)")
    con.commit()
    con.close()
    r.arrive(D(5))
    assert r.run()["ok"]
    assert work(r)["how"] in (ON.RL.REBUILD, "whole") and same_as_a_full_rebuild(r)


def test_a_difference_is_told_and_the_same_load_builds_the_table_whole(loaded, monkeypatch):
    """The proof is given a table that lacks what it should hold: the load must see it, repair it and say it."""
    from pipeline_agent.dbt.additions import Additions
    r, real = loaded, Additions._reconcile
    monkeypatch.setattr(Additions, "_reconcile", lambda self, *a: real(self, *a) or [["2027-01-01", 9, 8]])
    r.arrive(D(5))
    assert r.run()["ok"]
    w = work(r)
    assert w["same"] == 0 and w["how"] == ON.RL.REBUILD and same_as_a_full_rebuild(r)
    f = CP.finding(r.loc.warehouse, "trips", "trips")
    assert f["check_id"] == CP.CHECK and "2027-01-01" in f["observed"]["text"]
    monkeypatch.undo()
    r.arrive(D(6))
    assert r.run()["ok"] and CP.finding(r.loc.warehouse, "trips", "trips") is None      # over with the next good load


@pytest.mark.parametrize("when, table", [("before", "rides"), ("after", "rides"), ("before", "trips"), ("after", "trips")])
@pytest.mark.parametrize("again", ["the same run", "another run"])
def test_a_load_killed_while_it_writes_leaves_a_whole_table_and_is_finished_by_the_next(loaded, when, table, again):
    """Killed before or after it wrote the cleaned or the ready table: the table is the old one or the new one,
    never a part, and the next try (Airflow's second one, or a later load) brings everything up to date."""
    r = loaded
    before = r.table("ready", "trips")
    r.arrive(D(5))
    Local = type(r.layer("ready"))
    real = Local.change_rows

    def dies(self, name, *a, **k):
        if name == table and when == "before":
            os.kill(os.getpid(), signal.SIGKILL)
        n = real(self, name, *a, **k)
        if name == table:
            os.kill(os.getpid(), signal.SIGKILL)
        return n

    def load():
        Local.change_rows = dies
        r.run()
    assert child.run(load)["code"] == -9
    written = (when, table) == ("after", "trips")
    assert (r.table("ready", "trips") == before) != written
    assert M.holds_load(r.loc.warehouse, "trips", "r002") == written      # what the pages say of the table
    if again == "another run":                 # the one that watched the step frees what it held (child.run_phase)
        r.pipeline().give_up("r002", r.loc)
        r.n += 1
    res = r.run()
    assert res["ok"], res["errors"]
    assert same_as_a_full_rebuild(r)


# ------------------------------------------------------------------ B7
def test_a_killed_step_has_its_reason():
    def refused():
        raise ValueError("a told reason")

    def held():
        raise Held("on hold")
    assert child.run(lambda: None)["answer"] == {"ok": True}
    assert child.run(refused)["answer"] == {"error": "ValueError: a told reason"}
    assert child.run(held)["answer"] == {"held": "on hold"}
    got = child.run(lambda: os.kill(os.getpid(), signal.SIGKILL))
    assert got["answer"] == {} and "return code -9" in child.killed_words("transform", got)


def test_a_step_that_is_killed_is_on_record_with_what_it_took_and_frees_what_it_held(loaded, monkeypatch):
    from pipeline_agent.dbt import cleaned as CL
    r = loaded
    r.arrive(D(5))
    p, quiet = r.pipeline(), lambda *_: None
    child.run_phase(p, "extract", "k", quiet, r.loc)
    assert CL.claims(r.layer("cleaned"))
    monkeypatch.setattr(type(p), "_transform_phase", lambda self, *a, **k: os.kill(os.getpid(), signal.SIGKILL))
    with pytest.raises(child.StepFailed, match="return code -9"):
        child.run_phase(p, "transform", "k", quiet, r.loc)
    monkeypatch.undo()
    assert not CL.claims(r.layer("cleaned"))
    run = M.run_of(r.loc.warehouse, "trips", "k")
    assert run["status"] == "failed" and "killed by the operating system" in run["error"]
    use = M.phases_of(r.loc.warehouse, "trips", "k")
    assert [u["phase"] for u in use] == ["extract", "transform"] and use[0]["ended"] == "" and use[0]["peak_mb"] > 0
    for ph in ("transform", "validate", "load"):                         # the second try of the same run
        child.run_phase(p, ph, "k", quiet, r.loc)
    run = M.run_of(r.loc.warehouse, "trips", "k")
    assert run["status"] == "succeeded" and "return code -9" in run["tries"][0]["error"]      # the first is not forgotten
    assert same_as_a_full_rebuild(r)


# ------------------------------------------------------------------ the same on a warehouse without row statements
def test_on_a_warehouse_without_row_statements_new_rows_are_appended_by_a_load_job(tmp_path, fake_project):
    import dataclasses

    from pipeline_agent.runtime.storage import bigquery as BQ
    r = Rig(tmp_path, days=5)
    bq = BQ.BigQueryStorage("fake-project", "pa_ws_live", tmp_path / "bigquery_live.db", "EU", "", 60)
    bq.ensure()
    r.loc = dataclasses.replace(r.loc, warehouse=bq.address)
    assert r.run()["ok"]
    first = work(r)["rows_read"]
    r.arrive(D(5))
    res = r.run()
    assert res["ok"], res["errors"]
    w = work(r)
    assert w["how"] in (ON.RL.APPEND, ON.RL.KEYS) and w["same"] == 1 and w["rows_read"] < first / 2
    assert same_as_a_full_rebuild(r)
    r.rewrite_rides(D(1), lambda rows: rows.pop())
    assert r.run()["ok"] and work(r)["how"] == ON.RL.REBUILD and same_as_a_full_rebuild(r)


def test_a_table_published_between_the_look_and_the_claim_is_not_built_again(loaded, tmp_path, monkeypatch):
    """Two tables read one source. The second load looked just before the first one published the cleaned table and
    claimed it just after: it built again, from nothing new, what was there."""
    from pipeline_agent.dbt import cleaned as CL
    from pipeline_agent.dbt import project as P
    from pipeline_agent.detection.manifest import read_contract
    r, looks, real = loaded, [], CL.state
    P.assemble(tmp_path / "proj", {"trips": read_contract(r.contracts / "trips.yaml")}, {"trips": r.pipes / "trips"})

    def state(store):
        looks.append(1)
        return {} if len(looks) == 1 else real(store)
    monkeypatch.setattr(CL, "state", state)
    build, kept, _why = CL.plan(r.layer("raw"), r.layer("cleaned"), ["rides"], tmp_path / "proj", "late~other", lambda *_: None)
    assert (build, kept) == ({}, ["rides"]) and CL.claims(r.layer("cleaned")) == {}


def test_a_delivery_without_a_row_reaches_the_warehouse_as_a_table_a_query_finds(tmp_path):
    """A load job needs a row, and a table removed and made again through the API is not found by the next query."""
    from types import SimpleNamespace as N

    from pipeline_agent.dbt.areas import WarehouseArea
    area, said = object.__new__(WarehouseArea), []
    area.eng, area.rows_read = N(scratch=tmp_path), 0
    area.run = lambda *s: said.extend(s)

    def period_file(_table, _periods, path):
        path.write_text("")
        return {"columns": ["a"], "rows": 0}
    src = N(name="x", period_file=period_file, info=lambda _t: {"columns": [["a", "INT64"], ["b c", "STRING"]]}, kind_of_type=lambda t: t)
    to = N(project="p", dataset="d", prefix="build__", api=N(load=lambda *a, **k: pytest.fail("a load job of no rows")))
    assert area._send(src, "f", ["2031-01-01"], to, "raw__f") == 0
    assert said == ["create or replace table `p.d.build__raw__f` (`a` INT64, `b c` STRING)"]


def test_a_table_named_like_the_source_it_is_made_from(tmp_path):
    """A source and a table may have one name: what the build calls the one is never the other."""
    r = Rig(tmp_path, days=5)
    r.edit(lambda raw: raw["destination"].update(table="rides"))
    for f in (r.pipes / "trips").rglob("*.sql"):
        f.write_text(f.read_text().replace("ref('trips')", "ref('rides')").replace('ref("trips")', 'ref("rides")'))
        if f.stem == "trips":
            f.rename(f.with_name("rides.sql"))
    res = r.run()
    assert res["ok"], res["errors"]
    r.arrive(D(5))
    res = r.run()
    assert res["ok"], res["errors"]
    w = work(r)
    assert w["how"] in (ON.RL.APPEND, ON.RL.KEYS) and w["same"] == 1
    assert r.run(r.ref)["ok"]
    assert r.table("ready", "rides", ("ingested_at",))[1] == sorted(
        (tuple(v for c, v in zip(cols, row) if c != "ingested_at") for cols, rows in [open_storage(r.ref.warehouse).fetch("trips")]
         for row in rows), key=repr)


def test_every_name_of_a_build_in_a_warehouse_is_of_one_thing(tmp_path):
    from types import SimpleNamespace as N

    from pipeline_agent.contracts import kinds as K
    from pipeline_agent.dbt.areas import WarehouseArea
    area = object.__new__(WarehouseArea)
    area.table, area.sources = "same", {"same": {}, "other": {}}
    area.eng = N(builds={K.READY: N(project="p", dataset="r", prefix="b__"), K.CLEANED: N(project="p", dataset="c", prefix="b__")})
    names = [area.name(k, s) for k in ("raw", "cleaned", "base", "part", "moved", "seen") for s in area.sources]
    names += [area.name(k, "same") for k in ("ready", "will")]
    assert len(set(names)) == len(names)
    for tests, kind in ((False, "seen"), (True, "part")):                # where dbt is sent is where it was put
        at = area.places(tests)["cleaned_same"]
        assert area.name(kind, "same") == f"`p.{at['schema']}.{at['prefix']}same`"
    at = area.places(True)["same"]
    assert area.name("will", "same") == f"`p.{at['schema']}.{at['prefix']}same`"


def test_the_engine_s_own_copy_is_not_built_on_after_a_load_that_did_not_make_it(tmp_path):
    """The storage's cheap identity of a local table is its number of rows. A load that goes the long way and leaves as
    many rows with other values must not leave an older copy that counts as the live table: the next load compared
    itself with that copy, saw no difference and left the live table wrong."""
    from pipeline_agent.dbt import additions as AD
    r = Rig(tmp_path, days=5)
    [model] = (r.pipes / "trips" / "models").glob("trips.sql")
    text = model.read_text()
    assert r.run()["ok"]
    right = r.table("ready", "trips", without=("ingested_at",))
    real = ON.allowed
    ON.allowed = AD.ON.allowed = lambda *a: "the long way"
    try:
        assert "r.minutes," in text
        model.write_text(text.replace("r.minutes,", "r.minutes + 1 as minutes,"))
        assert r.run()["ok"]
    finally:
        ON.allowed = AD.ON.allowed = real
    other = r.table("ready", "trips", without=("ingested_at",))
    assert len(other[1]) == len(right[1]) and other != right
    model.write_text(text)
    assert r.run()["ok"]
    assert r.table("ready", "trips", without=("ingested_at",)) == right and same_as_a_full_rebuild(r)


def test_a_second_rule_that_sets_rows_aside_is_a_change_and_the_table_is_built_again(tmp_path):
    """The first such rule of a source was seen as a change, a second or another one was not: the load after its
    approval said "nothing to build" and the rows stayed in the table."""
    from pipeline_agent.runtime.quarantine import mark
    r = Rig(tmp_path, days=3)
    assert r.run()["ok"]
    cols, rows = r.layer("raw").fetch("rides")
    at = {c: i for i, c in enumerate(cols)}
    first = min(rows, key=lambda x: (x[at["_source_file"]], int(x[at["_row"]])))[at["_source_file"]]
    mine = sorted((x for x in rows if x[at["_source_file"]] == first), key=lambda x: int(x[at["_row"]]))
    ref = [c for c in cols if "ref" in c][0]
    n = len(r.table("ready", "trips")[1])

    def rule(i):
        rec = {c: mine[i][at[c]] for c in cols if not c.startswith("_")}
        return {"id": f"left_out_{i + 1}", "source": "rides", "rule": "named", "file": first, "rows": [i + 1], "same": [mark(rec)],
                "max_fraction": 0.5}
    for k in (0, 1):
        r.edit(lambda raw: raw.update(quarantine=[*(raw.get("quarantine") or []), rule(k)]))
        assert r.run()["ok"]
        got_cols, got = r.table("ready", "trips")
        assert len(got) == n - k - 1, "the rule was not carried out"
        assert mine[k][at[ref]] not in {x[got_cols.index("ride_ref")] for x in got}
