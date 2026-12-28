"""Brief X9, C5: a sentence on a page or in a mail comes from the state it speaks of, and cannot be shown against it."""
from __future__ import annotations

import datetime as dt
import json
import os
import types

import pytest

from pipeline_agent import plain as P
from pipeline_agent.dashboard import health_data as HD
from pipeline_agent.runtime import settle as SE
from tests.alerts.test_airflow_run_incident import SOURCES, _dag, _findings
from tests.alerts.test_alerts import _emls, mk  # noqa: F401  (a fixture)
from tests.dashboard.test_ui import get, system  # noqa: F401  (a fixture)
from tests.dashboard.test_x6_sentences import _inc, _world

FAILED = "run_health.airflow_run_failed"
NOW = dt.datetime.now(dt.timezone.utc).replace(microsecond=0)
TEXT = "The load of parts failed while loading the table: ReadTimeout. Nothing was loaded."


def _failed(**obs):
    return _inc(FAILED, {"text": TEXT, "run_id": "r1", **obs}, status="open", needs_human=0, backlog=0)


def _poll(toy, tmp_path, dag, **obs):
    found = _findings(tmp_path, dag)
    for f in found:
        f["observed"].update(obs)
    return toy.life.apply_run_health("toy", found, sources=SOURCES)


def test_nobody_is_called_while_the_system_tries_a_failed_load_again_and_a_person_is_when_that_fails(toy, tmp_path, mk):  # noqa: F811
    a, soon = mk(), (NOW + dt.timedelta(minutes=5)).isoformat()
    _poll(toy, tmp_path, _dag(run_id="r1"), settling=True, next_try=soon, same_answer=False)
    [inc] = toy.store.incidents(f"check_id='{FAILED}'")
    assert inc["status"] == "open" and not inc["needs_human"] and a.deliver_pending() == 0
    _poll(toy, tmp_path, _dag(run_id="r2"), settling=True, next_try=soon, same_answer=False)
    assert a.deliver_pending() == 0
    _poll(toy, tmp_path, _dag(run_id="r3"), settling=False, next_try=None, same_answer=False)
    [inc] = toy.store.incidents(f"check_id='{FAILED}'")
    assert inc["needs_human"] and a.deliver_pending() == 1


def test_a_person_is_called_when_the_promised_try_never_started(toy, tmp_path, mk):  # noqa: F811
    a, soon = mk(), NOW.isoformat()
    _poll(toy, tmp_path, _dag(run_id="r1"), settling=True, next_try=soon, same_answer=False)
    assert a.deliver_pending() == 0
    _poll(toy, tmp_path, _dag(run_id="r1"), settling=False, next_try=soon, same_answer=False)
    assert a.deliver_pending() == 1


def test_only_a_try_that_comes_soon_is_waited_for():
    ended = lambda m: {"finished_at": (NOW - dt.timedelta(minutes=m)).isoformat(), "status": "failed"}      # noqa: E731
    at = lambda m: (NOW + dt.timedelta(minutes=m)).isoformat()                                               # noqa: E731
    assert SE.within(ended(1), at(4), 60)
    assert not SE.within(ended(1), at(300), 60)                       # far away
    assert not SE.within(ended(200), at(-150), 60)                    # its time went by and nothing started
    assert not SE.within(ended(1), None, 60)


@pytest.mark.parametrize("obs,says,never", [
    ({"next_try": "2026-05-01T10:05:00", "same_answer": False}, "tries it again by itself, at 10:05", "used up"),
    ({"next_try": None, "same_answer": True}, "stop it the same way", "tries it again"),
    ({"next_try": None, "same_answer": False}, "used up", "The next load tries again")])
def test_every_page_says_the_same_about_the_next_try(obs, says, never):
    inc = _failed(**obs)
    for text in (P.load_failure(inc, "Parts")["means"], P.not_settled(inc)):
        assert says in text and never not in text
        assert "The next load tries again" not in text


def test_a_past_run_promises_nothing_about_the_next_one():
    assert "next load" not in P.run_failed("ReadTimeout") and P.run_failed("ReadTimeout")
    assert "next load" not in P.run_failed("something never seen before")


def test_a_load_being_tried_again_is_told_as_that_and_not_as_waiting_for_a_person():
    w = _world([])
    inc = _failed(settling=True, next_try="2026-05-01T10:05:00", same_answer=False)
    w.open, w.needs = [inc], []
    w.working = w._working()
    [x] = w.working
    assert "tried again" in x["title"] and "10:05" in x["text"] and "Nothing is needed from you" in x["text"]


def test_an_open_finding_without_a_job_is_not_said_to_be_worked_on(toy):
    w = _world([])
    w.paths = types.SimpleNamespace(incidents=toy.store.path)
    a, b = _inc("nulls.rate:a", status="open", needs_human=0, backlog=0), _inc("nulls.rate:b", status="open", needs_human=0, backlog=0)
    b["incident_id"] = "inc_other"
    toy.store.enqueue("heal", {"incident_ids": ["inc_other"]}, dedupe_key="k")
    w.open, w.needs = [a, b], []
    assert [x["incident"]["incident_id"] for x in w._working()] == ["inc_other"]


def test_a_failed_load_is_not_blamed_on_a_finding_that_stops_no_load():
    w = _world([])
    load = _failed()
    load["observed_json"] = json.dumps({"text": "The load of parts failed while building the table: KeyError: 'colour'. Nothing was loaded."})
    other = _inc("hygiene.whitespace:colour", status="open", needs_human=0, backlog=0)
    other["incident_id"], other["source_id"] = "inc_space", load.get("source_id")
    w.open = w.incidents = [load, other]
    assert (w.related_finding(load) or {}).get("incident_id") != "inc_space"


def _data(tmp_path, toy):
    f = tmp_path / "in" / "a.csv"
    f.parent.mkdir(exist_ok=True)
    f.write_text("x\n1\n")
    return f, types.SimpleNamespace(incidents=toy.store.path)


def test_a_file_that_came_after_the_last_check_is_known_as_not_checked(tmp_path, toy, monkeypatch):
    f, paths = _data(tmp_path, toy)
    model = types.SimpleNamespace(specs={"s": None})
    now = lambda *_: [("a.csv", None, f.stat().st_size, dt.datetime.fromtimestamp(int(f.stat().st_mtime)))]  # noqa: E731
    monkeypatch.setattr(HD, "source_files", now)
    put = lambda rel, size, ns: toy.store.save_files({rel: (size, ns, "h")}) if hasattr(toy.store, "save_files") else _put(  # noqa: E731
        toy, rel, size, ns)
    assert HD.not_checked_yet(paths, model) == {}                     # nothing was ever checked: nothing is claimed
    put("other.csv", 1, 1)
    assert HD.not_checked_yet(paths, model) == {"s": ["a.csv"]}
    put("a.csv", f.stat().st_size, f.stat().st_mtime_ns)
    assert HD.not_checked_yet(paths, model) == {}


@pytest.mark.parametrize("where", ["", "in", "in/2026"])
def test_a_page_looked_at_twice_sees_the_file_that_arrived_in_between(tmp_path, monkeypatch, where):
    """Two looks a moment apart share one gathering; not when a file came between them."""
    from pipeline_agent.dashboard.ui import model as M
    data = tmp_path / "data"
    (data / where).mkdir(parents=True)
    paths = types.SimpleNamespace(manifests=tmp_path / "m", incidents=tmp_path / "state" / "incidents.db", data_root=data, root=None,
                                  warehouse="", pipelines_dir=None, learned=None, proposals=None, history=None, eval_summary=None, thresholds=None)
    monkeypatch.setattr(M, "World", lambda p, now: types.SimpleNamespace(files=sorted(f.name for f in data.rglob("*.csv"))))
    first = M.world(paths)
    assert M.world(paths) is first                                    # nothing came: the same gathering
    os.utime(data / where, ns=(1, 1))                                 # (a clock coarser than this test)
    first = M.world(paths)
    (data / where / "a.csv").write_text("x\n1\n")
    assert first.files == [] and M.world(paths).files == ["a.csv"]


def _put(toy, rel, size, ns):
    import sqlite3
    with sqlite3.connect(toy.store.path) as con:
        con.execute("INSERT OR REPLACE INTO files VALUES (?,?,?,?,?)", (rel, size, ns, "h", "2026-01-01T00:00:00"))



def test_the_figures_of_a_check_stand_under_the_name_of_the_table_they_are_of(system):  # noqa: F811
    """A finding belongs to the first table of its source; the figures shown were those of another one."""
    from pathlib import Path
    from pipeline_agent.dashboard.data import Paths
    s = system
    iid = s.store.insert_incident(pipeline_id="trips", source_id="trips_raw", check_id="schema.new_column:tier",
                                  severity="warn", period="2026-05-04", observed={"column": "tier"}, files=[])
    d = Path(Paths.from_workspace(s.ws).proposals).parent / "_triage"
    d.mkdir(parents=True, exist_ok=True)
    same = {"rows_a": 5, "rows_b": 5, "equal": True}
    (d / f"{iid}.json").write_text(json.dumps({
        "outcome": "no_change", "incident_id": iid, "pipeline_id": "other", "at": "2026-05-04T08:01:00", "why": "x",
        "comparison": {"table": "other_table", **same}, "whole_table": {"ok": True, **same}, "same_for": ["trips", "other"],
        "in_use": {"live_rows": 4321, "test_rows": 4321, "identical": True}}))
    page = get(s, f"/evidence/{iid}")[1]
    assert "Other table has 4,321 rows" in page and "Trips has 4,321 rows" not in page
    assert "each was compared and is the same" in page


def test_a_fix_for_the_second_table_of_a_file_is_said_to_be_for_that_table():
    from pipeline_agent.dashboard.ui import change as C
    names = {"a": "A table", "b": "B table"}
    files = ["contracts/b.yaml", "contracts/shared/sources.yaml", "pipelines/b/models/b.sql"]
    table = C.changed_tables(files, "A table", names.get)
    assert C.purpose(_inc("schema.new_column:tier"), False, False, table).startswith("B table loads the new column")
    assert C.changed_tables(["contracts/shared/sources.yaml"], "A table", names.get) == "A table"
    red = {"checks": [{"id": "b/columns", "before": '{"columns": ["x"]}', "after": '{"columns": ["x", "tier"]}'},
                      {"id": "rows", "before": '{"min": 1}', "after": '{"min": 2}'}]}
    (n1, l1, _), (n2, l2, _) = C.rewritten(red, "A table", lambda s: s, {}, names.get)
    assert (n1, n2) == ("b/columns", "rows")                       # what the form confirms is not renamed
    assert "of B table" in l1 and "of A table" in l2


def test_what_a_load_usually_takes_is_known_from_the_runs_as_the_runtime_records_them(tmp_path):
    from pipeline_agent.runtime import metadata as RM
    db = tmp_path / "w.db"
    for i, sec in enumerate((10, 30, 20)):
        RM.start_run(db, "parts", f"r{i}", contract_version=1, origin="airflow", table="parts")
        RM.update_run(db, "parts", f"r{i}", status="succeeded", started_at=f"2026-05-04T0{i}:00:00+00:00",
                      finished_at=f"2026-05-04T0{i}:00:{sec}+00:00")
    assert sorted(RM.run_times(db, "parts")) == [10, 20, 30]
