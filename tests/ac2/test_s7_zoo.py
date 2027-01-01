"""Brief AC2, stage 7: replays that run by themselves (tools/zoo.py): the plan, the copy, what counts as equal, and how a replay ends."""
import datetime as dt
import importlib.util
import sqlite3
from pathlib import Path

import pytest

spec = importlib.util.spec_from_file_location("zoo", Path(__file__).resolve().parents[2] / "tools" / "zoo.py")
Z = importlib.util.module_from_spec(spec)
spec.loader.exec_module(Z)

PLAN = """# Replay of kites
- files arrive at: 01:30
- clock is set to: 02:00

| day | files |
|---|---|
| 2031-05-02 | flights/b.csv, winds_2.csv |
| 2031-05-01 | flights/a.csv |

| table | what | asked as | figure |
|---|---|---|---|
| kites | rows | `count(*)` | 3 |
| kites | metres of string | `sum(metres)` | 12.3457 |
"""


def test_a_plan_says_what_comes_when_and_what_the_tables_hold_at_the_end():
    p = Z.read_plan(PLAN)
    assert p["files_at"] == dt.time(1, 30) and p["clock"] == dt.time(2, 0)
    assert p["days"] == [(dt.date(2031, 5, 1), ["flights/a.csv"]), (dt.date(2031, 5, 2), ["flights/b.csv", "winds_2.csv"])]
    assert p["figures"] == [("kites", "rows", "count(*)", 3.0), ("kites", "metres of string", "sum(metres)", 12.3457)]
    with pytest.raises(ValueError):
        Z.read_plan("| day | files |\n")                          # nothing to compare is not "equal"


def snapshot(tmp_path):
    s = tmp_path / "zoo/kites/snapshot"
    (s / "workspace/contracts/shared").mkdir(parents=True), (s / "workspace/warehouse").mkdir(), (s / "workspace/state").mkdir(), (s / "data").mkdir()
    (s / "about.txt").write_text("ws=w_kites\ncommit=abc\n")
    (s / "workspace/workspace.yaml").write_text("name: w_kites\ndata_root: /old/data/w_kites\ntimezone: Asia/Tokyo\nwarehouse: warehouse/warehouse.db\n")
    (s / "workspace/contracts/shared/sources.yaml").write_text("sources:\n- id: flights\n  path_pattern: ${DATA_ROOT}/flights/{name}.csv\n")
    (s / "workspace/contracts/kites.yaml").write_text("note: /old/data/w_kites/x and w_kites2\nsources:\n- shared: flights\n")
    (s / "data/first.csv").write_text("a\n1\n")
    c = sqlite3.connect(s / "workspace/warehouse/warehouse.db")
    c.executescript("create table kites(metres real); insert into kites values (1),(1.3457),(10); create table _pa_load_files(pipeline_id, file);"
                    "insert into _pa_load_files values ('kites','flights/a.csv')")
    c.commit()
    c = sqlite3.connect(s / "workspace/state/incidents.db")
    c.executescript("create table incidents(incident_id, occurrence, check_id, pipeline_id, source_id, period, status, needs_human, reason, severity, backlog);"
                    "insert into incidents values ('i1',1,'volume.row_count','kites','flights','a','escalated',0,'few rows','error',0),"
                    "('i2',1,'nulls.rate','kites','flights','a','open',0,'many empty','error',0),"
                    "('i3',1,'schema.new_column','kites','flights','a','open',1,'a new column','warning',0),"
                    "('i4',1,'volume.row_count','kites','flights','z','escalated',1,'old','error',1),"
                    "('i5',1,'volume.row_count','kites','flights','z','resolved',1,'over','error',0);")
    c.commit()
    return s


def test_the_copy_gets_its_own_name_and_data_and_the_snapshot_is_not_touched(tmp_path):
    s = snapshot(tmp_path)
    before = {f: f.read_bytes() for f in s.rglob("*") if f.is_file()}
    name = Z.free_name("kites", tmp_path / "ws", tmp_path / "data")
    ws = Z.restore(s, name, tmp_path / "ws", tmp_path / "data")
    conf = (ws / "workspace.yaml").read_text()
    assert name == "zoo_kites" and "name: zoo_kites" in conf and f"data_root: {tmp_path}/data/zoo_kites" in conf
    assert (ws / "contracts/kites.yaml").read_text().startswith(f"note: {tmp_path}/data/zoo_kites/x and w_kites2")     # another name that begins alike stays
    assert {f: f.read_bytes() for f in s.rglob("*") if f.is_file()} == before
    assert Z.free_name("kites", tmp_path / "ws", tmp_path / "data") == "zoo_kites_2"                                  # a replay never writes over an older one
    with pytest.raises(FileExistsError):
        Z.restore(s, name, tmp_path / "ws", tmp_path / "data")


def test_what_waits_for_a_person_is_what_the_system_cannot_go_on_from_and_what_stood_before_is_not_news(tmp_path):
    ws = Z.restore(snapshot(tmp_path), "zoo_kites", tmp_path / "ws", tmp_path / "data")
    r = Z.Replay(ws, Z.read_plan(PLAN), tmp_path, 1)
    assert {a["incident_id"] for a in r.asks()} == {"i1", "i3"}
    r.standing = {("i1", 1)}
    assert {a["incident_id"] for a in r.asks()} == {"i3"}
    assert r.not_in(["flights/a.csv", "flights/b.csv", "winds_2.csv"]) == {"kites": ["flights/b.csv"]}                 # a file of no source is nobody's


def test_figures_are_read_and_compared_and_a_lost_column_is_no_equal(tmp_path):
    ws = Z.restore(snapshot(tmp_path), "zoo_kites", tmp_path / "ws", tmp_path / "data")
    db, p = ws / "warehouse/warehouse.db", Z.read_plan(PLAN)
    assert Z.compare(Z.figures_now(db, p), p) == []
    p["figures"][1] = ("kites", "metres of string", "sum(metres)", 12.3557)
    assert [x[1] for x in Z.compare(Z.figures_now(db, p), p)] == ["metres of string"]
    p["figures"] += [("gone", "rows", "count(*)", 0.0)]
    assert [x[0] for x in Z.compare(Z.figures_now(db, p), p)] == ["kites", "gone"]


@pytest.mark.parametrize("left,asks,moved,other,stuck,ends", [
    (0, [], [], [], "", "equal"), (0, [], [], [1], "", "differs"), (0, [], [1], [], "", "differs"),
    (3, [1], [], [], "", "waits"), (0, [1], [], [], "", "waits"), (3, [], [], [], "", "stuck"), (0, [], [], [], "load of kites", "stuck")])
def test_how_a_replay_ends(left, asks, moved, other, stuck, ends):
    assert Z.verdict(left, asks, moved, other, stuck) == ends


def test_it_names_the_finding_and_how_far_it_came():
    r = {"ends": "waits", "delivered": 1, "days": 4, "seconds": 130, "figures": 2, "differ": [], "moved": [], "stuck": "",
         "asks": [{"check_id": "schema.new_column:a", "pipeline_id": "kites", "period": "2031", "status": "open", "reason": "a new column"}] * 2}
    said = Z.in_words("kites", r)
    assert "WAITS for a person (1 of 4 deliveries, 2 min 10 s)" in said and "schema.new_column at kites, 2031 (open, 2 of them): a new column" in said


def test_a_snapshot_whose_tables_are_in_a_warehouse_is_kept_and_not_replayed(tmp_path):
    s = snapshot(tmp_path)
    (s.parent / "plan.md").write_text(PLAN)
    with open(s / "workspace/workspace.yaml", "a") as f:
        f.write("storage:\n  backend: bigquery\n")
    with pytest.raises(ValueError, match="warehouse"):
        Z.replay("kites", tmp_path / "zoo", tmp_path / "ws", tmp_path / "data", 1)
    assert not (tmp_path / "ws").exists()


def test_it_never_answers_and_never_approves():
    text = Path(Z.__file__).read_text().split('"""', 2)[2]
    assert not any(w in text for w in ("approve", "/feed/", "POST", "urlopen", "heal\""))
    assert set(__import__("re").findall(r'self\.pa\("(\w+)"', text)) == {"up", "down", "clock"}


def test_an_older_open_question_does_not_make_a_file_that_has_just_come_look_answered(tmp_path):
    """Seen in the first replays: with a question open, a quiet quarter of a minute before the load began was taken for its end."""
    ws = Z.restore(snapshot(tmp_path), "zoo_kites", tmp_path / "ws", tmp_path / "data")
    c = sqlite3.connect(ws / "warehouse/warehouse.db")
    c.execute("create table _pa_runs(pipeline_id, status, origin, started_at)")
    c.commit()
    r = Z.Replay(ws, Z.read_plan(PLAN), tmp_path, 1)
    since = dt.datetime(2031, 5, 2, 3, tzinfo=dt.timezone.utc)
    r.asked = {("i1", 1), ("i3", 1)}                                            # both stood open when the file was laid down
    assert r.asks() and r.unanswered(since, ["flights/b.csv"]) == ["kites without flights/b.csv"]
    assert r.unanswered(since, ["flights/a.csv"]) == []                          # this one is in
    c.execute("insert into _pa_runs values ('kites','running','airflow','2031-05-02T03:00:09+00:00')")
    c.commit()
    assert r.unanswered(since, ["flights/b.csv"])                                # a load that runs has not said anything yet
    c.execute("update _pa_runs set status='failed'")
    c.commit()
    assert r.unanswered(since, ["flights/b.csv"]) == []                          # its load ended without it: a person is needed
    c.execute("delete from _pa_runs")
    c.commit()
    r.asked = {("i1", 1)}
    assert r.unanswered(since, ["flights/b.csv"]) == []                          # a new question came with it
