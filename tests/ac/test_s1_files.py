"""Brief AC, stage 1: every file of the data folder is in one state with a reason, and one that is in none is told."""
from __future__ import annotations

import datetime as dt
import json

import pytest

from pipeline_agent.detection import watch
from tests.dashboard.test_ui import get, post, system, visible     # noqa: F401  (fixture)
from tests.detection.test_x8_limits import Src, life               # noqa: F401  (fixture)
from tests.lifecycle.test_bikeshare_outcomes import _decide


class One:
    def __init__(self, spec):
        self.sources, self.references = [spec], []


def look(s, day, ledger=None, **kw):
    out = watch.run_pass([One(s.spec)], s.ctx(), ledger, dt.datetime.combine(day, dt.time(23)), **kw)
    assert not out["errors"]
    return out


def found(out, check="files.unplaced"):
    return [f for u in out["units"] for f in u["findings"] if f["check_id"] == check]


def test_a_weekly_file_dated_on_another_weekday_is_told_in_the_pass_that_sees_it(tmp_path):
    s = Src(tmp_path)
    for i in range(3):
        s.put(i, 5)
    assert found(look(s, s.day(2))) == []
    other = s.day(2) + dt.timedelta(days=4)                       # a Friday; the source delivers on Mondays
    (tmp_path / "in" / f"s_{other}.csv").write_text("no,amount,note\nz,1,x\n")
    [f] = found(look(s, other))
    assert f["files"] == [f"in/s_{other}.csv"] and f["observed"]["files"] == 1
    said = f["observed"]["per_file"][f"in/s_{other}.csv"]["text"]
    assert "Friday" in said and "Mondays" in said


@pytest.mark.parametrize("name, why", [("in/s_2027-13-41.csv", "is no date"), ("in/s_final_v2.csv", "is not named like"),
                                       ("notes.xls", "limit of the system"), ("deep/er/x_1.csv", "is not named like")])
def test_every_other_file_that_no_source_reads_is_told_with_the_fact(tmp_path, name, why):
    s = Src(tmp_path)
    s.put(0, 5)
    (tmp_path / name).parent.mkdir(parents=True, exist_ok=True)
    (tmp_path / name).write_text("a\n1\n")
    [f] = found(look(s, s.day(0)))
    assert f["files"] == [name] and why in f["observed"]["per_file"][name]["text"]


def test_what_is_accounted_for_raises_nothing(tmp_path):
    home, tmp_path = tmp_path / "ws", tmp_path / "data"
    tmp_path.mkdir()
    from pipeline_agent import ledger as LG
    s = Src(tmp_path)
    s.raw["ready"] = {"signal": "marker", "marker": "{file}.ok"}
    from pipeline_agent.detection.manifest import compile_source
    s.spec = compile_source(s.raw)
    s.put(0, 5)
    (tmp_path / "in" / f"s_{s.day(0)}.csv.ok").write_text("")                    # its readiness rule reads it
    (tmp_path / ".DS_Store").write_text("x")                                     # the operating system's own
    (tmp_path / "secret_answers.csv").write_text("a\n")                          # restricted: not even named
    (tmp_path / "coming_1.csv").write_text("a\n1\n")                             # setup is connecting its source
    (tmp_path / "said.csv").write_text("a\n1\n")
    LG.set_aside(home, ["said.csv"], "Noor", "a note of mine")
    out = look(s, s.day(0), restricted=("secret_*",), root=home, coming=["${DATA_ROOT}/coming_1.csv"])
    assert found(out) == []
    assert out["books"]["kinds"] == {"placed": 1, "companion": 1, "hidden": 1, "waiting": 1, "set aside": 1}
    assert "secret" not in json.dumps(out)


def test_a_file_that_is_still_being_written_is_not_called_lost(tmp_path):
    from pipeline_agent.readiness import Gate
    s = Src(tmp_path)
    s.put(0, 5)
    (tmp_path / "half.csv").write_text("a\n")
    wall = (tmp_path / "half.csv").stat().st_mtime
    assert found(look(s, s.day(0), gate=Gate(tmp_path, settle_default=10, wall_now=wall + 3))) == []
    assert len(found(look(s, s.day(0), gate=Gate(tmp_path, settle_default=10, wall_now=wall + 30)))) == 1


def test_setting_aside_names_like_these_covers_the_later_ones_and_can_be_taken_back(tmp_path):
    from pipeline_agent import ledger as LG
    root, tmp_path = tmp_path / "ws", tmp_path / "data"
    tmp_path.mkdir()
    s = Src(tmp_path)
    s.put(0, 5)
    for n in ("log_1.csv", "log_2.csv", "other.csv"):
        (tmp_path / n).write_text("a\n")
    LG.set_aside(root, ["log_1.csv"], "Noor", "", like=True)
    assert found(look(s, s.day(0), root=root))[0]["files"] == ["other.csv"]
    [key] = LG.aside(root)
    LG.take_back(root, key, "Noor")
    assert len(found(look(s, s.day(0), root=root))[0]["files"]) == 3


def test_a_file_without_a_place_is_never_history_to_catch_up_with(tmp_path, life):
    from pipeline_agent.detection.manifest import compile_source
    s = Src(tmp_path)
    s.spec = compile_source({**s.raw, "id": "counts"})            # a source of the little workspace
    s.put(0, 5)
    (tmp_path / "lost.note").write_text("a\n")
    out = look(s, s.day(0))
    lc = life[0]
    lc.apply_pass(out)
    [inc] = lc.store.incidents("check_id=?", ("files.unplaced",))
    assert not inc["backlog"] and (inc["needs_human"] or inc["status"] == "heal_queued")     # told, or looked into, at once


# ------------------------------------------------------------------ in the running system, on its pages
def drop(s, name, text="a,b\n1,2\n"):
    p = s.ws.data_root / name
    p.parent.mkdir(parents=True, exist_ok=True)
    p.write_text(text)


def test_home_is_never_healthy_while_a_file_belongs_nowhere_and_a_page_leads_out(system):
    s = system
    drop(s, "trips_extra_copy.csv")
    home = visible(get(s, "/")[1])                                # before any check has looked: said already
    assert "Your data is healthy" not in home and "All" not in home.split("up to date")[0][-12:]
    assert "trips_extra_copy.csv" in home
    s.agent = lambda settings, case: _decide(case, "ESCALATE", "a copy of an earlier file, under a name of its own")
    s.detect()
    s.work()                                                      # the agent looks first whether the source changed (stage 5)
    home = get(s, "/")[1]
    assert "Your data is healthy" not in visible(home) and "I cannot place" in visible(home)
    assert 'value="set_files_aside"' in home and "/setup?add=1" in home
    [inc] = s.store.incidents("check_id=?", ("files.unplaced",))
    page = visible(get(s, f"/data/in/{inc['source_id']}")[1])
    assert "1 file unplaced" in page and "trips_extra_copy.csv" in page
    code, _, told, bad, _ = post(s, "/incident-action", incident_id=inc["incident_id"], action="set_files_aside", note="a copy of mine")
    assert not bad and "set aside" in told
    s.detect()
    assert s.store.incident(inc["incident_id"])["status"] == "resolved"
    assert "I cannot place" not in visible(get(s, "/")[1])
    page = get(s, f"/data/in/{inc['source_id']}")[1]
    assert "1 file set aside" in visible(page) and "a copy of mine" in visible(page) and "/files/take-back" in page
    post(s, "/files/take-back", key="file:trips_extra_copy.csv")
    s.detect()
    assert s.store.incident(inc["incident_id"])["status"] != "resolved"


def test_the_page_of_a_source_puts_every_file_in_one_state(system):
    from pipeline_agent.dashboard import health_data as HD
    from pipeline_agent.dashboard.data import Paths
    s = system
    paths = Paths.from_workspace(s.ws)
    HD.clear_cache()
    model = HD.load_model(paths)
    got = {sid: HD.books(paths, model, sid) for sid in model.specs}
    names = [x["rel"] for xs in got.values() for x in xs]
    on_disk = [p.relative_to(s.ws.data_root).as_posix() for p in s.ws.data_root.rglob("*") if p.is_file()]
    assert sorted(set(names)) == sorted(on_disk)
    assert all(x["state"] == "loaded" or x["why"] for xs in got.values() for x in xs)


def test_the_watcher_starts_a_check_for_a_file_of_no_source(system):
    from pipeline_agent.readiness import Watcher
    s, now = system, [1_900_000_000.0]
    w = Watcher(s.ws, quiet_s=0, now=lambda: now[0])
    w.poll()
    drop(s, "nobody_knows.csv")
    batch = []
    for _ in range(6):
        now[0] += 30
        batch += w.poll()
    assert batch == ["nobody_knows.csv"]
