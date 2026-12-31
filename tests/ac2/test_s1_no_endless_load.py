"""Brief AC2, stage 1: no load repeats without end, and a build that needs the disk can use it."""
from __future__ import annotations

import pytest

from pipeline_agent.dbt import areas as A
from pipeline_agent.dbt import cleaned as CL
from pipeline_agent.dbt import engine as E
from pipeline_agent.dbt.additions import Additions
from pipeline_agent.runtime.storage import open_storage
from tests.dbt import three_tables as T
from tests.dbt.test_dbt_affordable import DAYS, DbtRig


def test_two_tables_of_one_source_both_load_a_delivery_that_brings_other_columns(tmp_path):
    """The first table's load makes the shared cleaned table again with the new column; the second one's own copy
    still has the columns of before."""
    T.build(tmp_path)
    pids = ("lines", "counts")
    for n in range(2):
        T.deliver(tmp_path / "data", n)
        for pid in pids:
            code, said = T.together(tmp_path, f"arrival__{n}", pids=(pid,))[pid]
            assert code == 0, said[-1500:]
    p = T.deliver(tmp_path / "data", 2)
    head, *rows = p.read_text().splitlines()
    p.write_text("\n".join([head + ",till", *[r + ",4" for r in rows]]) + "\n")
    for pid in pids:
        code, said = T.together(tmp_path, "arrival__2", pids=(pid,), timeout=300)[pid]
        assert code == 0, said[-1500:]
        assert said.count("taken as a whole, once") <= 1
    T.deliver(tmp_path / "data", 3)                                     # and the one after it, without the column
    for pid in pids:
        code, said = T.together(tmp_path, "arrival__3", pids=(pid,), timeout=300)[pid]
        assert code == 0, said[-1500:]
    s = T.state(tmp_path)
    assert len(s["lines"]) == 4 * T.ROWS and [r[1] for r in s["counts"]] == [T.ROWS] * 4


def test_a_load_starts_itself_over_once_and_then_goes_the_long_way(monkeypatch):
    """Whatever keeps the new rows from standing beside the kept ones, the load ends."""
    starts = []

    class Area:
        rows_read, eng = 0, None

        def start(self):
            starts.append(1)
            assert len(starts) < 5, "it starts over without end"

        def profile(self, project):
            pass

        def cleaned_ready(self):
            return "something does not fit"

    class Load(Additions):
        id = "table"

        def _project(self, *a):
            return "p", {}

        def _engine(self, *a):
            return type("Eng", (), {"name": "e", "extra": {}})()

        def _area(self, *a):
            return Area()

        def _leave_out(self, *a):
            pass
    work = {"table": "table", "why": "", "sources": {"one": {"build": "", "base": "kept", "fresh": ["d1"], "moved": ["d1"]}}}
    with pytest.raises(A.Misfit, match="something does not fit"):
        Load()._build_new(None, {}, "r", work, lambda *_: None)
    assert len(starts) == 2 and work["sources"]["one"]["base"] == "layer"


def test_a_load_stops_waiting_for_a_cleaned_table_and_says_whose(tmp_path, monkeypatch):
    """Another load that holds a cleaned table again and again is waited for twice, not for ever."""
    raw, st = open_storage(tmp_path / "wh.raw.db"), open_storage(tmp_path / "wh.cleaned.db")
    monkeypatch.setattr(CL, "built_from", lambda _raw, sid, _p: "key")
    real, asked = CL.claim, []

    def claim(store, table, key, run_id):                              # the other load is quicker every time
        asked.append(1)
        assert len(asked) < 200, "it waits without end"
        return real(store, table, key, CL.owner("other", "arrival__7"))
    monkeypatch.setattr(CL, "claim", claim)
    said = []
    with pytest.raises(RuntimeError, match=r"sales is being built by the load of other \(run arrival__7\)"):
        CL.plan(raw, st, ["sales"], tmp_path, "me", said.append, wait_s=0.05, poll_s=0.01)
    assert "at most" in said[0]


def test_a_build_that_uses_the_disk_goes_on_using_it(tmp_path, monkeypatch):
    """The engine is told where its disk is once: told again after it has begun to use it, it refuses. A model that
    sorts more than fits in memory, and is asked for by several statements of dbt, meets that."""
    rig = DbtRig(tmp_path, days=DAYS)
    m = rig.pipes / "trips" / "models" / "trips.sql"
    m.write_text("{{ config(pre_hook=\"create or replace table main.much as select range as i, md5(range::varchar) as a, "
                 "md5((range + 1)::varchar) as b from range(3000000)\", post_hook=\"create or replace table main.sorted as "
                 "select * from main.much order by b, a\") }}\n" + m.read_text())
    monkeypatch.setattr(Additions, "_engine_settings", lambda self, loc, folder: {
        "memory_limit": "150MB", "temp_directory": str(folder / "spill"), "preserve_insertion_order": "false", "threads": "1"})
    res = rig.run()
    assert res["ok"], res["errors"]


def test_the_helper_opens_the_engine_with_its_limits(tmp_path):
    eng = E.DuckEngine({}, "x", tmp_path)
    eng.settings = {"memory_limit": "300MB", "temp_directory": str(tmp_path / "spill")}
    got = eng.do([{"ask": "a", "sql": "select current_setting('memory_limit') as m, current_setting('temp_directory') as t"}])
    assert got["a"]["rows"] == [["286.1 MiB", str(tmp_path / "spill")]]
