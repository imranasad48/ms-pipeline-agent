"""Brief X6, 1.8, found on Hand test: Airflow's container is not given the workspace folder but some of its
files, and the clock was not among them: a load there counted from the real date and was called verified."""
import datetime as dt
import shutil
import types

import pytest

from pipeline_agent import clock as CK
from pipeline_agent import internal_api as IA
from pipeline_agent import workspace as W


def _as_the_container_sees_it(ws, to):
    """The workspace with only what Airflow's containers are given of it."""
    for rel in ("workspace.yaml", "state/internal"):
        src, dst = ws.root / rel, to / rel
        dst.parent.mkdir(parents=True, exist_ok=True)
        shutil.copytree(src, dst) if src.is_dir() else shutil.copy2(src, dst)
    return types.SimpleNamespace(workspace=to)


@pytest.fixture
def ws(tmp_path):
    (tmp_path / "data").mkdir()
    return W.init(tmp_path / "ws", tmp_path / "data", name="w", git=False)


def test_a_load_in_airflow_counts_from_the_workspaces_day(ws, tmp_path):
    CK.set_time(ws.root, dt.datetime(2026, 11, 11, 23, 59))
    IA.ensure(ws, 8123)
    loc = _as_the_container_sees_it(ws, tmp_path / "c1")
    assert not (tmp_path / "c1" / "clock.yaml").exists()
    assert CK.day_of_run(loc) == "2026-11-11"


def test_a_clock_changed_while_everything_runs_reaches_the_next_load(ws, tmp_path):
    IA.ensure(ws, 8123)
    assert CK.day_of_run(_as_the_container_sees_it(ws, tmp_path / "c1")) == dt.date.today().isoformat()
    CK.set_time(ws.root, dt.datetime(2026, 5, 1, 12))
    assert CK.day_of_run(_as_the_container_sees_it(ws, tmp_path / "c2")) == "2026-05-01"
    CK.go_live(ws.root)
    assert CK.day_of_run(_as_the_container_sees_it(ws, tmp_path / "c3")) == dt.date.today().isoformat()


def test_a_load_that_cannot_see_the_clock_does_not_guess(ws, tmp_path):
    IA.ensure(ws, 8123)
    loc = _as_the_container_sees_it(ws, tmp_path / "c1")
    CK.copy_path(tmp_path / "c1").unlink()
    with pytest.raises(CK.ClockError, match="cannot see the workspace's clock"):
        CK.day_of_run(loc)
