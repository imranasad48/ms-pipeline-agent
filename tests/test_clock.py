"""The workspace clock: wall clock by default, a frozen replay time on request."""
from __future__ import annotations

import datetime as dt

import pytest

from pipeline_agent import clock as CK
from pipeline_agent import cli


def test_default_is_the_wall_clock(tmp_path):
    ck = CK.load(tmp_path)
    assert ck.mode == "live" and not ck.replay
    assert abs((ck.now() - dt.datetime.now()).total_seconds()) < 5
    assert "live" in ck.describe().lower()


def test_set_advance_and_back_to_live(tmp_path):
    ck = CK.set_time(tmp_path, CK.parse_time("2026-11-28T23:59"))
    assert ck.replay and ck.now() == dt.datetime(2026, 11, 28, 23, 59)
    assert CK.load(tmp_path).now() == ck.now() and CK.load(tmp_path).now() == ck.now()     # frozen: it does not tick
    assert CK.advance(tmp_path, CK.parse_duration("1d12h")).now() == dt.datetime(2026, 11, 30, 11, 59)
    assert CK.advance(tmp_path, CK.parse_duration("30m")).now() == dt.datetime(2026, 11, 30, 12, 29)
    assert "replay" in CK.load(tmp_path).describe().lower() and "2026-11-30" in CK.load(tmp_path).describe()
    assert CK.from_doc(CK.load(tmp_path).to_doc()) == CK.load(tmp_path)          # what the container is handed
    assert not CK.go_live(tmp_path).replay and not CK.load(tmp_path).replay
    with pytest.raises(CK.ClockError, match="live"):
        CK.advance(tmp_path, dt.timedelta(hours=1))


@pytest.mark.parametrize("text", ["tomorrow", "2026-13-01", "2026-11-28T10:00+05:00"])
def test_bad_times_are_refused(text):
    with pytest.raises(CK.ClockError):
        CK.parse_time(text)


@pytest.mark.parametrize("text", ["", "soon", "5", "h", "1d 2x"])
def test_bad_durations_are_refused(text):
    with pytest.raises(CK.ClockError):
        CK.parse_duration(text)


def test_pa_clock_commands(tmp_path, capsys, monkeypatch):
    from pipeline_agent import workspace as W
    (tmp_path / "d").mkdir()
    ws = W.init(tmp_path / "ws", tmp_path / "d", name="x", timezone="UTC", git=False)
    monkeypatch.delenv(W.ENV_VAR, raising=False)
    run = lambda *a: cli.main(["--workspace", str(ws.root), "clock", *a])       # noqa: E731
    assert run() == 0 and "live" in capsys.readouterr().out.lower()
    assert run("set", "2026-11-28T23:59") == 0 and "replay" in capsys.readouterr().out.lower()
    assert run("advance", "6h") == 0 and "2026-11-29 05:59" in capsys.readouterr().out
    assert run("show") == 0 and "2026-11-29 05:59" in capsys.readouterr().out
    assert run("advance", "soon") == 2 and run("set") == 2
    capsys.readouterr()
    assert run("live") == 0 and "live" in capsys.readouterr().out.lower()
    assert (ws.root / "clock.yaml").exists()
