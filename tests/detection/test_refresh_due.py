"""The stale-table check judges against what was really due (brief X2, stage 1 item 1).

On 18 Dec 2026 supply_chain reopened "A table was not refreshed" for two weekly tables with a lag
measured on the wall clock (38.5 h), while the workspace clock was frozen at 2026-11-11 and no
weekly file could come due. These tests hold both sides: a frozen clock never makes a table stale by
itself, and a table that really missed its refresh is still reported -- on a live workspace, and on
a replaying one whose clock was moved or whose own schedule ran without it.
"""
from __future__ import annotations

import datetime as dt
from types import SimpleNamespace as NS

from pipeline_agent.clock import Clock
from pipeline_agent.detection.checks.run_health import runtime_findings
from pipeline_agent.detection.refresh_due import Cron, data_due, refresh_due

UTC = dt.timezone.utc
WEEKLY = NS(cadence="weekly", weekday=4, available_after_hours=18)          # Friday 18:00
DAILY = NS(cadence="daily", weekday=None, available_after_hours=2)
STATIC = NS(cadence="static", weekday=None, available_after_hours=None)
FRIDAY_EVENING = "0 20 * * 5"


def weekly_pipeline():
    return NS(sources=(WEEKLY,))


def frozen(set_at="2026-12-04T02:16:44"):
    return Clock("replay", dt.datetime(2026, 11, 11, 23, 59, 59), set_at)


def stale(manifest, schedule, clock, wall_now, loaded_at, tz="UTC"):
    d = refresh_due(manifest, schedule, clock, tz, 36, wall_now=wall_now)
    return d is not None and loaded_at < d["due_at"]


# ------------------------------------------------------------------ the parts
def test_cron_ticks():
    c = Cron(FRIDAY_EVENING)
    fri = dt.datetime(2026, 12, 18, 20, 0, tzinfo=UTC)
    assert c.latest(dt.datetime(2026, 12, 18, 19, 59, tzinfo=UTC)) == fri - dt.timedelta(days=7)
    assert c.latest(fri) == fri and c.next(dt.datetime(2026, 12, 14, tzinfo=UTC)) == fri
    assert Cron("@daily").latest(dt.datetime(2026, 12, 18, 5, tzinfo=UTC)) == dt.datetime(2026, 12, 18, tzinfo=UTC)
    assert Cron("30 * * * *").next(dt.datetime(2026, 12, 18, 5, 31, tzinfo=UTC)) == dt.datetime(2026, 12, 18, 6, 30, tzinfo=UTC)
    assert Cron("0 0 * * 7").next(dt.datetime(2026, 12, 18, tzinfo=UTC)).isoweekday() == 7     # 7 is Sunday too


def test_data_due_follows_the_schedule():
    thu = dt.datetime(2026, 12, 17, 12)
    assert data_due(WEEKLY, thu) == dt.datetime(2026, 12, 11, 18)
    assert data_due(WEEKLY, dt.datetime(2026, 12, 18, 18)) == dt.datetime(2026, 12, 18, 18)
    assert data_due(DAILY, dt.datetime(2026, 12, 18, 1)) == dt.datetime(2026, 12, 17, 2)
    assert data_due(STATIC, thu) is None


# ------------------------------------------------------------------ the frozen clock (the owner's case)
def test_a_frozen_clock_never_makes_a_weekly_table_stale_by_itself():
    """The 18 Dec case: weekly tables last loaded on 16 Dec, clock frozen at 11 Nov since 4 Dec."""
    loaded = dt.datetime(2026, 12, 16, 9, 31, tzinfo=UTC)
    for days in (2, 10, 60, 365):                        # however long the wall clock runs on
        now = dt.datetime(2026, 12, 16, tzinfo=UTC) + dt.timedelta(days=days)
        assert not stale(weekly_pipeline(), FRIDAY_EVENING, frozen(), now, loaded, tz="Asia/Karachi")


def test_a_frozen_clock_still_reports_a_table_not_loaded_since_the_clock_was_set():
    """Moving the clock makes data due: a table not refreshed after that (by its next run and the
    grace) is stale, replay or not."""
    loaded = dt.datetime(2026, 12, 16, 9, 31, tzinfo=UTC)
    moved = frozen(set_at="2026-12-17T10:00:00")         # someone moved the clock after the last load
    assert not stale(weekly_pipeline(), FRIDAY_EVENING, moved, dt.datetime(2026, 12, 19, tzinfo=UTC), loaded)
    assert stale(weekly_pipeline(), FRIDAY_EVENING, moved, dt.datetime(2026, 12, 20, 9, tzinfo=UTC), loaded)


def test_on_a_frozen_clock_a_pipeline_that_stops_running_on_its_schedule_is_stale():
    """Airflow runs on the wall clock in replay too: a daily snapshot table not loaded for days is stale."""
    m = NS(sources=(STATIC,))
    loaded = dt.datetime(2026, 12, 14, 0, 5, tzinfo=UTC)
    assert stale(m, "@daily", frozen(), dt.datetime(2026, 12, 18, 12, tzinfo=UTC), loaded)
    assert not stale(m, "@daily", frozen(), dt.datetime(2026, 12, 18, 12, tzinfo=UTC),
                     dt.datetime(2026, 12, 17, 0, 5, tzinfo=UTC))


# ------------------------------------------------------------------ a live workspace
def test_live_a_weekly_table_loaded_after_its_last_file_is_not_stale_midweek():
    """The old rule called a weekly table stale 36 h after each load, five days a week."""
    loaded = dt.datetime(2026, 12, 12, 0, 10, tzinfo=UTC)          # the Friday-evening run (Asia time: Sat)
    assert not stale(weekly_pipeline(), FRIDAY_EVENING, Clock(), dt.datetime(2026, 12, 17, 12, tzinfo=UTC), loaded)


def test_live_a_weekly_table_that_missed_its_file_is_stale():
    loaded = dt.datetime(2026, 12, 5, 21, tzinfo=UTC)               # last week's load; 11 Dec's file never loaded
    assert stale(weekly_pipeline(), FRIDAY_EVENING, Clock(), dt.datetime(2026, 12, 14, 12, tzinfo=UTC), loaded)
    # within the grace after the first run that could have loaded it: not yet
    assert not stale(weekly_pipeline(), FRIDAY_EVENING, Clock(), dt.datetime(2026, 12, 12, 12, tzinfo=UTC), loaded)


def test_live_a_daily_table_not_loaded_for_two_days_is_stale():
    m = NS(sources=(DAILY,))
    now = dt.datetime(2026, 12, 18, 12, tzinfo=UTC)
    assert stale(m, "0 3 * * *", Clock(), now, dt.datetime(2026, 12, 15, 3, 5, tzinfo=UTC))
    assert not stale(m, "0 3 * * *", Clock(), now, dt.datetime(2026, 12, 17, 3, 5, tzinfo=UTC))


# ------------------------------------------------------------------ through the check the service runs
def _findings(world, clock, wall_now, loaded_at, schedule="0 3 * * *"):
    world.write_warehouse(loaded_at=loaded_at)
    dag = {"paused": False, "last_run_id": "r1", "last_run_state": "success"}
    due = lambda grace: refresh_due(world.manifest, schedule, clock, "UTC", grace, wall_now=wall_now)  # noqa: E731
    return [f for f in runtime_findings(world.manifest, dag, world.ctx, wall_now.date(), due=due)
            if f["check_id"] == "run_health.load_stale"]


def test_the_service_check_is_quiet_on_a_frozen_clock_and_reports_a_live_stale_table(world):
    loaded = "2026-12-10T03:05:00+00:00"
    wall = dt.datetime(2026, 12, 18, 12, tzinfo=UTC)
    # world.manifest: daily orders, hourly shipments, a static ERP table
    live = _findings(world, Clock(), wall, loaded)
    assert len(live) == 1
    assert live[0]["observed"]["clock"] == "live" and live[0]["expected"]["refresh_due_at"]
    assert live[0]["observed"]["lag_hours"] > 36
    # replaying: its static ERP source is still loaded by its daily run, which stopped on 10 Dec -> stale
    assert len(_findings(world, frozen(), wall, loaded)) == 1
    # loaded by its run today: quiet on both clocks
    assert _findings(world, Clock(), wall, "2026-12-18T03:05:00+00:00") == []
    assert _findings(world, frozen(), wall, "2026-12-18T03:05:00+00:00") == []
