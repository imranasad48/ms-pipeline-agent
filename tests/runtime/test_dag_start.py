"""The start date Airflow is given is never ahead of the real clock: Airflow creates no task for a
run dated before its DAG's start date and calls that run successful, so nothing would load."""
from __future__ import annotations

import datetime as dt

from pipeline_agent.runtime.dag import airflow_start

NOW = dt.datetime(2026, 12, 12, 9, 30, tzinfo=dt.timezone.utc)


def test_a_start_date_in_the_past_is_kept():
    assert airflow_start("2026-11-01", NOW) == dt.datetime(2026, 11, 1)
    assert airflow_start("2026-12-11T00:00:00", NOW) == dt.datetime(2026, 12, 11)


def test_a_start_date_ahead_of_the_real_clock_becomes_yesterday():
    assert airflow_start("2027-03-01", NOW) == dt.datetime(2026, 12, 11)      # the data's time, not Airflow's
    assert airflow_start("2026-12-12", NOW) == dt.datetime(2026, 12, 11)      # today: a run triggered now is before it
