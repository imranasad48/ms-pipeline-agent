"""One clock on the pages (brief X6, stage 1, item 8; report faults 25 and 34)."""
from __future__ import annotations

import datetime as dt
import os
import re

from pipeline_agent import clock as CK
from pipeline_agent.dashboard import health_data as HD
from pipeline_agent.dashboard.data import Paths
from pipeline_agent.dashboard.ui import kit as K
from pipeline_agent.dashboard.ui import model as M
from pipeline_agent.dashboard.ui import words as W
from tests.dashboard.test_ui import ENG, get, system, visible  # noqa: F401


def test_a_file_that_arrives_after_the_replayed_now_is_still_to_come(system):
    """Fault 25: the day's file is in the folder, but at the workspace's hour it has not arrived."""
    s = system
    f = s.rides()
    day = dt.datetime.strptime(re.search(r"(\d{4})_?-?(\d{2})_?-?(\d{2})", f.name).group(0).replace("_", "-"), "%Y-%m-%d") \
        if re.search(r"\d{4}[-_]\d{2}[-_]\d{2}", f.name) else dt.datetime.strptime(re.search(r"\d{8}", f.name).group(0), "%Y%m%d")
    at = day + dt.timedelta(hours=23, minutes=30)
    os.utime(f, (at.timestamp(), at.timestamp()))
    CK.set_time(s.ws.root, day + dt.timedelta(hours=1))
    HD.clear_cache()
    paths = Paths.from_workspace(s.ws)
    rides = next(x for x in HD.ingestion(paths, HD.scope_of(paths, {}))["sources"] if x["source_id"] == "rides")
    assert rides["latest"]["state"] == HD.ARRIVING
    assert rides["last_arrival"] <= day + dt.timedelta(hours=1)                 # not a file of the future
    CK.set_time(s.ws.root, day + dt.timedelta(days=1))
    HD.clear_cache()
    rides = next(x for x in HD.ingestion(paths, HD.scope_of(paths, {}))["sources"] if x["source_id"] == "rides")
    assert [x for x in rides["slots"] if x["day"] == day.date()][0]["state"] == HD.ON_TIME


def test_a_real_time_is_said_by_its_date_while_the_workspace_replays(system):
    s = system
    CK.set_time(s.ws.root, dt.datetime(2026, 8, 15, 12))
    HD.clear_cache()
    w = M.World(Paths.from_workspace(s.ws))
    now = dt.datetime.now()
    assert isinstance(w.now, W.RealTime) and "Today" not in W.when(now, w.now) and "Yesterday" not in K.when(now - dt.timedelta(days=1), w.now)
    assert W.when(dt.datetime(2026, 8, 15, 9), w.clock_now) == "Today, 09:00"    # the data's own day
    for page in ("/activity", "/data/trips", "/data/in/rides"):
        text = visible(get(s, page)[1])
        assert not re.search(r"\bYesterday\b", text), page
        assert not [m for m in re.findall(r"Today, \d\d:\d\d", text) if page != "/data/in/rides"], page
    assert "Runs today" not in get(s, "/overview", ENG)[1]


def test_a_live_workspace_says_today(system):
    CK.go_live(system.ws.root)
    HD.clear_cache()
    w = M.World(Paths.from_workspace(system.ws))
    assert W.when(dt.datetime.now(), w.now).startswith("Today") and not isinstance(w.now, W.RealTime)
