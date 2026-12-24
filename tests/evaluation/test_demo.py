"""The demonstration tool: one evaluated case into a workspace's data root, and out again."""
import json
import os
import shutil
import sys

import pytest
import yaml

from pipeline_agent.evaluation import demo
from pipeline_agent.evaluation import settings as S
from tests.bikeshare.world import TEST_DAY
from tests.lifecycle.test_bikeshare_lifecycle import Sys

SEED = 7


@pytest.fixture
def home(tmp_path, monkeypatch):
    """A workspace on the bike-share data and an evaluation home with two cases: a damaged rides
    file, and a dock feed file that never came."""
    for m in ("trips", "trips.pipeline"):
        sys.modules.pop(m, None)
    s = Sys(tmp_path / "sys")
    h = tmp_path / "home"
    rides, feed = s.world.path("rides", TEST_DAY), s.world.path("dock_feed", TEST_DAY)
    rel = {k: str(p.relative_to(s.world.root)) for k, p in (("rides", rides), ("feed", feed))}
    damaged = h / "scenarios" / "t_damaged" / str(SEED) / "data" / rel["rides"]
    damaged.parent.mkdir(parents=True)
    lines = rides.read_text().splitlines()
    damaged.write_text("\n".join(lines[:-3]) + "\n")
    os.utime(damaged, ns=(rides.stat().st_atime_ns, rides.stat().st_mtime_ns + 3600 * 10**9))    # arrived an hour later
    (h / "scenarios" / "t_missing" / str(SEED) / "data").mkdir(parents=True)
    res = h / "results" / "healing_x"
    res.mkdir(parents=True)
    (res / "cases.json").write_text(json.dumps({
        "t_damaged": {"type": "t_damaged", "mode": "detected", "target": rel["rides"], "source_id": "rides",
                      "business_date": TEST_DAY.isoformat()},
        "t_missing": {"type": "t_missing", "mode": "detected", "target": rel["feed"], "source_id": "dock_feed",
                      "business_date": TEST_DAY.isoformat()},
        "t_unseen": {"type": "t_unseen", "mode": None}}))
    (res / "table.csv").write_text(
        "type,case,detected_as,outcome\n"
        f't_damaged,"trips <- rides, {TEST_DAY}",volume.row_count,FIX ready for approval\n'
        f't_missing,"trips <- dock_feed, {TEST_DAY}",freshness.missing_file,escalated by policy\n')
    (h / "mapping.yaml").write_text(yaml.safe_dump({"types": {"t_damaged": {}, "t_missing": {}, "t_unseen": {}}}))
    key = s.world.root / "error_manifest.json"                  # an answer key in the data root: never opened
    key.write_text("{}")
    s.ws.cfg["restricted_files"] = ["error_manifest.*"]
    monkeypatch.setattr(S, "DEFAULT_SEED", SEED)
    S.configure(h)
    monkeypatch.setattr(demo, "_ws", lambda: s.ws)
    yield s, rel, damaged
    s.stop()
    S.configure(None) if os.environ.get("PA_EVALUATION_DIR") else None
    for m in ("trips", "trips.pipeline"):
        sys.modules.pop(m, None)


def test_list_shows_each_case_with_its_source_period_and_expected_outcome(home):
    text = demo.list_cases()
    row = next(x for x in text.splitlines() if x.startswith("t_damaged"))
    assert "rides" in row and TEST_DAY.isoformat() in row and "volume.row_count" in row and "FIX ready for approval" in row
    assert "no case" in next(x for x in text.splitlines() if x.startswith("t_unseen"))
    assert "nothing is injected now" in text


def test_inject_delivers_the_case_s_file_and_restore_proves_the_data_root_is_as_before(home):
    s, rel, damaged = home
    before = demo.snapshot(s.ws)
    assert before["error_manifest.json"][2] is None             # recorded by size and time, not opened
    target = s.world.root / rel["rides"]
    text = demo.inject("t_damaged")
    assert target.read_bytes() == damaged.read_bytes() and "replaced" in text and "volume.row_count" in text
    assert target.stat().st_mtime_ns == damaged.stat().st_mtime_ns          # the delivery's own arrival time
    assert not list(target.parent.glob(".*arriving"))
    with pytest.raises(SystemExit, match="not restored"):
        demo.inject("t_missing")                                # one injection at a time
    assert "t_damaged" in demo.list_cases().splitlines()[-1]
    text = demo.restore()
    assert "verified" in text and demo.snapshot(s.ws) == before
    assert not (s.ws.state / "demo").exists() and demo.restore() == "demo: nothing is injected"


def test_a_missing_file_case_removes_the_file_and_restore_brings_it_back_with_its_time(home):
    s, rel, _ = home
    before = demo.snapshot(s.ws)
    feed = s.world.root / rel["feed"]
    text = demo.inject("t_missing")
    assert not feed.exists() and "removed" in text and "clock" in text       # judged against the workspace clock
    assert "verified" in demo.restore() and feed.exists() and demo.snapshot(s.ws) == before


def test_restore_says_so_when_the_data_root_is_not_what_it_was(home):
    s, rel, _ = home
    demo.inject("t_damaged")
    stray = s.world.root / "stray.txt"
    stray.write_text("x")
    text = demo.restore()
    assert "NOT what it was" in text and "stray.txt: was not there" in text and (s.ws.state / "demo").exists()
    stray.unlink()
    assert "verified" in demo.restore()


def test_an_unknown_type_or_a_type_without_a_case_is_refused(home):
    for t in ("nope", "t_unseen"):
        with pytest.raises(SystemExit, match="no case"):
            demo.inject(t)


def test_a_file_that_arrived_meanwhile_does_not_keep_a_fault_open_for_ever(home):
    """Brief X6: files keep arriving in a workspace. The person ends the fault knowing which others changed;
    the files of the fault itself are proven all the same."""
    s, rel, _ = home
    demo.inject("t_damaged")
    new = s.world.root / "arrived.txt"
    new.write_text("x")
    assert "--others-changed" in demo.restore()
    text = demo.restore(others=True)
    assert "verified" in text and "arrived.txt: was not there" in text and new.exists()
    assert demo.restore() == "demo: nothing is injected"
