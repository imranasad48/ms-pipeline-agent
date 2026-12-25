"""Brief X8, D2: what a person closes because nothing was wrong is normal for its check: the Rules page and the
decision record show it, and taken back there, the finding comes again."""
from __future__ import annotations

from pipeline_agent import normal as N
from tests.bikeshare.world import TEST_DAY
from tests.dashboard.test_ui import get, post, system, visible  # noqa: F401  (fixture)

ME = {"decided_by": "Noor", "decided_via": "test", "decided_at": "2027-04-28T09:00:00"}


def few_rows(s):
    """A day with far fewer rides than the days before it, found by the check."""
    s.world.write_rides(TEST_DAY, s.world.ride_rows(TEST_DAY)[:2])
    s.detect()
    return [i for i in s.store.incidents("source_id='rides'", ()) if i["check_id"] == "volume.row_count" and i["period"] == str(TEST_DAY)]


def test_closed_as_nothing_wrong_it_is_normal_shown_and_can_be_taken_back(system):
    s = system
    (inc,) = few_rows(s)
    s.svc.life.close_with_note(inc["incident_id"], "a public holiday", ME)
    (key, rec), = N.active(s.ws.root).items()
    assert rec["by"] == "Noor" and rec["period"] == str(TEST_DAY)
    page = visible(get(s, "/rules")[1])
    assert "What counts as normal by now" in page and "a public holiday" in page and "Take it back" in page
    s.detect()
    assert s.store.incident(inc["incident_id"])["status"] == "resolved"
    code, *_ = post(s, "/policy/normal-undo", key=key, back="/rules")
    assert code in (200, 303) and not N.active(s.ws.root)
    assert "a public holiday" not in visible(get(s, "/rules")[1])
    s.detect()
    assert s.store.incident(inc["incident_id"])["status"] != "resolved"
    assert [r["op"] for r in N.history(s.ws.root)] == ["accept", "undo"]
    said = visible(get(s, "/rules?tab=decisions")[1]) + visible(get(s, "/governance?tab=decisions")[1])
    assert "Noor" in said


def test_a_finding_without_a_limit_is_closed_and_moves_none(system):
    s = system
    assert N.accept(s.ws.root, {"source_id": "rides", "check_id": "schema.renamed:a->b", "period": str(TEST_DAY)}, "Noor", "x") is None
    assert N.active(s.ws.root) == {}
