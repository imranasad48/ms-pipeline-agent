"""Brief AC, stage 1: every check ran or says that it could not; every approved change is confirmed in the live
table, or that it is not is told."""
from __future__ import annotations

import pytest

from pipeline_agent import plain as P
from pipeline_agent.detection import engine as EN
from pipeline_agent.detection import watch
from tests.lifecycle.test_bikeshare_lifecycle import _to_applied, rename, system      # noqa: F401  (fixture)

UNCONFIRMED = "run_health.change_unconfirmed"


def broken(monkeypatch, name="check_volume_nulls"):
    def stops(*_a, **_k):
        raise ValueError("no such measure")
    monkeypatch.setattr(EN, name, stops)


def test_a_check_that_stops_is_a_finding_and_the_other_checks_are_made(system, monkeypatch):      # noqa: F811
    s = system
    s.detect()
    broken(monkeypatch)
    rename(s.rides())
    s.detect()
    found = {i["check_id"]: i for i in s.store.incidents("source_id='rides' AND status<>'resolved'")}
    assert "checks.failed:volume_nulls" in found and any(c.startswith("schema.") for c in found)
    said = P.seen(found["checks.failed:volume_nulls"])
    assert "no such measure" in said and "number of rows" in said
    monkeypatch.undo()                                                # the check works again: nothing else changed
    s.detect()
    assert {i["status"] for i in s.store.incidents("check_id='checks.failed:volume_nulls'")} == {"resolved"}


def test_a_check_across_sources_that_stops_leaves_the_checks_of_the_file(system, monkeypatch):    # noqa: F811
    s = system
    s.detect()

    def stops(*_a, **_k):
        raise KeyError("station")
    monkeypatch.setattr(watch, "check_referential", stops)
    rename(s.rides())
    s.detect()
    found = {i["check_id"] for i in s.store.incidents("source_id='rides' AND status<>'resolved'")}
    assert "checks.failed:referential" in found and any(c.startswith("schema.") for c in found)


def test_a_change_whose_finding_moved_on_is_still_confirmed_by_a_load(system):                    # noqa: F811
    s = system
    _to_applied(s)
    s.store.transition(s.inc()["incident_id"], "resolved", "closed by a person", resolution="closed")
    s.af.outcome = "failed"
    assert s.work() == 1
    [told] = s.store.incidents("check_id=?", (UNCONFIRMED,))
    assert told["status"] != "resolved" and "approved and is in place" in P.seen(told)
    s.svc.life.apply_run_health("trips", [], sources=("airflow.trips",), over=lambda r, since="": "")
    assert s.store.incident(told["incident_id"])["status"] != "resolved"
    s.svc.life.apply_run_health("trips", [], sources=("airflow.trips",), over=lambda r, since="": "the load that began at 09:00 succeeded")
    assert s.store.incident(told["incident_id"])["status"] == "resolved"


@pytest.mark.parametrize("where", ["detect_fn"])
def test_a_confirmation_that_stops_with_an_error_opens_the_finding_again(system, where):          # noqa: F811
    s = system
    _to_applied(s)

    def stops(_units):
        raise OSError("the disk went away")
    setattr(s.svc.worker, where, stops)
    assert s.work() == 1
    inc = s.inc()
    assert (inc["status"], inc["needs_human"]) == ("open", 1) and "the disk went away" in inc["reason"]
