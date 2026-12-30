"""Many new columns in one file are one event: one decision answers all of them (brief AC, stage 7)."""
from __future__ import annotations

import pytest
import yaml

from tests.dashboard.test_ui import get, post, visible
from tests.dashboard.test_ui import system as pages        # noqa: F401  (fixture)
from tests.lifecycle.test_new_column import COLS, TEST_DAY

NEW = ["helmet", "colour", "weather", "basket", "lights"]


def five_new(s):
    rows = s.world.ride_rows(TEST_DAY)
    for r in rows:
        r.update({c: "x" for c in NEW})
    s.world.write_rides(TEST_DAY, rows, header=[*(c for c in COLS if c != "helmet"), *NEW])
    s.detect()
    return [i for i in s.store.incidents("status<>'resolved'") if i["check_id"].startswith("schema.new_column:")]


def test_one_decision_ignores_every_new_column_of_the_file(pages):  # noqa: F811
    s = pages
    s.af.trigger("trips", "first")
    found = five_new(s)
    assert len(found) == 5
    from pipeline_agent import cases as CS
    [case] = {CS.case_of(s.store, i["incident_id"]) for i in found}
    home = visible(get(s, "/")[1])
    assert "Ignore all 5 new columns" in home and "decide about each one for itself" in home
    post(s, "/incident-action", incident_id=case, action="ignore_columns", back="/")
    raw = yaml.safe_load((s.ws.contracts / "trips.yaml").read_text())
    assert sorted(raw["ignored_columns"]["rides"]) == sorted(NEW) and raw["version"] == 2      # one change, not five
    assert all(s.store.incident(i["incident_id"])["resolution"] == "resolved_by_person" for i in found)
    assert "Ignore all" not in visible(get(s, "/")[1])
    assert s.detect()["raised"] == 0


def test_a_case_without_a_new_column_has_no_such_decision(pages):  # noqa: F811
    from pipeline_agent.service import incident_action
    s = pages
    with pytest.raises(SystemExit, match="no new column"):
        incident_action(s.svc.settings, s.svc.life, "ignore_columns", "inc_nothing", channel="test")
