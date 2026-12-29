"""A column the file gives no name can be answered like any other (brief AC, stage 2)."""
from __future__ import annotations

import yaml

from tests.bikeshare.world import TEST_DAY
from tests.lifecycle.test_new_column import COLS, system  # noqa: F401


def test_a_column_without_a_name_is_a_finding_that_ignore_it_answers(system):  # noqa: F811
    s = system
    rows = s.world.ride_rows(TEST_DAY)
    for i, r in enumerate(rows):
        r[""] = str(i)
    s.world.write_rides(TEST_DAY, rows, header=[*COLS[:-1], ""])
    s.detect()
    inc = s.inc("schema.new_column:(no name)")
    out = s.client.post("/internal/incidents/action", {"action": "ignore_column", "incident_id": inc["incident_id"]})
    assert (out["status"], out["column"]) == ("resolved", "(no name)")
    assert yaml.safe_load((s.ws.contracts / "trips.yaml").read_text())["ignored_columns"] == {"rides": ["(no name)"]}
    assert s.detect()["raised"] == 0
