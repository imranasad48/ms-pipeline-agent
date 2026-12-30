"""A table with a moment that carries its zone takes new rows like any other: the totals its load is checked by do not
depend on what the engine makes of a column (brief AC, stages 4 and 6). Invented data."""
from __future__ import annotations

import pytest

from pipeline_agent.dbt import onlynew as ON
from tests.bikeshare.world import D
from tests.dbt.test_x9_new_rows import Rig, work


@pytest.mark.parametrize("made", ["cast('2027-01-01 10:00:00+00' as timestamptz)", "cast('2027-01-01' as date)", "cast('10:00' as time)",
                                  "true", "'a text'"])
def test_new_rows_are_added_whatever_the_engine_calls_a_column(tmp_path, made):
    r = Rig(tmp_path, days=5)
    [model] = (r.pipes / "trips" / "models").glob("trips.sql")
    text = model.read_text()
    assert "r.minutes," in text
    model.write_text(text.replace("r.minutes,", f"r.minutes, {made} as noted,"))

    def listed(raw):
        [c] = [c for c in raw["validation_checks"] if c["type"] == "columns"]
        c["params"]["columns"].insert(c["params"]["columns"].index("minutes") + 1, "noted")
    r.edit(listed)
    res = r.run()
    assert res["ok"], res["errors"]
    r.arrive(D(5))
    res = r.run()
    assert res["ok"], res["errors"]
    assert work(r)["how"] in (ON.RL.APPEND, ON.RL.KEYS) and work(r)["same"] == 1
