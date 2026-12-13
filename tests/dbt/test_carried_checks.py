"""A run with nothing new to build reports the checks of the load that built the table it serves,
each marked as carried from that run; no query is asked (brief T2: a late file with the same bytes
left every check of a dbt pipeline "skipped", which reads as "not passed")."""
from __future__ import annotations

import pytest

from pipeline_agent.runtime import metadata as M
from tests.dbt.rig import DbtRig
from tests.runtime.test_incremental import Rig


@pytest.mark.parametrize("kind", ["dbt", "python"])
def test_a_run_with_nothing_new_carries_the_checks_of_the_load_that_built_the_table(tmp_path, kind):
    rig = DbtRig(tmp_path, days=3) if kind == "dbt" else Rig(tmp_path, "trips", mode="incremental", days=3)
    first = rig.run()
    assert first["ok"], first.get("errors")
    built = M.latest_run(rig.loc.warehouse, "trips")["run_id"]
    again = rig.run()
    assert again["ok"], again.get("errors")
    checks = {k: v for k, v in again["results"].items() if k.startswith("validate:")}
    assert checks and set(checks.values()) == {"pass"}, checks
    run = M.latest_run(rig.loc.warehouse, "trips")
    assert run["run_id"] != built
    assert all(f"carried: nothing new since run {built}" in c["message"] for c in run["checks"])
