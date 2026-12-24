"""Brief X7, 1.1: a finding closed as "nothing needed to change" shows both proofs, each with its own
numbers: the affected file, and the whole table rebuilt from all the files against the table in use."""
from __future__ import annotations

import json

from pipeline_agent import plain as P
from pipeline_agent.healing import verdict as V
from pipeline_agent.healing.heal import run_heal

from tests.healing.test_x6_proof import DAYS, INC, REPEAT, World, _fresh  # noqa: F401  (the fixture)

FILE = {"table": "counts", "equal": True, "rows_a": 69, "rows_b": 69, "only_in_a": 0, "only_in_b": 0}
WHOLE = {"ok": True, "equal": True, "rows_a": 1214, "rows_b": 1214, "only_in_a": 0, "only_in_b": 0}
SAME = {"test_rows": 1214, "live_rows": 1214, "added": 0, "removed": 0, "changed": 0, "same": 1214, "identical": True}


def test_each_proof_is_labelled_and_has_its_own_numbers():
    said = dict(P.triage_proofs({"outcome": "no_change", "comparison": FILE, "whole_table": WHOLE, "in_use": SAME}, "Count check"))
    assert list(said) == ["The affected file", "The whole table, from all the files", "Compared with the table in use"]
    assert "69 rows" in said["The affected file"] and "1,214" not in said["The affected file"]
    assert said["The whole table, from all the files"].count("1,214 rows") == 2
    assert "exactly the same rows" in said["Compared with the table in use"]


def test_a_proof_that_was_not_made_is_not_claimed():
    said = dict(P.triage_proofs({"outcome": "no_change", "comparison": FILE}, "Count check"))
    assert "not compared" in said["The whole table, from all the files"] and "Compared with the table in use" not in said
    said = dict(P.triage_proofs({"outcome": "no_change", "comparison": FILE, "whole_table": WHOLE}, "Count check"))
    assert "not compared" in said["Compared with the table in use"]
    assert P.triage_proofs({"outcome": "not_triaged"}, "x") == []


def test_a_table_in_use_that_differs_is_said_to_differ():
    behind = {**SAME, "live_rows": 1145, "added": 69, "same": 1145, "identical": False}
    said = dict(P.triage_proofs({"outcome": "no_change", "comparison": FILE, "whole_table": WHOLE, "in_use": behind}, "Count check"))
    text = said["Compared with the table in use"]
    assert "1,145 rows" in text and "69 rows" in text and "exactly the same" not in text


def test_the_check_records_the_comparison_with_the_table_in_use(tmp_path):
    w = World(tmp_path)
    day = DAYS[1]
    from pipeline_agent.healing.checks import run_pipeline
    from pipeline_agent.runtime.storage import open_storage
    w.rows[day].append(list(w.rows[day][0]))
    w.write(day)
    w.finding("duplicates.key:product+system_qty", REPEAT, day)
    # the table in use: loaded by the pipeline itself, from all the files
    run_pipeline(w.settings, w.root, "counts", ["extract", "transform", "validate", "load"], w.data, tmp_path / "live", "live")
    from pipeline_agent.healing.checks import trial
    import shutil
    from pathlib import Path
    shutil.copy2(Path(str(trial(w.settings, tmp_path / "live", "live"))), w.settings.warehouse_db)
    assert open_storage(w.settings.warehouse_db).rows("counts") is not None
    _, verdict = run_heal(w.settings, INC, agent=False)
    rec = json.loads((w.settings.proposals_dir / "_triage" / f"{INC}.json").read_text())
    assert verdict == V.NO_CHANGE, rec
    assert rec["comparison"]["rows_a"] < rec["whole_table"]["rows_a"] == 8 * len(DAYS)
    assert rec["in_use"]["identical"] and rec["in_use"]["live_rows"] == 8 * len(DAYS)
