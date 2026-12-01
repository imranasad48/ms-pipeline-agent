"""The detection arm's window comes from the scenario as built (meta.json), never from file names."""
import json

import pytest

from pipeline_agent.evaluation import detection_arm


def test_window_is_history_days_ending_on_end_date(tmp_path):
    (tmp_path / "meta.json").write_text(json.dumps({"end_date": "2026-11-11", "history_days": 90}))
    (tmp_path / "data").mkdir()
    (tmp_path / "data" / "rows_19990101.csv").write_text("x\n")      # a misleading file name
    assert detection_arm.date_range_of(tmp_path) == ("2026-08-14", "2026-11-11")


def test_self_learned_experiment_needs_its_own_incidents_dir(tmp_path, monkeypatch):
    monkeypatch.setattr(detection_arm, "scenario_dir", lambda *a: tmp_path)
    (tmp_path / "data").mkdir()
    with pytest.raises(SystemExit, match="--incidents-dir"):
        detection_arm.run_detection("any", 1, self_learned=True)
