"""Brief X1, F4: closing an incident removes the test-area scopes its attempts left, also those of
an attempt that was cut short and has no proposal record; other incidents' scopes are kept."""
import sqlite3

from pipeline_agent import workspace as W
from pipeline_agent.healing.checks import clean_incident_trials
from pipeline_agent.healing.settings import Settings
from pipeline_agent.runtime.storage import workspace as SW


def _scope(folder, name):
    for f in (f"{name}.db", f"{name}.raw.db", f"{name}.cleaned.db"):
        sqlite3.connect(folder / f).close()


def test_closing_an_incident_cleans_every_scope_of_its_attempts(tmp_path):
    (tmp_path / "data").mkdir()
    ws = W.init(tmp_path / "ws", tmp_path / "data", name="t", timezone="UTC", git=False)
    folder = ws.warehouse_dir / SW.TEST
    folder.mkdir(parents=True, exist_ok=True)
    for kind in ("baseline", "control", "patched", "preview"):
        _scope(folder, f"p_24e0b27b_20261218003754__{kind}")          # an attempt cut short
    _scope(folder, "p_99999999_20261218003754__baseline")              # another incident's
    removed = clean_incident_trials(Settings.from_workspace(ws), "inc_24e0b27bf04ee5c7")
    assert sorted(removed) == [f"p_24e0b27b_20261218003754__{k}" for k in ("baseline", "control", "patched", "preview")]
    assert SW.scopes(ws) == ["p_99999999_20261218003754__baseline"]
