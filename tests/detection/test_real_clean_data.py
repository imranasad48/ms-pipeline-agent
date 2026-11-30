"""`pa check calibration` (replaces the old real-testbed smoke test, which read
../data_generation/data_clean from the repo): detection over a workspace's whole data range must
report 0 incidents on clean data and exit non-zero as soon as there is one. Runs on a fixture
workspace built from the detection test world; the real dataset is checked with
`pa check calibration` against its workspace (see README)."""
import yaml

from pipeline_agent import workspace as W
from pipeline_agent.cli import main as pa
from tests.detection.conftest import DAY, MANIFEST, World
from tests.helpers import OVERLAY


def _workspace(tmp_path, monkeypatch):
    monkeypatch.setenv("TZ", "UTC")               # the world stamps naive local times; match the workspace
    __import__("time").tzset()
    (tmp_path / "data").mkdir()
    w = World(tmp_path / "data")
    ws = W.init(tmp_path / "ws", w.root, name="calib", timezone="UTC", git=False,
                extra={"warehouse": str(w.warehouse)})
    (ws.contracts / "orders.yaml").write_text(yaml.safe_dump(MANIFEST, sort_keys=False))
    (ws.root / "detection.yaml").write_text(OVERLAY.read_text())
    ws.baselines.write_text(yaml.safe_dump(w.cfg["baselines"]))
    (w.root / "manifest.yaml").unlink()             # the world's own copy is not data
    return w, ws


def test_calibration_passes_on_clean_data_and_fails_on_one_incident(tmp_path, monkeypatch, capsys):
    w, ws = _workspace(tmp_path, monkeypatch)
    argv = ["--workspace", str(ws.root), "check", "calibration", "--from", str(DAY), "--to", str(DAY)]
    assert pa(argv) == 0
    out = capsys.readouterr().out
    assert "TOTAL INCIDENTS: 0" in out and "CALIBRATED" in out and str(w.root) in out
    w.write_csv(header=["order_line_id", "order_id", "qty", "unit_price", "order_date"])  # a rename
    assert pa(argv) == 1
    out = capsys.readouterr().out
    assert "NOT CALIBRATED" in out and "schema." in out


def test_calibration_defaults_to_the_whole_data_range(tmp_path, monkeypatch, capsys):
    w, ws = _workspace(tmp_path, monkeypatch)
    assert pa(["--workspace", str(ws.root), "check", "calibration"]) == 0
    out = capsys.readouterr().out
    assert f"calibration over {DAY}..{DAY} (1 days)" in out


def test_calibration_needs_a_workspace(capsys):
    import pytest
    with pytest.raises(SystemExit) as ex:
        pa(["check", "calibration"])
    assert "no workspace" in str(ex.value)
