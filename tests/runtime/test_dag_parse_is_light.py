"""A DAG file is parsed by every task process before the task runs, under Airflow's import timeout
(30 s). Finding a pipeline's schedule must not open the workspace's storage: for BigQuery that loads
its client and pandas, which ten tasks starting together on a busy machine did not finish in time
(brief T2: ten loads of the supply-chain copy failed so, at midnight)."""
from __future__ import annotations

import os
import subprocess
import sys

import yaml

from pipeline_agent import workspace as W
from tests.bikeshare.world import CONTRACTS

REPO = __import__("pathlib").Path(__file__).resolve().parents[2]


def test_finding_a_schedule_opens_no_storage(tmp_path):
    data = tmp_path / "data"
    data.mkdir()
    ws = W.init(tmp_path / "ws", data, name="light", git=False)
    cfg = yaml.safe_load((ws.root / "workspace.yaml").read_text())
    cfg["storage"] = {"backend": "bigquery", "bigquery": {"project": "a-project-that-is-never-asked"}}
    (ws.root / "workspace.yaml").write_text(yaml.safe_dump(cfg))
    raw = yaml.safe_load((CONTRACTS / "trips.yaml").read_text())
    raw["orchestration"] = {"schedule": "@daily", "start_date": "2027-03-01"}
    raw.setdefault("destination", {"table": "trips"})
    raw["validation_checks"] = [{"id": "has_rows", "type": "row_count", "params": {"min": 1}}]
    (ws.contracts / "trips.yaml").write_text(yaml.safe_dump(raw, sort_keys=False))
    code = ("import sys\nfrom pipeline_agent.runtime.dag import orchestration\n"
            "o = orchestration('trips')\n"
            "print(o['schedule'], 'pandas' in sys.modules, any(m.startswith('google.cloud') for m in sys.modules))\n")
    env = {k: v for k, v in os.environ.items() if not k.startswith("PA_RT_")}
    env.update(PA_WORKSPACE=str(ws.root), PYTHONPATH=str(REPO))
    out = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, env=env, timeout=120)
    assert out.returncode == 0, out.stderr[-1500:]
    schedule, pandas, google = out.stdout.split()[-3:]
    assert (pandas, google) == ("False", "False"), out.stdout
