"""A scratch workspace on LOCAL storage, built from the bike-share test fixture (the data of
tests/bikeshare/world.py, the contracts and the dbt pipeline of tests/fixtures/bikeshare): the same
fixture the setup conversation was proven on (brief O1). Used to try what may not be tried on a real
workspace: approving, closing, removing, sending back, switching workspaces.

    ../.venv/bin/python tools/scratch_bikeshare.py <folder> [--name bikeshare_scratch]

Creates <folder>/data (the files) and <folder>/ws (the workspace). Nothing outside <folder> is
written except the list of workspaces (`pa workspaces list`), which `pa init` would update too.
Then: cd <folder>/ws && pa up --detach && pa pipelines enable --all.
"""
from __future__ import annotations

import argparse
import datetime as dt
import shutil
import sys
from pathlib import Path

REPO = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO))

import yaml  # noqa: E402

from pipeline_agent import clock as CK  # noqa: E402
from pipeline_agent import workspace as W  # noqa: E402
from pipeline_agent.runtime.dag import dag_file_text  # noqa: E402
from tests.bikeshare.world import CONTRACTS, TEST_DAY, Bikeshare  # noqa: E402

FIX = REPO / "tests" / "fixtures" / "bikeshare"


def build(folder: Path, name: str = "bikeshare_scratch", timezone: str = "UTC") -> W.Workspace:
    folder = Path(folder).resolve()
    if (folder / "ws").exists():
        raise SystemExit(f"{folder / 'ws'} exists already: choose an empty folder")
    world = Bikeshare(folder / "data").build()
    ws = W.init(folder / "ws", world.root, name=name, timezone=timezone, git=False,
                restricted_files=["answer_key.*"], extra={"storage": {"backend": "local"}})
    for f in ("fleet.yaml", "safety.yaml"):
        shutil.copy(CONTRACTS / f, ws.contracts / f)
    raw = yaml.safe_load((FIX / "runtime" / "trips.yaml").read_text())
    raw["kind"] = "dbt"                                  # the kind every supply_chain pipeline is
    raw["destination"].pop("mode", None)
    (ws.contracts / "trips.yaml").write_text(yaml.safe_dump(raw, sort_keys=False))
    shutil.copytree(FIX / "dbt" / "trips", ws.pipelines / "trips", ignore=shutil.ignore_patterns("__pycache__"))
    (ws.pipelines / "trips_dag.py").write_text(dag_file_text("trips"))
    CK.set_time(ws.root, dt.datetime.combine(TEST_DAY + dt.timedelta(days=2), dt.time(12)))
    return ws


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("folder", type=Path)
    ap.add_argument("--name", default="bikeshare_scratch")
    ap.add_argument("--timezone", default="UTC")
    a = ap.parse_args(argv)
    ws = build(a.folder, a.name, a.timezone)
    print(f"workspace {ws.name} at {ws.root} (data {ws.data_root}; storage: this computer)")
    print(f"next: cd {ws.root} && pa up --detach && pa pipelines enable --all")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
