"""The bike-share pipeline as a dbt pipeline, in the rig the Python one is tested in."""
from __future__ import annotations

import shutil
import sys
from pathlib import Path

from pipeline_agent.runtime.storage import open_storage
from tests.runtime.test_incremental import Rig

FIX = Path(__file__).parents[1] / "fixtures" / "bikeshare" / "dbt"


def as_dbt(raw: dict) -> None:
    raw["kind"] = "dbt"
    raw["destination"].pop("mode", None)


class DbtRig(Rig):
    """``loc`` loads the dbt pipeline; ``ref`` loads the Python pipeline from the same files."""

    def __init__(self, tmp: Path, days=None, **kw):
        if days is not None:
            kw["days"] = days
        super().__init__(tmp, "trips", mode="full_refresh", **kw)
        self.py_pipes = self.pipes
        self.pipes = tmp / "dbt_pipelines"
        shutil.copytree(FIX, self.pipes, ignore=shutil.ignore_patterns("__pycache__"))
        self.edit(as_dbt)

    def edit(self, fn) -> None:
        """Change the dbt pipeline's contract only (the Python reference keeps its own)."""
        import yaml

        from pipeline_agent.contracts.schema import validate_contract
        p = self.contracts / "trips.yaml"
        raw = yaml.safe_load(p.read_text())
        fn(raw)
        assert validate_contract(raw) == [], validate_contract(raw)
        p.write_text(yaml.safe_dump(raw, sort_keys=False))

    def run(self, loc=None, pipes=None) -> dict:
        python = loc is self.ref
        for m in [m for m in sys.modules if m.split(".")[0] == "trips"]:
            del sys.modules[m]
        for p in (self.pipes, self.py_pipes):
            while str(p) in sys.path:
                sys.path.remove(str(p))
        return super().run(loc, pipes or (self.py_pipes if python else self.pipes))

    def layer(self, layer: str):
        return open_storage(self.loc.warehouse).sibling(layer)

    def table(self, layer: str, name: str, without=()) -> tuple:
        cols, rows = self.layer(layer).fetch(name)
        keep = [i for i, c in enumerate(cols) if c not in without]
        return [cols[i] for i in keep], sorted((tuple(r[i] for i in keep) for r in rows), key=repr)
