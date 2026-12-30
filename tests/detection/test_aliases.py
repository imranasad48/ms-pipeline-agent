"""Detection honours a declared other name of a column (`aliases`, brief T2): a file that delivers
the column under that name raises nothing; without the declaration the finding says which column is gone and which is new."""
from __future__ import annotations

import yaml

from pipeline_agent.detection.manifest import load_manifest

from .conftest import CSV_COLS


def test_a_declared_other_name_is_not_missing_new_or_renamed(world):
    world.write_csv(header=[("qty" if c == "quantity" else c) for c in CSV_COLS])
    assert world.check_ids() == {"schema.columns_changed"}
    raw = yaml.safe_load((world.root / "manifest.yaml").read_text())
    raw["sources"][0]["aliases"] = {"quantity": ["qty"]}
    (world.root / "manifest.yaml").write_text(yaml.safe_dump(raw, sort_keys=False))
    world.manifest = load_manifest(world.root / "manifest.yaml", world.cfg)
    assert world.check_ids() == set()
