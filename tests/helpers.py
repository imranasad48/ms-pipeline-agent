"""Shared test helpers: the supply-chain detection settings as a fixture (the same values the
Nov 28 repo shipped in detection/config.yaml + baselines.yaml), independent of any workspace."""
from pathlib import Path

from pipeline_agent.detection import config as C

FIXTURES = Path(__file__).parent / "fixtures"
OVERLAY = FIXTURES / "detection_supply_chain.yaml"
BASELINES = FIXTURES / "baselines_supply_chain.yaml"
CONTRACTS = FIXTURES / "contracts"


def det_config() -> dict:
    return C.load_config(overlay=OVERLAY, baselines=BASELINES)


def inert_settings(tmp: Path):
    """Healing settings pointing at empty temp paths (for servers whose tests never heal)."""
    from pipeline_agent.healing.settings import Settings
    return Settings(repo_root=tmp, data_root=tmp / "data", incidents_db=tmp / "incidents.db",
                    proposals_dir=tmp / "proposals", warehouse_db=tmp / "wh.db")
