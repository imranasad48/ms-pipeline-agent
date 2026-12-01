"""Shared test helpers: the package's generic detection config, learned values in the shape
`pa learn` writes, and the supply-chain v2 contracts as a fixture, independent of any workspace."""
from pathlib import Path

from pipeline_agent.detection import config as C

FIXTURES = Path(__file__).parent / "fixtures"
CONTRACTS = FIXTURES / "contracts"


def det_config() -> dict:
    """Package defaults only (generic thresholds), nothing learned."""
    return C.load_config(workspace=False)


def set_learned(cfg: dict, source_id: str, periods: int = 30, row_count=None, null_rates=None,
                value_ranges=None, closed_sets=None, series=None, unchanged_runs=None) -> dict:
    """Install learned values for one source, as detection/learn.py writes them.

    row_count=(min, max); null_rates={col: rate}; value_ranges={col: (min, max)};
    closed_sets={col: [values]}; series=(interval_minutes, [always-on entities]);
    unchanged_runs=longest. ``periods`` = how many periods each value was learned from."""
    vals: dict = {}
    if row_count is not None:
        vals["row_count"] = {"min": row_count[0], "max": row_count[1], "periods": periods}
    if null_rates is not None:
        vals["null_rates"] = {"rates": dict(null_rates), "periods": periods}
    if value_ranges is not None:
        vals["value_ranges"] = {"columns": {c: {"min": lo, "max": hi, "periods": periods}
                                            for c, (lo, hi) in value_ranges.items()}}
    if closed_sets is not None:
        vals["closed_sets"] = {"columns": {c: {"values": list(v), "closed": True, "periods": periods}
                                           for c, v in closed_sets.items()}}
    if series is not None:
        vals["series"] = {"interval_minutes": series[0], "always_on_entities": list(series[1]),
                          "periods": periods}
    if unchanged_runs is not None:
        vals["unchanged_runs"] = {"longest": unchanged_runs, "periods": periods}
    doc = cfg.setdefault("learned", {}).setdefault(source_id, {"source_id": source_id, "values": {}})
    doc["values"].update(vals)
    return doc


def inert_settings(tmp: Path):
    """Healing settings pointing at empty temp paths (for servers whose tests never heal)."""
    from pipeline_agent.healing.settings import Settings
    return Settings(repo_root=tmp, data_root=tmp / "data", incidents_db=tmp / "incidents.db",
                    proposals_dir=tmp / "proposals", warehouse_db=tmp / "wh.db")
