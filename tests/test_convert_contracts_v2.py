"""tools/convert_contracts_v2.py: deterministic, and it reproduces the committed v2 contracts from
the v1 inputs (tests/fixtures/v1). The converter samples one file per JSON source to see which
envelope keys v1 read; a skeleton data root with the same top-level keys stands in for the data."""
import importlib.util
import json
from pathlib import Path

import yaml

from tests.helpers import CONTRACTS, FIXTURES

V1 = FIXTURES / "v1"
TOOL = Path(__file__).parents[1] / "tools" / "convert_contracts_v2.py"


def _tool():
    spec = importlib.util.spec_from_file_location("convert_contracts_v2", TOOL)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    mod.NOTES.clear()
    return mod


def _skeleton(root: Path) -> Path:
    files = {
        "3pl/shipment_events_2026-08-14T00.json": {
            "api_version": "v", "generated_at": "t", "window_start": "a", "window_end": "b",
            "record_count": 0, "events": []},
        "3pl/fleet.json": {"provider": "p", "generated_at": "t", "vehicles": []},
        "iot/devices.json": {"gateway": "g", "generated_at": "t", "devices": []},
    }
    for rel, doc in files.items():
        (root / rel).parent.mkdir(parents=True, exist_ok=True)
        (root / rel).write_text(json.dumps(doc))
    return root


def _convert(tmp_path, out):
    data = _skeleton(tmp_path / "data")
    mod = _tool()
    rc = mod.main(["--contracts", str(V1 / "contracts"), "--old-config", str(V1 / "config.yaml"),
                   "--old-overlay", str(V1 / "detection.yaml"), "--data-root", str(data), "--out", str(out)])
    return rc, list(mod.NOTES)


def test_converter_reproduces_the_committed_v2_contracts(tmp_path):
    rc, notes = _convert(tmp_path, tmp_path / "out")
    assert rc == 0
    # v1 had no shared sources: the v2 contracts are the converter's output with every source that
    # two contracts declare moved to shared/sources.yaml by the second deterministic converter
    from pipeline_agent.contracts import shared
    moved = shared.convert(tmp_path / "out")
    assert moved["errors"] == [] and list(moved["moved"]) == ["crm_sales_orders_csv"]
    got = {p.relative_to(tmp_path / "out").as_posix(): p.read_text() for p in (tmp_path / "out").rglob("*.yaml")}
    want = {p.relative_to(CONTRACTS).as_posix(): p.read_text() for p in CONTRACTS.rglob("*.yaml")}
    assert got == want and "shared/sources.yaml" in got


def test_converter_is_deterministic(tmp_path):
    _convert(tmp_path, tmp_path / "a")
    _convert(tmp_path, tmp_path / "b")
    for p in (tmp_path / "a").glob("*.yaml"):
        assert p.read_text() == (tmp_path / "b" / p.name).read_text()


def test_converter_activates_the_silently_ignored_references_and_reports_them(tmp_path):
    _, notes = _convert(tmp_path, tmp_path / "out")
    ignored = [n for n in notes if "silently ignored" in n]
    assert len(ignored) == 5              # 2 references (4 sides) + the mapping-shaped range check
    po = yaml.safe_load((tmp_path / "out" / "purchase_orders.yaml").read_text())["references"]
    assert po == [{"child": {"source": "erp_purchase_order_lines", "column": "po_id"},
                   "parent": [{"source": "erp_purchase_orders", "column": "po_id"}],
                   "description": po[0]["description"]}]
    wh = yaml.safe_load((tmp_path / "out" / "dim_warehouses.yaml").read_text())["references"]
    assert wh[0]["child"] == {"source": "erp_warehouse_zones", "column": "warehouse_id"}
    assert wh[0]["parent"] == [{"source": "erp_warehouses", "column": "warehouse_id"}]


def test_converter_carries_the_old_shared_settings_into_the_contracts(tmp_path):
    _convert(tmp_path, tmp_path / "out")
    src = {s["id"]: s for p in (tmp_path / "out").glob("*.yaml")
           for s in yaml.safe_load(p.read_text())["sources"]}
    old = yaml.safe_load((V1 / "detection.yaml").read_text())
    for folder, cad in old["cadence"].items():
        for s in src.values():
            if s["path_pattern"].startswith(f"${{DATA_ROOT}}/{folder}/") and s["schedule"]["cadence"] != "static":
                assert s["schedule"]["cadence"] == cad["kind"]
                assert s["schedule"]["available_after_hours"] == cad["available_after_hours"]
    for sid, cols in old["referential"]["known_values"].items():
        assert src[sid]["closed_sets"] == cols
    for sid, col in old["out_of_order"]["time_columns"].items():
        assert src[sid]["ordering"]["time_column"] == col
    for sid, cols in old["key_columns"].items():
        assert src[sid]["critical_columns"] == cols
    for sid, fm in old["formats"].items():
        assert src[sid]["formats"] == fm
    assert src["tpl_shipment_events_json"]["null_tolerance"] == {"notes": 1.0}
    assert src["iot_readings"]["ranges"]["temperature_c"] == {"learn": False, "min": -30, "max": 30}
    assert src["iot_readings"]["series"] == {"entity_column": "device_id", "time_column": "timestamp",
                                             "value_columns": ["temperature_c"]}
    vp = src["manual_vendor_price_sheet"]["ranges"]
    assert vp["unit_price"]["min_exclusive"] == 0 and vp["moq"]["min_exclusive"] == 0
