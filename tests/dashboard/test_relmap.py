"""How tables relate (brief X2, the addition): every "points to" line has a check behind it (a
contract's reference check or a dbt relationships test), carried from the sources to the tables built
from them; "built from" comes from the pipelines; the picker picks a table or a source and keeps it
in the address; an unknown pick shows everything; the map fits 1440 and 390 px for 14 and 60 tables;
on a phone the picked item's links are a list."""
from __future__ import annotations

import sys
from pathlib import Path

import pytest

from pipeline_agent.dashboard.ui import relmap as RM

ROOT = Path(__file__).resolve().parents[2]
CSS = (ROOT / "pipeline_agent" / "dashboard" / "static" / "datautonomic.css").read_text()


class FakeWorld:
    """What relmap reads of the World: tables, sources, contracts, root and names."""

    def __init__(self, root, tables, contracts):
        self.root = root
        self.tables = [{"table": t, "pipeline_id": t, "name": t.replace("_", " ").capitalize(), "sources": s}
                       for t, s in tables]
        ids = []
        for _, s in tables:
            ids += [x for x in s if x not in ids]
        self.sources = [{"id": x, "name": x} for x in ids]
        self.contracts = contracts

    def table(self, name):
        return next((t for t in self.tables if t["table"] == name), None)

    def source_name(self, sid):
        return sid.replace("_", " ").capitalize()

    def column_name(self, kind, ident, col):
        return col.replace("_", " ").capitalize()


def ref(child_src, col, parent_src, pcol="id"):
    return {"child": {"source": child_src, "column": col}, "parent": [{"source": parent_src, "column": pcol}]}


def shop(tmp_path):
    tables = [("orders", ["orders_csv"]), ("customers", ["customers_csv"]), ("products", ["products_csv"]),
              ("shipments", ["ship_json", "orders_csv"]), ("zones", ["zones_csv", "warehouses_csv"])]
    contracts = {"orders": {"references": [ref("orders_csv", "customer_id", "customers_csv"),
                                           ref("orders_csv", "product_id", "products_csv"),
                                           ref("orders_csv", "ghost_id", "nobody_builds_this")]},
                 "shipments": {"references": [ref("ship_json", "order_id", "orders_csv"),
                                              ref("ship_json", "warehouse_id", "warehouses_csv"),
                                              ref("customers_csv", "x", "products_csv")]},   # not this table's source
                 "zones": {"references": [ref("zones_csv", "warehouse_id", "warehouses_csv")]}}   # itself: no line
    return FakeWorld(tmp_path, tables, contracts)


def test_every_line_has_a_check_behind_it(tmp_path):
    w = shop(tmp_path)
    L = RM.links(w)
    pairs = {(x["from"]["table"], x["col"], x["to"]["table"]) for x in L["points"]}
    assert pairs == {("orders", "customer_id", "customers"), ("orders", "product_id", "products"),
                     ("shipments", "order_id", "orders"),
                     ("shipments", "warehouse_id", "zones")}   # warehouses_csv builds only zones: carried there
    assert all(x["by"] == "check" for x in L["points"])
    assert ("orders_csv", "shipments") in {(s, t["table"]) for s, t in L["built"]}
    assert len(L["built"]) == 7


def test_a_dbt_relationships_test_is_a_line_too(tmp_path):
    w = shop(tmp_path)
    w.contracts = {}
    d = tmp_path / "dbt" / "models" / "ready"
    d.mkdir(parents=True)
    (d / "schema.yml").write_text("""
version: 2
models:
  - name: shipments
    columns:
      - name: order_id
        tests:
          - relationships: {to: "ref('orders')", field: order_id}
  - name: orders
    columns:
      - name: product_id
        data_tests:
          - relationships:
              arguments: {to: "ref('products')", field: id}
      - name: note
        tests: [not_null]
  - name: products
    columns:
      - name: x
        tests:
          - relationships: {to: "ref('not_a_table')", field: id}
""")
    L = RM.links(w)
    assert {(x["from"]["table"], x["to"]["table"], x["by"]) for x in L["points"]} == {
        ("shipments", "orders", "dbt"), ("orders", "products", "dbt")}


def test_no_check_no_line_and_the_plain_message(tmp_path):
    w = shop(tmp_path)
    w.contracts = {}
    html = RM.card(w, False, {})
    assert '<path class="pt"' not in html and "No table points to another yet" in html
    assert html.count('<path class="bf"') == 7                               # "built from" is still drawn


def test_the_pick_is_kept_in_the_address_and_narrows_the_map(tmp_path):
    w = shop(tmp_path)
    html = RM.card(w, False, {"pick": ["t:orders"], "tab": ["tables"]})
    assert "<details" in html and " open" in html.split(">", 1)[0]
    assert '<option value="t:orders" selected>' in html and "Show everything" in html
    assert 'href="/data?tab=tables#relate"' in html                     # Show everything keeps the rest
    svg = html.split('<svg class="erd map', 1)[1].split("</svg>", 1)[0]
    assert "Orders csv" in svg and "Customers" in svg and "Products" in svg and "Shipments" in svg   # points to it
    assert "Zones" not in svg and "Warehouses csv" not in svg
    assert 'href="/data?tab=tables&amp;pick=s%3Aorders_csv#relate"' in svg      # pressing a box picks it
    lst = html.split('<div class="mapnarrow">', 1)[1]
    assert "a table it points to by Customer id" in lst and "points to it by Order id" in lst
    src = RM.card(w, False, {"pick": ["s:orders_csv"]})
    s_svg = src.split('<svg class="erd map', 1)[1].split("</svg>", 1)[0]
    assert "Orders" in s_svg and "Shipments" in s_svg and "Customers" not in s_svg and 'class="pt"' not in s_svg
    unknown = RM.card(w, False, {"pick": ["t:nope"]})
    assert '<option value="" selected>Everything</option>' in unknown and "Show everything" not in unknown


def big(tmp_path, n):
    tables = [(f"table_number_{i:02d}_with_a_rather_long_name", [f"source_{i:02d}"] + ([f"source_{i - 1:02d}"] if i % 3 == 0 and i else []))
              for i in range(n)]
    contracts = {t: {"references": [ref(s[0], "ref_id", f"source_{(i * 7) % n:02d}")]} for i, (t, s) in enumerate(tables)}
    return FakeWorld(tmp_path, tables, contracts)


@pytest.fixture(scope="module")
def chrome():
    pw = pytest.importorskip("playwright.sync_api")
    try:
        p = pw.sync_playwright().start()
        b = p.chromium.launch(channel="chrome", headless=True)
    except Exception as ex:                                            # noqa: BLE001
        pytest.skip(f"no Chrome: {ex}")
    yield b
    b.close()
    p.stop()


@pytest.mark.parametrize("n", [14, 60])
@pytest.mark.parametrize("pick", ["", "t:table_number_07_with_a_rather_long_name"])
def test_the_map_fits_at_1440_and_390(chrome, tmp_path, n, pick):
    sys.path.insert(0, str(ROOT / "tools"))
    from ui_checks import LAYOUT_JS, faults
    w = big(tmp_path, n)
    html = RM.card(w, False, {"pick": [pick]} if pick else {}).replace("<details", "<details open", 1)
    page = (f'<!doctype html><html><head><style>{CSS}</style></head><body><div class="app"><aside class="side"></aside>'
            f'<div class="main"><main class="page">{html}</main></div></div></body></html>')
    for width in (1440, 390):
        pg = chrome.new_page(viewport={"width": width, "height": 900})
        pg.set_content(page)
        r = pg.evaluate(LAYOUT_JS, width)
        shown = pg.evaluate("()=>[getComputedStyle(document.querySelector('.mapwide')).display, getComputedStyle(document.querySelector('.mapnarrow')).display]")
        fit = pg.evaluate("()=>{const s=document.querySelector('svg.map').getBoundingClientRect(), c=document.querySelector('#relate').getBoundingClientRect(); return s.width<=c.width+1}")
        pg.close()
        assert faults(r) == [], (n, pick, width, faults(r))
        assert shown == (["block", "none"] if width == 1440 else ["none", "block"])
        if width == 1440:
            assert fit
