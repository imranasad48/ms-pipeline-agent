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
        # brief X3, 1.7: a phone shows the map too (it zooms), with the picked item's links as rows under it
        assert shown == (["block", "none"] if width == 1440 else ["block", "block"])
        if width == 1440:
            assert fit



# ------------------------------------------------------------------ brief X3, 1.7: zoom on the map
JS = (ROOT / "pipeline_agent" / "dashboard" / "static" / "app.js").read_text()


def _zoom_page(chrome, tmp_path, width, pick=""):
    w = big(tmp_path, 30)
    html = RM.card(w, False, {"pick": [pick]} if pick else {}).replace("<details", "<details open", 1)
    filler = '<div style="height:1600px"></div>'
    page = (f'<!doctype html><html><head><style>{CSS}</style></head><body><div class="app"><aside class="side"></aside>'
            f'<div class="main"><main class="page">{html}{filler}</main></div></div><script>{JS}</script></body></html>')
    pg = chrome.new_page(viewport={"width": width, "height": 900}, has_touch=True)
    pg.set_content(page)
    return pg


def _state(pg):
    return pg.evaluate("()=>[parseFloat(document.querySelector('[data-zoom]').getAttribute('data-scale')),"
                       "document.querySelector('svg.map').getAttribute('viewBox'), window.scrollY]")


@pytest.mark.parametrize("width", [1440, 390])
def test_the_map_zooms_pans_and_fits_and_a_plain_scroll_still_scrolls_the_page(chrome, tmp_path, width):
    sys.path.insert(0, str(ROOT / "tools"))
    from ui_checks import LAYOUT_JS, faults
    pg = _zoom_page(chrome, tmp_path, width)
    full = _state(pg)[1]
    assert _state(pg)[0] == 1
    assert faults(pg.evaluate(LAYOUT_JS, width)) == []
    pg.click('[data-z="in"]')
    s1 = _state(pg)
    assert s1[0] > 1 and s1[1] != full
    pg.click('[data-z="out"]')
    assert _state(pg)[0] < s1[0]
    pg.click('[data-z="fit"]')
    assert _state(pg)[:2] == [1, full]
    view = pg.locator(".zview").bounding_box()
    cx, cy = view["x"] + view["width"] / 2, view["y"] + min(view["height"] / 2, 300)
    # a plain scroll over the map scrolls the page and leaves the map as it is
    pg.mouse.move(cx, cy)
    pg.mouse.wheel(0, 300)
    pg.wait_for_timeout(200)
    st = _state(pg)
    assert st[0] == 1 and st[2] > 0
    pg.evaluate("()=>window.scrollTo(0,0)")
    view = pg.locator(".zview").bounding_box()
    cx, cy = view["x"] + view["width"] / 2, view["y"] + min(view["height"] / 2, 300)
    # Ctrl + scroll zooms (at the pointer), the page does not move
    pg.mouse.move(cx, cy)
    pg.keyboard.down("Control")
    pg.mouse.wheel(0, -300)
    pg.keyboard.up("Control")
    pg.wait_for_timeout(200)
    z = _state(pg)
    assert z[0] > 1 and z[2] == 0
    # drag pans; it is not a click on the box under it (the address stays)
    url = pg.url
    pg.mouse.move(cx, cy)
    pg.mouse.down()
    pg.mouse.move(cx - 120, cy - 40, steps=6)
    pg.mouse.up()
    d = _state(pg)
    assert d[1] != z[1] and d[0] == z[0] and pg.url == url
    # the keyboard: the map takes the focus; + zooms, an arrow moves it, 0 fits it
    pg.focus(".zview")
    pg.keyboard.press("0")
    assert _state(pg)[:2] == [1, full]
    pg.keyboard.press("+")
    k = _state(pg)
    assert k[0] > 1
    pg.keyboard.press("ArrowRight")
    assert _state(pg)[1] != k[1]
    # two fingers pinch (pointer events of a touch screen)
    pg.keyboard.press("0")
    pg.evaluate("""([x, y]) => { const v = document.querySelector('.zview');
        const ev = (t, id, px) => v.dispatchEvent(new PointerEvent(t, {pointerId: id, pointerType: 'touch', clientX: px, clientY: y, bubbles: true}));
        ev('pointerdown', 1, x - 20); ev('pointerdown', 2, x + 20);
        for (let i = 1; i <= 5; i++) { ev('pointermove', 1, x - 20 - i * 12); ev('pointermove', 2, x + 20 + i * 12); }
        ev('pointerup', 1, x - 80); ev('pointerup', 2, x + 80); }""", [cx, cy])
    assert _state(pg)[0] > 2
    assert faults(pg.evaluate(LAYOUT_JS, width)) == []
    pg.close()


def test_a_new_pick_starts_at_fit_and_the_controls_are_reachable_by_keyboard(chrome, tmp_path):
    pg = _zoom_page(chrome, tmp_path, 1440, pick="t:table_number_07_with_a_rather_long_name")
    assert _state(pg)[0] == 1                                       # the page of a pick is drawn whole
    names = []
    for _ in range(12):
        pg.keyboard.press("Tab")
        names.append(pg.evaluate("()=>document.activeElement.getAttribute('aria-label')||''"))
    assert {"Zoom in", "Zoom out", "Fit the whole map"} <= set(names)
    assert any(n.startswith("The map.") for n in names)
    pg.close()
