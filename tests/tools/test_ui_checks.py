"""tools/ui_checks.py finds each layout fault it is for (brief X2, stage 1 items 2 and 3): a page made
with one fault of each kind, drawn by the Chrome on this computer, is reported for each; a clean page
is not. Skipped where Chrome or Playwright is not there."""
from __future__ import annotations

import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "tools"))
CSS = (Path(__file__).resolve().parents[2] / "pipeline_agent" / "dashboard" / "static" / "datautonomic.css").read_text()

BAD = """
<div class="app"><aside class="side"></aside><div class="main"><main class="page">
 <section class="card"><div class="hd"><h2>Arrival by source</h2></div>
   <div class="bd"><div class="hm" style="--n:90;max-width:none">""" + "".join('<span class="c ok"></span>' for _ in range(91)) + """</div></div></section>
 <div class="rows">
   <div class="row" style="width:600px"><div class="grow"><div class="ttl">A</div></div>
     <div class="end" style="display:block;width:140px"><button class="btn sm" style="white-space:normal;width:90px">Close all its open alerts</button>
     <button class="btn sm">Remove rule</button></div></div>
   <div class="row"><div class="grow"><div class="ttl">B</div></div></div>
   <div class="row"><div class="grow"><div class="ttl">C</div></div></div>
   <div class="row" style="height:300px"><div class="grow"><div class="ttl">D</div></div></div>
 </div>
 <p><button class="copy" type="button" data-copy="x"><svg width="10" height="10"></svg></button></p>
 <p style="position:relative;height:40px"><a class="btn" style="position:absolute;left:0">One</a><a class="btn" style="position:absolute;left:10px">Two</a></p>
 <p><button class="btn" type="button"></button></p>
 <div style="width:2000px">wide</div>
</main></div></div>"""

GOOD = """<div class="app"><aside class="side"></aside><div class="main"><main class="page"><section class="card"><div class="hd"><h2>Fine</h2></div>
<div class="bd"><div class="bt"><button class="btn sm">Close open alerts</button><button class="btn sm ghost">Remove rule</button></div></div></section></main></div></div>"""


@pytest.fixture(scope="module")
def chrome():
    pw = pytest.importorskip("playwright.sync_api")
    try:
        p = pw.sync_playwright().start()
        b = p.chromium.launch(channel="chrome", headless=True)
    except Exception as ex:                                    # noqa: BLE001
        pytest.skip(f"no Chrome: {ex}")
    yield b
    b.close()
    p.stop()


def _check(b, html, width=1440):
    from ui_checks import LAYOUT_JS
    pg = b.new_page(viewport={"width": width, "height": 900})
    pg.set_content(f"<!doctype html><html><head><style>{CSS}</style></head><body>{html}</body></html>")
    out = pg.evaluate(LAYOUT_JS, width)
    pg.close()
    return out


def test_each_fault_is_found(chrome):
    from ui_checks import faults
    r = _check(chrome, BAD)
    assert r["sideways"] > 0
    assert r["wide_boxes"], "the arrival grid wider than its card"
    assert r["wrapped"] and "Close all its open alerts" in r["wrapped"][0]["text"]
    assert r["stacked"]
    assert r["overlap"]
    assert r["blank"]
    assert r["unstyled"]
    assert r["uneven"]
    assert len(faults(r)) >= 8


def test_a_clean_page_has_none(chrome):
    from ui_checks import faults
    assert faults(_check(chrome, GOOD)) == []
    assert faults(_check(chrome, GOOD, 390)) == []


BROKEN = """<div class="app"><aside class="side"></aside><div class="main"><main class="page"><section class="card">
<div class="bd"><table><tr><td style="width:62px;word-break:break-all;font-size:14px">Confirmed</td><td>Owner</td></tr></table>
<div class="rows"><div class="row"><div class="grow"><div class="ttl">A fix</div><div class="sub">p-1 · ready since </div></div></div></div>
<p class="muted">Owner:</p>
</div></section></main></div></div>"""

FINE = """<div class="app"><aside class="side"></aside><div class="main"><main class="page"><section class="card">
<div class="bd"><table><tr><td style="white-space:nowrap">Confirmed</td><td>Owner</td></tr></table>
<p>A long sentence that wraps onto the next line between words, as text does, in a narrow box of words.</p>
<div class="rows"><div class="row"><div class="grow"><div class="ttl">A fix</div><div class="sub">p-1 · ready since 09:12</div></div></div></div>
<table><tr><td>Rows</td><td>—</td></tr><tr><td>Loaded at</td><td>timestamp</td></tr></table>
<p class="muted">Prompt:</p><blockquote>Load the batches, one row per batch.</blockquote>
</div></section></main></div></div>"""


HOLLOW = """<div class="app"><aside class="side"></aside><div class="main"><main class="page"><section class="card">
<div class="rows"><div class="row" style="flex-direction:column;align-items:flex-start;height:260px"><div class="grow" style="flex:1 1 0">
<div class="ttl">Rides</div><div class="sub">7 charts</div></div><div class="end"><span class="chip">Live</span></div></div>
<div class="row dash"><div class="grow"><div class="ttl">Rides</div>
<div class="sub">7 charts</div></div><div class="end"><span class="chip">Live</span></div></div></div></section></main></div></div>"""


def test_a_row_with_an_empty_band_inside_it_is_found(chrome):
    """Brief X3, stage 5: a stacked dashboard row whose text part grew, leaving an empty band above its actions
    (at 390 px `.row .grow{flex:1 1 220px}` made it 220 px tall); the row as the page draws it now has none."""
    r = _check(chrome, HOLLOW, 390)
    assert len(r["hollow"]) == 1 and r["hollow"][0]["gap"] > 100 and r["hollow"][0]["text"].startswith("Rides")


def test_a_word_broken_in_the_middle_and_a_label_without_its_value_are_found(chrome):
    """Brief X3, 1.6: "Confirme / d" in the decision record, "ready since" with no time."""
    from ui_checks import faults
    r = _check(chrome, BROKEN)
    assert r["broken_words"] and r["broken_words"][0]["word"] == "Confirmed"
    assert r["dangling"] and r["dangling"][0]["text"].endswith("ready since")
    assert any(d["text"] == "Owner:" for d in r["dangling"])          # a label with nothing after it
    f = _check(chrome, FINE)
    assert not f["broken_words"] and not f["dangling"], (f["broken_words"], f["dangling"])
    assert faults(_check(chrome, FINE, 390)) == []
