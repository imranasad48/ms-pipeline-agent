"""Brief X7, part 2: a page keeps itself current. It asks a cheap address whether what it shows has
changed, and changes only the parts that did: nothing typed, opened or loaded is lost and nothing jumps."""
from __future__ import annotations

import json
import statistics
import time
import urllib.request
from pathlib import Path

import pytest

from pipeline_agent.dashboard import flash as FL
from pipeline_agent.dashboard.ui import model as M
from pipeline_agent.state import Store
from tests.dashboard.test_ui import get, system  # noqa: F401
from tests.dashboard.test_x2_stage2 import chrome  # noqa: F401

APP_JS = Path(M.__file__).resolve().parent.parent / "static" / "app.js"
LIVE = ("/", "/activity", "/dashboards")


def raw(s, path, headers=None):
    with urllib.request.urlopen(urllib.request.Request(f"http://127.0.0.1:{s.port}{path}", headers=headers or {}), timeout=30) as r:
        return r.read().decode()


def fresh(s):
    return json.loads(raw(s, "/fresh"))


def found(s, iid="inc_ffff0001", check="nulls.spike:minutes", period="2027-03-09"):
    Store(s.ws.root / "state" / "incidents.db").insert_incident(
        pipeline_id="trips", source_id="trips", check_id=check, period=period, severity="critical", check_family="nulls",
        files=[f"trips_{period}.csv"], incident_id_=iid, detected_at="2027-03-10T00:00:00", observed={})
    Store(s.ws.root / "state" / "incidents.db").transition(iid, "escalated", "a person must decide")
    return iid


def test_the_pages_that_change_say_what_they_were_made_from(system):
    for p in LIVE:
        page = raw(system, p)
        assert "data-live" in page and f'data-version="{fresh(system)["v"]}"' in page, p
    assert "data-live" not in raw(system, "/settings") and "data-version" in raw(system, "/settings")
    js = APP_JS.read_text()
    assert "document.hidden" in js.split("A page keeps itself current")[1]


def test_the_word_changes_when_something_does_and_not_before(system):
    a = fresh(system)["v"]
    assert a and fresh(system)["v"] == a
    iid = found(system)
    b = fresh(system)["v"]
    assert b != a
    d = system.ws.root / "dashboards"
    d.mkdir(exist_ok=True)
    (d / "drafting.json").write_text("{}")
    assert fresh(system)["v"] != b
    assert "data-live" in raw(system, f"/evidence/{iid}")


def test_the_answer_is_cheap_and_reads_no_records_and_no_warehouse(system, monkeypatch):
    raw(system, "/")

    def no(*a, **k):
        raise AssertionError("a gathering, or a warehouse query")
    monkeypatch.setattr(M, "World", no)
    from pipeline_agent.runtime import storage as ST
    monkeypatch.setattr(ST, "read", no)
    monkeypatch.setattr(ST, "open_storage", no)
    took = []
    for _ in range(15):
        t = time.perf_counter()
        fresh(system)
        took.append(time.perf_counter() - t)
    assert statistics.median(took) < 0.1


def test_a_page_asking_for_itself_does_not_take_the_message_of_a_button(system):
    cookie = FL.put("Closed, with your name.", False).split(";")[0]
    assert "Closed, with your name." not in raw(system, "/", {"Cookie": cookie, "X-Refresh": "1"})
    assert "Closed, with your name." in raw(system, "/", {"Cookie": cookie})


@pytest.fixture
def tab(system, chrome):  # noqa: F811
    ctx = chrome.new_context(viewport={"width": 1440, "height": 700})
    pg = ctx.new_page()
    pg.asked = []
    pg.set_default_timeout(5000)
    pg.on("request", lambda r: "/static/" in r.url or pg.asked.append(r.url.split(str(system.port))[1]))
    out = []
    pg.on("request", lambda r: out.append(r))
    pg.on("requestfinished", lambda r: r in out and out.remove(r))
    pg.on("requestfailed", lambda r: r in out and out.remove(r))
    pg.clock.install()

    def turn(n=1):
        """Ten seconds of the page's own clock, then every answer it asked for (quiet for a third of a second)."""
        for _ in range(n):
            pg.clock.run_for(10_500)
            quiet, end = time.monotonic(), time.monotonic() + 20
            while time.monotonic() - quiet < 0.35 and time.monotonic() < end:
                pg.evaluate("1")                                   # lets the events of the browser in
                time.sleep(0.03)
                quiet = time.monotonic() if out else quiet
    pg.turn = turn
    pg.at = lambda p: (pg.goto(f"http://127.0.0.1:{system.port}{p}"), pg.evaluate("window.here=1"), pg.asked.clear())
    yield pg
    ctx.close()


def test_home_shows_a_new_finding_without_a_reload(system, tab):
    tab.at("/")
    tab.turn()
    assert tab.asked == ["/fresh"]                                 # nothing changed: nothing else is read
    found(system)
    M.HD.clear_cache()
    tab.turn(2)
    assert "minutes" in tab.locator("#needs").inner_text().lower() and tab.evaluate("window.here") == 1
    assert tab.locator(".top .iconbtn .n").inner_text() == "1" and tab.locator('.nav a[href="/activity"] .ct').inner_text() == "1"


def test_a_page_that_does_not_update_itself_still_has_a_true_bell(system, tab):
    tab.at("/settings")
    found(system)
    M.HD.clear_cache()
    tab.turn(2)
    assert tab.locator(".top .iconbtn .n").inner_text() == "1" and tab.evaluate("window.here") == 1
    assert "/fresh/frame" in tab.asked and "/settings" not in tab.asked


def test_what_a_person_typed_stays_while_the_page_around_it_changes(system, tab):
    iid = found(system)
    tab.at(f"/evidence/{iid}")
    ask = tab.locator("details.ask", has=tab.locator("textarea")).first
    ask.locator("summary").click()
    box = ask.locator("textarea")
    box.fill("the sensor was replaced")
    found(system, "inc_ffff0002", "schema.new_column:colour", "2027-03-10")
    Store(system.ws.root / "state" / "incidents.db").note(iid, "a second look found the same")
    M.HD.clear_cache()
    tab.turn(2)
    assert tab.locator(".top .iconbtn .n").inner_text() == "2" and "a second look found the same" in tab.locator("main").inner_text()
    assert box.input_value() == "the sensor was replaced" and box.is_visible()
    # and when the thing itself is settled elsewhere, the page says so and the words are still there
    Store(system.ws.root / "state" / "incidents.db").transition(iid, "resolved", "gone", resolution="condition_gone")
    M.HD.clear_cache()
    tab.turn(2)
    assert "went away by itself" in tab.locator("main").inner_text() and box.input_value() == "the sensor was replaced"


def test_a_row_a_person_opened_stays_open_and_a_new_one_comes_above_it(system, tab):
    found(system)
    tab.at("/activity")
    tab.locator("#activity-list details.opn > summary").first.click()
    found(system, "inc_ffff0002", "volume.row_count", "2027-03-10")
    M.HD.clear_cache()
    tab.turn(2)
    rows = tab.locator("#activity-list details.opn")
    assert rows.count() == 2
    assert {rows.nth(i).locator(".ttl").first.inner_text().split(":")[0]: rows.nth(i).evaluate("e=>e.open") for i in range(2)} == {
        "More empty values than usual": True, "Unusual number of rows": False}


def test_the_place_a_person_reads_at_does_not_move(system, tab):
    tab.set_viewport_size({"width": 1440, "height": 420})
    tab.at("/activity")
    tab.evaluate("document.querySelector('.app').insertAdjacentHTML('afterend','<div style=\"height:3000px\"></div>')")
    tab.evaluate("window.kept=[...document.querySelectorAll('main .row')].pop();window.scrollTo(0,kept.getBoundingClientRect().top-100)")
    was = tab.evaluate("kept.getBoundingClientRect().top")
    assert tab.evaluate("scrollY") > 50
    found(system)                                                  # its row comes above what is being read
    M.HD.clear_cache()
    tab.turn(2)
    assert "minutes" in tab.locator("#activity-list").inner_text().lower()
    assert tab.evaluate("kept.isConnected") and abs(tab.evaluate("kept.getBoundingClientRect().top") - was) <= 2


def test_a_tab_nobody_looks_at_asks_nothing(system, tab):
    tab.at("/")
    tab.evaluate("Object.defineProperty(document,'hidden',{configurable:true,get:()=>true})")
    tab.turn(4)
    assert tab.asked == []
    tab.evaluate("Object.defineProperty(document,'hidden',{configurable:true,get:()=>false});document.dispatchEvent(new Event('visibilitychange'))")
    tab.wait_for_load_state("networkidle")
    assert "/fresh" in tab.asked


def test_a_checking_tool_s_mark_stays_on_a_control_through_a_refresh(system, tab):
    """Seen on supply_chain: tools/ui_clickthrough.py marks each control (data-ct); a refresh between the mark
    and the press took it off, and the press waited 5 s for a control that was there."""
    tab.goto(f"http://127.0.0.1:{system.port}/")
    tab.evaluate("document.querySelectorAll('a').forEach((x,i)=>x.setAttribute('data-ct',i))")
    n = tab.locator("main a[data-ct]").count()
    found(system)
    tab.turn()
    assert n and tab.locator("main a[data-ct]").count() >= n
