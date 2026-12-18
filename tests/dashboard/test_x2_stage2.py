"""Brief X2, stage 2 on the bike-share fixture: Preview rows (D6), sorting Pipelines by its headers
(D14), Incidents under column headers with More filters (D15), a proposal group opened in the list
(D16), Policy changes held in one Save / Discard bar with a reset per changed rule (D19)."""
from __future__ import annotations

import re

import pytest

from pipeline_agent import treatment as T
from tests.dashboard.test_ui import ENG, get, post, system  # noqa: F401  (fixture re-use)


def test_preview_rows_reads_the_first_rows_without_a_query(system):
    s = system
    page = get(s, "/data/trips")[1]
    assert 'href="/data/trips?preview=1#preview"' in page and 'id="preview"' not in page   # only when asked
    code, html = get(s, "/data/trips?preview=1")
    assert code == 200 and 'id="preview"' in html and "read without running a query" in html
    body = html.split('id="preview"', 1)[1].split("</details>", 1)[0]
    assert 0 < body.count("<tr") - 1 <= 20
    if "Next columns" in body:
        assert "Columns 1–6 of" in body
        nxt = get(s, "/data/trips?preview=1&pcol=6")[1]
        assert "Columns 7–" in nxt and "Previous columns" in nxt


def test_data_rows_carry_a_chevron(system):
    html = get(system, "/data")[1]
    row = re.search(r'<a class="row" href="/data/trips">.*?</a>', html, flags=re.S).group(0)
    assert 'class="i chev"' in row


def test_pipelines_sort_by_pressing_a_header(system):
    s = system
    html = get(s, "/pipelines", ENG)[1]
    heads = re.findall(r'<th class="sort link([^"]*)" aria-sort="(\w+)"><a href="([^"]+)">([^<]+)</a>', html)
    assert [h[3] for h in heads] == ["Pipeline", "Sources", "Schedule", "Checks", "Last new data", "Rows", "State"]
    assert all(h[1] == "none" for h in heads)
    by_pid = dict((h[3], h[2]) for h in heads)
    assert by_pid["Pipeline"] == "/pipelines?sort=pipeline" and by_pid["Rows"] == "/pipelines?sort=-rows"
    asc = get(s, "/pipelines?sort=pipeline", ENG)[1]
    assert 'aria-sort="ascending"><a href="/pipelines?sort=-pipeline">Pipeline' in asc
    desc = get(s, "/pipelines?sort=-pipeline", ENG)[1]
    assert 'aria-sort="descending"><a href="/pipelines?sort=pipeline">Pipeline' in desc
    assert "Sort</span>" not in html                                  # the old Sort menu is gone


def test_incidents_are_a_table_with_more_filters(system):
    s = system
    s.store.insert_incident(pipeline_id="trips", source_id="rides", check_id="volume.row_count", period="2026-08-14",
                            status="escalated")
    html = get(s, "/incidents", ENG)[1]
    head = html.split('<div class="gh"', 1)[1].split("</div>", 1)[0]
    for col in ("When", "Severity", "What was seen", "Pipeline · source", "State"):
        assert f"<span>{col}</span>" in head
    assert 'class="opn grow-t' in html and 'data-l="Severity"' in html
    assert "More filters" in html and 'name="family"' in html and 'name="source"' in html and 'name="since"' in html
    assert "<details class=\"morefilt\">" in html                       # closed until a filter of it is used
    assert '<details class="morefilt" open>' in get(s, "/incidents?source=rides", ENG)[1]
    assert "volume.row_count" not in get(s, "/incidents?source=nobody", ENG)[1].split('id="inc-list"', 1)[1]


def test_policy_changes_wait_for_save_and_reset_goes_back_to_the_default(system):
    s = system
    html = get(s, "/rules", ENG)[1]
    assert '<form id="policyform" method="post" action="/policy/save">' in html and 'id="savebar" hidden' in html
    assert "data-autosubmit" not in html.split('id="rules-list"', 1)[1].split("</div></details>", 1)[0]
    pol = T.load(s.ws.root)
    row = next(r for r in pol.table() if r["kind"] == "volume.row_count")
    other = next(t for t in row["choices"] if t != row["treatment"])
    # nothing changed: nothing saved
    status, where, msg, err, _ = post(s, "/policy/save", back="/rules", **{"t:volume.row_count": row["treatment"]})
    assert "Nothing to save" in msg and not err
    status, where, msg, err, _ = post(s, "/policy/save", back="/rules", **{"t:volume.row_count": other})
    assert where == "/rules" and not err and msg.startswith("Saved 1 change")
    assert T.load(s.ws.root).kinds["volume.row_count"] == other
    html = get(s, "/rules", ENG)[1]
    assert 'name="reset" value="volume.row_count"' in html and "changed from default · reset" in html
    status, where, msg, err, _ = post(s, "/policy/save", back="/rules", reset="volume.row_count",
                                      **{"t:volume.row_count": row["default"]})
    assert not err and "(the default)" in msg and "volume.row_count" not in T.load(s.ws.root).kinds
    status, where, msg, err, _ = post(s, "/policy/save", back="/rules", **{"t:volume.row_count": "explode"})
    assert err and "volume.row_count" not in T.load(s.ws.root).kinds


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


def test_the_save_bar_in_a_browser(system, chrome):
    s = system
    ctx = chrome.new_context(viewport={"width": 1440, "height": 900})
    ctx.add_cookies([{"name": list(ENG.values())[0].split("=")[0], "value": "1", "url": f"http://127.0.0.1:{s.port}"}])
    pg = ctx.new_page()
    pg.goto(f"http://127.0.0.1:{s.port}/rules")
    sel = pg.locator('select[name="t:volume.row_count"]')
    sel.evaluate("s=>{for(let d=s.closest('details');d;d=d.parentElement.closest('details'))d.open=true}")
    was = sel.input_value()
    other = next(o for o in sel.locator("option").evaluate_all("os=>os.map(o=>o.value)") if o != was)
    assert pg.locator("#savebar").is_hidden()
    sel.select_option(other)
    assert pg.locator("#savebar").is_visible() and pg.locator("#savebar .n").inner_text() == "1 unsaved change"
    pg.locator("[data-discard]").click()
    assert pg.locator("#savebar").is_hidden() and sel.input_value() == was
    assert "volume.row_count" not in T.load(s.ws.root).kinds          # nothing was saved meanwhile
    sel.select_option(other)
    with pg.expect_navigation():
        pg.locator('#savebar button[type="submit"]').click()
    assert T.load(s.ws.root).kinds["volume.row_count"] == other and "Saved 1 change" in pg.content()
    pg.locator('select[name="t:volume.row_count"]').evaluate("s=>{for(let d=s.closest('details');d;d=d.parentElement.closest('details'))d.open=true}")
    pg.locator('[data-reset][value="volume.row_count"]').click()
    assert pg.locator("#savebar .what").inner_text().endswith("(default)")
    with pg.expect_navigation():
        pg.locator('#savebar button[type="submit"]').click()
    assert "volume.row_count" not in T.load(s.ws.root).kinds
    ctx.close()


# ------------------------------------------------------------------ D18, D20, D7/D17, Home
def test_business_rules_have_three_parts_with_the_same_forms(system):
    s = system
    html = get(s, "/rules?tab=business", ENG)[1]
    for part in ("Rules", "Alerts", "Rule changes"):
        assert f">{part}" in html
    assert "Add rule" in html and 'action="/business/rule"' in html and 'name="message"' in html
    assert "No business rule yet." in html
    assert "No business alert here." in get(s, "/rules?tab=business&s=alerts", ENG)[1]
    assert "No rule has been added yet." in get(s, "/rules?tab=business&s=changes", ENG)[1]
    status, where, msg, err, _ = post(s, "/business/close", back="/rules?tab=business&s=alerts")
    assert err and "Tick at least one alert" in msg                     # nothing ticked: nothing closed


def test_governance_audit_has_four_parts_and_the_trail_is_decisions_only(system):
    s = system
    for part, words in (("", "Find a contract"), ("&s=provenance", "trips"), ("&s=guarantees", "It never does"),
                        ("&s=trail", "No decision recorded yet.")):
        html = get(s, "/rules?tab=audit" + part, ENG)[1]
        assert words in html, part
    g = get(s, "/rules?tab=audit&s=guarantees", ENG)[1]
    assert g.count('class="gcard"') >= 5 and "Where the code enforces it" in g
    assert "trips" in get(s, "/rules?tab=audit&q=trips", ENG)[1]
    assert "No contract matches." in get(s, "/rules?tab=audit&q=nothing-like-this", ENG)[1]


def test_ingestion_has_sources_as_a_section_and_engineers_the_coverage(system):
    s = system
    plain = get(s, "/health/ingestion")[1]
    assert '<details class="card sect" id="sources">' in plain and "Coverage: which checks" not in plain
    assert '<details class="card sect" open id="sources">' in get(s, "/health/ingestion?state=late")[1]
    eng = get(s, "/health/ingestion", ENG)[1]
    assert "Coverage: which checks watch which source" in eng and 'class="hm fit cov"' in eng and 'class="x"' in eng


def test_home_vitals_draw_trends_only_from_what_is_recorded(system):
    from pipeline_agent.dashboard.ui import home as H
    from pipeline_agent.dashboard.ui import model as M
    from pipeline_agent.dashboard.data import Paths
    from pipeline_agent.dashboard.ui import kit as K
    w = M.world(Paths.from_workspace(system.ws))
    tr = H.trends(w)
    for k, vals in tr.items():
        assert len(vals) in (0, H.TREND_DAYS), k
    assert K.spark([None, None, 3]) == "" and K.spark([]) == ""       # under two recorded days: no line
    assert "<polyline" in K.spark([1, None, 2])


def test_the_checked_pill_is_on_every_page_of_the_running_service(system):
    s = system
    s.store.set_meta("last_pass_at", __import__("datetime").datetime.now().isoformat(timespec="seconds"))
    for path, h in (("/", None), ("/data", None), ("/activity", None), ("/governance", None), ("/settings", None),
                    ("/incidents", ENG), ("/pipelines", ENG), ("/rules", ENG), ("/data/trips", None)):
        assert "Checked " in get(s, path, h)[1].split("</header>", 1)[0], path
