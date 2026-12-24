"""Brief X2, stage 3: the assistant's rules, with a stand-in agent (tests/assistant/standin.py).

No changing tool · each action only on Confirm, once · the never-list refused · unknown ids and
figures no tool gave dropped · everything recorded and in the decision record · one session per
conversation · no API key · the panel on every page."""
from __future__ import annotations

import hashlib
import inspect
import json
import sys
import urllib.request
from pathlib import Path

import pytest

from pipeline_agent.assistant import actions as A
from pipeline_agent.assistant import check as C
from pipeline_agent.assistant import record as R
from pipeline_agent.assistant import session as S
from pipeline_agent.assistant import tools as TL
from pipeline_agent.dashboard import asstroutes as AR
from pipeline_agent.dashboard.data import Paths
from pipeline_agent.dashboard.ui import model as M
from tests.dashboard.test_ui import ENG, get, post, system  # noqa: F401

STANDIN = str(Path(__file__).with_name("standin.py"))


@pytest.fixture
def asst(system, monkeypatch):                                          # noqa: F811
    monkeypatch.setattr(S, "ARGV", [sys.executable, STANDIN])
    monkeypatch.setenv("ANTHROPIC_API_KEY", "sk-never-used")             # it must not reach the session
    AR._BOX.clear()
    root = Path(system.ws.root)
    (root / "assistant").mkdir(exist_ok=True)
    system.script = lambda doc: (root / "assistant" / "standin.json").write_text(json.dumps(doc))
    system.root = root
    yield system
    for a in AR._BOX.values():
        a.close_all()
    AR._BOX.clear()


def ask(s, conv, q):
    req = urllib.request.Request(f"http://127.0.0.1:{s.port}/assistant/ask", method="POST",
                                 headers={"Accept": "application/json"},
                                 data=urllib.parse.urlencode({"c": conv, "q": q}).encode())
    with urllib.request.urlopen(req, timeout=120) as r:
        return json.loads(r.read())


def confirm(s, conv, card, do="confirm"):
    req = urllib.request.Request(f"http://127.0.0.1:{s.port}/assistant/confirm", method="POST",
                                 headers={"Accept": "application/json"},
                                 data=urllib.parse.urlencode({"c": conv, "card": card, "do": do}).encode())
    with urllib.request.urlopen(req, timeout=120) as r:
        return json.loads(r.read())


def world(s):
    return M.world(Paths.from_workspace(s.ws))


def closable(w):
    from pipeline_agent.dashboard.ui.acts import owned_of
    from pipeline_agent.lifecycle import person_can
    return next(i for i in w.incidents if person_can(i, owned_of(w, i["incident_id"]))["close"] is None)


def last(s, conv, typ):
    return [x for x in R.read(s.root, conv) if x["type"] == typ]


CONV = "0123456789abcdef"


def _digest(root: Path) -> str:
    h = hashlib.sha256()
    for p in sorted(root.rglob("*")):
        if p.is_file() and "assistant" not in p.parts and p.suffix not in (".log", ".pyc") and "logs" not in p.parts:
            h.update(str(p).encode())
            h.update(p.read_bytes())
    return h.hexdigest()


# ------------------------------------------------------------------ the tools
def test_every_tool_only_reads_and_none_opens_the_answer_key(asst):
    s = asst
    w = world(s)
    before = _digest(s.root)
    iid = w.incidents[0]["incident_id"]
    for name, (_, _, spec) in TL.TOOLS.items():
        args = {"incident_id": iid} if "incident_id" in spec else {"table": w.tables[0]["table"]} if name == "table" else (
            {"table": "trips", "measure": {"kind": "count"}} if name == "measure" else {})
        if "proposal_id" in spec:                                       # nothing waits here: it says so (see below)
            assert "error" in TL.run(w, name, {"proposal_id": "p-00000000-20260101000000"})
            continue
        out = TL.run(w, name, args)
        assert isinstance(out, dict) and "error" not in out, (name, out)
        assert "page" in out, name
    assert _digest(s.root) == before                                    # nothing changed
    src = "".join(inspect.getsource(m) for m in (TL, A, C, R, S))
    assert "error_manifest" not in src and "manifest.json" not in src
    main = Path(TL.__file__).with_name("__main__.py").read_text()
    assert "tools=[]" in main and 'allowed = [f"mcp__data__{n}" for n in TL.TOOLS] + ["mcp__data__answer"]' in main
    assert "permission_mode=\"dontAsk\"" in main


# ------------------------------------------------------------------ one session per conversation, no key
def test_one_session_per_conversation_and_no_api_key(asst):
    s = asst
    s.script({"a": {"tools": [["overview", {}]], "reply": {"text": "Fine."}},
              "b": {"tools": [], "reply": {"text": "Still fine."}}})
    ask(s, CONV, "a")
    ask(s, CONV, "b")
    ask(s, "fedcba9876543210", "a")
    pids = (s.root / "assistant" / "standin_pids.txt").read_text().split("\n")
    pids = [p for p in pids if p]
    assert len(pids) == 2                                               # two conversations, two sessions
    assert all(p.endswith(" 0") for p in pids)                          # no API key in either


# ------------------------------------------------------------------ answers: figures, ids, links
def test_figures_ids_and_pages_no_tool_gave_are_dropped(asst):
    s = asst
    w = world(s)
    n = len(w.tables)
    s.script({"q": {"tools": [["tables", {}]], "reply": {
        "text": f"You have {n} tables. About 98765 rows came in. Finding inc_ffffffffffffffff is open. "
                "See https://example.com for more.",
        "sources": [{"label": "Data", "page": "/data"}, {"label": "Made up", "page": "/nowhere"}]}}})
    out = ask(s, CONV, "q")
    a = last(s, CONV, "answer")[-1]
    assert a["text"].startswith(f"You have {n} tables.")
    assert "98765" not in a["text"] and "inc_ffffffffffffffff" not in a["text"] and "example.com" not in a["text"]
    assert a["sources"] == [["Data", "/data"]]
    assert len(a["dropped"]) >= 3
    assert "/nowhere" not in out["html"] and 'href="/data"' in out["html"]


def test_an_answer_with_nothing_left_says_it_does_not_know(asst):
    s = asst
    s.script({"q": {"tools": [], "reply": {"text": "There are 4242 late files."}}})
    ask(s, CONV, "q")
    assert last(s, CONV, "answer")[-1]["text"] == C.DONT_KNOW


# ------------------------------------------------------------------ actions
def test_an_action_runs_only_on_confirm_and_only_once(asst):
    s = asst
    inc = closable(world(s))
    iid = inc["incident_id"]
    s.script({"close it": {"tools": [["incident", {"incident_id": iid}]], "reply": {
        "text": "I prepared it.", "actions": [{"kind": "close_incident", "args": {"incident_id": iid, "note": "Checked with the supplier."}}]}}})
    out = ask(s, CONV, "close it")
    card = last(s, CONV, "proposed")[-1]
    assert card["kind"] == "close_incident" and 'class="acard"' in out["html"] and "Close it" in out["html"]
    assert next(i for i in world(s).incidents if i["incident_id"] == iid)["status"] == inc["status"]   # not yet
    done = confirm(s, CONV, card["card_id"])
    assert "error" not in done, done
    assert "Closed by you through the assistant · in the decision record" in done["html"]
    assert next(i for i in world(s).incidents if i["incident_id"] == iid)["status"] == "resolved"
    again = confirm(s, CONV, card["card_id"])
    assert "already done" in again["error"]
    assert "not prepared in this conversation" in confirm(s, CONV, "000000000000")["error"]
    assert "not prepared in this conversation" in confirm(s, "fedcba9876543210", card["card_id"])["error"]
    trail = get(s, "/rules?tab=audit&s=trail", ENG)[1]
    assert "through the assistant, by" in trail


def test_a_dismissed_card_does_nothing(asst):
    s = asst
    inc = closable(world(s))
    iid = inc["incident_id"]
    s.script({"q": {"tools": [], "reply": {"text": "Prepared.", "actions": [{"kind": "close_incident",
                                                                          "args": {"incident_id": iid, "note": "x"}}]}}})
    ask(s, CONV, "q")
    card = last(s, CONV, "proposed")[-1]
    out = confirm(s, CONV, card["card_id"], do="dismiss")
    assert "you set it aside" in out["html"]
    assert next(i for i in world(s).incidents if i["incident_id"] == iid)["status"] == inc["status"]


@pytest.mark.parametrize("kind", sorted(A.NEVER))
def test_the_never_list_is_refused_with_a_link(asst, kind):
    s = asst
    s.script({"q": {"tools": [], "reply": {"text": "Prepared.", "actions": [{"kind": kind, "args": {"proposal_id": "p-1"}}]}}})
    out = ask(s, CONV, "q")
    assert not last(s, CONV, "proposed")
    a = last(s, CONV, "answer")[-1]
    assert a["refused"] and a["refused"][0][1] == A.NEVER[kind][1]
    assert "I did not prepare that" in out["html"]


def test_unknown_ids_in_actions_are_refused(asst):
    s = asst
    w = world(s)
    bad = [("close_incident", {"incident_id": "inc_ffffffffffffffff", "note": "n"}),
           ("send_back", {"incident_id": "nope", "instruction": "i"}),
           ("run_pipeline", {"pipeline_id": "no_such_pipeline"}),
           ("close_rule_alerts", {"rule_id": "no_rule"}),
           ("change_treatment", {"kind": "no_kind", "treatment": "ask"}),
           ("mark_seen", {"keys": ["no-such-entry"]}),
           ("build_pipeline", {"sources": ["nowhere.csv"], "pipeline_id": "x_new", "prompt": "One row per thing."}),
           ("build_pipeline", {"sources": [], "pipeline_id": w.pipelines[0]["pipeline_id"], "prompt": "x"}),
           ("add_business_rule", {"rule": {"id": "r1", "name": "R", "kind": "limit", "table": "no_table",
                                           "column": "c", "message": "m"}}),
           ("delete_everything", {})]
    for kind, args in bad:
        with pytest.raises(A.Refused):
            A.check(w, kind, args)


def test_change_treatment_and_build_pipeline_through_the_page(asst):
    s = asst
    w = world(s)
    from pipeline_agent.dashboard.ui import governancepage as G
    row = next(r for r in G.rules(w)["rows"] if len(r["choices"]) > 1)
    to = next(c for c in row["choices"] if c != row["treatment"])
    from pipeline_agent.profiling.catalog import build_catalog
    src = build_catalog(w.ws.data_root, w.paths.manifests, w.ws.restricted_files)[0]["key"]
    s.script({"q": {"tools": [["policy", {}], ["sources_to_build_from", {}]], "reply": {"text": "Two things.", "actions": [
        {"kind": "change_treatment", "args": {"kind": row["kind"], "treatment": to}},
        {"kind": "build_pipeline", "args": {"sources": [src], "pipeline_id": "from_asst", "prompt": "One row per trip with its duration."}}]}}})
    ask(s, CONV, "q")
    cards = last(s, CONV, "proposed")
    assert [c["kind"] for c in cards] == ["change_treatment", "build_pipeline"]
    confirm(s, CONV, cards[0]["card_id"])
    assert next(r for r in G.rules(world(s))["rows"] if r["kind"] == row["kind"])["treatment"] == to
    go = confirm(s, CONV, cards[1]["card_id"])["go"]
    assert go.startswith("/new?") and "from=assistant" in go
    page = get(s, go, ENG)[1]
    assert "Filled in through the assistant" in page and 'value="from_asst"' in page
    assert not (s.root / "pipelines" / "from_asst").exists()            # nothing built: the person presses Generate


def test_everything_is_recorded(asst):
    s = asst
    s.script({"q": {"tools": [["overview", {}]], "reply": {"text": "Nothing needs you."}}})
    ask(s, CONV, "q")
    types = [x["type"] for x in R.read(s.root, CONV)]
    assert types[:2] == ["question", "answer"]
    a = last(s, CONV, "answer")[-1]
    assert a["tools_used"] == ["overview"] and isinstance(a["seconds"], (int, float))


# ------------------------------------------------------------------ the panel
def test_the_panel_is_on_every_page_and_starts_with_four_suggestions(asst):
    s = asst
    for path, h in (("/", None), ("/data", None), ("/activity", None), ("/governance", None), ("/settings", None),
                    ("/incidents", ENG), ("/pipelines", ENG), ("/rules", ENG), ("/proposals", ENG), ("/new", ENG)):
        html = get(s, path, h)[1]
        top = html.split("</header>", 1)[0]
        assert 'id="ask-open"' in top and top.index('id="ask-open"') < top.index('aria-label="What needs you"'), path
        assert '<aside class="asst" id="asst" aria-label="Assistant" hidden' in html, path
        assert "It never approves a fix for you." in html
    with urllib.request.urlopen(f"http://127.0.0.1:{s.port}/assistant/body?c=", timeout=30) as r:
        d = json.loads(r.read())
    assert len(d["c"]) == 16 and d["html"].count("data-ask=") == 4
    page = get(s, "/assistant?back=/data")[1]
    assert 'class="app with-asst"' in page and '<aside class="asst" id="asst" aria-label="Assistant" data-c' in page


def test_without_a_script_the_forms_post_and_come_back(asst):
    s = asst
    s.script({"q": {"tools": [["overview", {}]], "reply": {"text": "Nothing needs you."}}})
    status, where, *_ = post(s, "/assistant/ask", c=CONV, q="q", back="/data")
    assert status == 303 and where == "/assistant"
    assert "Nothing needs you." in get(s, f"/assistant?c={CONV}")[1]


# ------------------------------------------------------------------ the panel in Chrome
@pytest.fixture(scope="module")
def chrome():
    try:
        import playwright.sync_api as pw
        p = pw.sync_playwright().start()
        b = p.chromium.launch(channel="chrome", headless=True)
    except Exception as ex:                                            # noqa: BLE001
        pytest.skip(f"no Chrome: {ex}")
    yield b
    b.close()
    p.stop()


@pytest.mark.parametrize("width,where", [(1440, "floats"), (1720, "beside"), (390, "fills")])
def test_the_panel_opens_asks_confirms_and_closes_in_chrome(asst, chrome, width, where):
    s = asst
    inc = closable(world(s))
    iid = inc["incident_id"]
    from pipeline_agent.dashboard.ui import asstpanel as AP
    first = AP.suggestions(world(s))[0]
    s.script({first: {"tools": [["incident", {"incident_id": iid}]], "reply": {
        "text": "One finding can be closed.", "sources": [{"label": "The finding", "page": f"/evidence/{iid}"}],
        "actions": [{"kind": "close_incident", "args": {"incident_id": iid, "note": "Seen in Chrome."}}]}}})
    ctx = chrome.new_context(viewport={"width": width, "height": 860})
    pg = ctx.new_page()
    errors = []
    pg.on("pageerror", lambda ex: errors.append(str(ex)))
    pg.goto(f"http://127.0.0.1:{s.port}/data")
    assert pg.locator("#asst").is_hidden()
    pg.click("#ask-open")
    pg.wait_for_selector("#asst .sugg a")
    box = pg.locator("#asst").bounding_box()
    page_w = pg.evaluate("document.querySelector('.main').getBoundingClientRect().width")
    if where == "floats":
        assert pg.evaluate("getComputedStyle(document.getElementById('asst')).position") == "fixed"
        assert abs(box["width"] - 420) < 2 and page_w > 1000                  # over the page, the page keeps its width
    elif where == "beside":
        assert pg.evaluate("getComputedStyle(document.getElementById('asst')).position") == "sticky"
        assert abs(box["x"] + box["width"] - width) < 2 and page_w < width - 420 - 200    # beside it
    else:
        assert abs(box["width"] - width) < 2 and box["x"] == 0                # the whole phone
    assert pg.evaluate("document.documentElement.scrollWidth") <= width
    pg.locator("#asst .sugg a").first.click()
    pg.wait_for_selector("#asst .think", state="attached")
    pg.wait_for_selector("#asst .acard")
    assert "One finding can be closed." in pg.inner_text("#asst .a")
    pg.click("#asst .acard button[value=confirm]")
    pg.wait_for_selector("#asst .done")
    assert "Closed by you through the assistant" in pg.inner_text("#asst .done")
    pg.goto(f"http://127.0.0.1:{s.port}/activity")                         # it stays open from page to page
    pg.wait_for_selector("#asst .done")
    pg.click("#asst-close")
    assert pg.locator("#asst").is_hidden()
    pg.reload()
    assert pg.locator("#asst").is_hidden()
    assert not errors, errors
    ctx.close()


def test_lines_and_lists_survive_the_rules_and_show_as_a_list(asst):
    s = asst
    w = world(s)
    n = len(w.tables)
    text = f"You have {n} tables:\n\n- **{w.tables[0]['name']}** is one.\n- Another has 777777 rows.\nThat is all."
    v = C.vet({"text": text}, w, [{"result": json.dumps(TL.run(w, "tables"))}])
    assert v["text"].split("\n")[0] == f"You have {n} tables:" and "777777" not in v["text"]
    assert f"- **{w.tables[0]['name']}** is one." in v["text"].split("\n")
    from pipeline_agent.dashboard.ui import asstpanel as AP
    html = AP.prose(v["text"])
    assert f'<ul class="asl"><li><b>{w.tables[0]["name"]}</b> is one.</li></ul>' in html and "<p>That is all.</p>" in html
    assert "<script>" not in AP.prose("<script>alert(1)</script>")


def test_a_business_rule_is_added_only_on_confirm(asst):
    s = asst
    from pipeline_agent import business as B
    w = world(s)
    t = next(x for x in w.tables if x["rows"])
    col = next(c["column"] for c in TL.run(w, "table", {"table": t["table"]})["columns"]
               if c["column"] not in ("ingested_at",))
    rule = {"id": "big_one", "name": "A big one", "kind": "limit", "table": t["table"], "column": col,
            "direction": "above", "limit": 999999, "message": "Too big", "treatment": "record"}
    s.script({"q": {"tools": [["table", {"table": t["table"]}]], "reply": {"text": "Prepared.", "actions": [
        {"kind": "add_business_rule", "args": {"rule": rule}}]}}})
    ask(s, CONV, "q")
    card = last(s, CONV, "proposed")[-1]
    assert card["kind"] == "add_business_rule" and dict(card["what"])["Alert when"]
    assert not B.load(s.root)["rules"]                                   # not yet
    out = confirm(s, CONV, card["card_id"])
    assert "error" not in out, out
    assert [r["id"] for r in B.load(s.root)["rules"]] == ["big_one"]


def test_a_figure_said_another_way_or_by_the_person_is_kept_but_digits_of_ids_are_not():
    known = C.figures_in('{"found_at": "2026-12-18T03:33", "rows": 2148, "id": "inc_56c09e810971d47e"}')
    assert {"2026", "12", "18", "3", "33", "2148"} <= known
    assert "56" not in known and "810971" not in known and "9" not in known
    assert C.figures_in("Found on 18 December at 03:33; 2,148 rows; 0.30%.") == {"18", "3", "33", "2148", "0.3"}


def test_a_figure_the_person_gave_counts_as_said(asst):
    s = asst
    s.script({"Alert me above 180 minutes, please": {"tools": [], "reply": {"text": "A rule above 180 minutes is ready. It also counts 4242."}}})
    ask(s, CONV, "Alert me above 180 minutes, please")
    a = last(s, CONV, "answer")[-1]
    assert a["text"] == "A rule above 180 minutes is ready." and "4242" in a["dropped"][0]


# ------------------------------------------------------------------ brief X3, 1.1: one definition, no contradiction
def _one_behind(w):
    """The same World with its first table behind (as Delivery performance was in the film capture)."""
    from pipeline_agent.dashboard.ui import words as WD
    for t in w.tables:                                                  # every table loaded and fresh ...
        t["state"], t["why"] = WD.FRESH, ""
    w.tables[0]["state"], w.tables[0]["why"] = WD.BEHIND, "its last load failed"     # ... but one
    w.needs = []
    w.health = w._health()
    w.status = w.status_line()
    return w


def test_the_overview_tool_counts_tables_up_to_date_as_home_does(asst):
    w = _one_behind(world(asst))
    n = len(w.tables)
    out = TL.overview(w)
    assert out["tables_up_to_date"] == n - 1                            # not "ever loaded" (it said n of n)
    assert f"{n - 1} of {n} tables are up to date" in w.status["text"]
    assert out["tables_not_up_to_date"][0]["name"] == w.tables[0]["name"]
    from pipeline_agent.dashboard.ui import healthpage as HP
    assert f"{n - 1} of {n}" in HP.storage(w, w.scope, {}, False)[0]    # the Storage page's tile


def test_an_answer_whose_figures_contradict_the_page_or_each_other_is_cut(asst):
    w = _one_behind(world(asst))
    n, name = len(w.tables), w.tables[0]["name"]
    # every figure here is in a tool result (n is the table count): only the page model can catch it
    results = [{"result": json.dumps(TL.overview(w))}, {"result": json.dumps({"x": [n, n - 1, len(w.needs) + 3]})}]
    v = C.vet({"text": f"{name} is behind. {n} of {n} tables are up to date."}, w, results)
    assert v["text"] == f"{name} is behind." and "contradicts the page" in v["dropped"][0]
    v = C.vet({"text": f"All {n} tables are up to date."}, w, results)
    assert v["text"] == C.DONT_KNOW
    v = C.vet({"text": f"{n - 1} of {n} tables are up to date."}, w, results)
    assert v["text"] == f"{n - 1} of {n} tables are up to date." and not v["dropped"]
    v = C.vet({"text": f"{len(w.needs) + 3} things need you."}, w, results)
    assert v["text"] == C.DONT_KNOW
    other = w.tables[1]["name"]
    v = C.vet({"text": f"{other} is behind."}, w, results)               # the page says it is up to date
    assert v["text"] == C.DONT_KNOW


# ------------------------------------------------------------------ brief X3, 1.2: seen this time, first seen as history
def _seen_again(s):
    """Make one finding of the fixture first seen long ago and seen again now (a new occurrence)."""
    import sqlite3
    from pipeline_agent import state as ST
    paths = Paths.from_workspace(s.ws)
    store = ST.Store(paths.incidents)
    iid = store.incidents()[0]["incident_id"]
    con = sqlite3.connect(paths.incidents)
    con.execute("UPDATE incidents SET detected_at='2026-01-06T20:55:00' WHERE incident_id=?", (iid,))
    con.execute("UPDATE events SET at='2026-01-06T20:55:00' WHERE incident_id=?", (iid,))
    con.commit()
    con.close()
    cur = store.incident(iid)
    store.transition(iid, ST.RESOLVED, "the condition is gone", resolution="condition_gone")
    store.transition(iid, ST.OPEN, "reopened: the condition returned", occurrence=cur["occurrence"] + 1, resolved_at=None)
    from pipeline_agent.dashboard import health_data as HD
    HD.clear_cache()
    return iid


def test_a_finding_seen_again_shows_when_it_was_seen_this_time(asst):
    s = asst
    iid = _seen_again(s)
    w = world(s)
    i = next(x for x in w.incidents if x["incident_id"] == iid)
    assert str(i["seen_at"])[:10] == __import__("datetime").date.today().isoformat()
    # while the workspace replays past data "today" is its own day, so a real time is said by its date (brief X6)
    import datetime as dt

    from pipeline_agent import clock as CK
    from pipeline_agent.dashboard import health_data as HD
    real = f"{dt.date.today().day} {dt.date.today():%B}, "

    def said(day):
        out = TL.incident(w, iid)
        assert out["seen"].startswith(day) and out["first_seen"] == "6 January, 20:55"
        assert "2026-" not in json.dumps(out)                          # no raw timestamp reaches the agent
        listed = next(x for x in TL.incidents(w, "all")["items"] if x["incident_id"] == iid)
        assert listed["seen"].startswith(day)
        _, html = get(s, f"/incidents?id={iid}", ENG)
        assert "first seen 6 Jan" in html
        _, html = get(s, f"/evidence/{iid}")
        assert f"Seen {day[:1].lower()}{day[1:]}" in html and "(first seen 6 January, 20:55)" in html
    said(real)
    CK.go_live(s.ws.root)
    HD.clear_cache()
    w = world(s)
    said("Today, ")


def test_an_answer_with_a_raw_timestamp_is_cut(asst):
    w = world(asst)
    v = C.vet({"text": "It was found on 2026-12-06 at 20:55. It is open."}, w, [{"result": '{"a": "2026-12-06T20:55"}'}])
    assert v["text"] == "It is open." and "raw timestamp" in v["dropped"][0]


# ------------------------------------------------------------------ brief X3, 1.3: what a fix changes and how it was tested
def test_the_review_tool_says_what_the_review_page_says_and_changes_nothing(asst):
    from tests.dashboard.test_ui import _ready, rename, visible
    from tests.healing.test_redefined import alias_and_redefine_agent
    s = asst
    s.agent = alias_and_redefine_agent
    rename(s.rides())
    s.detect()
    s.work()
    p = _ready(s)
    w = world(s)
    before = _digest(s.root)
    out = TL.run(w, "review", {"proposal_id": p["proposal_id"]})
    assert _digest(s.root) == before and out["page"] == f"/review/{p['proposal_id']}"
    page = visible(get(s, f"/review/{p['proposal_id']}")[1])
    for line in (out["what_would_change"]["purpose"], *out["what_would_change"]["changes"], *out["how_it_was_tested"],
                 *out["compared_with_the_table_in_use"]):
        assert line in page, line                                       # the page's own words, nothing else
    assert out["what_would_change"]["rules_it_changes"] and "never through the assistant" in out["decision"]
    assert any("rows" in x for x in out["compared_with_the_table_in_use"])
    with pytest.raises(A.Refused):                                      # it still never approves
        A.check(w, "approve_proposal", {"proposal_id": p["proposal_id"]})
