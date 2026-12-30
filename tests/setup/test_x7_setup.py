"""Brief X7, part 3: the second screen fits its window, a source is one line that says why it is to be
checked, a change is told once, and leaving a setup that is not finished asks what becomes of it."""
from __future__ import annotations

import json
import re

import pytest

from pipeline_agent import remove as RM
from pipeline_agent import switcher as SW
from pipeline_agent import workspace as W
from pipeline_agent import workspaces as WL
from pipeline_agent.dashboard.ui import kit as K
from pipeline_agent.setup import flow as SF
from pipeline_agent.setup import identity as ID
from tests.dashboard.test_x2_stage2 import chrome  # noqa: F401
from tests.setup.rig import DOCKS, RIDES, Fresh
from tests.setup.test_setup_conversation import plain


@pytest.fixture
def s(tmp_path):
    f = Fresh(tmp_path)
    f.explained()
    yield f
    f.stop()


# ------------------------------------------------------------------ item 1: the screen fits
@pytest.mark.parametrize("open_", [False, True])
def test_screen_two_fits_the_window_and_its_parts_scroll_inside(s, chrome, open_):  # noqa: F811
    for i in range(14):
        s.flow.session.say("me" if i % 2 else "system", f"message {i} " + "a long description of the business " * 14)
    s.flow.session.say("system", "THE NEWEST")
    pg = chrome.new_page(viewport={"width": 1440, "height": 760})
    pg.goto(s.base + "/setup" + (f"?source={RIDES.replace('*', '%2A')}" if open_ else ""))
    assert pg.evaluate("document.documentElement.scrollHeight<=innerHeight && document.documentElement.scrollWidth<=innerWidth")
    inside = """e=>{const r=e.getBoundingClientRect();const t=document.elementFromPoint(r.left+r.width/2,r.top+r.height/2);
              return r.top>=0&&r.bottom<=innerHeight&&r.left>=0&&r.right<=innerWidth&&(e===t||e.contains(t)||t.contains(e))}"""
    for what in ("h1", ".pills", ".stepnav button:text-is('Back')", ".stepnav button:text-is('Continue')", ".chat .send button"):
        assert pg.locator(what).first.evaluate(inside), what
    pg.evaluate("document.fonts.ready.then(()=>new Promise(r=>requestAnimationFrame(r)))")
    assert pg.locator("#setup-log").evaluate("e=>e.scrollHeight-e.scrollTop-e.clientHeight") <= 1
    assert pg.locator(".srcs .why").evaluate_all("ws=>ws.every(w=>w.scrollWidth<=w.clientWidth)")       # the reason is never cut
    assert pg.locator(".bub", has_text="THE NEWEST").evaluate(inside)
    assert pg.locator("#setup-log").evaluate("e=>e.scrollHeight>e.clientHeight+50")
    if open_:
        assert pg.locator("#source-panel").evaluate("e=>e.scrollHeight>e.clientHeight && getComputedStyle(e).overflowY==='auto'")
    pg.close()


def test_on_a_phone_the_parts_stack_and_the_page_scrolls(s, chrome):  # noqa: F811
    pg = chrome.new_page(viewport={"width": 390, "height": 800})
    pg.goto(s.base + "/setup")
    chat, right = pg.locator(".chat").bounding_box(), pg.locator(".setup > .cards").bounding_box()
    assert right["y"] >= chat["y"] + chat["height"] and pg.evaluate("document.documentElement.scrollWidth") <= 390
    assert pg.evaluate("document.documentElement.scrollHeight") > 800
    pg.close()


# ------------------------------------------------------------------ item 2: why, on one line
def test_each_source_to_check_says_why_in_a_few_words(s):
    s.post("/setup/correct", key=RIDES, text="ride_ref does not identify a ride.")
    page = s.get("/setup")
    whys = re.findall(r"data-why[^>]*>([^<]+)<", page)
    assert page.count(">Check this<") == len(whys) >= 1 and any(w.startswith("what identifies a row?") for w in whys)
    f = {"columns": [{"name": "active", "type": "bool", "distinct": 1, "examples": [True]}], "rows_total": 50, "keys": [], "links": []}
    ds = ID.doubts({"facts": f, "understanding": {}})
    assert [d["why"] for d in ds] == ["nothing identifies a row yet", "a flag that never changes"]
    assert all(len(d["why"].split()) <= 9 for d in ds)


def test_a_source_is_one_line_and_its_description_is_whole_in_the_panel(s, chrome):  # noqa: F811
    long_ = "Every ride that anybody ever took on one of the bikes, with all there is to know about it, " * 4
    with s.flow.session.change() as d:
        d["sources"][RIDES]["understanding"]["meaning"] = long_.strip()
    pg = chrome.new_page(viewport={"width": 1440, "height": 900})
    pg.goto(s.base + "/setup")
    heights = pg.locator(".srcs tbody tr").evaluate_all("rs=>rs.map(r=>r.getBoundingClientRect().height)")
    assert max(heights) <= 48, heights
    pg.close()
    assert long_.strip() in plain(s.get(f"/setup?source={RIDES}").split('id="source-panel"')[1])


# ------------------------------------------------------------------ item 3: a change is told once
def test_a_change_is_a_mark_on_the_row_and_told_once_in_the_panel(s):
    page = s.post("/setup/correct", key=RIDES, text="Call it Trip book")
    assert plain(page).count("Its name: Trip book (was Ride ledger)") == 1
    row = next(r for r in re.findall(r"<tr data-href.*?</tr>", page, re.S) if "Trip book" in r)
    assert ">Changed<" in row and ">Undo<" in row and "was Ride ledger" not in row
    assert "Its name: Trip book (was Ride ledger)" in plain(page.split('id="source-panel"')[1])
    said = [m["text"] for m in s.doc()["messages"] if m["who"] == "system"][-1]
    assert said == "Changed Trip book: its name."


def test_identifiers_are_listed_with_commas_and_the_words_are_plain(s):
    with s.flow.session.change() as d:
        d["sources"][RIDES]["understanding"].update(key=["ride_ref", "bike_ref", "dock_from"], key_confirmed=True)
    names = (s.doc()["sources"][RIDES]["understanding"].get("columns") or {})
    a, b, c = ((names.get(x) or {}).get("name") or x for x in ("ride_ref", "bike_ref", "dock_from"))
    text = plain(s.get(f"/setup?source={RIDES}"))
    assert f"A row is identified by {a}, {b} and {c}." in text
    assert "by itself" not in text and "First: where your data is" not in text


# ------------------------------------------------------------------ item 4: leaving it
@pytest.fixture
def two(s, tmp_path, monkeypatch):
    (tmp_path / "other" / "data").mkdir(parents=True)
    other = W.init(tmp_path / "other", tmp_path / "other" / "data", name="other_one", git=False)
    WL.add(s.ws.root, s.ws.name)
    WL.add(other.root, other.name)
    s.other, s.switched = other, []
    monkeypatch.setattr(SW, "start", lambda a, b, port, discard=False: s.switched.append((str(b), discard)))
    monkeypatch.setattr(SW, "read", lambda: SW_DOC)
    return s


SW_DOC = {"from": "Bike", "to": "Other one", "steps": SW._steps("Bike", "Other one", True, True), "done": False}


def test_leaving_an_unfinished_setup_asks_and_keeping_it_shows_it_as_such(two):
    s, key = two, WL.key_of(two.other.root)
    page = s.post("/switch", to=key)
    assert s.switched == [] and "Keep it to finish later" in page and "Discard it" in page and f'value="{key}"' in page
    s.post("/switch", to=key, leave="keep")
    assert s.switched == [(str(s.other.root.resolve()), False)] or s.switched == [(str(s.other.root), False)]
    s.svc.srv.shutdown()
    [mine] = [x for x in WL.listed(s.other.root) if x["name"] == "Bike"]
    assert mine["unfinished"] and "table" not in mine["sub"]
    monk = {**mine, "state": "Setup not finished", "running": False}
    _, pop = K._switcher(K.Ctx(name="Other one", tables=3, workspaces=[monk]))
    assert "Setup not finished" in pop and "Continue setup" in pop and "0 tables" not in pop and "Stopped" not in pop
    s.svc.srv = type("Down", (), {"shutdown": lambda self: None, "server_close": lambda self: None})()


def test_adding_another_workspace_asks_too_and_makes_nothing_until_it_is_answered(two):
    s = two
    page = s.post("/workspaces/add", name="Third one")
    assert "Keep it to finish later" in page and 'value="Third one"' in page
    assert not (s.ws.root.parent / "third_one").exists() and s.switched == []
    s.post("/workspaces/add", name="Third one", leave="discard")
    assert (s.ws.root.parent / "third_one" / "workspace.yaml").is_file() and s.switched[0][1] is True


def _unfinished(tmp_path, data, name="trial"):
    data.mkdir(parents=True, exist_ok=True)
    ws = W.init(tmp_path / name, data, name=name, git=False, extra={"setup": {"pending": True}})
    WL.add(ws.root, ws.name)
    return ws


@pytest.fixture
def no_docker(monkeypatch):
    monkeypatch.setattr(RM, "_docker", lambda args, timeout=0: (0, ""))


def test_discard_removes_the_workspace_whole_and_never_the_data_folder(tmp_path, no_docker):
    data = tmp_path / "company_data"
    ws = _unfinished(tmp_path, data)
    (data / "sales.csv").write_text("a,b\n1,2\n")
    out = RM.discard(ws.root, log=lambda *_: None)
    assert not out["failed"] and not ws.root.exists() and (data / "sales.csv").read_text() == "a,b\n1,2\n"
    assert "trial" not in [x["name"] for x in WL.load()]


def test_discard_leaves_data_that_lies_inside_the_workspace_and_files_it_did_not_make(tmp_path, no_docker):
    ws = _unfinished(tmp_path, tmp_path / "trial" / "data")
    (ws.root / "data" / "sales.csv").write_text("a\n1\n")
    (ws.root / "my notes.txt").write_text("mine")
    out = RM.discard(ws.root, log=lambda *_: None)
    assert out["left"] == ["data", "my notes.txt"] and (ws.root / "data" / "sales.csv").exists()
    empty = _unfinished(tmp_path, tmp_path / "second" / "data", "second")
    RM.discard(empty.root, log=lambda *_: None)
    assert not empty.root.exists()                                  # the folder made for data that never came


def test_a_workspace_with_tables_and_the_real_one_are_never_discarded(tmp_path, no_docker):
    ws = _unfinished(tmp_path, tmp_path / "d1", "has_tables")
    (ws.contracts / "t.yaml").write_text("pipeline_id: t\n")
    real = _unfinished(tmp_path, tmp_path / "d2", "supply_chain")
    for x in (ws, real):
        with pytest.raises(RM.RemoveRefused):
            RM.discard(x.root, log=lambda *_: None)
        assert (x.root / "workspace.yaml").is_file()


def test_the_setup_is_discarded_only_once_the_other_workspace_runs(tmp_path, monkeypatch, no_docker):
    a, b = _unfinished(tmp_path, tmp_path / "da", "a_one"), _unfinished(tmp_path, tmp_path / "db", "b_one")
    order = []
    monkeypatch.setattr(SW, "_Holder", lambda port: type("H", (), {"srv": 1, "start": lambda s: None, "release": lambda s: None})())
    monkeypatch.setattr(SW, "_stop", lambda root, doc=None, wait_s=600: order.append("stop") or "")
    ok = {"v": ("", "")}
    monkeypatch.setattr(SW, "_start", lambda root, port, holder, doc=None: order.append(f"start {root == str(b.root)}") or ok["v"])

    def record():
        steps = [{**x, "state": "todo"} for x in SW._steps("A one", "B one", False, True)]
        SW.write({"pid": None, "port": 1, "from_root": str(a.root), "to_root": str(b.root), "from": "A one", "to": "B one",
                  "steps": steps, "discard": True, "error": "", "done": False, "home": str(b.root)})
    ok["v"] = ("service", "no answer")
    record()
    SW.main()
    assert a.root.exists()                                          # the other did not start: this one is gone back to
    ok["v"] = ("", "")
    record()
    assert SW.main() == 0 and not a.root.exists() and b.root.exists()
    assert {x["key"]: x["state"] for x in SW.read()["steps"]}["discard"] == "done"


def test_the_setup_that_is_running_can_be_discarded_when_it_is_left(two, monkeypatch):
    """Seen on "Setup trial": the setup being left always runs, and the page said it cannot be discarded for that."""
    from pipeline_agent import service as SV
    s, key = two, WL.key_of(two.other.root)
    monkeypatch.setattr(SV, "service_state", lambda ws, *a, **k: {"pid": 1, "port": 1} if ws.name == s.ws.name else None)
    page = s.post("/switch", to=key)
    assert "Discard it</button>" in page and "cannot be discarded" not in page
    with pytest.raises(RM.RemoveRefused, match="running"):
        RM.discard(s.ws.root, log=lambda *_: None)                  # carried out only once it is stopped


def test_a_switch_ends_when_the_service_sees_its_scheduler(tmp_path, monkeypatch, no_docker):
    """Seen when Hand test was opened again: Home said "stopped checking" for the first half minute."""
    from pipeline_agent import bringup as BU
    from pipeline_agent import cli
    from pipeline_agent.airflow import compose
    from pipeline_agent.setup import flow as SF
    b = _unfinished(tmp_path, tmp_path / "db", "b_one")
    asked = []

    def status(ws, timeout=20):
        asked.append(1)
        return {"parts": {"airflow_poller": {"error": "connection refused" if len(asked) < 3 else "", "last_ok_at": "2026-01-01T00:00:00" if len(asked) >= 3 else None}}}
    monkeypatch.setattr(SF, "before_build", lambda ws: False)
    monkeypatch.setattr(compose, "up", lambda ws, log=print: True)
    monkeypatch.setattr(cli, "_enable_system_dag", lambda ws: None)
    monkeypatch.setattr(BU, "_status", status)
    monkeypatch.setattr(SW, "LOOK_S", 0.01)
    assert SW._start_scheduler(str(b.root)) == "" and len(asked) == 3


def test_a_setup_continued_before_its_build_starts_no_scheduler(s, monkeypatch):
    """Seen on "Setup trial": "Continue setup" started an Airflow for a workspace without a table, and took a minute more."""
    from pipeline_agent.airflow import compose
    from pipeline_agent.setup import flow as SF
    ws = W.load(s.ws.root)
    monkeypatch.setattr(compose, "up", lambda *a, **k: pytest.fail("a scheduler was started"))
    assert not SF.pending(ws) and SF.before_build(ws) and SW._start_scheduler(str(ws.root)) == ""
    with s.flow.session.change() as d:
        d["build"] = {"status": "running"}
    assert not SF.before_build(ws)                                  # a build that is under way needs it


def test_the_empty_folder_made_for_data_goes_with_the_discarded_setup(tmp_path, no_docker):
    """Seen on "Setup trial": its data was kept elsewhere, and the empty folder "data" stayed behind."""
    ws = _unfinished(tmp_path, tmp_path / "elsewhere")
    (tmp_path / "elsewhere" / "sales.csv").write_text("a\n1\n")
    (ws.root / "data").mkdir(exist_ok=True)
    RM.discard(ws.root, log=lambda *_: None)
    assert not ws.root.exists() and (tmp_path / "elsewhere" / "sales.csv").exists()


def test_the_progress_page_does_not_say_a_discarded_setup_is_kept():
    from pipeline_agent.dashboard.ui import switchpage as SP
    doc = {"from": "Trial", "to": "Other", "steps": []}
    assert "Trial keeps its data" in SP.render(doc)
    page = SP.render({**doc, "discard": True})
    assert "keeps its data" not in page and "Trial is removed once Other runs" in page and "data folder is not touched" in page


@pytest.mark.parametrize("width", [1440, 390])
@pytest.mark.parametrize("open_", [False, True])
def test_screen_two_passes_the_layout_check_at_both_widths(s, chrome, width, open_):  # noqa: F811
    """Found late in the brief: on a phone the one-line descriptions ran off their card, and in the panel a date
    broke in two. tools/ui_checks.py sees such things; this screen is now put to it, closed and open."""
    import sys
    from pathlib import Path
    sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "tools"))
    from ui_checks import LAYOUT_JS, faults
    pg = chrome.new_page(viewport={"width": width, "height": 900})
    pg.goto(s.base + "/setup" + (f"?source={RIDES.replace('*', '%2A')}" if open_ else ""))
    assert faults(pg.evaluate(LAYOUT_JS, width)) == []
    if open_:
        assert pg.locator("#source-panel textarea").first.is_visible()
    pg.close()
