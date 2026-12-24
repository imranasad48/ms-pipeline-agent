"""Brief X6, stage 2: the setup is true and complete.

Every connected source is landed and watched, whether or not a table reads it."""
import html
import json
import os
import re
import time
from pathlib import Path
from urllib.parse import urlencode

import pytest
import yaml

from pipeline_agent import treatment as T
from pipeline_agent import workspace as W
from pipeline_agent.contracts import kinds as K
from pipeline_agent.contracts import shared as SH
from pipeline_agent.contracts.schema import validate_contract
from pipeline_agent.dashboard import data as DD
from pipeline_agent.dashboard.ui import model as M
from pipeline_agent.setup import agent as A
from pipeline_agent.setup import build as B
from pipeline_agent.setup import decisions as D
from pipeline_agent.setup import landing as L
from pipeline_agent.setup import survey as SV
from tests.setup.rig import BIKES, DOCKS, PLAN, RIDES, Fresh


def plain(page: str) -> str:
    return re.sub(r"\s+", " ", html.unescape(re.sub(r"<[^>]+>", " ", page.split("<main", 1)[-1])))


@pytest.fixture
def fresh(tmp_path):
    s = Fresh(tmp_path)
    yield s
    s.stop()


# ------------------------------------------------------------------ every source is landed (S1, S7)
def test_every_connected_source_is_landed_and_watched_whether_or_not_a_table_uses_it(fresh):
    s = fresh
    s.decided()
    s.post("/setup/table", drop="bike_list")
    b = s.build()
    assert b["tables"]["trips"]["status"] == "done", json.dumps(b, indent=1)
    assert b["landing"]["status"] == "done", json.dumps(b["landing"], indent=1)
    ids = B.source_ids(s.ws, s.doc())
    assert set(ids) == set(s.doc()["sources"]), "a connected source is in no contract"
    from pipeline_agent.runtime.storage import workspace as SW
    for layer in ("raw", "cleaned"):
        st = SW.live(s.ws, layer)
        assert set(ids.values()) <= set(st.tables()), layer
        assert all((st.info(t) or {}).get("rows") for t in ids.values()), layer
    raw = SH.load(s.ws.contracts / f"{L.PIPELINE}.yaml")
    assert not validate_contract(raw) and K.is_landing(raw)
    # it is a pipeline, and nobody's ready-to-use table
    pids = {p["pipeline_id"]: p for p in DD.load_pipelines(s.ws.contracts, s.ws.warehouse)}
    assert pids[L.PIPELINE]["landing"] and not pids["trips"]["landing"]
    page = s.get("/data")
    assert "Rides" in page and ">Sources without a table<" not in page
    said = s.get("/setup")
    assert b["landing"]["said"].split(":")[0] in said
    # a landed source can still have a table made from it: the setup offers it again
    assert {x["key"] for x in SV.survey(s.ws.data_root, s.ws.contracts, s.ws.restricted_files)["sources"]} >= {BIKES}


def test_a_landed_source_is_declared_from_what_all_its_files_hold(fresh):
    s = fresh
    s.explained()
    src = s.doc()["sources"][RIDES]
    m = L.types(s.ws.data_root, src, s.ws.restricted_files)
    assert m["read"] == src["files"] and not m["unread"]
    d = L.declaration(src, m)
    assert not SH.validate_declarations({d["id"]: d}) and d["schedule"]["cadence"] == src["facts"]["cadence"]
    # one later file that holds text where the others hold a number: the type is the one every value fits
    f = sorted(p for p in s.ws.data_root.rglob("rides_*.csv"))[len(list(s.ws.data_root.rglob("rides_*.csv"))) // 2]
    sep = (src["facts"].get("reader") or {}).get("delimiter") or ","
    lines = f.read_text(encoding="utf-8-sig").splitlines()
    top = next(i for i, ln in enumerate(lines) if "minutes" in ln.split(sep))
    cells = lines[top + 1].split(sep)
    cells[lines[top].split(sep).index("minutes")] = "n/k"
    f.write_text("\n".join(lines[:top + 1] + [sep.join(cells)] + lines[top + 2:]) + "\n")
    assert m["columns"]["minutes"] == "int64"
    assert L.types(s.ws.data_root, src, s.ws.restricted_files)["columns"]["minutes"] == "string"


def test_an_unsettled_identifier_is_not_declared():
    src = {"id": "count", "key": "count", "format": "csv",
           "facts": {"cadence": "daily", "arrives": "every day", "pattern": "${DATA_ROOT}/c_{YYYY}-{MM}-{DD}.csv", "reader": {},
                     "columns": [{"name": "item", "type": "string"}, {"name": "qty", "type": "int64", "distinct": 9}],
                     "keys": [["item", "qty"]]},
           "understanding": {"name": "Count", "key": ["item", "qty"]}}
    m = {"columns": {"item": "string", "qty": "int64"}, "optional": []}
    assert "unique" not in L.declaration(src, m)
    src["understanding"]["key_confirmed"] = True
    assert L.declaration(src, m)["unique"] == [["item", "qty"]]
    assert yaml.safe_load(yaml.safe_dump(L.contract("other_sources", [L.declaration(src, m)], "2026-01-01")))["landing"] is True


# ------------------------------------------------------------------ the proposal (S2, S3, S5, S9)
FORM = dict(decisions="1", late="1h", twice="propose", new_column="ask", told_at_once="1", told_summary="1", summary_time="08:00")
MORE = {"id": "docks", "name": "Dock reports", "meaning": "Every report of a dock.", "row": "One row is one report.",
        "sources": [DOCKS], "how": "As delivered.",
        "columns": [{"id": "dock", "name": "Dock", "meaning": "The dock.", "from": None}]}


def _script(s, **change):
    s.script.write_text(json.dumps({**json.loads(s.script.read_text()), **change}))


def _seen(s) -> dict:
    d = Path(s.doc()["last_agent"]["dir"]) / "out" / "seen.json"
    return json.loads(d.read_text())


def test_any_number_of_tables_can_be_proposed():
    src = {"a_*.csv": {"id": "a", "facts": {"columns": [{"name": "x", "type": "string"}]}, "understanding": {"name": "A"}}}
    ans = {"tables": [{"id": f"t{i}", "name": f"Table {i}", "sources": ["a_*.csv"], "row": "One.",
                       "columns": [{"id": "x", "name": "X"}]} for i in range(23)]}
    plan, dropped = A.check_plan(ans, src, set())
    assert len(plan["tables"]) == 23 and not dropped


def test_a_new_proposal_is_given_the_last_one_and_the_words_and_says_what_changed(fresh):
    s = fresh
    _script(s, more=[MORE], again="Dock reports is now a table.")
    s.decided()
    s.post("/setup/table", rename="trips", name_trips="All rides")
    s.post("/setup/table", drop="bike_list")
    s.post("/setup/decide", **FORM)
    page = s.post("/setup/plan", text="I also want to see the dock reports")
    seen = _seen(s)
    assert seen["request"]["text"] == "I also want to see the dock reports"
    assert [t["name"] for t in seen["previous"]["tables"]] == ["All rides", "Bikes"]
    plan = s.doc()["plan"]
    assert [(t["name"], t["kept"]) for t in plan["tables"]] == [("All rides", True), ("Bikes", False), ("Dock reports", True)]
    assert plan["changed"] == "Added “Dock reports”." and "Added “Dock reports”." in html.unescape(page)
    assert any("Added “Dock reports”." in m["text"] for m in s.doc()["messages"])
    # a table from one source no table uses
    other = next(k for k in s.doc()["sources"] if k not in (RIDES, DOCKS, BIKES))
    _script(s, more=[{**MORE, "id": "another", "name": "Another one", "sources": [other]}])
    s.post("/setup/plan", source=other)
    assert _seen(s)["request"]["source"] == other
    assert "Another one" in [t["name"] for t in s.doc()["plan"]["tables"]]
    # correcting a source afterwards proposes again from there: nothing the person did is forgotten
    s.post("/setup/correct", key=DOCKS, text="call it Dock states")
    s.post("/setup/confirm")
    assert _seen(s)["previous"]["tables"][0]["name"] == "All rides"
    assert s.doc()["plan"]["tables"][0]["name"] == "All rides" and not s.doc()["plan"]["tables"][1]["kept"]


def test_a_proposal_that_fails_leaves_the_one_before_it(fresh):
    s = fresh
    s.decided()
    s.post("/setup/decide", **FORM)
    before = s.doc()["plan"]["tables"]
    s.agent("--break", "none")
    page = s.post("/setup/plan", text="something else")
    assert s.doc()["plan"]["tables"] == before and "Rides" in page
    assert "the one before it stands" in s.doc()["messages"][-1]["text"]


def test_dashboard_questions_come_from_what_the_person_said_and_name_real_columns(fresh):
    s = fresh
    plan = json.loads(json.dumps(PLAN))
    plan["questions"] = [{"question": "Which docks are the busiest?", "table": "trips", "columns": ["dock_from"]},
                         {"question": "What do repairs cost?", "table": "repairs", "columns": ["cost"]},
                         {"question": "How old are the riders?", "table": "trips", "columns": ["age"]},
                         {"question": "Which bikes do we own?", "table": "bike_list", "columns": ["bike_ref"]}]
    _script(s, plan=plan)
    page = html.unescape(s.post("/setup/go", step="3")) if s.decided() else ""
    assert "Which docks are the busiest?" in page and "Which bikes do we own?" in page
    assert "What do repairs cost?" not in page and "How old are the riders?" not in page
    assert sum("not about a proposed table" in x for x in s.doc()["dropped"]["plan"]) == 2
    s.post("/setup/table", drop="bike_list")                        # its question goes with it
    assert D.see_suggestions(s.doc()) == ["Which docks are the busiest?"]


# ------------------------------------------------------------------ nothing typed is lost (S10-S12)
def test_every_field_survives_a_reload_a_restart_and_every_button(fresh):
    s = fresh
    s.get("/setup")
    s.post("/setup/draft", _form="storage", project="my-project-1", location="EU", key_file="/secret/key.json")
    assert 'value="my-project-1"' in s.get("/setup")
    assert "key_file" not in json.dumps(s.doc()["draft"]) and "/secret" not in json.dumps(s.doc())
    s.explained()
    s.post("/setup/draft", _form="say", text="and one more thing")
    s.post("/setup/draft", _form=f"fix:{RIDES}", text="half a corr")
    assert ">and one more thing</textarea>" in s.get("/setup")
    assert ">half a corr</textarea>" in s.get("/setup?" + urlencode({"source": RIDES}))
    s.post("/setup/confirm")
    typed = dict(_form="dec", decisions="1", late="per_source", late_1="7", twice="block", new_column="record",
                 told_summary="1", summary_time="06:45", told_to="someone@", see_shown="1", see_text="how full each dock is")
    s.post("/setup/draft", **typed)

    def stands():
        page = s.get("/setup")
        assert ">how full each dock is</textarea>" in page and 'value="06:45"' in page and 'value="someone@"' in page
        for name, value in (("late", "per_source"), ("twice", "block"), ("new_column", "record")):
            assert re.search(rf'name="{name}" value="{value}" checked', page), name
        assert re.search(r'name="late_1"[^>]*value="7"', page)
    stands()
    s.restart()
    stands()
    s.post("/setup/go", step="2")                                   # back, forward, a correction, a new proposal
    assert ">and one more thing</textarea>" in s.get("/setup")
    s.post("/setup/correct", key=BIKES, text="call it Bike register")
    s.post("/setup/confirm")
    stands()
    # an answer that cannot be taken is refused with what was typed still there
    s.post("/setup/decide", **{k: v for k, v in typed.items() if k != "_form"})
    assert "someone@” is not an email address" in s.flash()
    stands()
    s.post("/setup/decide", **{**{k: v for k, v in typed.items() if k != "_form"}, "told_to": "someone@example.com"})
    assert s.doc()["step"] == 4 and s.doc()["decisions"]["told"]["to"] == "someone@example.com"
    s.post("/setup/draft", _form="missing", text="late deliveries")
    s.post("/setup/draft", _form="pre", alerts_shown="1", name_trips="Every ride")
    page = s.get("/setup")
    assert ">late deliveries</textarea>" in page and 'value="Every ride"' in page
    assert not re.search(r'name="alert_long_ride"[^>]*checked', page)
    s.post("/setup/go", step="3")
    s.post("/setup/go", step="4")
    assert ">late deliveries</textarea>" in s.get("/setup")


def test_words_a_button_could_not_take_are_still_in_the_field(fresh):
    s = fresh
    s.explained()
    with s.flow.session.change() as d:
        d["work"] = {"status": "running", "what": "understand"}
    s.post("/setup/say", text="we also sell helmets")
    assert "still reading" in s.flash() and ">we also sell helmets</textarea>" in s.get("/setup")


# ------------------------------------------------------------------ what is said about the decisions is true (S13)
def test_an_email_is_promised_only_when_there_is_an_address_and_a_way_to_send_it(fresh):
    s = fresh
    s.decided()
    page = plain(s.get("/setup"))
    assert "No email address is set, so nothing is emailed yet" in page and "You get an email" not in page
    s.post("/setup/decide", **FORM, told_to="owner@example.com")
    page = plain(s.get("/setup"))
    assert "Messages are for owner@example.com, but no mail server is set up yet" in page
    b = s.build(told_to="owner@example.com")
    told = [a["said"] for a in b["applied"] if "owner@example.com" in a["said"]]
    assert told and "written to the outbox" in told[0]
    assert W.load(s.ws.root).alerts["smtp"]["to"] == "owner@example.com"
    assert D.told_in_words({"at_once": True, "summary": True, "summary_time": "08:00"}, "a@b.co", True) == \
        "You get an email at once when something needs you, and a summary every morning at 08:00, at a@b.co."


def test_the_late_hours_said_are_the_ones_detection_uses(fresh):
    s = fresh
    s.decided()
    b = s.build(late="1h")
    said = next(a["said"] for a in b["applied"] if "late" in a["said"].lower())
    ids = B.source_ids(s.ws, s.doc())
    per = D.late_by_source(W.load(s.ws.root), ids)
    names = {k: {"name": x["understanding"]["name"]} for k, x in s.doc()["sources"].items()}
    assert per and said.startswith(D.late_in_words(per, names))
    if len(set(per.values())) > 1:
        assert all(names[k]["name"] in said for k in per)


# ------------------------------------------------------------------ one screen per step
def test_one_screen_per_step_only_the_current_one_lit_and_visited_ones_can_be_opened(fresh):
    s = fresh
    lit = lambda p: re.findall(r'<span class="on" aria-current="step">(\d) (\w+)<', p)      # noqa: E731
    seen = lambda p: re.findall(r'<button class="seen"[^>]*>(\d) ', p)                      # noqa: E731
    page = s.get("/setup")
    assert lit(page) == [("1", "Connect")] and not seen(page) and 'id="setup-understood"' not in page
    assert "pa_bike_raw_live" in page and "pa_bike_test" in page             # the names, before any test
    s.post("/setup/connected")
    assert "Choose where the tables are kept first." in s.flash()
    s.connect()
    page = s.post("/setup/connected")
    assert lit(page) == [("2", "Explain")] and seen(page) == ["1"] and 'id="setup-storage"' not in page
    s.post("/setup/say", text="We rent bikes.")
    page = s.post("/setup/confirm")
    assert lit(page) == [("3", "Decide")] and 'id="setup-see"' in page and 'id="setup-plan"' not in page
    page = s.post("/setup/decide", **FORM)
    assert lit(page) == [("4", "Preview")] and 'id="setup-plan"' in page and 'id="setup-see"' not in page
    page = s.post("/setup/go", step="1")
    assert lit(page) == [("1", "Connect")] and seen(page) == ["2", "3", "4"]
    assert lit(s.post("/setup/go", step="4")) == [("4", "Preview")]
    s.post("/setup/go", step="5")
    assert s.doc()["step"] == 4                                              # never to one not reached


def test_the_sources_to_check_come_first_and_a_row_opens_its_panel(fresh):
    s = fresh
    s.explained()
    with s.flow.session.change() as d:
        last = list(d["sources"])[-1]
        d["sources"][last]["understanding"].update(key=[], asked={"columns": []})
    page = s.get("/setup")
    rows = re.findall(r'<tr data-href="([^"]+)".*?</tr>', page, re.S)
    assert len(rows) == len(s.doc()["sources"])
    marks = re.findall(r">(Check this|Looks right)<", page)
    assert marks[0] == "Check this" and marks == sorted(marks) and page.count(last.split("/")[-1].split("#")[0]) >= 0
    assert ">Correct<" not in page and 'id="source-panel"' not in page
    panel = s.get(html.unescape(rows[0]))
    assert 'id="source-panel"' in panel and ">Fix this</button>" in panel and "Its columns" in panel
    page = s.post("/setup/correct", key=RIDES, text="call it Trip book")
    assert "What changed" in page and "Its name: Trip book (was Ride ledger)" in plain(page) and ">Undo<" in page and 'id="source-panel"' in page
    s.post("/setup/undo", key=RIDES)
    assert s.doc()["sources"][RIDES]["understanding"]["name"] == "Ride ledger"


def test_the_sources_no_table_uses_are_listed_with_a_way_to_a_table(fresh):
    s = fresh
    s.decided()
    s.post("/setup/decide", **FORM)
    page = s.get("/setup")
    part = page[page.index('id="setup-unused"'):page.index('id="setup-missing"')]
    used = {k for t in s.doc()["plan"]["tables"] for k in t["sources"]}
    assert part.count("Add a table from this") == len(set(s.doc()["sources"]) - used) > 0
    assert "Something missing?" in page and "Build my pipelines" in page


# ------------------------------------------------------------------ tables made later (S15, S16)
def _installed(s):
    """The rides table's pipeline is installed and has never loaded."""
    import shutil
    shutil.copy(s.src / "trips.yaml", s.ws.contracts / "trips.yaml")
    shutil.copytree(s.src / "trips", s.ws.pipelines / "trips")


def test_a_table_being_built_is_being_built_and_does_not_need_attention(fresh):
    s = fresh
    _installed(s)
    job = s.ws.jobs / "g-1" / "job.json"
    job.parent.mkdir(parents=True)

    def told(status):
        job.write_text(json.dumps({"job_id": "g-1", "status": status, "pipeline_id": "trips", "owner_pid": os.getpid()}))
        time.sleep(M.KEEP_S + 0.1)                                   # past the page's memory: it must notice the job itself
        return plain(s.get("/")), plain(s.get("/data"))
    home, data = told("orchestrating")
    assert "is being built" in home and "Your data needs attention" not in home and "Being built" in data
    home, data = told("failed")                                      # nobody is making it now: it has never been loaded
    assert "Your data needs attention" in home and "Not loaded yet" in data


def test_the_words_written_with_a_new_pipeline_are_saved_and_never_replace_a_person_s(fresh, tmp_path):
    from pipeline_agent import names as N
    from pipeline_agent.generation import job as G
    s = fresh
    _installed(s)
    by = {"decided_by": "t", "decided_via": "test", "decided_at": "2026-01-01T00:00:00"}
    N.save(s.ws.contracts, {"sources": {"rides": {"name": "The ledger"}}}, by)
    st = G.staging_dir(tmp_path / "job")
    st.mkdir(parents=True)
    assert G.save_words(tmp_path / "job", s.ws.root, "trips", by) == ""
    (st / "names.json").write_text(json.dumps({
        "table": {"name": "Rides", "meaning": "Every ride.", "row": "One row is one ride.",
                  "columns": {"fare_eur": {"name": "Fare", "meaning": "What it cost."}, "ghost": {"name": "Ghost"}}},
        "sources": {"rides": {"name": "Rides file", "meaning": "The rides as delivered."}, "dock_feed": {"name": "Dock reports"}}}))
    assert "described" in G.save_words(tmp_path / "job", s.ws.root, "trips", by)
    n = N.load(s.ws.contracts)
    assert n.name("table", "trips") == "Rides" and n.column("table", "trips", "fare_eur") == "Fare"
    assert n.name("source", "rides") == "The ledger" and n.name("source", "dock_feed") == "Dock reports"
    (st / "names.json").write_text("not json")                       # words never fail a pipeline
    assert "not saved" in G.save_words(tmp_path / "job", s.ws.root, "trips", by)
    assert N.load(s.ws.contracts).name("table", "trips") == "Rides"


def test_both_ways_of_writing_a_pipeline_ask_for_the_words():
    from pipeline_agent.generation import instructions, instructions_dbt
    assert "names.json" in instructions.CONVENTIONS and "names.json" in instructions_dbt.CONVENTIONS_DBT


def test_every_part_of_the_page_script_has_the_helpers_it_calls():
    """A block of app.js that calls q() or qa() without one of its own stops with an error, and nothing in
    it works: the setup's saving of every field did not run in a browser (found by the panel's Chrome test)."""
    import re
    from pathlib import Path

    from pipeline_agent.dashboard import layout
    js = (Path(layout.__file__).parent / "static" / "app.js").read_text()
    for block in re.split(r"^\(function\(\)\{", js, flags=re.M)[1:]:
        for name in ("q", "qa"):
            if re.search(rf"(?<![\w.]){name}\(", re.sub(rf"function {name}\(", "", block)):
                assert f"function {name}(" in block, block[:200]


def test_the_ask_page_offers_first_what_the_person_said_they_want_to_know(tmp_path):
    """Brief X6 stage 7: after a setup that knew "Which deliveries were late?", the page offered "Which placed in
    comes up most often"."""
    from types import SimpleNamespace
    from pipeline_agent.dashboard.ui import dashboardspage as P
    f = tmp_path / "state" / "setup" / "session.json"
    f.parent.mkdir(parents=True)
    f.write_text(json.dumps({"plan": {"questions": [
        {"question": "Which rides were long?", "table": "rides", "columns": ["minutes"]},
        {"question": "Which docks are empty?", "table": "docks", "columns": ["bikes"]},          # its table was not built
        {"question": "Which rides were wet?", "table": "rides", "columns": ["rain"]}]}}))       # its column is not there
    w = SimpleNamespace(root=tmp_path)
    assert P._own_questions(w, {"tables": {"rides": {"columns": {"minutes": {}}}}}) == ["Which rides were long?"]
    assert P._own_questions(SimpleNamespace(root=tmp_path / "none"), {"tables": {}}) == []


def test_the_page_does_not_say_nothing_is_built_while_it_builds():
    from pipeline_agent.dashboard.ui import setuppage as P
    page = lambda **d: P._shell("t", "s", "", {"step": 4, **d}, False, "", False, False, False)   # noqa: E731
    assert "Nothing is built or changed until" in page() and "Nothing is built or changed until" not in page(build={"status": "running"})


def test_the_rules_page_promises_an_email_only_when_one_can_be_sent(fresh):
    """Brief X6 fault 23: Governance said "you get an email at once" in a workspace with no address."""
    s = fresh
    s.decided()
    for path in ("/governance", "/policy"):
        page = plain(s.get(path))
        assert "you get an email at once" not in page and "No email address is set up, so nothing is emailed" in page, path
    assert T.means(T.NOTIFY) == T.MEANS[T.NOTIFY] and T.means(T.ASK, s.ws) == T.MEANS[T.ASK]


def test_the_health_page_does_not_wait_for_a_dashboard_tool_that_is_there(fresh):
    """Brief X6 fault 26."""
    s = fresh
    page = plain(s.get("/health/querying"))
    assert "dashboard tool is connected" not in page and "Which dashboards read a table is shown" in page
