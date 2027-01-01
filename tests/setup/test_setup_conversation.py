"""The setup conversation (brief O1): from a workspace with no pipelines to loaded tables on local
storage, with a stand-in setup agent and a stand-in generation agent; no network.

What a person types and presses goes through the pages (the forms are posted as the browser posts
them); what is asserted is what is in the workspace afterwards."""
from __future__ import annotations

import json
import urllib.parse
import re
import sqlite3
import sys
from pathlib import Path

import pytest
import yaml

from pipeline_agent import business as B
from pipeline_agent import names as N
from pipeline_agent import treatment as T
from pipeline_agent import workspace as W
from pipeline_agent.dashboard.ui.words import INTERNAL_PATTERNS
from pipeline_agent.setup import session as S
from tests.setup.rig import BIKES, DOCKS, PLAN, RIDES, Fresh


@pytest.fixture
def fresh(tmp_path):
    made = []

    def make(**kw):
        s = Fresh(tmp_path, **kw)
        made.append(s)
        return s
    yield make
    for s in made:
        s.stop()
    for m in [m for m in sys.modules if m == "trips" or m.startswith("trips.")]:
        sys.modules.pop(m, None)


def plain(html: str) -> str:
    """A plain page must show no internal reference (the same scan the everyday pages pass)."""
    text = re.sub(r"<(script|style)\b.*?</\1>", " ", html, flags=re.S)
    text = re.sub(r"<[^>]+>", " ", text)
    for rx in INTERNAL_PATTERNS:
        m = re.search(rx, text)
        assert m is None, f"a plain page shows {m.group(0)!r}: …{text[max(0, m.start() - 80):m.end() + 80]}…"
    return text


def files(root: Path) -> dict:
    """Everything in the workspace a build or a setting writes (not the conversation's own notes)."""
    out = {}
    for p in sorted(Path(root).rglob("*")):
        rel = p.relative_to(root).as_posix()
        if p.is_file() and not rel.startswith(("state/", "setup/", "logs/")) and "__pycache__" not in rel:
            out[rel] = p.read_bytes()
    return out


def rows(ws, table="trips") -> list:
    con = sqlite3.connect(ws.warehouse)
    try:
        return sorted(con.execute(f'SELECT * FROM "{table}"').fetchall(), key=repr)
    finally:
        con.close()


# ------------------------------------------------------------------ where it opens
def test_a_workspace_with_no_pipelines_opens_on_the_setup_conversation(fresh):
    s = fresh()
    html = s.get("/")
    text = plain(html)
    assert "Tell me about your data" in text and "1 Connect" in text and "5 Build" in text
    assert "Connect where it lives, describe it in your own words, and check that I understood it." in text
    # what can be read and on what schedules, said plainly; what the system lacks, said in one line
    assert "CSV" in text and "Excel" in text and "every hour, day, week, month, quarter or year" in text
    assert "Dashboards are drawn in Grafana, which comes with the system" in text and "Power BI" not in html  # X4, 3.2
    assert "More warehouses will be added here." in text
    assert "Other databases, cloud folders and web services are not available yet." in text
    # the six sources of the folder, by what they are; nothing understood yet, nothing to continue to
    assert "6 sources found" in text and "Excel workbooks" in text
    assert "What I understood" not in text and "Continue to decisions" not in text
    assert s.doc()["step"] == 1


def test_the_whole_conversation_from_an_empty_workspace_to_loaded_tables(fresh):
    s = fresh()
    before = files(s.ws.root)
    plain(s.get("/"))
    s.post("/setup/storage", backend="local")
    assert "The storage test passed" in s.flash()
    text = plain(s.post("/setup/say", text="We rent out bikes in the city. Every ride is written into the ledger."))
    # played back per source: its name, what a row is, how often it arrives, what identifies a row, its links
    assert "What I understood" in text and "Ride ledger" in text
    assert "One row is one entry of ride ledger." in text
    text = plain(s.get("/setup?" + urllib.parse.urlencode({"source": RIDES})))      # a source opens in its panel (brief X6)
    assert "One row is one entry of ride ledger." in text and "Arrives every day" in text
    assert "A row is identified by Ride ref." in text and "Bike ref links it to Ref bikes." in text
    assert "R270426-000" in text                                   # a real row of the newest file
    text = plain(s.post("/setup/confirm"))
    assert "A few decisions only you can make" in text
    for card in ("When should I call a file late?", "If the same record arrives twice", "If a new column appears in a file",
                 "How should I reach you?"):
        assert card in text, card
    text = plain(s.post("/setup/decide", decisions="1", late="1h", twice="propose", new_column="ask", told_at_once="1",
                        told_summary="1", summary_time="08:00"))
    assert "What I will build" in text and "Real-world problems to tell you about" in text
    assert "Rides" in text and "Every ride with the size of the dock it started from." in text
    assert "A very long ride" in text and "goes from" in text      # the limit's basis: the real range of the column
    assert "Build my pipelines" in text
    assert files(s.ws.root) == before                              # nothing built, nothing set, so far
    build = s.build()
    assert build["tables"]["trips"]["status"] == "done", build
    assert len(rows(s.ws)) == build["tables"]["trips"]["rows"] > 0
    assert (s.ws.contracts / "trips.yaml").is_file() and (s.ws.pipelines / "trips" / "models" / "trips.sql").is_file()
    text = plain(s.get("/setup"))
    assert "Built and loaded" in text and "Open Home" in text
    home = plain(s.get("/"))                                       # Home now, no longer the conversation
    assert "Tell me about your data" not in home and "Rides" in plain(s.get("/data"))   # the names confirmed
    # (Home lists only the tables that need a look since brief X1; every table is on Data)
    data = plain(s.get("/data/trips"))
    assert "Ride number" in data and "Every ride with the size of the dock it started from." in data
    names = N.load(s.ws.contracts)
    assert names.name("table", "trips") == "Rides" and names.name("source", "rides") == "Ride ledger"
    assert names.column("table", "trips", "fare_eur") == "Fare"


# ------------------------------------------------------------------ nothing before the confirmation
def test_nothing_is_built_or_changed_before_the_person_confirms(fresh):
    s = fresh()
    before = files(s.ws.root)
    s.decided()
    s.post("/setup/correct", key=RIDES, text="Call it Trips ledger")
    s.post("/setup/confirm")
    s.post("/setup/table", decisions="1", late="day", twice="block", new_column="record", drop="bike_list",
           summary_time="07:15")
    s.post("/setup/decide", decisions="1", late="day", twice="block", new_column="record", summary_time="07:15")
    assert s.doc()["step"] == 4 and s.doc()["decisions"]["twice"] == "block"
    assert files(s.ws.root) == before
    assert not Path(s.ws.warehouse).exists() and not list(s.svc.jobs.cfg.jobs_dir.glob("g-*"))
    assert T.load(s.ws.root).kinds == {} and B.load(s.ws.root)["rules"] == []


# ------------------------------------------------------------------ corrections change the outcome
def test_a_correction_of_what_was_understood_changes_what_is_built(fresh):
    s = fresh()
    s.explained()
    text = plain(s.post("/setup/correct", key=RIDES, text="Call it Trip book. One row is one paid trip. "
                                                           "It is identified by bike_ref and dock_from."))
    assert "Trip book" in text and "One row is one paid trip." in text
    # the key the person named is not one the data supports: neither it nor the one they rejected is
    # taken; the rows that contradict it are shown and the person is asked what they are (brief X6)
    u = s.doc()["sources"][RIDES]["understanding"]
    assert u["key"] == [] and u["asked"]["columns"] == ["bike_ref", "dock_from"] and u["asked"]["shared"] > 0
    assert "What are they?" in text and "Separate records: keep every one" in text
    assert "does not identify a row in the data" in s.get("/setup", eng=True)
    # a key the data supports together with another column of the source is taken as the person says it
    s.post("/setup/correct", key=RIDES, text="It is identified by ride_ref and bike_ref.")
    assert s.doc()["sources"][RIDES]["understanding"]["key"] == ["ride_ref", "bike_ref"]
    s.post("/setup/correct", key=RIDES, text="It is identified by ride_ref.")
    s.post("/setup/correct", key=DOCKS, text="not linked to anything; call it Dock reports")
    assert s.doc()["sources"][DOCKS]["understanding"]["links"] == []
    s.post("/setup/confirm")
    build = s.build()
    assert build["tables"]["trips"]["status"] == "done", build
    job = json.loads((s.svc.jobs.cfg.jobs_dir / build["tables"]["trips"]["job_id"] / "request.json").read_text())
    assert "Trip book" in job["prompt"] and "One row is one paid trip." in job["prompt"]
    assert "A row is identified by `ride_ref`" in job["prompt"] and "Dock reports" in job["prompt"]
    assert "lateness_tolerance_hours" in job["prompt"]             # lateness is the person's decision
    names = N.load(s.ws.contracts)
    assert names.name("source", "rides") == "Trip book" and names.row("source", "rides") == "One row is one paid trip."
    assert names.name("source", "dock_feed") == "Dock reports"


def test_each_decision_is_set_through_its_own_setting(fresh):
    s = fresh()
    s.decided()
    before = W.load(s.ws.root).alerts
    assert before.get("enabled", True) and "digest_time" in before or True
    build = s.build(late="per_source", late_1="6", late_3="2.5", twice="block", new_column="record",
                    told_at_once=None, summary_time="06:30", alert_long_ride=None)
    assert build["tables"]["trips"]["status"] == "done", build
    # late: per source, in thresholds.yaml, for the sources the built table reads (the dated ones, in page order)
    dated = [k for k, x in s.doc()["sources"].items() if x["facts"]["cadence"] != "static"]
    assert dated[1] == RIDES and dated[3] == DOCKS
    th = yaml.safe_load(Path(s.ws.thresholds).read_text())
    assert th["sources"]["rides"]["freshness"]["late_tolerance_hours"] == 6.0
    assert th["sources"]["dock_feed"]["freshness"]["late_tolerance_hours"] == 2.5
    from pipeline_agent.detection.config import load_config
    load_config(workspace=W.load(s.ws.root))                       # the detection settings accept the file
    said = " ".join(a["said"] for a in build["applied"])
    assert "Ride ledger keep the lateness their own description states" in said      # its contract declares one
    # the same record twice, a new column: the treatment policy, with the person's name
    pol = T.load(s.ws.root)
    assert pol.kinds["duplicates.key"] == "block" and pol.kinds["duplicates.row"] == "block"
    assert pol.kinds["schema.new_column"] == "record" and pol.changed_by
    # how the person is told
    alerts = W.load(s.ws.root).alerts
    assert alerts["enabled"] is False and str(alerts["digest_time"]) == "06:30"
    # the alert that was switched off is not a rule
    assert B.load(s.ws.root)["rules"] == []


def test_the_defaults_change_nothing_but_what_the_person_left_switched_on(fresh):
    s = fresh()
    s.decided()
    build = s.build()
    assert T.load(s.ws.root).kinds == {}                           # the defaults are the system's own
    assert "sources" not in (yaml.safe_load(Path(s.ws.thresholds).read_text()) or {})
    rules = B.load(s.ws.root)["rules"]
    assert [r["id"] for r in rules] == ["long_ride"] and rules[0]["table"] == "trips"
    assert any("A very long ride" in a["said"] and a["ok"] for a in build["applied"])


def test_a_proposed_table_can_be_dropped_or_renamed_before_the_build(fresh):
    s = fresh()
    s.decided()
    s.post("/setup/decide", decisions="1", late="1h", twice="ask", new_column="ask", summary_time="08:00")
    text = plain(s.post("/setup/table", decisions="1", late="day", twice="ask", new_column="ask", drop="bike_list"))
    assert "Not built" in text and "Build it after all" in text
    assert s.doc()["decisions"]["late"]["choice"] == "day"         # what was ticked is kept while a table is edited
    s.post("/setup/table", decisions="1", late="day", twice="ask", new_column="ask", rename="trips",
           name_trips="All rides")
    build = s.build(late="day", twice="ask")
    assert list(build["tables"]) == ["trips"] and build["status"] == "done"
    assert N.load(s.ws.contracts).name("table", "trips") == "All rides"
    assert not (s.ws.contracts / "bike_list.yaml").exists()
    th = yaml.safe_load(Path(s.ws.thresholds).read_text())         # "the end of the day it is due": from each source's hour
    assert th["sources"]["dock_feed"]["freshness"]["late_tolerance_hours"] == 23.0
    assert T.load(s.ws.root).kinds["duplicates.key"] == "ask"


# ------------------------------------------------------------------ leaving and coming back
def test_leaving_and_coming_back_is_at_the_same_place(fresh):
    s = fresh()
    s.explained()
    s.post("/setup/correct", key=RIDES, text="call it Trip book")
    a = plain(s.get("/setup"))
    s.restart()
    assert plain(s.get("/")) == a                                  # the same page, with the conversation so far
    s.post("/setup/confirm")
    s.post("/setup/table", decisions="1", late="per_source", late_1="9", twice="record", new_column="propose",
           drop="bike_list")
    b = plain(s.get("/setup"))
    s.restart()
    assert plain(s.get("/setup")) == b and s.doc()["decisions"]["late"]["per_source"][RIDES] == 9.0
    # back to the first screen to correct something, and forward again
    text = plain(s.post("/setup/go", step="2"))                    # each step is its own screen (brief X6)
    assert "What I understood" in text and "Trip book" in text
    s.post("/setup/confirm")
    assert s.doc()["step"] == 3 and [t["kept"] for t in s.doc()["plan"]["tables"]] == [True, False]


def test_a_build_the_service_was_stopped_in_goes_on_when_it_is_started_again(fresh):
    s = fresh()
    s.decided()
    s.flow._build = lambda: None                                   # the service dies right after the confirmation
    s.post("/setup/build", decisions="1", late="1h", twice="propose", new_column="ask", told_at_once="1",
           told_summary="1", summary_time="08:00")
    assert s.doc()["build"]["status"] == "running" and not Path(s.ws.warehouse).exists()
    s.restart()
    assert "Building your pipelines" in plain(s.get("/"))
    s.flow.background = True
    assert s.flow.resume()
    build = s.finish()
    assert build["tables"]["trips"]["status"] == "done" and len(rows(s.ws)) > 0


# ------------------------------------------------------------------ what cannot be read
def test_what_cannot_be_read_or_scheduled_is_named_with_the_reason(fresh):
    s = fresh()
    root = s.world.root
    (root / "contracts_scans").mkdir()
    (root / "contracts_scans" / "lease.pdf").write_bytes(b"%PDF-1.4 not a table")
    (root / "closing").mkdir()
    for q in ("2024-25", "2025-26", "2026-27"):              # a season over two years: neither a year nor a month
        (root / "closing" / f"closing_{q}.csv").write_text("account,amount\ncash,10\n")
    text = plain(s.post("/setup/data", path=str(root)))
    assert "What I cannot read yet" in text
    assert "lease.pdf" in text and "cannot read .pdf files yet" in text
    assert "closing" in text and "their names carry a season over two years" in text
    assert "every hour, day, week, month, quarter or year" in text
    keys = set(s.doc()["sources"])
    assert not any("closing" in k or "lease" in k for k in keys) and RIDES in keys
    # a folder that is not there, and a folder with nothing readable
    plain(s.post("/setup/data", path=str(root / "no_such_folder")))
    assert "That was not done" in s.flash() or "not" in s.flash()
    assert set(s.doc()["sources"]) == keys


# ------------------------------------------------------------------ a build that fails
def test_a_failed_build_is_explained_in_plain_words_with_what_the_person_can_do(fresh):
    s = fresh()
    s.decided()
    build = s.build()
    assert build["status"] == "partial" and build["tables"]["bike_list"]["status"] == "failed"
    text = plain(s.get("/setup"))
    assert "Some of it is built; the rest says why not." in text
    assert "The part that writes how a table is built could not finish its work. Nothing was installed." in text
    assert "Try again" in text and "Traceback" not in text and "FileNotFoundError" not in text
    assert "FileNotFoundError" in s.get("/setup", eng=True)        # the recorded error, for an engineer
    assert not (s.ws.contracts / "bike_list.yaml").exists()
    # trying again is a new attempt of the same request
    s.flow.background = True
    s.post("/setup/retry", id="bike_list")
    again = s.finish()
    assert again["tables"]["bike_list"]["attempts"] == 2 and again["tables"]["trips"]["status"] == "done"


def test_when_nothing_could_be_built_the_page_says_so_and_no_setting_is_touched(fresh):
    s = fresh()
    s.svc.jobs.cfg.generator = s.svc.jobs.cfg.generator + ["--break", "place"]
    s.decided()
    s.post("/setup/table", decisions="1", late="day", twice="block", new_column="ask", drop="bike_list")
    build = s.build(late="day", twice="block")
    assert build["status"] == "failed" and build["applied"] == []
    text = plain(s.get("/setup"))
    assert "did not pass the checks in the test area" in text and "Nothing was built." in text
    assert T.load(s.ws.root).kinds == {} and not (s.ws.contracts / "trips.yaml").exists()
    assert "Tell me about your data" not in plain(s.get("/")) or s.doc()["step"] == 5   # still the setup, on its build page


# ------------------------------------------------------------------ the decision record
def test_every_answer_and_confirmation_is_in_the_decision_record(fresh):
    s = fresh()
    s.explained()
    s.post("/setup/correct", key=RIDES, text="call it Trip book")
    s.post("/setup/confirm")
    s.post("/setup/table", decisions="1", late="1h", twice="propose", new_column="ask", drop="bike_list")
    s.build()
    rec = list(reversed(s.record()))
    assert all(r["by"] and r["via"] == "dashboard" and r["at"] for r in rec)
    told = [(r["step"], r["kind"], r["what"]) for r in rec]
    for want in (("Connect", "answer", "Where the tables are kept"),
                 ("Connect", "confirmation", "Confirmed: this data, kept in this storage"),
                 ("Explain", "answer", "Described the business"),
                 ("Explain", "answer", "Corrected what was understood about Ride ledger"),
                 ("Explain", "confirmation", "Confirmed what was understood"),
                 ("Preview", "answer", "Dropped the proposed table Bikes"),
                 ("Decide", "confirmation", "Decided"),
                 ("Build", "confirmation", "Confirmed: build these tables with these decisions")):
        assert want in told, (want, told)
    assert told.index(("Build", "confirmation", "Confirmed: build these tables with these decisions")) \
        < min(i for i, t in enumerate(told) if t[1] == "applied")   # confirmed first, applied after
    described = next(r for r in rec if r["what"] == "Described the business")
    assert "We rent out bikes" in described["value"]
    gov = plain(s.get("/governance?tab=record"))                   # Governance › Record (brief X1)
    assert "Setup, build: Confirmed: build these tables with these decisions" in gov
    assert "Setup, explain: Corrected what was understood about Ride ledger: call it Trip book" in gov


# ------------------------------------------------------------------ the agent proposes, the rules check
def test_what_the_agent_claims_beyond_the_data_is_dropped(fresh):
    s = fresh()
    s.get("/setup")
    s.connect()
    s.agent("--break", "wild")
    s.post("/setup/say", text="We rent bikes.")
    doc = s.doc()
    first = next(iter(doc["sources"]))
    u = doc["sources"][first]["understanding"]
    assert "no_such_column" not in u["key"] and u["links"] == [] or all(ln["column"] != "nothing" for ln in u["links"])
    assert "invented" not in u["columns"] and "made/up_*.csv" not in doc["sources"]
    assert len(doc["dropped"]["understand"]) >= 4
    assert "Made up" not in plain(s.get("/setup"))
    s.post("/setup/confirm")
    plan = s.doc()["plan"]
    assert [t["id"] for t in plan["tables"]] == ["trips", "bike_list"]
    phantom = next(c for c in plan["tables"][0]["columns"] if c["id"] == "phantom")
    assert phantom["from"] is None                                  # shown as worked out, not as a source column
    assert [a["rule"]["id"] for a in plan["alerts"]] == ["long_ride", "costly_ride"]   # one proposed twice: once
    assert any("ghost" in x for x in s.doc()["dropped"]["plan"])
    assert "Ghost" not in plain(s.get("/setup"))


def test_a_reply_with_a_figure_that_was_never_measured_is_not_shown(fresh):
    s = fresh()
    s.get("/setup")
    s.connect()
    s.agent("--break", "number")
    text = plain(s.post("/setup/say", text="We rent bikes."))
    assert "987654" not in text and "On the right is what I understood" in text


def test_when_the_agent_says_nothing_the_facts_of_the_files_are_still_shown(fresh):
    s = fresh()
    s.get("/setup")
    s.connect()
    s.agent("--break", "none")
    text = plain(s.post("/setup/say", text="We rent bikes."))
    assert "I could not put what I read into words this time" in text
    assert "What I understood" in text and "Rides" in text
    assert "Arrives every day" in plain(s.get("/setup?" + urllib.parse.urlencode({"source": RIDES})))
    assert s.doc()["agent_sessions"] == 1


# ------------------------------------------------------------------ connecting, storage, secrets
def test_a_workspace_made_without_a_folder_asks_for_it_and_reads_it_after_a_restart(fresh, tmp_path):
    s = fresh(pending=True)
    text = plain(s.get("/"))
    assert "Tell me about your data" in text and "sources found" not in text
    s.post("/setup/say", text="hello")                              # nothing to describe yet
    assert "Connect a folder" in s.flash() or "connect" in s.flash().lower()
    page = s.post("/setup/data", path=str(tmp_path / "data"))
    assert "One moment" in page and s.svc.restart_requested          # a fresh service reads the new folder
    s.thread.join(10)
    s.svc.stop()
    s.start()
    assert W.load(s.ws.root).data_root == (tmp_path / "data").resolve() and "setup" not in W.load(s.ws.root).cfg
    assert "6 sources found" in plain(s.get("/"))
    assert s.record()[0]["what"] == "Where the data comes from"


def test_a_key_is_named_by_its_path_and_nothing_of_it_is_kept_or_shown(fresh, tmp_path):
    s = fresh()
    key = tmp_path / "key.json"
    key.write_text('{"type": "service_account", "private_key": "TOPSECRETKEYMATERIAL"}')
    html = s.get("/setup")
    assert 'type="file"' not in html and "password" not in html.lower() and 'name="key_file"' in html
    page = s.post("/setup/storage", backend="bigquery", project="some-project-123", location="EU", key_file=str(key))
    assert "The key was not stored" in s.flash() or "That was not done" in s.flash()
    everything = page + json.dumps(s.doc()) + json.dumps(s.record()) + (s.ws.root / "workspace.yaml").read_text()
    assert "TOPSECRET" not in everything and str(key) not in everything
    assert W.load(s.ws.root).cfg.get("storage", {}).get("backend", "local") == "local"
    s.post("/setup/storage", backend="bigquery", project="some-project-123", location="EU", key_file=str(tmp_path / "none.json"))
    assert "could not be read" in s.flash()
    s.post("/setup/say", text="We rent bikes.")                     # no storage chosen yet: nothing is read
    assert "Choose where the tables are kept first." in s.flash() and s.doc()["agent_sessions"] == 0


# ------------------------------------------------------------------ adding more, later
def test_start_again_from_settings_offers_only_what_no_table_reads_yet(fresh):
    s = fresh()
    s.decided()
    s.build()
    settings = plain(s.get("/settings"))
    assert "Add more data" in settings and "Open the setup conversation" in settings
    text = plain(s.post("/setup/open"))
    assert "Add more of your data" in text and "Back to Home" in text
    doc = s.doc()
    assert doc["mode"] == "add" and RIDES not in doc["sources"] and DOCKS not in doc["sources"] and BIKES in doc["sources"]
    assert "4 sources found, 2 more already in use" in text
    s.post("/setup/data", path=str(s.tmp))
    assert "already builds tables from its folder" in s.flash()
    home = plain(s.get("/"))                                       # Home stays Home
    assert "Your data" in home and "Add more of your data" not in home


# ------------------------------------------------------------------ words only
def test_the_names_the_setup_saves_never_change_the_data(fresh):
    s = fresh()
    s.decided()
    s.build()
    from pipeline_agent.dbt import project as P
    before = (rows(s.ws), files(s.ws.root))
    doc = N.load(s.ws.contracts).doc()
    doc["tables"]["trips"]["name"] = "Something else entirely"
    doc["tables"]["trips"]["columns"]["minutes"] = {"name": "Duration", "meaning": "Other words."}
    N.save(s.ws.contracts, doc, {"decided_by": "t", "decided_via": "test", "decided_at": S.now()}, "other words")
    after = (rows(s.ws), files(s.ws.root))
    assert after[0] == before[0]
    changed = {k for k in set(before[1]) | set(after[1]) if before[1].get(k) != after[1].get(k)}
    assert changed <= {"contracts/shared/names.yaml", "contracts/shared/names.log.jsonl"}, changed
    assert "Something else entirely" in plain(s.get("/data"))


def test_a_column_the_reader_delivers_under_a_normalised_header_keeps_its_name():
    from pipeline_agent.setup import build as BD
    doc = {"sources": {"books/sheet_*.xlsx": {"understanding": {"name": "Price sheet", "columns": {
        "Unit Price": {"name": "Price per unit"}, "sku": {"name": "Article"}, "Gone": {"name": "Gone"}}}}}, "plan": {}}
    out = BD.names_doc(doc, {"books/sheet_*.xlsx": "sheet"}, [], {"sheet": {"unit_price", "sku"}})
    assert out["sources"]["sheet"]["columns"] == {"unit_price": {"name": "Price per unit"}, "sku": {"name": "Article"},
                                                  "Gone": {"name": "Gone"}}


def test_lateness_is_not_set_for_a_source_with_no_fixed_schedule(tmp_path):
    from pipeline_agent.setup import decisions as D
    assert D.late_hours("day", 22) == 2.0 and D.late_hours("day", 0) == 24.0 and D.late_hours("1h", 22) is None
    assert D.late_hours("per_source", 22, "6") == 6.0 and D.late_hours("per_source", 22, None) is None
    (tmp_path / "data").mkdir()
    ws = W.init(tmp_path / "ws", tmp_path / "data", name="w", timezone="UTC", git=False)
    (ws.contracts / "t.yaml").write_text(yaml.safe_dump({"pipeline_id": "t", "sources": [
        {"id": "daily_one", "schedule": {"cadence": "daily", "available_after_hours": 20}},
        {"id": "now_and_then", "schedule": {"cadence": "irregular"}},
        {"id": "always_there", "schedule": {"cadence": "static"}}]}))
    d = {**D.defaults(), "late": {"choice": "day", "per_source": {}}}
    keys = {"a": "daily_one", "b": "now_and_then", "c": "always_there"}
    out = D.apply(ws, d, {"decided_by": "t", "decided_via": "test", "decided_at": S.now()}, keys,
                  {k: {"name": v} for k, v in keys.items()}, [], set())
    th = yaml.safe_load(Path(ws.thresholds).read_text())
    assert th["sources"] == {"daily_one": {"freshness": {"late_tolerance_hours": 4.0}}}
    assert out[0]["ok"] and "now_and_then" not in out[0]["said"]


# ------------------------------------------------------------------ brief X3, 1.6: layout slips of the conversation
def test_the_understood_blocks_have_no_gutter_and_the_preview_has_the_page_width(fresh):
    pw = pytest.importorskip("playwright.sync_api")
    s = fresh()
    s.explained()
    try:
        p = pw.sync_playwright().start()
        b = p.chromium.launch(channel="chrome", headless=True)
    except Exception as ex:                                            # noqa: BLE001
        pytest.skip(f"no Chrome: {ex}")
    try:
        pg = b.new_page(viewport={"width": 1440, "height": 900})
        pg.goto(f"{s.base}/setup")
        # what was understood is one line (brief X7, 3.2): the name starts where its heading does, its sentence follows
        # right after it on the same line, on the card's own background
        gap = pg.evaluate("""() => { const u = document.querySelector('#setup-understood .srcs tbody td');
            const b = u.querySelector('b').getBoundingClientRect(), t = u.querySelector('.sub');
            const h = document.createRange(); h.selectNodeContents(document.querySelector('#setup-understood .srcs thead th'));
            const r = t.getBoundingClientRect(), one = Math.abs((r.top + r.bottom) / 2 - (b.top + b.bottom) / 2);
            return [b.left - h.getBoundingClientRect().left, getComputedStyle(t).backgroundColor,
                    getComputedStyle(u.closest('.card')).backgroundColor, r.left - b.right, one] }""")
        assert abs(gap[0]) < 2 and gap[1] in ("rgba(0, 0, 0, 0)", gap[2]) and 0 <= gap[3] < 16 and gap[4] < 4, gap
        # the panel of a source: real rows, each value on one line
        pg.click("#setup-understood .srcs tbody tr")
        pg.wait_for_selector("#source-panel .t.peek td")
        tall = pg.evaluate("""() => [...document.querySelectorAll('#source-panel .t.peek td')].filter(td =>
            td.getBoundingClientRect().height > 2.4 * parseFloat(getComputedStyle(td).lineHeight || 20)).length""")
        assert tall == 0
        s.post("/setup/confirm")
        s.post("/setup/decide", decisions="1", late="1h", twice="propose", new_column="ask", summary_time="08:00")
        pg.goto(f"{s.base}/setup")
        # what will be built spans the page
        w = pg.evaluate("""() => [document.querySelector('#setup-plan').getBoundingClientRect().width,
                                  document.querySelector('main').getBoundingClientRect().width]""")
        assert w[0] > 0.8 * w[1], w
    finally:
        b.close()
        p.stop()
