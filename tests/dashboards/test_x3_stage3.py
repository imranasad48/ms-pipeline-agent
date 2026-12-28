"""Brief X3, stage 3: Grafana as a service of the workspace's stack, the deterministic renderer, the
dashboard agent (a stand-in here: tests/dashboards/standin_agent.py), the Dashboards pages, Settings >
Visualization, the engineer view's tab, and the assistant's action and tool."""
from __future__ import annotations

import datetime as dt
import json
import re
import sys
import time
from pathlib import Path

import pytest
import yaml

from pipeline_agent.airflow import compose as C
from pipeline_agent.assistant import actions as AA
from pipeline_agent.assistant import tools as AT
from pipeline_agent.dashboard import health_data as HD
from pipeline_agent.dashboard.data import Paths
from pipeline_agent.dashboard.ui import model as M
from pipeline_agent.dashboards import agent as AG
from pipeline_agent.dashboards import definition as D
from pipeline_agent.dashboards import grafana as GF
from tests.dashboard.test_ui import ENG, get, post, system, visible  # noqa: F401

STANDIN = str(Path(__file__).with_name("standin_agent.py"))

DAY = {"id": "c2", "title": "Trips a day", "sentence": "How many trips started each day.", "table": "trips",
       "measure": {"kind": "count"}, "group": {"by": "time", "column": "started_at", "grain": "day"}, "kind": "line"}
FARE = {"id": "c1", "title": "Fares", "sentence": "All fares together, in euros.", "table": "trips",
        "measure": {"kind": "sum", "column": "fare_eur"}, "kind": "number"}
BAD = {"id": "c3", "title": "Bikes", "sentence": "Total of the bike names.", "table": "trips",
       "measure": {"kind": "sum", "column": "bike_ref"}, "kind": "number"}
DOCK = {"id": "c3", "title": "Busiest docks", "sentence": "The docks most trips start from.", "table": "trips",
        "measure": {"kind": "count"}, "group": {"by": "category", "column": "dock_from", "top": 5}, "kind": "bars"}
LIST = {"id": "c4", "title": "Minutes by dock", "sentence": "Average minutes per trip, by dock.", "table": "trips",
        "measure": {"kind": "avg", "column": "minutes"}, "group": {"by": "category", "column": "dock_from"}, "kind": "table"}


@pytest.fixture
def agent(monkeypatch):
    monkeypatch.setattr(AG, "ARGV", [sys.executable, STANDIN])
    monkeypatch.setenv("ANTHROPIC_API_KEY", "must-not-reach-the-agent")

    def script(s, answers, tools=()):
        f = AG.work_dir(s.ws.root) / "standin.json"
        f.write_text(json.dumps({"answers": answers, "tools": list(tools)}))
    return script


def _wait(s, timeout=60):
    end = time.monotonic() + timeout
    while time.monotonic() < end and AG.drafting(s.ws.root):
        time.sleep(0.2)
    assert not AG.drafting(s.ws.root)


def _draft(s):
    [d] = [d for d in D.all_(s.ws.root) if d["status"] == "draft"]
    return d


# ------------------------------------------------------------------ Grafana in the stack
def test_grafana_is_a_pinned_service_of_the_stack_on_this_computer_only(system):
    ws = system.ws
    doc = yaml.safe_load(C.render(ws))
    g = doc["services"]["grafana"]
    assert g["image"] == f"{GF.IMAGE}@{GF.IMAGE_DIGEST}" and GF.IMAGE_DIGEST.startswith("sha256:")
    assert g["ports"] == ["127.0.0.1:3000:3000"] and g["mem_limit"] == "384m"
    assert "grafana:/var/lib/grafana" in g["volumes"] and "grafana" in doc["volumes"]
    env = g["environment"]
    assert env["GF_PLUGINS_PREINSTALL_SYNC"] == f"{GF.PLUGIN}@{GF.PLUGIN_VERSION}"
    assert env["GF_AUTH_ANONYMOUS_ENABLED"] == "true" and env["GF_AUTH_DISABLE_LOGIN_FORM"] == "true"
    binds = {v["target"]: v for v in g["volumes"] if isinstance(v, dict)}
    assert binds["/etc/grafana/provisioning"]["read_only"] and binds["/etc/grafana/datautonomic-dashboards"]["read_only"]
    assert "grafana" in C.services(ws)
    C.write(ws)
    ds = yaml.safe_load((GF.folder(ws.root) / "provisioning" / "datasources" / "datautonomic.yaml").read_text())
    [src] = ds["datasources"]
    assert src["type"] == GF.PLUGIN and src["url"] == f"http://host.docker.internal:{ws.dashboard_port}"
    prov = yaml.safe_load((GF.folder(ws.root) / "provisioning" / "dashboards" / "datautonomic.yaml").read_text())
    assert prov["providers"][0]["folder"] == GF.FOLDER and prov["providers"][0]["allowUiUpdates"] is False


def test_the_renderer_orders_panels_uses_cobalt_says_what_each_reads_and_takes_time_from_the_workspace_clock():
    cat = {"tables": {"trips": {"name": "Trips", "columns": {"started_at": {"name": "Started at", "kind": "time"},
                                                                "dock_from": {"name": "Dock from", "kind": "text"}}}}}
    charts = [dict(LIST, checks={}), dict(DOCK, checks={}), dict(DAY, checks={"span": ["2026-10-01", "2026-12-30"]}),
              dict(FARE, checks={})]
    doc = {"id": "trips-abc123", "title": "Trips", "sentence": "How trips go.", "charts": charts}
    clock = dt.date(2026, 11, 11)                                  # replaying: the computer's clock is later
    out = GF.render(doc, cat, "http://localhost:8099", clock, "UTC")
    assert out == GF.render(doc, cat, "http://localhost:8099", clock, "UTC")          # deterministic
    assert [p["type"] for p in out["panels"]] == ["stat", "timeseries", "barchart", "table"]
    assert out["panels"][0]["gridPos"]["y"] == 0 and all(p["gridPos"]["y"] > 0 for p in out["panels"][1:])
    assert all(p["fieldConfig"]["defaults"]["color"] == {"mode": "fixed", "fixedColor": GF.COBALT} for p in out["panels"])
    assert GF.COBALT.lower() in Path(GF.__file__).parents[1].joinpath("dashboard/static/datautonomic.css").read_text().lower()
    assert out["panels"][1]["description"] == "How many trips started each day. Reads: Trips."
    assert out["time"] == {"from": "2026-10-01T00:00:00.000Z", "to": "2026-11-11T23:59:59.000Z"}
    assert out["links"][0]["url"] == "http://localhost:8099/dashboards/trips-abc123"
    t = out["panels"][1]["targets"][0]
    assert t["url"] == "/reporting/dashboards/trips-abc123/charts/c2" and t["datasource"]["uid"] == GF.DATASOURCE_UID
    assert "sql" not in json.dumps(out).lower().replace("mysql", "")
    weekly = dict(DAY, id="c5", group={"by": "time", "column": "started_at", "grain": "week"},
                  checks={"span": ["2026-09-07", "2026-09-28"]})
    assert GF.time_range({"charts": [weekly]}, clock) == (dt.date(2026, 9, 7), dt.date(2026, 10, 4))   # the whole last week
    monthly = dict(weekly, group={"by": "time", "column": "started_at", "grain": "month"},
                   checks={"span": ["2026-08-01", "2026-09-01"]})
    assert GF.time_range({"charts": [monthly]}, clock)[1] == dt.date(2026, 9, 30)
    assert GF.time_range({"charts": [dict(monthly, checks={"span": ["2026-10-01", "2026-11-01"]})]}, clock)[1] == clock
    assert out["panels"][0]["fieldConfig"]["defaults"]["decimals"] == 2                  # a sum of euros: 1,882.78
    none = GF.render({**doc, "charts": [dict(FARE, checks={})]}, cat, "http://x", clock)
    assert none["time"]["to"].startswith("2026-11-11") and none["time"]["from"].startswith("2026-10-12")


# ------------------------------------------------------------------ the pages and the agent
def test_the_menu_has_dashboards_between_health_and_activity_and_the_empty_page_explains(system):
    code, page = get(system, "/dashboards")
    assert code == 200
    menu = re.findall(r'<nav class="nav" aria-label="Main">(.*?)</nav>', page, re.S)[0]
    labels = re.findall(r"</svg>([A-Za-z]+)", menu)
    assert labels[labels.index("Health") + 1] == "Dashboards" and labels[labels.index("Dashboards") + 1] == "Activity"
    assert "data-empty" in page and "A dashboard is a page of charts" in page and 'href="/dashboards/ask"' in page
    code, ask = get(system, "/dashboards/ask")
    assert code == 200 and "What do you want to see?" in ask and 'id="suggested"' in ask
    assert "trips" in visible(ask).lower()                                # drawn from this workspace's tables


def test_a_request_is_drafted_checked_revised_and_waits_and_nothing_reaches_grafana(system, agent):
    s = system
    agent(s, [{"title": "Trips", "sentence": "How the trips go.", "charts": [FARE, DAY, BAD]},
              {"title": "Trips", "sentence": "How the trips go.", "charts": [FARE, DAY, DOCK, LIST]}],
          tools=[["tables", {}], ["try_chart", {"chart": FARE}]])
    code, to, msg, err, _ = post(s, "/dashboards/ask", q="How are the trips going, day by day?")
    assert code == 303 and to == "/dashboards" and not err and "being drafted" in msg
    _wait(s)
    d = _draft(s)
    assert [c["id"] for c in d["charts"]] == ["c1", "c2", "c3", "c4"] and d["tries"] == 2 and d["dropped"] == []
    asked = (AG.work_dir(s.ws.root) / "standin_asked.jsonl").read_text().splitlines()
    assert "How are the trips going" in asked[0] and "holds text, not number" in asked[1]       # told why, then revised
    assert all(line.endswith(" 0") for line in (AG.work_dir(s.ws.root) / "standin_pids.txt").read_text().splitlines())
    [run] = [r for r in D.read_record(s.ws.root) if r["kind"] == "agent_run"]
    assert run["passed"] == 4 and run["proposed"] == 4 and run["tries"] == 2 and run["by"] == s.ws.user
    assert GF.published(s.ws.root) == []                                       # a draft is never in Grafana
    code, page = get(s, "/dashboards")
    assert "Draft · waiting for you" in page and "4 charts" in page
    code, home = get(s, "/")
    assert 'data-low="' + d["id"] in home and "1 low priority" in home
    HD.clear_cache()
    w = M.world(Paths.from_workspace(s.ws))
    assert all(n["key"] != d["id"] for n in w.needs)                           # never counted as waiting (amber)
    code, one = get(s, f"/dashboards/{d['id']}")
    assert code == 200 and one.count('class="card chartdef"') == 4
    for ch in d["charts"]:
        assert ch["sentence"] in one
    assert one.count('<li class="ok">') == 4 * 5 and "<details class=\"eng-q\"><summary>For engineers: the query" in one
    assert "<details class=\"eng-q\" open" not in one and "<canvas" not in one
    assert 'action="/dashboards/' + d["id"] + '/accept"' in one and "/discard" in one


def test_a_chart_that_never_passes_is_left_out_with_its_reason(system, agent):
    s = system
    agent(s, [{"title": "Trips", "sentence": "How the trips go.", "charts": [FARE, BAD]}])
    assert AG.start_draft(s.ws.root, "Show me the fares and the bikes", "Ada") == ""
    _wait(s)
    d = _draft(s)
    assert [c["id"] for c in d["charts"]] == ["c1"] and d["tries"] == AG.MAX_TRIES
    [x] = d["dropped"]
    assert x["chart"]["id"] == "c3" and "holds text" in x["reason"]
    code, one = get(s, f"/dashboards/{d['id']}")
    assert 'id="dropped"' in one and "holds text" in one


def test_accept_change_and_remove_are_the_person_s_and_go_in_the_decision_record(system, agent):
    s = system
    agent(s, [{"title": "Trips", "sentence": "How the trips go.", "charts": [FARE, DAY]}])
    AG.start_draft(s.ws.root, "How are the trips going?", "Ada")
    _wait(s)
    d = _draft(s)
    code, to, msg, err, _ = post(s, f"/dashboards/{d['id']}/accept")
    assert not err and to == f"/dashboards/{d['id']}" and GF.published(s.ws.root) == [d["id"]]
    g = json.loads((GF.dashboards_dir(s.ws.root) / f"{d['id']}.json").read_text())
    assert g["uid"] == d["id"][:40] and [(p["type"], p["title"]) for p in g["panels"]] == [
        ("stat", "Fares"), ("timeseries", "Trips a day"), ("text", "")]          # the line under a chart over time (X7)
    code, page = get(s, "/dashboards")
    assert "Live" in page and "Open in Grafana" in page and f"/dashboards/ask?change={d['id']}" in page
    # a change: drafted, the live one stays until it is accepted
    agent(s, [{"title": "Trips", "sentence": "How the trips go, by dock.", "charts": [FARE, DAY, DOCK]}])
    code, to, msg, err, _ = post(s, "/dashboards/ask", q="Add the busiest docks", change=d["id"])
    assert not err
    _wait(s)
    ch = _draft(s)
    assert ch["replaces"] == d["id"] and json.loads((GF.dashboards_dir(s.ws.root) / f"{d['id']}.json").read_text()) == g
    post(s, f"/dashboards/{ch['id']}/accept")
    g2 = json.loads((GF.dashboards_dir(s.ws.root) / f"{d['id']}.json").read_text())
    assert [p["title"] for p in g2["panels"]] == ["Fares", "Trips a day", "Busiest docks (5 largest)", ""]      # a cut chart says so (X6); the line (X7)
    assert [p["type"] for p in g2["panels"]][-1] == "text"
    assert GF.published(s.ws.root) == [d["id"]] and D.load(s.ws.root, ch["id"]) is None
    # the table page names the dashboards that read the table (from their definitions)
    HD.clear_cache()
    assert f'href="/dashboards/{d["id"]}"' in get(s, "/data/trips")[1] and "Read by the dashboard" in visible(get(s, "/data/trips")[1])
    post(s, f"/dashboards/{d['id']}/remove")
    assert GF.published(s.ws.root) == [] and D.load(s.ws.root, d["id"]) is None
    HD.clear_cache()
    assert "No dashboard reads it yet." in visible(get(s, "/data/trips")[1])
    code, rec = get(s, "/governance?tab=record")
    text = visible(rec)
    for word in ("Dashboard accepted", "Dashboard changed", "Dashboard removed"):
        assert word in text
    kinds = [(r["kind"], r["by"]) for r in D.read_record(s.ws.root) if r["kind"] in ("accepted", "changed", "removed")]
    assert sorted(k for k, _ in kinds) == ["accepted", "changed", "removed"] and {b for _, b in kinds} == {s.svc.settings.actor}


def test_a_person_s_own_copy_in_grafana_is_never_touched_and_the_pages_say_so(system):
    s = system
    own = GF.folder(s.ws.root) / "my-copy.json"                     # anything outside the provisioned folder
    own.parent.mkdir(parents=True, exist_ok=True)
    own.write_text("{}")
    assert AG.republish_all(s.ws.root) == 0 and own.read_text() == "{}"
    code, viz = get(s, "/settings?s=visualization")
    t = visible(viz)
    assert "Grafana has no sign-in" in t and "Save as" in t and "never touches your copy" in t
    code, page = get(s, "/dashboards")
    assert "Save as" in visible(page) and "no sign-in" in visible(page)


def test_the_engineer_tab_shows_definitions_queries_checks_cache_and_runs(system, agent):
    s = system
    agent(s, [{"title": "Trips", "sentence": "How the trips go.", "charts": [FARE, DAY]}])
    AG.start_draft(s.ws.root, "How are the trips going?", "Ada")
    _wait(s)
    d = _draft(s)
    get(s, f"/reporting/dashboards/{d['id']}/charts/c1")
    code, page = get(s, "/system?tab=dashboards", ENG)
    assert code == 200 and 'id="dash-eng"' in page and "SELECT" in page and "reconciles" in page
    assert "cached" in page and GF.IMAGE_DIGEST in page and "How are the trips going?" in page


# ------------------------------------------------------------------ the assistant
def test_the_assistant_lists_dashboards_and_prepares_a_request_but_never_accepts(system, agent):
    s = system
    agent(s, [{"title": "Trips", "sentence": "How the trips go.", "charts": [FARE]}])
    AG.start_draft(s.ws.root, "How are the trips going?", "Ada")
    _wait(s)
    HD.clear_cache()
    w = M.world(Paths.from_workspace(s.ws))
    out = AT.run(w, "dashboards")
    assert out["count"] == 1 and out["dashboards"][0]["state"].startswith("draft")
    card = AA.check(w, "make_dashboard", {"request": "Late trips by dock, week by week"})
    assert card["link"].startswith("/dashboards/ask?q=Late+trips") and card["kind"] in AA.OPENS_A_PAGE
    assert AA.run(card).startswith("The request opens")
    assert D.all_(s.ws.root)[0]["status"] == "draft"                       # nothing was accepted or drafted
    for never in ("accept_dashboard", "discard_dashboard", "remove_dashboard"):
        with pytest.raises(AA.Refused):
            AA.check(w, never, {})
    with pytest.raises(AA.Refused):
        AA.check(w, "make_dashboard", {"request": "x"})


def test_the_catalog_is_worked_out_once_until_the_records_change(system, monkeypatch):
    """Brief X3, stage 5 (D): on BigQuery the ask page took 24 s, working out every table's columns
    at each look. The ask page and the reporting endpoint share one catalog per state of the records."""
    from pipeline_agent.dashboards import catalog as DC
    s, built = system, []
    real = DC.build
    monkeypatch.setattr(DC, "build", lambda w, live: built.append(1) or real(w, live))
    HD.clear_cache()
    for _ in range(3):
        assert get(s, "/dashboards/ask")[0] == 200
    assert len(built) == 1
    (s.ws.root / "state" / "x.json").write_text("{}")          # other records change (a detection pass):
    HD.clear_cache()                                           # the tables did not, nor the catalog
    get(s, "/dashboards/ask")
    assert len(built) == 1

    class World:                                               # the parts of a World the key reads
        def __init__(self, loaded):
            self.root, self.contracts = s.ws.root, {"trips": {"version": 1}}
            self.tables = [{"table": "trips", "loaded_at": loaded, "version": 1, "rows": 10}]
    monkeypatch.setattr(DC, "build", lambda w, live: built.append(1) or {"tables": {}, "links": []})
    DC.for_world(World("09:00"), lambda: None)
    DC.for_world(World("09:00"), lambda: None)                 # gathered again, the same tables: kept
    assert len(built) == 2
    DC.for_world(World("10:00"), lambda: None)                 # the table loaded again: worked out again
    assert len(built) == 3


def test_a_live_dashboard_is_drawn_again_when_the_system_starts(system, agent, monkeypatch):
    """Brief X6 stage 5: a dashboard accepted earlier kept its old drawing after an update (nothing ever
    called what draws it again)."""
    s = system
    agent(s, [{"title": "Trips", "sentence": "How the trips go.", "charts": [FARE, DAY]}])
    AG.start_draft(s.ws.root, "How are the trips going?", "Ada")
    _wait(s)
    d = _draft(s)
    post(s, f"/dashboards/{d['id']}/accept")
    f = GF.dashboards_dir(s.ws.root) / f"{d['id']}.json"
    now = f.read_text()
    f.write_text("{}")
    from pipeline_agent import service as SV
    started = []

    class Only(SV.threading.Thread):                                 # the start's other parts are not what is asked here
        def start(self):
            started.append(self.name)
            if self.name == "dashboards":
                super().start()
    fresh = SV.Service(s.ws, 0, log=lambda *a: None)
    monkeypatch.setattr(fresh.worker, "start", lambda: None)
    monkeypatch.setattr(fresh, "_every", lambda *a, **k: None)
    monkeypatch.setattr(SV, "threading", type("T", (), {**vars(SV.threading), "Thread": Only}))
    fresh.start()
    fresh._stop.set()
    fresh.srv.server_close()
    assert "dashboards" in started
    end = time.time() + 30
    while f.read_text() != now and time.time() < end:
        time.sleep(0.1)
    assert f.read_text() == now
    # neither the file nor the drawing as accepted (X7), and tables that cannot be read now: the file it has stays
    AG._drawn(s.ws.root, d["id"]).unlink()
    f.write_text("{}")
    monkeypatch.setattr(AG, "context", lambda root: type("C", (), {"catalog": {"tables": {}, "links": []}})())
    assert s.svc.redraw_dashboards() == 0 and f.read_text() == "{}"


def test_the_time_range_of_an_accepted_dashboard_goes_on_with_the_data(system, agent):
    """Brief X9, E1: the range was fixed on the day of acceptance, and the lines never went on."""
    s = system
    agent(s, [{"title": "Trips", "sentence": "How the trips go.", "charts": [FARE, DAY]}])
    AG.start_draft(s.ws.root, "How are the trips going?", "Ada")
    _wait(s)
    d = _draft(s)
    post(s, f"/dashboards/{d['id']}/accept")
    f, kept = GF.dashboards_dir(s.ws.root) / f"{d['id']}.json", AG._drawn(s.ws.root, d["id"])
    now = json.loads(f.read_text())
    for p in (f, kept):                                              # accepted when the data ended a week earlier
        old = json.loads(p.read_text())
        old["time"]["to"] = "2000-01-08T23:59:59.000Z"
        p.write_text(json.dumps(old))
    s.svc._dashboards_key = None
    s.svc.deliver_alerts()
    for p in (f, kept):
        assert json.loads(p.read_text()) == now                       # the end moved, and nothing else
    late = {**now, "time": {**now["time"], "to": "2999-01-01T23:59:59.000Z"}}
    f.write_text(json.dumps(late))
    assert AG.follow(s.ws.root) == [] and json.loads(f.read_text()) == late       # never backwards
