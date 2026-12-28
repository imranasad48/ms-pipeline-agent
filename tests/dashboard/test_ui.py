"""The everyday pages (Home, Data, Health, Activity, Governance, Settings) on the bike-share
fixture and on an empty workspace: each renders with data and with none, each action does what the
technical page's does and is logged, the engineer view switches the technical detail on and off,
nothing internal shows in the plain view, no page uses the network, and old addresses answer."""
from __future__ import annotations

import datetime as dt
import json
import re
import socket
import sys
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path

import pytest
import yaml

from pipeline_agent import feed as F
from pipeline_agent import notify_settings as NS
from pipeline_agent import treatment as T
from pipeline_agent import workspace as W
from pipeline_agent.dashboard import health_data as HD
from pipeline_agent.dashboard.data import Paths
from pipeline_agent.dashboard.ui import frame as UF
from pipeline_agent.dashboard.ui import model as M
from pipeline_agent.dashboard.ui import serve as UI
from pipeline_agent.dashboard.ui import words as WD
from pipeline_agent.healing.proposals import list_proposals
from tests.lifecycle.test_bikeshare_lifecycle import RENAMED, alias_agent, rename
from tests.lifecycle.test_bikeshare_outcomes import Sys2, _rewrite
from tests.lifecycle.test_new_column import CHECK as NEW_COLUMN, _adder, _helmet

SIX = ("/", "/data", "/health", "/activity", "/governance", "/settings")
OLD = ("/overview", "/handled", "/pipelines", "/pipeline/trips", "/incidents", "/proposals", "/policy", "/business",
       "/governance/audit", "/governance?open=trips", "/quarantine/trips")
# /health/<dashboard> is the one Health page of both views now (D17), not an old address
ENG = {"Cookie": f"{UF.COOKIE}=1"}


class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, *a, **k):
        return None


@pytest.fixture
def system(tmp_path):
    for m in ("trips", "trips.pipeline"):
        sys.modules.pop(m, None)
    HD.clear_cache()
    s = Sys2(tmp_path)
    s.agent_ran = False
    s.detect()                                  # the first evaluation: what the history holds is backlog
    s.af.trigger("trips", "first")
    s.port = s.svc.srv.server_address[1]
    yield s
    s.stop()
    HD.clear_cache()
    for m in ("trips", "trips.pipeline"):
        sys.modules.pop(m, None)


@pytest.fixture
def empty(tmp_path):
    HD.clear_cache()
    (tmp_path / "data").mkdir()
    ws = W.init(tmp_path / "ws", tmp_path / "data", name="nothing", timezone="UTC", git=False)
    yield Paths.from_workspace(ws)
    HD.clear_cache()


def get(s, path, headers=None):
    HD.clear_cache()
    req = urllib.request.Request(f"http://127.0.0.1:{s.port}{path}", headers=headers or {})
    try:
        with urllib.request.urlopen(req, timeout=60) as r:
            return r.status, r.read().decode()
    except urllib.error.HTTPError as ex:
        return ex.code, ex.read().decode()


def post(s, path, headers=None, **form):
    """(status, where it sends the browser, the message shown there, was it an error, headers)."""
    req = urllib.request.Request(f"http://127.0.0.1:{s.port}{path}", method="POST", headers=headers or {},
                                 data=urllib.parse.urlencode(form).encode())
    try:
        with urllib.request.build_opener(NoRedirect).open(req, timeout=120) as r:
            return r.status, "", "", False, r.headers
    except urllib.error.HTTPError as ex:
        from pipeline_agent.dashboard import flash as FL
        from tests.web import told
        loc = ex.headers.get("Location") or ""
        told(loc, "")                                    # nothing of what it says is in the address
        kept = FL._KEPT.get(FL.cookie_of(ex.headers).partition("=")[2]) or ("", False)
        return ex.code, urllib.parse.urlparse(loc).path, kept[0], kept[1], ex.headers


def visible(html: str) -> str:
    """What a person reads on a page: no markup and no addresses. Everything else counts, the
    review page's tests and changes included: the exact change is in the engineer view only."""
    html = re.sub(r"(?s)<(script|style)\b.*?</\1>", " ", html)
    return re.sub(r"\s+", " ", re.sub(r"<[^>]+>", " ", html))


def leaks(html: str) -> list:
    text = visible(html)
    return [m.group(0) for p in WD.INTERNAL_PATTERNS for m in re.finditer(p, text)]


def _ready(s) -> dict:
    [p] = [p for p in list_proposals(s.svc.settings) if p["status"] == "READY_FOR_APPROVAL"]
    return p


# ------------------------------------------------------------------ every page renders
def test_each_page_renders_on_an_empty_workspace_and_says_there_is_nothing(empty):
    for path in SIX:
        for eng in (False, True):
            code, html, ctype = UI.get(empty, path, {}, eng)
            assert code == 200 and ctype.startswith("text/html") and "datAutonomic" in html, path
            assert not leaks(html) or eng, (path, leaks(html))
    home = UI.get(empty, "/", {}, False)[1]
    assert "No tables yet" in home and 'data-need=' not in home          # nothing waits: no "Needs you" card
    assert "No table yet." in UI.get(empty, "/data", {}, False)[1]
    assert "No source yet." in UI.get(empty, "/data", {"tab": ["sources"]}, False)[1]
    assert "No decision has been made yet." in UI.get(empty, "/governance", {"tab": ["record"]}, False)[1]
    assert "No source is set up yet." in UI.get(empty, "/settings", {}, False)[1]
    assert UI.get(empty, "/data/no_such_table", {}, False)[0] == 404
    assert UI.get(empty, "/review/p-nothing", {}, False)[0] == 404 and UI.get(empty, "/evidence/none", {}, False)[0] == 404


def test_each_page_renders_with_the_workspaces_own_data(system):
    s = system
    w = M.World(Paths.from_workspace(s.ws))
    t = w.table("trips")
    assert (t["name"], t["state"]) == ("Trips", WD.FRESH) and t["rows"] > 0
    assert {x["table"]: x["state"] for x in w.tables} == {"trips": WD.FRESH, "fleet_health": WD.NOT_LOADED,
                                                          "safety_log": WD.NOT_LOADED}
    assert {x["name"] for x in w.sources} >= {"Rides", "Dock feed"} and w.needs == []
    for path in SIX + ("/data/trips", "/data/in/rides"):
        code, html = get(s, path)
        assert code == 200 and 'name="viewport"' in html and 'class="on" id="view-everyday"' in html, path
        for k, label, href in UF.MENU:
            assert f'href="{href}"' in html and label in html
    home = get(s, "/")[1]
    assert "Your data needs attention" in home and "Fleet health is not loaded yet" in home     # two were never loaded
    assert 'data-need=' not in home
    assert "Fleet health" in home and 'href="/health/ingestion"' in home
    assert "Rides" in get(s, "/data?tab=sources")[1] and "Trips" in get(s, "/data")[1]
    table = get(s, "/data/trips")[1]
    assert f"{t['rows']:,}" in table and "Built from" in table and "Rides" in table
    assert "No dashboard reads it yet." in table                       # brief X3: known from the definitions
    assert "Not measured yet" in get(s, "/health")[1]                    # Querying: not known, said so
    assert "How dashboards are made" in get(s, "/settings?s=visualization")[1]   # brief X3, 3.6: made real
    assert "Inviting people is not available yet" in get(s, "/settings?s=people")[1]
    assert "What the system can never do" in get(s, "/governance?tab=guarantees")[1]
    code, csv_ = get(s, "/governance/record.csv")
    assert code == 200 and csv_.splitlines()[0] == "when,what,decision,who"


def test_the_status_line_follows_its_rule(system):
    s = system
    paths = Paths.from_workspace(s.ws)
    w = M.World(paths)
    assert not w.status["healthy"] and [t["table"] for t in w.status["bad"]] == ["fleet_health", "safety_log"]
    w.tables = [w.table("trips")]                                        # every table fresh: healthy
    assert w.status_line() == {"healthy": True, "tone": "ok", "title": "Your data is healthy", "bad": [],
                               "text": "The one table is up to date and nothing needs you."}
    w.needs = [{}, {}]                                                   # never "healthy" while something waits (F5)
    assert not w.status_line()["healthy"] and w.status_line()["title"] == "2 things need you"
    assert w.status_line()["text"] == "1 of 1 tables are up to date."
    rt = s.svc.status()                                                  # ... and the system itself must be looking
    assert w.not_watching(rt) == "" and w.not_watching(None) == ""
    old = (w.now - dt.timedelta(hours=6)).isoformat(timespec="seconds")
    stopped = w.status_line({**rt, "detection": {**rt["detection"], "last_pass_at": old}})
    assert not stopped["healthy"] and "has not checked for new files since" in stopped["text"]
    assert stopped["title"] == "The system has stopped checking"
    assert "cannot reach the scheduler" in w.status_line(
        {**rt, "parts": {**rt["parts"], "airflow_poller": {"last_ok_at": None, "error": "connection refused"}}})["text"]
    w = M.World(paths)
    s.rides().unlink()                                                   # a file that was due is gone
    s.detect()
    w = M.World(paths)
    trips = w.table("trips")
    assert trips["state"] in (WD.ON_HOLD, WD.BEHIND) and trips in w.status["bad"] and "Trips" in w.status["text"]
    home = get(s, "/")[1]
    assert "thing needs you" in home and 'class="hero warn"' in home      # the held load waits for a decision
    assert "Healthy means nothing needs you and every ready-to-use table is fresh" in get(s, "/", ENG)[1]     # the rule, for engineers


# ------------------------------------------------------------------ the engineer view
def test_engineer_view_is_off_by_default_and_remembered_by_the_browser(system):
    s = system
    plain = get(s, "/data/trips")[1]
    assert "For engineers" not in plain and "/pipeline/trips" not in plain and 'class="on" id="view-everyday"' in plain
    status, where, _, _, headers = post(s, "/engineer-view", on="1", back="/data/trips")
    assert status == 303 and where == "/data/trips"
    cookie = headers.get("Set-Cookie")
    assert cookie.startswith(f"{UF.COOKIE}=1") and "Max-Age=31536000" in cookie
    eng = get(s, "/data/trips", {"Cookie": cookie.split(";")[0]})[1]
    assert 'class="on" id="view-engineer"' in eng and "For engineers" in eng and 'href="/pipeline/trips"' in eng
    from pipeline_agent.dashboard.ui import kit as K
    for _, label, href in K.ENGINEER:
        assert f'href="{href}"' in eng, href                             # the engineer menu (D10)
    assert post(s, "/engineer-view", on="0", back="/")[4].get("Set-Cookie").startswith(f"{UF.COOKIE}=0")
    assert post(s, "/engineer-view", on="1", back="//elsewhere.example/")[1] == "/"     # only this dashboard
    for path in SIX:
        on, off = get(s, path, ENG)[1], get(s, path)[1]
        assert 'data-mode="dark"' in on and 'data-mode="light"' in off, path      # the engineer view is dark (D10)
        assert "For engineers" not in off, path


def test_old_addresses_still_answer_and_carry_the_new_top_bar(system):
    s = system
    for path in OLD:
        for headers in (None, ENG):
            code, html = get(s, path, headers)
            assert code == 200 and 'id="view-engineer"' in html, path
            assert 'class="nav"' in html and "Overview" in html and 'href="/incidents"' in html, path    # the engineer menu
    over = get(s, "/overview")[1]
    assert "Overview" in over and 'id="live-region"' in over
    assert "Contracts" in get(s, "/governance/audit")[1] or "contract" in get(s, "/governance/audit")[1]
    assert get(s, "/no-such-page")[0] == 404


# ------------------------------------------------------------------ what needs you: a new column
def test_a_new_column_is_shown_on_home_and_ignore_it_does_what_the_technical_page_does(system):
    s = system
    inc = _helmet(s)
    home = get(s, "/")[1]
    assert "A new column appeared in Rides" in home and "It is called helmet." in home
    assert "1 thing needs you" in home and "1 waiting" in home and "Load it" in home and "Ignore it" in home
    assert get(s, "/data")[1].count("needs you") >= 1                    # the same word on the Data page
    status, where, msg, err, _ = post(s, "/incident-action", incident_id=inc["incident_id"], action="ignore_column", back="/")
    assert (status, where, err) == (303, "/", False) and "not loaded" in msg and "inc_" not in msg
    after = s.store.incident(inc["incident_id"])
    assert after["status"] == "resolved"
    assert any("dashboard" in str(e.get("reason") or "") + json.dumps(e, default=str) for e in s.store.events(inc["incident_id"]))
    raw = yaml.safe_load((s.ws.contracts / "trips.yaml").read_text())
    assert "helmet" in json.dumps(raw)                                   # recorded in the contract, as `pa heal` does
    assert 'data-need=' not in get(s, "/")[1]


def test_load_it_leads_to_a_fix_to_review_and_reject_is_recorded(system):
    s = system
    seen = {}
    s.agent = _adder(seen)
    inc = _helmet(s)
    status, where, msg, err, _ = post(s, "/incident-action", incident_id=inc["incident_id"], action="load_column", back="/")
    assert (status, where, err) == (303, "/", False) and "nothing is changed until then" in msg
    s.work()
    p = _ready(s)
    home = get(s, "/")[1]
    assert "A fix is ready for your approval" in home and f'href="/review/{p["proposal_id"]}"' in home
    assert f'data-need="proposal:{p["proposal_id"]}"' in home
    review = get(s, f"/review/{p['proposal_id']}")[1]
    for part in ("What was seen", "What would change", "How it was tested", "Compared with the table in use",
                 "Your decision", "Yes, approve and apply it", "Reject it"):
        assert part in review, part
    assert not leaks(review), leaks(review)
    assert "The exact change" not in review and "The exact change" in get(s, f"/review/{p['proposal_id']}", ENG)[1]
    status, where, msg, err, _ = post(s, "/reject", proposal_id=p["proposal_id"], back="/")       # no reason: refused
    assert err and where == "/" and _ready(s)["proposal_id"] == p["proposal_id"]
    status, where, msg, err, _ = post(s, "/reject", proposal_id=p["proposal_id"], reason="not now", back="/")
    assert (where, err) == ("/", False) and msg.startswith("Rejected. Nothing was changed") and "p-" not in msg
    idx = json.loads(s.svc.settings.index_path.read_text())[p["proposal_id"]]
    assert (idx["status"], idx["decided_via"], idx["reject_reason"]) == ("REJECTED", "dashboard", "not now")
    gov = get(s, "/governance?tab=record")[1]
    assert "Rejected" in gov and "Proposed change to Trips" in gov
    assert "no longer waiting" in get(s, f"/review/{p['proposal_id']}")[1]
    assert "rejected a change to Trips" in get(s, "/activity?show=decisions")[1]


def test_approving_from_the_review_page_installs_the_fix_through_the_same_code(system):
    s = system
    s.agent = alias_agent
    rename(s.rides())
    s.detect()
    s.work()
    p = _ready(s)
    live = s.ws.pipelines / "trips" / "pipeline.py"
    assert "aliases" not in live.read_text()
    status, where, msg, err, _ = post(s, "/approve", proposal_id=p["proposal_id"], back="/")      # no confirm step: refused
    assert err and "aliases" not in live.read_text()
    status, where, msg, err, _ = post(s, "/approve", proposal_id=p["proposal_id"], confirm="apply", back="/")
    assert (where, err) == ("/", False) and msg.startswith("Approved.") and "p-" not in msg
    assert "aliases" in live.read_text() and s.inc(RENAMED)["status"] == "applied"
    idx = json.loads(s.svc.settings.index_path.read_text())[p["proposal_id"]]
    assert (idx["status"], idx["decided_via"]) == ("APPLIED", "dashboard")
    assert "Approved" in get(s, "/governance?tab=record")[1]


# ------------------------------------------------------------------ what the system did
def test_what_the_system_handled_is_shown_with_its_evidence_and_can_be_seen_or_sent_back(system):
    s = system
    _rewrite(s, lambda rows: rows.reverse())                             # another order: closed by the system itself
    s.detect()
    s.work()
    [x] = F.entries(s.ws.incidents_db, s.ws.warehouse)
    home = get(s, "/")[1]
    assert "Handled for you" in home and "1 new" in home                  # Home: the newest, marked new (D2)
    act = get(s, "/activity?show=handled")[1]
    assert "checked, nothing to change" in act and "both gave exactly the same table" in act
    assert "See the evidence" in act and "I have seen this" in act and "Treat this differently" in act
    code, ev = get(s, f"/evidence/{x['incident_id']}")
    assert code == 200 and "The check the system ran" in ev and "Everything that happened" in ev and not leaks(ev), leaks(ev)
    assert x["incident_id"] in get(s, f"/evidence/{x['incident_id']}", ENG)[1]
    status, where, msg, err, _ = post(s, "/feed/ack", key=x["key"], back="/activity?show=handled")
    assert (where, err) == ("/activity", False) and msg == "Noted: marked as seen by you."
    [x2] = F.entries(s.ws.incidents_db, s.ws.warehouse)
    assert x2["acknowledged"] and x2["acknowledged"]["via"] == "dashboard"
    assert "1 new" not in get(s, "/")[1]                                 # nothing unseen any more
    status, where, msg, err, _ = post(s, "/feed/treat", incident_id=x["incident_id"], instruction="keep the order", back="/")
    assert (where, err) == ("/", False) and "Sent back with your instruction" in msg and "inc_" not in msg
    assert s.store.incident(x["incident_id"])["status"] != "resolved"


def test_something_sent_back_stays_under_needs_you_with_its_outcome(system):
    """Brief X1, F3: from the moment it is sent back, while the system works on it, and with the
    outcome, in plain words, when no change can be offered; then it can be closed or sent again."""
    from tests.lifecycle.test_bikeshare_outcomes import _decide
    s = system
    _rewrite(s, lambda rows: rows.reverse())
    s.detect()
    s.work()
    [x] = F.entries(s.ws.incidents_db, s.ws.warehouse)
    post(s, "/feed/treat", incident_id=x["incident_id"], instruction="keep the order", back="/")
    home = get(s, "/")[1]
    assert "the system is working on it" in home and "You asked: “keep the order”" in home
    assert M.World(Paths.from_workspace(s.ws)).needs[0]["kind"] == "sent_back"
    s.agent = lambda settings, case: _decide(case, "NO_CHANGE", "the order of rows does not matter")
    s.work()
    [n] = M.World(Paths.from_workspace(s.ws)).needs
    assert n["kind"] == "sent_back_ended" and n["choices"] == [("resolve", "sent_back"), ("treat", "sent_back")]
    home = get(s, "/")[1]
    assert "could not be offered as a change" in home and "recommends changing nothing" in home
    assert "the order of rows does not matter" in home and "Send it back again" in home and not leaks(home)
    s.agent = lambda settings, case: _decide(case, "NO_CHANGE", "still fine")
    status, where, msg, err, _ = post(s, "/feed/treat", incident_id=x["incident_id"], instruction="sort them", back="/")
    assert not err, msg
    s.work()
    status, where, msg, err, _ = post(s, "/incident-action", incident_id=x["incident_id"], action="resolve", back="/")
    assert not err, msg
    assert s.store.incident(x["incident_id"])["status"] == "resolved"
    assert M.World(Paths.from_workspace(s.ws)).needs == []


# ------------------------------------------------------------------ nothing internal in the plain view
def test_nothing_internal_shows_in_the_plain_view(system):
    s = system
    s.agent = _adder({})
    _rewrite(s, lambda rows: rows.reverse())                             # something the system handles by itself
    s.detect()
    s.work()
    [x] = F.entries(s.ws.incidents_db, s.ws.warehouse)
    inc = _helmet(s)                                                     # something waiting for a person
    waiting = [get(s, path)[1] for path in ("/", "/activity", "/activity?show=needs", "/data", "/health")]
    assert "A new column appeared in Rides" in waiting[0] and all(not leaks(h) for h in waiting), [leaks(h) for h in waiting]
    post(s, "/incident-action", incident_id=inc["incident_id"], action="load_column", back="/")
    s.work()                                                             # ... and a fix to review
    props = [p for p in list_proposals(s.svc.settings) if p["status"] == "READY_FOR_APPROVAL"]
    pages = list(SIX) + ["/data/trips", "/data/in/rides", "/activity?show=needs", "/activity?show=handled",
                         "/activity?show=loads", "/activity?show=decisions", f"/evidence/{inc['incident_id']}"]
    pages += [f"/review/{p['proposal_id']}" for p in props] + [f"/evidence/{x['incident_id']}"]
    assert len(props) == 1
    for path in pages:
        code, html = get(s, path)
        assert code == 200, path
        assert not leaks(html), (path, leaks(html))
        assert "For engineers" not in html
    assert leaks(get(s, f"/evidence/{inc['incident_id']}", ENG)[1])      # the scan does find them where they are shown
    for word in ("bike", "rides", "trips", "dock", "supply", "shipment"):   # the package's own words name no dataset
        for src in Path(UF.__file__).parent.glob("*.py"):
            assert not re.search(rf"\b{word}\b", src.read_text().lower()), (src.name, word)


def test_scrub_replaces_internal_references_with_what_they_stand_for():
    text = WD.scrub("Rejected p-fd70d707-20261215155236. Incident inc_fd70d707a89a3f7e is heal_failed after "
                    "schema.new_column:helmet in /Users/someone/ws/data/rides_2027-04-26.csv (run manual__2027-04-26T10:00).")
    assert not [m for p in WD.INTERNAL_PATTERNS for m in re.findall(p, text)], text
    assert "the proposal" in text and "heal failed" in text and "rides_2027-04-26.csv" in text


# ------------------------------------------------------------------ no page uses the network
def test_no_page_opens_a_connection_to_anything(system, monkeypatch):
    s = system
    _helmet(s)
    paths = Paths.from_workspace(s.ws)

    def refuse(self, address, *a, **k):
        raise AssertionError(f"a page opened a connection to {address}")
    monkeypatch.setattr(socket.socket, "connect", refuse)
    monkeypatch.setattr(socket.socket, "connect_ex", refuse)
    for eng in (False, True):
        for path in SIX + ("/data/trips", "/data/in/rides"):
            HD.clear_cache()
            assert UI.get(paths, path, {}, eng)[0] == 200, path


# ------------------------------------------------------------------ rules and settings
def test_a_rule_changed_under_governance_goes_through_the_policy_code_and_is_logged(system):
    s = system
    before = T.load(s.ws.root).version
    status, where, msg, err, _ = post(s, "/policy/set", kind="schema.new_column", treatment=T.RECORD, back="/governance")
    assert (status, where, err) == (303, "/governance", False) and "logged with your name" in msg
    pol = T.load(s.ws.root)
    assert pol.version == before + 1 and pol.kinds["schema.new_column"] == T.RECORD
    h = T.history(s.ws.root)[0]
    assert h["via"] == "dashboard" and h["version"] == pol.version
    gov = get(s, "/governance?tab=record")[1]
    assert "Rule changed" in gov and not leaks(gov), leaks(gov)
    assert 'value="record" selected>Record only' in get(s, "/governance")[1]
    status, where, msg, err, _ = post(s, "/policy/set", kind="schema.new_column", treatment="whatever", back="/governance")
    assert (where, err) == ("/governance", True) and msg.startswith("That was not done.")
    assert T.load(s.ws.root).version == before + 1                       # refused: nothing changed
    assert post(s, "/policy/set", kind="schema.new_column", treatment=T.ASK)[1] == "/policy"     # the technical form, as before


def test_how_you_are_told_is_changed_validated_and_logged(system):
    s = system
    f = s.ws.root / "workspace.yaml"
    f.write_text(f.read_text() + "# a note the owner wrote\n")
    page = get(s, "/settings?s=notifications")[1]
    assert "How you are told" in page and "Sent at 08:00." in page
    status, where, msg, err, _ = post(s, "/settings/notify", key="digest_time", value="07:30", back="/settings")
    assert (where, err) == ("/settings", False) and "07:30" in msg
    doc = yaml.safe_load(f.read_text())
    assert doc["alerts"]["digest_time"] == "07:30" and "# a note the owner wrote" in f.read_text()
    assert s.svc.ws.alerts["digest_time"] == "07:30"                     # in force in the running service
    [h] = NS.history(s.ws.root)
    assert (h["setting"], h["after"], h["via"]) == ("alerts.digest_time", "07:30", "dashboard") and h["by"]
    assert "Sent at 07:30." in get(s, "/settings?s=notifications")[1] and "Setting changed" in get(s, "/governance?tab=record")[1]
    for bad in ("25:00", "soon", "7"):
        status, where, msg, err, _ = post(s, "/settings/notify", key="digest_time", value=bad, back="/settings")
        assert err and yaml.safe_load(f.read_text())["alerts"]["digest_time"] == "07:30"
    assert post(s, "/settings/notify", key="smtp", value="x", back="/settings")[3]            # not changeable here
    assert len(NS.history(s.ws.root)) == 1
    alerter = s.svc.alerter
    assert alerter is not None
    assert not post(s, "/settings/notify", key="enabled", value="off", back="/settings")[3]
    assert s.svc.alerter is None and yaml.safe_load(f.read_text())["alerts"]["enabled"] is False
    assert "Email is switched off" in get(s, "/activity")[1]
    assert not post(s, "/settings/notify", key="enabled", value="on", back="/settings")[3]
    assert s.svc.alerter is alerter and yaml.safe_load(f.read_text())["alerts"]["enabled"] is True
    assert not post(s, "/settings/notify", key="digest", value="off", back="/settings")[3]
    assert yaml.safe_load(f.read_text())["alerts"]["digest_time"] == "off" and "Switched off." in get(s, "/settings?s=notifications")[1]


def test_a_setting_is_written_into_its_own_line_only(tmp_path):
    f = tmp_path / "workspace.yaml"
    text = ("name: x   # the name\nalerts:\n  # how the owner is told\n  enabled: true   # emails\n  backend: file\n"
            "limits:\n  agent_jobs: 1\n")
    f.write_text(text)
    who = {"decided_by": "A Person", "decided_via": "test", "decided_at": "2027-01-01T00:00:00"}
    same_file = f.stat().st_ino
    NS.change(tmp_path, "digest_time", "9:05", who)
    NS.change(tmp_path, "enabled", False, who)
    now = f.read_text()
    assert f.stat().st_ino == same_file and not list(tmp_path.glob("*.tmp"))     # written in place: Airflow mounts this file
    assert now == text.replace("alerts:\n", 'alerts:\n  digest_time: "09:05"\n').replace("enabled: true   # emails",
                                                                                         "enabled: false   # emails")
    assert yaml.safe_load(now)["alerts"] == {"digest_time": "09:05", "enabled": False, "backend": "file"}
    with pytest.raises(NS.SettingError):
        NS.change(tmp_path, "digest_time", "24:00", who)
    with pytest.raises(NS.SettingError):
        NS.change(tmp_path, "backend", "smtp", who)
    assert f.read_text() == now and [h["after"] for h in NS.history(tmp_path)] == [False, "09:05"]
    (tmp_path / "bare.yaml").write_text("name: y\n")
    assert yaml.safe_load(NS._rewrite("name: y\n", "digest_time", '"off"'))["alerts"]["digest_time"] == "off"


# ------------------------------------------------------------------ one vocabulary, and the sweep
def test_every_status_word_has_one_tone_and_one_meaning():
    for w_ in (WD.ON_TIME, WD.AVAILABLE, WD.PASSED, WD.FRESH, WD.GOOD):
        assert WD.tone(w_) == "good"
    for w_ in (WD.LATE, WD.MISSING, WD.INCOMPLETE, WD.NEEDS_YOU, WD.CHECK_FAILED, WD.ON_HOLD, WD.BEHIND, WD.LOOK,
               WD.NOT_LOADED):
        assert WD.tone(w_) == "warn"
    words = [WD.ON_TIME, WD.LATE, WD.MISSING, WD.INCOMPLETE, WD.ARRIVING, WD.AVAILABLE, WD.NEEDS_YOU, WD.PASSED,
             WD.CHECK_FAILED, WD.NOT_LOADED, WD.FRESH, WD.ON_HOLD, WD.BEHIND, WD.GOOD, WD.LOOK]
    assert len(set(words)) == len(words)
    for w_ in words:
        assert w_ in WD.__doc__, w_                                      # each is defined where the pages' words are


def test_the_demo_sweep_reads_what_waits_for_approval_from_the_new_home(system):
    from pipeline_agent.evaluation import sweep as SW
    s = system
    s.agent = alias_agent
    rename(s.rides())
    s.detect()
    s.work()
    p = _ready(s)
    HD.clear_cache()
    dash = SW.Dash(f"http://127.0.0.1:{s.port}")
    [card] = dash.ready()
    assert card["proposal"] == p["proposal_id"] and card["incidents"]
    assert dash.feed() == [] and isinstance(dash.incidents(), tuple)


# ------------------------------------------------------------------ the review page, engineer view off
def test_the_review_page_says_what_the_fix_changes_how_it_was_tested_and_how_it_compares(system):
    """A fix that also rewrites a check: the plain view says what was seen, what the fix is for and
    which parts it changes, the rewritten check in words, how it was tried and what came out, and
    how its table compares with the one in use. The second confirmation is asked in plain words
    and sends the check's name exactly as before; approving without it is refused."""
    from tests.healing.test_redefined import alias_and_redefine_agent
    s = system
    s.agent = alias_and_redefine_agent
    rename(s.rides())
    s.detect()
    s.work()
    p = _ready(s)
    review = get(s, f"/review/{p['proposal_id']}")[1]
    text = visible(review)
    assert "A column appears under another name: fare_eur → fare." in text or \
        "A column appears under another name: “Fare” (fare_eur → fare)." in text          # X4, 4.4
    assert "Trips reads the column now delivered as “fare” as the column it knows as “fare_eur”." in text
    assert "the steps that build Trips" in text and "what Trips expects of its sources, and the checks it must pass" in text
    assert "The fix also changes 1 rule that the data is checked against." in text
    assert "“minutes are never negative”" in text or "The check of Trips" in text
    assert "the lowest allowed value: “0” becomes “-5”" in text                   # the rewrite, said as a change
    assert "A second confirmation:" in text
    assert 'name="confirm_check" value="minutes_not_negative" required' in review   # the form sends what it sent
    assert re.search(r"\d+ checks ran on that copy, once without the fix and once with it\.", text)
    assert "What had to come right: building the table: did not pass before and passes with the fix." in text
    assert "No check that passed before fails with the fix." in text
    assert "Rules the fix itself changes are not counted as proof that it works." in text
    assert re.search(r"Loaded from all the files with the fix, Trips would have [\d,]+ rows; the table in use has "
                     r"[\d,]+ rows\.", text)
    assert not leaks(review), leaks(review)
    assert "For engineers" not in review and "minutes_not_negative" not in text
    eng = get(s, f"/review/{p['proposal_id']}", ENG)[1]
    for part in ("The exact change", "pipelines/trips/pipeline.py", "This proposal changes check definitions",
                 "step:transform", p["proposal_id"], "In the test area, as recorded"):
        assert part in eng, part
    status, where, msg, err, _ = post(s, "/approve", proposal_id=p["proposal_id"], confirm="apply", back=f"/review/{p['proposal_id']}")
    assert err and _ready(s)["proposal_id"] == p["proposal_id"]                    # not ticked: refused, as before
    status, where, msg, err, _ = post(s, "/approve", proposal_id=p["proposal_id"], confirm="apply",
                                     confirm_check="minutes_not_negative", back="/")
    assert (where, err) == ("/", False) and msg.startswith("Approved.")
    idx = json.loads(s.svc.settings.index_path.read_text())[p["proposal_id"]]
    assert (idx["status"], idx["confirmed_redefined"]) == ("APPLIED", ["minutes_not_negative"])


def test_the_plain_words_of_a_change_come_from_its_records():
    from pipeline_agent.dashboard.ui import change as C
    name = lambda sid: WD.name(sid)                                                      # noqa: E731
    assert C.parts(["live/pipelines/t/models/t.sql", "staged/pipelines/t/models/t.sql", "contracts/t.yaml",
                    "pipelines/t/tests/x.sql", "contracts/shared/sources.yaml"], "T") == [
        "the steps that build T", "what T expects of its sources, and the checks it must pass",
        "a check that T must pass", "what several tables expect of the sources they share"]
    cmp_ = {"test_rows": 10, "live_rows": 9, "columns_added": ["c"], "columns_removed": [], "added": 1, "removed": 0,
            "changed": 2, "same": 7, "identical": False, "text": "..."}
    assert C.compared(cmp_, "T") == ["Loaded from all the files with the fix, T would have 10 rows; the table in use has 9 rows.",
                                     "A new column: c.",
                                     "Rows (compared on the columns both have): 1 row added, 0 rows removed, 2 rows "
                                     "changed, 7 rows the same."]
    unkeyed = {**cmp_, "columns_added": [], "text": "No column names a row here, so ..."}
    said = C.compared(unkeyed, "T")
    assert "changed" not in said[1] and said[2].startswith("No column names a row in this table")
    assert C.compared({**cmp_, "identical": True}, "T")[1].startswith("The two hold exactly the same rows and columns")
    assert "approving creates it" in C.compared({**cmp_, "live_rows": None}, "T")[0]
    for key in ("step:extract", "validate:cleaned.src_a.types_hold", "validate:raw.src_a.lines_parsed", "validate:x_y",
                "detect:src_a:nulls.spike:c", "output:src_a:duplicates.key:id", "contain:exactly_the_failing_rows",
                "fix:changed_values_have_a_stated_basis", "load_column:added_as_delivered_nothing_else_changed:src_a.c",
                "policy:dbt_model_rules", "optional:c:unused", "shared:other:table_unchanged", "contract:invalid"):
        words = C.check_words(key, name, {"x_y": "an order occurs once"})
        assert words and not [m for p in WD.INTERNAL_PATTERNS for m in re.findall(p, words)], (key, words)
    red = {"checks": [{"id": "cols", "change": "changed",
                       "before": json.dumps({"type": "columns", "description": "the designed columns", "params": {"columns": ["a", "b"]}}),
                       "after": json.dumps({"type": "columns", "description": "the designed columns", "params": {"columns": ["a", "b", "c"]}})}],
           "sources": [{"id": "src_a", "fields": ["expected_schema"], "before": json.dumps({"expected_schema": {"a": "string"}}),
                        "after": json.dumps({"expected_schema": {"a": "string", "c": "string"}})}]}
    [(c1, l1, w1), (c2, l2, w2)] = C.rewritten(red, "T", name, {})
    assert (c1, l1, w1) == ("cols", "The check of T “the designed columns”", ["“c” added to the columns"])
    assert (c2, l2, w2) == ("source:src_a", "What Src a is expected to deliver", ["c in the expected columns: set to “string”"])
    assert C.differences({"aliases": None}, {"aliases": {"vehicle_id": ["vehicleId"]}}) == [
        "“vehicleId” is accepted as another name for “vehicle_id”"]


# ------------------------------------------------------------------ a failed load, in plain words
FAILURES = [   # (where it stopped, what the warehouse or the step said, what a person reads)
    ("extract", "Forbidden: 403 Quota exceeded: Your project exceeded quota for free storage for projects. For more "
                "information, see https://cloud.google.com/bigquery/docs/troubleshoot-quotas; reason: quotaExceeded, "
                "location: free.storage", "its free storage is full"),
    ("load", "403 Exceeded rate limits: too many table update operations for this table; reason: rateLimitExceeded",
     "too many requests were sent in a short time"),
    ("load", "403 Access Denied: Table p:d.t: Permission bigquery.tables.updateData denied; reason: accessDenied",
     "its key was refused or lacks a permission"),
    ("load", "404 Not found: Dataset p:d was not found in location US", "could not find the place where the table is kept"),
    ("extract", "HTTPSConnectionPool(host='bigquery.googleapis.com', port=443): Max retries exceeded with url: /x",
     "could not be reached"),
    ("transform", "MemoryError", "ran out of memory"),
    # brief X6: "stopped, killed or ran out of memory" was told as "ran out of memory" (nothing had said so)
    ("extract", "Airflow reports this run failed, but it never finished its record: the extract step finished, and the transform "
                "step ended as 'failed' before it began (it was stopped, killed or ran out of memory)", "ended before it could write down why"),
    ("transform", "ClockError: this load cannot see the workspace's clock, so it does not know what today is",
     "could not see which day this workspace is on"),
    ("extract", "FileNotFoundError: [Errno 2] No such file or directory: '/Users/someone/data/x_2027-04-26.csv'",
     "A file the load needed was not there"),
    ("extract", "UnicodeDecodeError: 'utf-8' codec can't decode byte 0xff in position 0", "A delivered file could not be read"),
    ("load", "400 Billing has not been enabled for this project. DML queries are not allowed in the free tier.",
     "not part of this project's free use"),
    ("load", "403 Quota exceeded: Your project exceeded quota for free query bytes scanned", "free monthly allowance"),
    ("extract", "SourceError: src_a: a/f_2026-08-14T11.json has no column 'vehicle_id' (columns: event_id, vehicleId)",
     "does not have a column the pipeline expects"),
    ("transform", "Compilation Error in model x: a room of its own", "The steps that build the table stopped with an error"),
    ("load", "ValueError: something nobody foresaw", "does not know how to put in plain words"),
]


def _failed_load_text(monkeypatch, run: dict) -> str:
    """The text the service records for a failed load (runtime/metadata.failure_words), for ``run``."""
    from pipeline_agent.runtime import metadata as RM
    monkeypatch.setattr(RM, "latest_run", lambda db, pid: run)
    return RM.failure_words(None, "trips", run["run_id"])


@pytest.mark.parametrize("phase,error,words", FAILURES)
def test_every_way_a_load_fails_is_told_in_plain_words(monkeypatch, phase, error, words):
    from pipeline_agent import plain as P
    raw = _failed_load_text(monkeypatch, {"run_id": "r1", "status": "failed", "destination_table": "trips",
                                          "phase": phase, "error": error, "checks": []})
    inc = {"check_id": "run_health.airflow_run_failed", "observed_json": json.dumps({"text": raw, "run_id": "r1"})}
    f = P.load_failure(inc, "Trips")
    told = f["what"] + " " + f["means"]
    assert words in told, told
    assert "Trips in use is unchanged" in f["means"] and f["raw"] == raw
    assert not [m for p in WD.INTERNAL_PATTERNS for m in re.findall(p, told)], told
    for piece in re.findall(r"[A-Za-z]+Error|\b\d{3}\b|https?://\S+|reason:", error):  # none of the warehouse's own words
        assert piece not in told, (piece, told)
    assert P.said(inc, "Trips") == f["what"]


def test_a_load_stopped_by_its_checks_or_without_a_record_is_told_in_plain_words(monkeypatch):
    from pipeline_agent import plain as P
    checks = [{"check_id": "ride_ref_unique", "passed": 0, "failing_rows": 2},
              {"check_id": "cleaned.rides.types_hold", "passed": 0, "failing_rows": 1},
              {"check_id": "minutes_not_negative", "passed": 1}]
    raw = _failed_load_text(monkeypatch, {"run_id": "r2", "status": "failed", "destination_table": "trips",
                                          "phase": "validate", "checks": checks})
    f = P.load_failure({"check_id": "run_health.airflow_run_failed", "observed_json": json.dumps({"text": raw})}, "Trips")
    assert f["what"] == "The load of Trips stopped because 2 of its 3 checks found a problem in the new data."
    assert f["checks"] == ["ride_ref_unique", "cleaned.rides.types_hold"]
    none = P.load_failure({"check_id": "run_health.airflow_run_failed",
                           "observed_json": json.dumps({"failed_tasks": ["load"], "state": "failed"})}, "Trips")
    assert none["what"] == "The load of Trips failed while loading the table, and it stopped before it could record why."
    assert "unchanged" in none["means"]
    assert P.load_failure({"check_id": "schema.new_column:x", "observed_json": "{}"}) is None


def test_a_failed_loads_evidence_says_what_it_means_and_keeps_the_warehouses_words_for_engineers(system, monkeypatch):
    s = system
    error = FAILURES[0][1]
    raw = _failed_load_text(monkeypatch, {"run_id": "r9", "status": "failed", "destination_table": "trips",
                                          "phase": "load", "error": error, "checks": []})
    iid = s.store.insert_incident(pipeline_id="trips", source_id="airflow.trips", check_id="run_health.airflow_run_failed",
                                  period="-", severity="critical", observed={"text": raw, "run_id": "r9"},
                                  files=["dag:trips"])
    code, ev = get(s, f"/evidence/{iid}")
    text = visible(ev)
    assert code == 200 and "What happened" in text and "What it means for the data" in text
    assert ("The load of Trips failed while loading the table. The warehouse refused to store the data because its "
            "free storage is full.") in text
    assert "Trips in use is unchanged: it still holds what its last good load left" in text
    assert not leaks(ev), leaks(ev)
    assert "quotaExceeded" not in text and "403" not in text and "cloud.google.com" not in text
    eng = get(s, f"/evidence/{iid}", ENG)[1]
    assert "quotaExceeded" in eng and "https://cloud.google.com/bigquery/docs/troubleshoot-quotas" in eng
    for path in ("/", "/activity", "/activity?show=needs"):                    # nowhere else either
        assert "quotaExceeded" not in visible(get(s, path)[1]), path
    s.store.transition(iid, "resolved", "the condition is gone: the data changed and the check passes now",
                       resolution="condition_gone")
    text = visible(get(s, f"/evidence/{iid}")[1])                               # over: said in the past
    assert "closed: a later load succeeded" in text
    assert "Trips in use was not changed by the failed load: it kept what its last good load left until a later load succeeded." in text
    assert "are refused until space is freed" not in text and not leaks(get(s, f"/evidence/{iid}")[1])


# ------------------------------------------------------------------ the storage figure means what it says
def test_the_storage_figure_counts_every_layer_and_says_what_it_cannot_see(empty, monkeypatch):
    from pipeline_agent.dashboard.ui import settingspage as SP
    from pipeline_agent.runtime.storage.bigquery import FREE_STORAGE_BYTES
    mb = 1024 ** 2
    facts = {"backend": "bigquery", "bigquery": {"project": "a-project"}, "queries": None, "areas": {},
             "held": {"raw": 75 * mb, "cleaned": 67 * mb, "ready": 46 * mb}, "test_scopes": [],
             "tables": [{"table": "t", "bytes": 46 * mb}]}
    monkeypatch.setattr(SP, "storage_facts", lambda w: facts)
    html = UI.get(empty, "/settings", {"s": ["storage"]}, False)[1]
    text = visible(html)
    assert "Storage for your live tables" in text and f"188 MB of {WD.size(FREE_STORAGE_BYTES)}" in text
    assert "Storage counts every table of the live area (raw 75.0 MB, cleaned 67.0 MB, ready to use 46.0 MB), as last recorded." in text
    assert "The test area holds no tables now." in text
    assert "it can refuse loads for lack of free storage before this figure reaches the limit" in text
    facts["test_scopes"] = ["p-1", "p-2"]
    assert "The test area holds the tables of 2 tries right now; they are not counted." in visible(
        UI.get(empty, "/settings", {"s": ["storage"]}, False)[1])
