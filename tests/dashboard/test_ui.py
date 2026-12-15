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
       "/governance/audit", "/governance?open=trips", "/health/ingestion", "/health/storage", "/health/quality",
       "/health/querying", "/quarantine/trips")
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
        loc = ex.headers.get("Location") or ""
        u = urllib.parse.urlparse(loc)
        q = urllib.parse.parse_qs(u.query)
        return ex.code, u.path, (q.get("msg") or [""])[0], "err" in q, ex.headers


def visible(html: str) -> str:
    """What a person reads on a page: no markup, no addresses, and not the exact change of a
    proposal or its test table (shown as evidence, written by and for the pipeline's code)."""
    html = re.sub(r"(?s)<(script|style)\b.*?</\1>", " ", html)
    html = re.sub(r"(?s)<details data-exact>.*?</details>", " ", html)
    html = re.sub(r"(?s)<div class=\"md\" data-exact>.*?</div>", " ", html)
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
            assert code == 200 and ctype.startswith("text/html") and "Pipeline Agent" in html, path
            assert not leaks(html) or eng, (path, leaks(html))
    home = UI.get(empty, "/", {}, False)[1]
    assert "No tables yet" in home and "Nothing is waiting for you." in home
    assert "No source yet." in UI.get(empty, "/data", {}, False)[1]
    assert "No decision has been made yet." in UI.get(empty, "/governance", {}, False)[1]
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
        assert code == 200 and "name=viewport" in html and "Engineer view: off" in html, path
        for k, label, href in UF.MENU:
            assert f'href="{href}"' in html and f">{label}</a>" in html
    home = get(s, "/")[1]
    assert "Your data needs attention" in home and "Fleet health (not loaded yet)" in home     # two were never loaded
    assert "Nothing is waiting for you." in home
    assert "Rides" in home and "Trips" in home and "Are files arriving, and on time?" in home
    table = get(s, "/data/trips")[1]
    assert f"{t['rows']:,}" in table and "Built from" in table and "Rides" in table
    assert "No dashboard tool is connected yet" in table                # not known: said, never made up
    assert "is not recorded" in get(s, "/health")[1]
    assert "No dashboard tool is connected yet" in get(s, "/settings")[1]
    assert "Inviting people is not available yet" in get(s, "/settings")[1]
    assert "What the system can never do" in get(s, "/governance")[1]
    code, csv_ = get(s, "/governance/record.csv")
    assert code == 200 and csv_.splitlines()[0] == "when,what,decision,who"


def test_the_status_line_follows_its_rule(system):
    s = system
    paths = Paths.from_workspace(s.ws)
    w = M.World(paths)
    assert not w.status["healthy"] and [t["table"] for t in w.status["bad"]] == ["fleet_health", "safety_log"]
    w.tables = [w.table("trips")]                                        # every table fresh: healthy
    assert w.status_line() == {"healthy": True, "title": "Your data is healthy", "bad": [],
                               "text": "The one ready-to-use table is up to date. Nothing is waiting for you."}
    w.needs = [{}, {}]                                                   # waiting decisions are counted, not judged
    assert w.status_line()["healthy"] and w.status_line()["text"].endswith("2 things are waiting for you.")
    rt = s.svc.status()                                                  # ... and the system itself must be looking
    assert w.not_watching(rt) == "" and w.not_watching(None) == ""
    old = (w.now - dt.timedelta(hours=6)).isoformat(timespec="seconds")
    stopped = w.status_line({**rt, "detection": {**rt["detection"], "last_pass_at": old}})
    assert not stopped["healthy"] and "has not checked for new files since" in stopped["text"]
    assert "cannot reach the scheduler" in w.status_line(
        {**rt, "parts": {**rt["parts"], "airflow_poller": {"last_ok_at": None, "error": "connection refused"}}})["text"]
    w = M.World(paths)
    s.rides().unlink()                                                   # a file that was due is gone
    s.detect()
    w = M.World(paths)
    trips = w.table("trips")
    assert trips["state"] in (WD.ON_HOLD, WD.BEHIND) and trips in w.status["bad"] and "Trips" in w.status["text"]
    home = get(s, "/")[1]
    assert "Your data needs attention" in home and 'class="status attention"' in home
    assert "Healthy means every ready-to-use table is fresh" in get(s, "/", ENG)[1]     # the rule, for engineers


# ------------------------------------------------------------------ the engineer view
def test_engineer_view_is_off_by_default_and_remembered_by_the_browser(system):
    s = system
    plain = get(s, "/data/trips")[1]
    assert "For engineers" not in plain and "/pipeline/trips" not in plain and "Engineer view: off" in plain
    status, where, _, _, headers = post(s, "/engineer-view", on="1", back="/data/trips")
    assert status == 303 and where == "/data/trips"
    cookie = headers.get("Set-Cookie")
    assert cookie.startswith(f"{UF.COOKIE}=1") and "Max-Age=31536000" in cookie
    eng = get(s, "/data/trips", {"Cookie": cookie.split(";")[0]})[1]
    assert "Engineer view: on" in eng and "For engineers" in eng and 'href="/pipeline/trips"' in eng
    for _, label, href in UF.TECHNICAL:
        assert f'href="{href}"' in eng, href                             # every technical page is one click away
    assert post(s, "/engineer-view", on="0", back="/")[4].get("Set-Cookie").startswith(f"{UF.COOKIE}=0")
    assert post(s, "/engineer-view", on="1", back="//elsewhere.example/")[1] == "/"     # only this dashboard
    for path in SIX:
        on, off = get(s, path, ENG)[1], get(s, path)[1]
        assert "For engineers" in on and "For engineers" not in off, path


def test_old_addresses_still_answer_and_carry_the_new_top_bar(system):
    s = system
    for path in OLD:
        for headers, word in ((None, "Engineer view: off"), (ENG, "Engineer view: on")):
            code, html = get(s, path, headers)
            assert code == 200 and word in html, path
            assert 'class="nav"' in html and ">Home</a>" in html and 'href="/activity"' in html, path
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
    assert "One thing is waiting for you." in home and "1 waiting" in home and "Load it" in home and "Ignore it" in home
    assert get(s, "/data")[1].count("needs you") >= 1                    # the same word on the Data page
    status, where, msg, err, _ = post(s, "/incident-action", incident_id=inc["incident_id"], action="ignore_column", back="/")
    assert (status, where, err) == (303, "/", False) and "not loaded" in msg and "inc_" not in msg
    after = s.store.incident(inc["incident_id"])
    assert after["status"] == "resolved"
    assert any("dashboard" in str(e.get("reason") or "") + json.dumps(e, default=str) for e in s.store.events(inc["incident_id"]))
    raw = yaml.safe_load((s.ws.contracts / "trips.yaml").read_text())
    assert "helmet" in json.dumps(raw)                                   # recorded in the contract, as `pa heal` does
    assert "Nothing is waiting for you." in get(s, "/")[1]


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
    for part in ("What was seen", "What would change", "The exact change", "How it was tested", "Your decision",
                 "Yes, approve and apply it", "Reject it"):
        assert part in review, part
    assert not leaks(review), leaks(review)
    status, where, msg, err, _ = post(s, "/reject", proposal_id=p["proposal_id"], back="/")       # no reason: refused
    assert err and where == "/" and _ready(s)["proposal_id"] == p["proposal_id"]
    status, where, msg, err, _ = post(s, "/reject", proposal_id=p["proposal_id"], reason="not now", back="/")
    assert (where, err) == ("/", False) and msg.startswith("Rejected. Nothing was changed") and "p-" not in msg
    idx = json.loads(s.svc.settings.index_path.read_text())[p["proposal_id"]]
    assert (idx["status"], idx["decided_via"], idx["reject_reason"]) == ("REJECTED", "dashboard", "not now")
    gov = get(s, "/governance")[1]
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
    assert "Approved" in get(s, "/governance")[1]


# ------------------------------------------------------------------ what the system did
def test_what_the_system_handled_is_shown_with_its_evidence_and_can_be_seen_or_sent_back(system):
    s = system
    _rewrite(s, lambda rows: rows.reverse())                             # another order: closed by the system itself
    s.detect()
    s.work()
    [x] = F.entries(s.ws.incidents_db, s.ws.warehouse)
    home = get(s, "/")[1]
    assert "What the system did for you" in home and "1 entry you have not looked at yet." in home
    assert "checked, nothing to change" in home and "both gave exactly the same table" in home
    assert "See the evidence" in home and "I have seen this" in home and "Treat this differently" in home
    code, ev = get(s, f"/evidence/{x['incident_id']}")
    assert code == 200 and "The check the system ran" in ev and "Everything that happened" in ev and not leaks(ev), leaks(ev)
    assert x["incident_id"] in get(s, f"/evidence/{x['incident_id']}", ENG)[1]
    status, where, msg, err, _ = post(s, "/feed/ack", key=x["key"], back="/activity?show=handled")
    assert (where, err) == ("/activity", False) and msg == "Noted: marked as seen by you."
    [x2] = F.entries(s.ws.incidents_db, s.ws.warehouse)
    assert x2["acknowledged"] and x2["acknowledged"]["via"] == "dashboard"
    assert "You have looked at everything." in get(s, "/")[1]
    status, where, msg, err, _ = post(s, "/feed/treat", incident_id=x["incident_id"], instruction="keep the order", back="/")
    assert (where, err) == ("/", False) and "Sent back with your instruction" in msg and "inc_" not in msg
    assert s.store.incident(x["incident_id"])["status"] != "resolved"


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
    gov = get(s, "/governance")[1]
    assert "Rule changed" in gov and "Record only" in gov and not leaks(gov), leaks(gov)
    status, where, msg, err, _ = post(s, "/policy/set", kind="schema.new_column", treatment="whatever", back="/governance")
    assert (where, err) == ("/governance", True) and msg.startswith("That was not done.")
    assert T.load(s.ws.root).version == before + 1                       # refused: nothing changed
    assert post(s, "/policy/set", kind="schema.new_column", treatment=T.ASK)[1] == "/policy"     # the technical form, as before


def test_how_you_are_told_is_changed_validated_and_logged(system):
    s = system
    f = s.ws.root / "workspace.yaml"
    f.write_text(f.read_text() + "# a note the owner wrote\n")
    page = get(s, "/settings")[1]
    assert "How you are told" in page and "Sent at 08:00." in page
    status, where, msg, err, _ = post(s, "/settings/notify", key="digest_time", value="07:30", back="/settings")
    assert (where, err) == ("/settings", False) and "07:30" in msg
    doc = yaml.safe_load(f.read_text())
    assert doc["alerts"]["digest_time"] == "07:30" and "# a note the owner wrote" in f.read_text()
    assert s.svc.ws.alerts["digest_time"] == "07:30"                     # in force in the running service
    [h] = NS.history(s.ws.root)
    assert (h["setting"], h["after"], h["via"]) == ("alerts.digest_time", "07:30", "dashboard") and h["by"]
    assert "Sent at 07:30." in get(s, "/settings")[1] and "Setting changed" in get(s, "/governance")[1]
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
    assert yaml.safe_load(f.read_text())["alerts"]["digest_time"] == "off" and "Switched off." in get(s, "/settings")[1]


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
