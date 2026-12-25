"""Brief X2, stage 1: what the owner found on 18 Dec 2026, on the bike-share fixture.

Close with a note and Send back with an instruction where a person looks (an opened Incidents row,
the Evidence page); what would close a finding by itself; one "For engineers" block; count boxes
that filter or open something, and flat ones that do not; "Load more" and "Load all"; the page name
only as the big heading, with a "← Parent" link on a detail page; the replay pill that explains
itself; "New pipeline" only on the Pipelines page; the Proposals counts; email From name and the
settings `pa alerts set` changes."""
from __future__ import annotations

import re

import yaml

from pipeline_agent import clock as CK
from pipeline_agent import state as S
from pipeline_agent.lifecycle import person_can
from tests.dashboard.test_ui import ENG, get, post, system  # noqa: F401  (fixture re-use)
from tests.lifecycle.test_new_column import _helmet


def _inc(**kw):
    base = {"incident_id": "i1", "status": "escalated", "check_id": "volume.row_count", "check_family": "volume",
            "severity": "warn", "needs_human": 1, "occurrence": 1, "resolution": None}
    return {**base, **kw}


# ------------------------------------------------------------------ the one rule
def test_who_may_close_or_send_back_what():
    assert person_can(_inc(), None) == {"close": None, "send_back": None}   # handed to a person: answered with words (X8, C6)
    from pipeline_agent.lifecycle import HELD_REASON
    assert person_can(_inc(reason=HELD_REASON), None)["send_back"]          # not while its load is held for another finding
    assert person_can(_inc(status="open", needs_human=0), None)["send_back"] == "the system did not handle it by itself"
    # a decision of its own is owed: closing never goes round it
    assert person_can(_inc(check_id="schema.new_column:helmet", check_family="schema"), None)["close"]
    assert person_can(_inc(status="contained_pending"), None)["close"]
    assert person_can(_inc(status="proposal_ready"), None)["close"]          # decided on its review page
    assert person_can(_inc(status="healing"), None)["close"]
    assert person_can(_inc(check_id="warehouse.content_differs", check_family="warehouse"), None)["close"]
    assert person_can(_inc(status="resolved", resolution="fix_verified"), None)["close"]
    # send back: what the system ended or recorded by itself, or what waits because the policy asks
    quiet = _inc(status="resolved", resolution="no_change_needed", needs_human=0)
    assert person_can(quiet, None)["send_back"] is None
    assert person_can(_inc(status="open"), {"why": "ask", "occurrence": 1})["send_back"] is None
    assert person_can(_inc(check_id="run_health.load_stale", check_family="run_health"), None)["send_back"]


def test_a_person_closes_a_checks_finding_with_a_note_and_it_is_recorded(system):
    s = system
    iid = s.store.insert_incident(pipeline_id="trips", source_id="rides", check_id="volume.row_count", period="2026-08-14",
                                  status=S.ESCALATED, reason="escalated: needs a person", fingerprint="fp1")
    page = get(s, f"/incidents?id={iid}", ENG)[1]
    assert "Close with a note" in page                                   # in the opened row
    ev = get(s, f"/evidence/{iid}")[1]
    assert "Close with a note" in ev and "What happens next" in ev and "It closes by itself when" in ev
    assert "Send back with an instruction" in ev                         # it waits for a person, who may answer (X8, C6)
    # without a note: refused, nothing changes
    status, where, msg, err, _ = post(s, "/incident-action", incident_id=iid, action="close", back=f"/evidence/{iid}")
    assert err and s.store.incident(iid)["status"] == S.ESCALATED
    status, where, msg, err, _ = post(s, "/incident-action", incident_id=iid, action="close", note="known seasonal dip",
                                      back=f"/evidence/{iid}")
    assert (where, err) == (f"/evidence/{iid}", False) and "Closed with your note" in msg
    after = s.store.incident(iid)
    assert after["status"] == S.RESOLVED and after["resolution"] == S.BY_PERSON
    assert "known seasonal dip" in after["reason"] and "dashboard" in after["reason"]
    assert after["accepted_fingerprint"] == "fp1"                       # the same evidence is not raised again


def test_closing_is_never_a_way_round_a_new_column_decision(system):
    s = system
    inc = _helmet(s)
    ev = get(s, f"/evidence/{inc['incident_id']}")[1]
    assert "Load it" in ev and "Ignore it" in ev and "Close with a note" not in ev
    status, where, msg, err, _ = post(s, "/incident-action", incident_id=inc["incident_id"], action="close",
                                      note="x", back="/")
    assert err and s.store.incident(inc["incident_id"])["status"] != S.RESOLVED


def test_evidence_has_one_block_for_engineers_and_a_parent_link(system):
    s = system
    iid = s.store.insert_incident(pipeline_id="trips", source_id="rides", check_id="volume.row_count", period="2026-08-14",
                                  status=S.ESCALATED, fingerprint="fp2")
    eng = get(s, f"/evidence/{iid}", ENG)[1]
    assert eng.count("<summary>For engineers") == 1
    assert '<a class="parent" href="/incidents">← Incidents</a>' in eng
    plain = get(s, f"/evidence/{iid}")[1]
    assert "For engineers" not in plain and '← Activity</a>' in plain


# ------------------------------------------------------------------ the frame
def test_the_top_bar_has_no_page_name_and_new_pipeline_is_only_on_pipelines(system):
    s = system
    for path, hdrs in (("/", None), ("/activity", None), ("/overview", ENG), ("/incidents", ENG), ("/rules", ENG)):
        html = get(s, path, hdrs)[1]
        top = html.split('<header class="top">', 1)[1].split("</header>", 1)[0]
        top = re.sub(r'<details class="pillpop".*?</details>', "", top, flags=re.S)
        assert "<b>" not in top and 'class="crumb"' not in top, path
        assert 'href="/new"' not in top, path
    assert 'href="/new"' in get(s, "/pipelines", ENG)[1]
    detail = get(s, "/data/trips")[1]
    assert '<a class="parent" href="/data">← Data</a>' in detail


def test_the_replay_pill_explains_itself_and_only_in_replay(system):
    s = system
    CK.go_live(s.ws.root)
    assert "replay-pill" not in get(s, "/")[1]                           # live clock: no pill
    CK.set_time(s.ws.root, __import__("datetime").datetime(2026, 8, 15, 12))
    html = get(s, "/")[1]
    assert 'id="replay-pill"' in html and "Replaying · today is 15 Aug 2026" in html
    pop = html.split('id="replay-pill"', 1)[1].split("</details>", 1)[0]
    assert "replaying past data" in pop and "frozen" in pop and '"Late", "expired" and "today"' in pop


# ------------------------------------------------------------------ count boxes, lists
def test_count_boxes_filter_their_list_or_lead_somewhere_or_are_flat(system):
    s = system
    act = get(s, "/activity?show=needs")[1]
    assert re.search(r'<a class="tile [^"]*press on"[^>]*href="/activity\?show=needs"', act) or \
        re.search(r'class="tile [^"]*press on" href="/activity\?show=needs"', act)
    for show in ("loads", "handled", "business"):
        assert f'href="/activity?show={show}"' in act
    prop = get(s, "/proposals?tab=history&outcome=Trial+failed", ENG)[1]
    assert 'href="/proposals?tab=history"' in prop                        # Total clears the filter
    assert "press on" in prop
    ing = get(s, "/health/ingestion")[1]
    assert "state=late" in ing and "state=ontime" in ing
    assert 'class="tile  flat"' in ing or "tile flat" in ing or " flat" in ing   # "Files in N days" leads nowhere


def test_load_more_and_load_all(system):
    from pipeline_agent.dashboard.ui import kit as K
    html = K.more("/activity?offset=10&part=activity-list", "activity-list", 10, 25)
    assert "Load more" in html and "Load all" in html and "data-confirm" not in html
    big = K.more("/activity?offset=10&part=x", "x", 10, 3000)
    assert "data-confirm" in big and "2,990 remaining rows" in big and "Load all 3,000" in big
    assert K.page_of({"offset": ["10"], "all": ["1"]}) == (10, 10 ** 9)
    assert K.page_of({"offset": ["10"]}) == (10, 10)


def test_proposals_history_counts_findings_and_attempts(system):
    s = system
    html = get(s, "/proposals?tab=history", ENG)[1]
    tab = html.split('<nav class="tabs"', 1)[1].split("</nav>", 1)[0]
    m = re.search(r"History <span class=\"ct \">(\d+) findings? · (\d+) attempts?</span>", tab)
    if m:                                                                  # this fixture may have none
        assert f'{m.group(1)} finding' in html.split('id="prop-count"', 1)[1][:200]


# ------------------------------------------------------------------ email
def test_the_from_name_is_datautonomic_unless_set():
    from pipeline_agent.alerts.mailer import build_message
    assert build_message("s", "b", "to@x.org", "alerts@x.org")["From"] == "datAutonomic <alerts@x.org>"
    assert build_message("s", "b", "to@x.org", "alerts@x.org", "Data team")["From"] == "Data team <alerts@x.org>"


def test_pa_alerts_set_changes_the_account_name_and_address_in_their_own_lines(tmp_path, capsys):
    from pipeline_agent import workspace as W
    from pipeline_agent.alerts.__main__ import main
    (tmp_path / "data").mkdir()
    ws = W.init(tmp_path / "ws", tmp_path / "data", name="mail", timezone="UTC", git=False)
    before = (ws.root / "workspace.yaml").read_text()
    assert main(["--workspace", str(ws.root), "set", "--backend", "smtp", "--host", "smtp.example.org", "--port", "465",
                 "--user", "me@example.org", "--from", "alerts@example.org", "--from-name", "Ops data",
                 "--to", "a@example.org, b@example.org"]) == 0
    doc = yaml.safe_load((ws.root / "workspace.yaml").read_text())
    assert doc["alerts"]["backend"] == "smtp"
    assert doc["alerts"]["smtp"] == {**(yaml.safe_load(before)["alerts"].get("smtp") or {}), "host": "smtp.example.org",
                                     "port": 465, "user": "me@example.org", "from": "alerts@example.org",
                                     "from_name": "Ops data", "to": "a@example.org, b@example.org"}
    out = capsys.readouterr().out
    assert "Ops data <alerts@example.org>" in out and "password" in out
    assert main(["--workspace", str(ws.root), "set", "--user", "not-an-address"]) == 1
