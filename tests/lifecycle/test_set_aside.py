"""Quarantine reports itself (brief V1, part 4): every run that sets rows aside is in the feed with
counts per rule and a link to the rows; a person is told the first time a rule sets rows aside and
when a load passes the policy's threshold; from the same place they say the rows are bad or real."""
from __future__ import annotations

import sys
import urllib.parse
import urllib.request

import pytest
import yaml

from pipeline_agent import feed as F
from pipeline_agent import setaside as Q
from pipeline_agent import treatment as T
from pipeline_agent.dashboard.data import Paths
from pipeline_agent.dashboard.pages import route
from tests.lifecycle.test_bikeshare_outcomes import _rewrite, _trips
from tests.lifecycle.test_bikeshare_rules import FARE, _raise
from tests.lifecycle.test_treatment_policy import CHECK, ME, Sys3

RULE = "policy_out_of_bounds_fare_eur"


@pytest.fixture
def system(tmp_path):
    for m in ("trips", "trips.pipeline"):
        sys.modules.pop(m, None)
    s = Sys3(tmp_path)
    s.agent_ran, s.jobs_seen = False, []
    s.detect()
    yield s
    s.stop()
    for m in ("trips", "trips.pipeline"):
        sys.modules.pop(m, None)


def _spoil(s, rows):
    _rewrite(s, lambda rs: [rs[i].update(fare_eur=round(rs[i]["fare_eur"] * 10000, 2)) for i in rows])


def _contained(s):
    """Three rides with an impossible fare, set aside under the business's standing policy."""
    T.set_treatment(s.ws.root, "value_range.out_of_bounds", "quarantine", ME, source="rides", column="fare_eur",
                    max_fraction=0.3, contracts_dir=s.ws.contracts)
    s.af.trigger("trips", "first")
    _spoil(s, (4, 5, 6))
    s.detect()
    _raise(s, CHECK, FARE)
    s.work()
    assert _trips(s, "SELECT COUNT(*) FROM _pa_quarantine") == [(3,)]


def _post(s, path, **form):
    req = urllib.request.Request(f"http://127.0.0.1:{s.svc.srv.server_address[1]}{path}", method="POST",
                                 data=urllib.parse.urlencode(form).encode())
    with urllib.request.urlopen(req) as r:
        return urllib.parse.unquote_plus(r.geturl())


def _bodies(s):
    import email
    out = []
    for p in sorted(s.outbox.glob("*.eml")):
        m = email.message_from_bytes(p.read_bytes())
        out.append(" ".join(str(m["Subject"]).split()) + "\n" + m.get_payload(decode=True).decode())
    return out


def _mails(s):
    return [m for m in s.mails() if "Rows were set aside" in m]


def test_the_first_time_and_passing_the_threshold_are_told_once_and_every_run_is_in_the_feed(system):
    s = system
    _contained(s)
    s.work()
    assert len(_mails(s)) == 1                                   # the first time this rule set rows aside
    body = next(b for b in _bodies(s) if "Rows were set aside" in b)
    assert "a rule set rows aside for the first time" in body and "3 row(s)" in body and "/quarantine/trips" in body
    assert "rows whose value of fare_eur is outside the allowed range" in body
    [x] = [x for x in F.entries(s.ws.incidents_db, s.ws.warehouse) if x["type"] == "quarantine"]
    assert x["rules"] == {RULE: 3} and x["link"] == "/quarantine/trips" and "3 by the rule" in x["seen"]
    s.af.trigger("trips", "again")                               # the same three rows again: nothing new to tell
    s.work()
    assert len(_mails(s)) == 1
    assert len([x for x in F.entries(s.ws.incidents_db, s.ws.warehouse) if x["type"] == "quarantine"]) == 2
    T.set_notify_rows(s.ws.root, 5, ME)                          # the business: tell me from five rows on
    _spoil(s, (4, 5, 6, 7, 8, 9))
    s.af.trigger("trips", "more")
    s.work()
    assert len(_mails(s)) == 2
    assert any("reaches your limit of 5" in b for b in _bodies(s))
    s.af.trigger("trips", "more-again")                          # still above: it was told when it passed
    s.work()
    assert len(_mails(s)) == 2


def test_history_from_before_the_service_started_watching_is_not_announced():
    hist = [{"pipeline_id": "p", "rule_id": "r", "run_id": str(i), "rows": n, "at": f"2027-01-0{i + 1}"}
            for i, n in enumerate([0, 4, 4, 120, 130, 2, 150])]
    told = Q.notices(hist, "2027-01-01", 100)
    assert [(t["run_id"], t["why"]) for t in told] == [("1", "first"), ("3", "threshold"), ("6", "threshold")]
    assert [(t["run_id"], t["why"]) for t in Q.notices(hist, "2027-01-05", 100)] == [("6", "threshold")]


def test_a_person_confirms_the_rows_bad_from_the_page_and_it_is_recorded(system):
    s = system
    _contained(s)
    page = route(Paths.from_workspace(s.ws), "/quarantine/trips", live=True)[1]
    assert "Rows whose value of fare_eur is outside the allowed range (above 5,000)" in page
    assert "These rows are bad" in page and "These rows are real" in page and "waiting for you to look" in page
    assert "<b>3</b> row(s)" in page and "If one file ever holds more than 30% such rows" in page
    assert "Recorded with your name" in _post(s, "/set-aside", pipeline_id="trips", rule_id=RULE, action="bad",
                                               note="a till fault")
    d = Q.decided(s.store, "trips", RULE)
    assert (d["decision"], d["note"], d["rows"], d["via"]) == ("bad", "a till fault", 3, "dashboard") and d["by"]
    page = route(Paths.from_workspace(s.ws), "/quarantine/trips", live=True)[1]
    assert "confirmed bad" in page and "a till fault" in page
    assert _trips(s, "SELECT COUNT(*) FROM _pa_quarantine") == [(3,)]
    assert "Not done" in _post(s, "/set-aside", pipeline_id="trips", rule_id="no_such_rule", action="bad")


def test_a_person_releases_the_rows_as_real_and_they_load(system):
    s = system
    _contained(s)
    n = _trips(s)[0][0]
    assert "Not done" in _post(s, "/set-aside", pipeline_id="trips", rule_id=RULE, action="real", note=" ")
    assert "The rule was removed" in _post(s, "/set-aside", pipeline_id="trips", rule_id=RULE, action="real",
                                           note="group bookings: the fares are real")
    raw = yaml.safe_load((s.ws.contracts / "trips.yaml").read_text())
    assert not raw.get("quarantine") and "group bookings" in raw["change_log"][-1] and "released by" in raw["change_log"][-1]
    s.work()
    assert _trips(s)[0][0] == n + 3 and _trips(s, "SELECT COUNT(*) FROM _pa_quarantine") == [(0,)]
    d = Q.decided(s.store, "trips", RULE)
    assert d["decision"] == "real" and "group bookings" in d["note"]
    page = route(Paths.from_workspace(s.ws), "/quarantine/trips", live=True)[1]
    assert "rule removed: the rows load again" in page and "Released as real by" in page


def test_pa_heal_set_aside_lists_what_is_set_aside(system, capsys, monkeypatch):
    from pipeline_agent import cli
    s = system
    _contained(s)
    monkeypatch.setenv("PA_WORKSPACE", str(s.ws.root))
    assert cli.main(["heal", "set-aside", "list"]) == 0
    out = capsys.readouterr().out
    assert RULE in out and "3 row(s)" in out and "outside the allowed range" in out
    assert cli.main(["heal", "set-aside", "bad", "trips", RULE, "--note", "checked with the depot"]) == 0
    assert Q.decided(s.store, "trips", RULE)["via"] == "cli"
