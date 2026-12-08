"""Business alerts (brief V1, part 5): workspace-declared rules of three kinds, evaluated
deterministically on loaded data, clearly apart from data incidents, closed only by a person."""
from __future__ import annotations

import datetime as dt
import sqlite3
import sys
import urllib.parse
import urllib.request

import pytest

from pipeline_agent import business as B
from pipeline_agent.dashboard.data import Paths
from pipeline_agent.dashboard.pages import route
from tests.bikeshare.world import TEST_DAY
from tests.lifecycle.test_bikeshare_lifecycle import DAY
from tests.lifecycle.test_bikeshare_outcomes import Sys2, _rewrite, _trips

ME = {"decided_by": "Noor", "decided_via": "test", "decided_at": "2027-04-28T09:00:00"}
NOW = dt.datetime.combine(TEST_DAY + dt.timedelta(days=2), dt.time(12))

LONG = {"id": "long_ride", "name": "A ride longer than two hours", "kind": "limit", "table": "trips",
        "column": "minutes", "direction": "above", "limit": {"value": 120}, "per": ["bike_ref"], "date": "started_at",
        "message": "Bike {bike_ref} was out for {worst} minutes on {day} (limit {limit}).", "treatment": "notify"}
OVERFULL = {"id": "dock_over_limit", "name": "More rides from a dock than it may send", "kind": "limit",
            "table": "dock_day", "column": "rides", "direction": "above",
            "limit": {"table": "dock_limits", "column": "max_rides", "match": {"dock_from": "dock_id"}},
            "per": ["dock_from"], "date": "ride_date", "message": "{dock_from}: {worst} rides on {day}, allowed {limit}."}
LATE = {"id": "returned_late", "name": "Bike returned after it was due", "kind": "later_than", "table": "returns",
        "time": "returned_at", "reference": "due_at", "allowance": "30m", "per": ["ride_ref"],
        "message": "Ride {ride_ref} came back {worst} after it was due."}
OVERDUE = {"id": "service_overdue", "name": "Bike in use past its service date", "kind": "past_date",
           "table": "bikes", "column": "service_due", "when": [{"column": "in_use", "is": 1}], "per": ["bike_ref"],
           "message": "Bike {bike_ref} is in use {worst} past its service date."}


@pytest.fixture
def system(tmp_path):
    for m in ("trips", "trips.pipeline"):
        sys.modules.pop(m, None)
    s = Sys2(tmp_path)
    s.agent_ran = False
    s.detect()
    s.af.trigger("trips", "first")
    con = sqlite3.connect(s.ws.warehouse)            # three small tables a second pipeline could have loaded
    con.executescript(f"""
        CREATE TABLE dock_limits (dock_id TEXT, max_rides INTEGER);
        CREATE TABLE dock_day AS SELECT dock_from, ride_date, COUNT(*) AS rides FROM trips GROUP BY 1, 2;
        INSERT INTO dock_limits SELECT dock_from, MAX(rides) FROM dock_day GROUP BY 1;
        CREATE TABLE returns (ride_ref TEXT, due_at TEXT, returned_at TEXT);
        INSERT INTO returns VALUES ('R1', '{DAY}T10:00:00', '{DAY}T10:20:00'), ('R2', '{DAY}T10:00:00', '{DAY}T11:45:00'),
                                   ('R3', '{DAY}T10:00:00', NULL);
        CREATE TABLE bikes (bike_ref TEXT, service_due TEXT, in_use INTEGER);
        INSERT INTO bikes VALUES ('B1', '{TEST_DAY - dt.timedelta(days=5)}', 1), ('B2', '{TEST_DAY - dt.timedelta(days=5)}', 0),
                                 ('B3', '{TEST_DAY + dt.timedelta(days=30)}', 1);
    """)
    con.commit()
    con.close()
    yield s
    s.stop()
    for m in ("trips", "trips.pipeline"):
        sys.modules.pop(m, None)


def _post(s, path, **form):
    req = urllib.request.Request(f"http://127.0.0.1:{s.svc.srv.server_address[1]}{path}", method="POST",
                                 data=urllib.parse.urlencode(form).encode())
    with urllib.request.urlopen(req) as r:
        return urllib.parse.unquote_plus(r.geturl())


# ------------------------------------------------------------------ the rules
def test_each_kind_of_rule_is_checked_against_the_data_and_says_what_it_matches(system):
    s = system
    assert B.validate(LONG, s.ws.warehouse, NOW)["groups"] == 0                # no ride is that long in clean data
    assert B.validate(OVERFULL, s.ws.warehouse, NOW)["groups"] == 0            # the limit is each dock's own maximum
    late = B.validate(LATE, s.ws.warehouse, NOW)
    assert (late["groups"], late["rows"]) == (1, 1) and late["examples"][0]["entity"] == {"ride_ref": "R2"}
    assert B.text_for(late["rule"], late["examples"][0]) == "Ride R2 came back 1 h 45 min after it was due."
    due = B.validate(OVERDUE, s.ws.warehouse, NOW)
    assert [m["entity"] for m in due["examples"]] == [{"bike_ref": "B1"}]
    assert B.text_for(due["rule"], due["examples"][0]) == "Bike B1 is in use 7 days past its service date."
    assert B.describe(due["rule"]) == "service_due of bikes is before today (the workspace clock) while in_use is 1"
    assert B.describe(late["rule"]) == "returned_at of returns is later than due_at by more than 30 min"
    assert "is above max_rides of dock_limits" in B.describe(B.check_shape(OVERFULL))
    # a date of the same row instead of the clock
    row = B.validate({**OVERDUE, "id": "x", "relative_to": "service_due", "column": "service_due"}, s.ws.warehouse, NOW)
    assert row["groups"] == 0


@pytest.mark.parametrize("change, said", [
    ({"table": "journeys"}, "there is no loaded table 'journeys'"),
    ({"column": "duration"}, "has no column 'duration'"),
    ({"limit": {"table": "dock_limits", "column": "max_rides"}}, "say which columns match"),
    ({"limit": {"table": "dock_limits", "column": "max_rides", "match": {"dock_from": "dock"}}}, "has no column 'dock'"),
    ({"direction": "over"}, "`above` or `below`"),
    ({"treatment": "quarantine"}, "never quarantined, blocked or healed"),
    ({"message": " "}, "write the message"),
    ({"name": ""}, "give it a name"),
    ({"kind": "trend"}, "the kind must be one of"),
    ({"when": [{"column": "bike_ref", "like": "B%"}]}, "a condition on bike_ref is one of"),
    ({"id": "long ride"}, "must be a plain name"),
    ({"sql": "DROP TABLE trips"}, "unknown field"),
])
def test_a_rule_that_cannot_be_asked_of_the_data_is_refused_with_the_reason(system, change, said):
    with pytest.raises(B.RuleError, match=said):
        B.validate({**LONG, **change}, system.ws.warehouse, NOW)
    assert B.load(system.ws.root)["rules"] == []


def test_times_that_are_not_times_and_allowances_that_are_not_durations_are_refused(system):
    s = system
    with pytest.raises(B.RuleError, match="are not dates or times"):
        B.validate({**LATE, "time": "ride_ref"}, s.ws.warehouse, NOW)
    with pytest.raises(B.RuleError, match="is not a duration"):
        B.validate({**LATE, "allowance": "soon"}, s.ws.warehouse, NOW)
    assert B.parse_allowance("1d12h") == 129600 and B.parse_allowance(0) == 0
    assert B.parse_condition("qty>0") == {"column": "qty", "above": 0}
    assert B.parse_condition("status in open|held") == {"column": "status", "in": ["open", "held"]}
    assert B.parse_condition("note empty") == {"column": "note", "empty": True}


def test_rules_are_versioned_and_every_change_is_logged_with_who_and_when(system):
    s = system
    out = B.add_rule(s.ws.root, LATE, s.ws.warehouse, NOW, ME)
    assert out["version"] == 1 and out["rows"] == 1
    with pytest.raises(B.RuleError, match="already a rule"):
        B.add_rule(s.ws.root, LATE, s.ws.warehouse, NOW, ME)
    B.add_rule(s.ws.root, {**LATE, "allowance": "2h"}, s.ws.warehouse, NOW, ME, replace=True)
    B.remove_rule(s.ws.root, "returned_late", ME)
    hist = B.history(s.ws.root)
    assert [h["version"] for h in hist] == [3, 2, 1] and all(h["by"] == "Noor" and h["at"] for h in hist)
    assert "added rule returned_late" in hist[2]["change"] and "by more than 30 min" in hist[2]["change"]
    assert "changed rule" in hist[1]["change"] and "removed rule" in hist[0]["change"]
    assert not (s.ws.contracts / "business").exists() and (s.ws.root / "business" / "rules.yaml").exists()


# ------------------------------------------------------------------ the alerts
def test_what_is_already_in_the_data_is_listed_without_email_and_a_new_event_is_told_once(system):
    s = system
    for r in (LONG, OVERFULL, LATE, OVERDUE):
        B.add_rule(s.ws.root, r, s.ws.warehouse, NOW, ME)
    s.work()
    got = B.alerts(s.ws.incidents_db)
    assert sorted(a["rule_id"] for a in got) == ["returned_late", "service_overdue"] and all(a["existing"] for a in got)
    assert s.mails() == []                                       # already in the data when the rules were added
    before = _trips(s, "SELECT * FROM trips ORDER BY ride_ref")
    n_inc = len(s.store.incidents("1=1"))
    _rewrite(s, lambda rows: rows[3].update(minutes=260))        # a real event: one bike is out for hours
    s.detect()
    s.af.trigger("trips", "second")
    s.work()
    [a] = [a for a in B.alerts(s.ws.incidents_db) if a["rule_id"] == "long_ride"]
    bike = s.world.ride_rows(TEST_DAY)[3]["bike_ref"]
    assert (a["status"], a["existing"], a["day"], a["entity"]) == ("open", 0, DAY, {"bike_ref": bike})
    assert a["message"] == f"Bike {bike} was out for 260 minutes on {DAY} (limit 120)."
    [mail] = [m for m in s.mails() if "Business alert" in m]
    assert "A ride longer than two hours" in mail
    s.af.trigger("trips", "third")
    s.work()
    assert len([m for m in s.mails() if "Business alert" in m]) == 1          # the same event is told once
    # nothing was altered, healed or flagged as a data error because of the rule
    after = _trips(s, "SELECT * FROM trips ORDER BY ride_ref")
    assert [r[:5] for r in after] == [r[:5] for r in before]
    assert _trips(s, "SELECT minutes FROM trips WHERE minutes=260") == [(260,)]
    assert not any(i["check_family"] == "business" for i in s.store.incidents("1=1"))
    assert all("long_ride" not in str(i["check_id"]) for i in s.store.incidents("1=1"))
    assert s.store.jobs(kind="heal") == [] or all(not j["payload"].get("business") for j in s.store.jobs(kind="heal"))
    assert len(s.store.incidents("1=1")) >= n_inc


def test_only_a_person_closes_a_business_alert_and_it_stays_closed(system):
    s = system
    B.add_rule(s.ws.root, LATE, s.ws.warehouse, NOW, ME)
    s.work()
    [a] = B.alerts(s.ws.incidents_db)
    con = sqlite3.connect(s.ws.warehouse)                         # the row goes away: the alert does not close itself
    con.execute("UPDATE returns SET returned_at=due_at WHERE ride_ref='R2'")
    con.commit()
    con.close()
    s.svc.business_tick(force=True)
    [a] = B.alerts(s.ws.incidents_db)
    assert (a["status"], a["present"]) == ("open", 0)
    assert "1 business alert(s) closed" in _post(s, "/business/close", alert_id=a["alert_id"], note="customer refunded")
    [a] = B.alerts(s.ws.incidents_db)
    assert (a["status"], a["note"], a["closed_via"]) == ("closed", "customer refunded", "dashboard") and a["closed_by"]
    s.svc.business_tick(force=True)
    assert B.alerts(s.ws.incidents_db)[0]["status"] == "closed" and B.counts(s.ws.incidents_db) == {"closed": 1}


def test_a_closed_alert_whose_event_left_the_data_and_came_back_is_raised_and_told_again(system):
    s = system
    B.add_rule(s.ws.root, {**LATE, "treatment": "notify"}, s.ws.warehouse, NOW, ME)
    s.work()

    def set_returned(at):
        con = sqlite3.connect(s.ws.warehouse)
        con.execute("UPDATE returns SET returned_at=? WHERE ride_ref='R1'", (at,))
        con.commit()
        con.close()
        return s.svc.business_tick(force=True)
    late = f"{DAY}T12:00:00"
    assert len(set_returned(late)["raised"]) == 1               # a new event: told at once
    new = next(a for a in B.alerts(s.ws.incidents_db) if a["entity"] == {"ride_ref": "R1"})
    notices = lambda: [r for r in s.store.query("SELECT * FROM alert_intents") if dict(r)["group_id"].startswith(f"notice:ba:{new['alert_id']}")]
    assert len(notices()) == 1
    B.close(s.store, [new["alert_id"]], "handled", ME)
    assert set_returned(late + " ")["raised"] == [] and len(notices()) == 1        # closed, still in the data: stays closed
    assert set_returned(f"{DAY}T10:05:00")["raised"] == []       # the data is corrected
    [again] = set_returned(late)["raised"]                       # and the same event is in the data again
    assert again["alert_id"] == new["alert_id"] and len(notices()) == 2
    a = next(a for a in B.alerts(s.ws.incidents_db) if a["alert_id"] == new["alert_id"])
    assert (a["status"], a["present"], a["existing"], a["note"], a["closed_by"]) == ("open", 1, 0, None, None)
    assert set_returned(late)["raised"] == [] and len(notices()) == 2


def test_the_business_page_shows_alerts_apart_from_incidents_and_takes_rules(system):
    s = system
    paths = Paths.from_workspace(s.ws)
    assert "No business rule yet" in route(paths, "/business", live=True)[1]
    assert "Not saved" in _post(s, "/business/rule", id="late", name="Late", kind="later_than", table="returns",
                                column="returned_at", other_column="due", message="late")
    said = _post(s, "/business/rule", id="returned_late", name="Bike returned after it was due", kind="later_than",
                 table="returns", column="returned_at", other_column="due_at", allowance="30m", per="ride_ref",
                 message="Ride {ride_ref} came back {worst} after it was due.", treatment="record")
    assert "Saved rule" in said and "matches 1 row(s) in 1 alert(s)" in said
    said = _post(s, "/business/rule", id="dock_over_limit", name="Too many rides from a dock", kind="limit",
                 table="dock_day", column="rides", direction="above", other_column="max_rides", other_table="dock_limits",
                 match="dock_from=dock_id", per="dock_from", date="ride_date", message="{dock_from}: {worst} rides")
    assert "Saved rule" in said
    said = _post(s, "/business/rule", id="service_overdue", name="Bike in use past its service date", kind="past_date",
                 table="bikes", column="service_due", when="in_use=1", per="bike_ref", message="Bike {bike_ref} overdue")
    assert "matches 1 row(s)" in said
    assert [r["id"] for r in B.load(s.ws.root)["rules"]] == ["returned_late", "dock_over_limit", "service_overdue"]
    assert all(h["via"] == "dashboard" for h in B.history(s.ws.root))
    page = route(paths, "/business", live=True)[1]
    assert "Ride R2 came back 1 h 45 min after it was due." in page and "business alert" in page
    assert "They are not data errors" in page and "alert when returned_at of returns is later than due_at" in page
    assert "already in the data when the rule was added" in page and "Every change to the rules" in page
    home = route(paths, "/", live=True)[1]
    assert "business alerts open" in home and "Business alerts" in home and "not data errors" in home
    incidents = route(paths, "/incidents", live=True)[1]
    assert "came back" not in incidents                           # never among the data incidents
    assert "1 business alert(s) closed" in _post(s, "/business/close", rule_id="service_overdue")
    assert B.counts(s.ws.incidents_db) == {"open": 1, "closed": 1}
    assert "Rule removed" in _post(s, "/business/remove", id="dock_over_limit")


def test_every_alert_of_a_rule_can_be_reached_page_by_page(system, monkeypatch):
    from pipeline_agent.dashboard import business as DB
    from pipeline_agent.evaluation.sweep import business_page
    s = system
    con = sqlite3.connect(s.ws.warehouse)
    con.executemany("INSERT INTO returns VALUES (?,?,?)",
                    [(f"L{i}", f"{DAY}T10:00:00", f"{DAY}T1{2 + i % 5}:00:00") for i in range(6)])
    con.commit()
    con.close()
    B.add_rule(s.ws.root, LATE, s.ws.warehouse, NOW, ME)
    s.work()
    assert B.counts(s.ws.incidents_db) == {"open": 7}
    monkeypatch.setattr(DB, "MAX_SHOWN", 3)
    paths = Paths.from_workspace(s.ws)
    seen, pages = [], None
    for n in (1, 2, 3):
        html = route(paths, "/business", {"rule": ["returned_late"], "show": ["open"], "page": [str(n)]}, live=True)[1]
        doc = business_page(html)
        pages = doc["pages"]
        seen += [a["alert_id"] for a in doc["alerts"]]
        assert f"page {n} of 3" in html and ("older →" in html) == (n < 3) and ("← newer" in html) == (n > 1)
    assert pages == 3 and len(seen) == len(set(seen)) == 7 and doc["rules"]["returned_late"]["open"] == 7
    assert set(seen) == {a["alert_id"] for a in B.alerts(s.ws.incidents_db)}
    last = route(paths, "/business", {"rule": ["returned_late"], "page": ["99"]}, live=True)[1]     # past the end: the last page
    assert "page 3 of 3" in last


def test_pa_business_adds_checks_lists_and_closes(system, capsys, monkeypatch):
    from pipeline_agent import cli
    s = system
    monkeypatch.setenv("PA_WORKSPACE", str(s.ws.root))
    base = ["--id", "service_overdue", "--name", "Bike in use past its service date", "--kind", "past_date",
            "--table", "bikes", "--column", "service_due", "--when", "in_use=1", "--per", "bike_ref",
            "--message", "Bike {bike_ref} is in use {worst} past its service date."]
    assert cli.main(["business", "check", *base]) == 0
    assert "checked, not saved" in capsys.readouterr().out and B.load(s.ws.root)["rules"] == []
    assert cli.main(["business", "add", *base]) == 0
    out = capsys.readouterr().out
    assert "matches 1 row(s) in 1 alert(s)" in out and "Bike B1 is in use 7 days past its service date." in out
    assert cli.main(["business", "add", "--id", "x", "--name", "x", "--kind", "limit", "--table", "bikes", "--column",
                     "nope", "--above", "--value", "1", "--message", "m"]) == 1
    assert "has no column 'nope'" in capsys.readouterr().out
    assert cli.main(["business", "rules"]) == 0 and "alert when service_due of bikes" in capsys.readouterr().out
    assert cli.main(["business", "alerts"]) == 0
    out = capsys.readouterr().out
    assert "1 open" in out and "service_overdue: Bike B1" in out
    [a] = B.alerts(s.ws.incidents_db)
    assert cli.main(["business", "close", a["alert_id"], "--note", "sent to the workshop"]) == 0
    [a] = B.alerts(s.ws.incidents_db)
    assert (a["status"], a["closed_via"], a["note"]) == ("closed", "cli", "sent to the workshop")
    assert cli.main(["business", "history"]) == 0 and "added rule service_overdue" in capsys.readouterr().out
