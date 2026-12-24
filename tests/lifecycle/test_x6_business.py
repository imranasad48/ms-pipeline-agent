"""Brief X6, stage 3: a business alert that appears after the first load reaches the person, says what,
where, when and how much, is listed by kind with counts, and closes by itself when its row is gone."""
from __future__ import annotations

import email
import html
import re
import sqlite3

from pipeline_agent import business as B
from pipeline_agent import digest as DG
from pipeline_agent import names as N
from pipeline_agent.dashboard import health_data as HD
from pipeline_agent.dashboard.data import Paths
from pipeline_agent.dashboard.ui.serve import get as page_of
from tests.lifecycle.test_business_rules import DAY, LATE, ME, NOW, system  # noqa: F401

ROOM = {"id": "too_warm", "name": "Room too warm", "kind": "limit", "table": "rooms", "column": "highest", "direction": "above",
        "limit": {"value": 8}, "per": ["sensor", "day"], "message": "This room went above 8 C on this day."}


def _sql(s, *statements):
    con = sqlite3.connect(s.ws.warehouse)
    for x in statements:
        con.execute(x)
    con.commit()
    con.close()
    return s.svc.business_tick(force=True)


def _page(s, path, **query) -> str:
    HD.clear_cache()
    code, body, _ = page_of(Paths.from_workspace(s.ws), path, {k: [str(v)] for k, v in query.items()}, False)
    assert code == 200
    return re.sub(r"\s+", " ", html.unescape(re.sub(r"<[^>]+>", " ", body.split("<main", 1)[-1])))


def _mails(s) -> list:
    out = []
    for p in sorted(s.outbox.glob("*.eml")) if s.outbox.exists() else []:
        m = email.message_from_bytes(p.read_bytes())
        out.append(" ".join(f"{m['Subject']} {m.get_payload(decode=True).decode()}".split()))
    return [x for x in out if "New in your business" in x]


def _rooms(s):
    _sql(s, "CREATE TABLE rooms (sensor TEXT, day TEXT, room TEXT, zone_code TEXT, highest REAL)",
         f"INSERT INTO rooms VALUES ('T-1', '{DAY}', 'Chiller by the dock', 'Z1', 9.5), ('T-2', '{DAY}', 'Freezer hall', 'Z2', 4.0), "
         f"('T-3', '{DAY}', 'Spare room', 'Z3', 9.1)")
    B.add_rule(s.ws.root, ROOM, s.ws.warehouse, NOW, ME)
    s.work()


def test_a_new_event_reaches_the_person_by_email_on_home_and_in_activity_with_where_and_how_much(system):  # noqa: F811
    s = system
    _rooms(s)
    assert s.mails() == [] and "New in your business" not in _page(s, "/")          # both were there at the first look
    out = _sql(s, f"UPDATE rooms SET highest=11.92 WHERE sensor='T-2'")
    assert len(out["raised"]) == 1
    says = "This room went above 8 C on this day. Freezer hall, Sensor T-2, " + B._day(DAY) + ": Highest 11.92 (the limit is 8)."
    s.work()
    [mail] = _mails(s)
    assert "Room too warm" in mail and says in mail and "/activity?show=business&rule=too_warm" in mail
    home = _page(s, "/")
    assert "New in your business: Room too warm. " + says in home
    act = _page(s, "/activity", show="business")
    assert "1 new" in act and "3 open" in act and says in act
    assert "written to the outbox on this computer" in act                      # how it was told, as it is set up
    assert says in _page(s, "/activity") and says in _page(s, "/activity", show="business", rule="too_warm")
    s.svc.business_tick(force=True)
    s.work()
    assert len(_mails(s)) == 1                                                   # told once


def test_several_new_events_are_one_email_by_kind_with_counts(system):          # noqa: F811
    s = system
    _rooms(s)
    B.add_rule(s.ws.root, LATE, s.ws.warehouse, NOW, ME)
    s.work()
    rows = ", ".join(f"('T-{i}', '{DAY}', 'Hall number {i}', 'Z', 12.0)" for i in range(10, 40))
    _sql(s, "INSERT INTO rooms VALUES " + rows, f"INSERT INTO returns VALUES ('R9', '{DAY}T10:00:00', '{DAY}T15:00:00')")
    s.work()
    [mail] = _mails(s)
    assert "Room too warm (30)" in mail and "Bike returned after it was due (1)" in mail
    assert "and 18 more like these" in mail and mail.count("This room went above") == 12


def test_an_alert_whose_row_left_the_data_closes_by_itself_and_says_why(system):  # noqa: F811
    s = system
    _rooms(s)
    out = _sql(s, "UPDATE rooms SET highest=5 WHERE sensor='T-1'")
    assert out["closed"] == 1
    a = next(a for a in B.alerts(s.ws.incidents_db) if a["entity"]["sensor"] == "T-1")
    assert (a["status"], a["closed_by"], a["note"]) == ("closed", B.ITSELF, "What it was about is no longer in the data.")
    act = _page(s, "/activity", show="business")
    assert "1 open" in act and "Closed by itself: What it was about is no longer in the data." in act
    B.add_rule(s.ws.root, {**ROOM, "limit": {"value": 20}}, s.ws.warehouse, NOW, ME, replace=True)
    s.svc.business_tick(force=True)
    a = next(a for a in B.alerts(s.ws.incidents_db) if a["entity"]["sensor"] == "T-3")
    assert a["note"] == "The rule was changed and no longer covers this."


def test_every_kind_is_named_with_its_count_and_no_cut_list_claims_to_be_whole(system):  # noqa: F811
    s = system
    names = [f"Kind {c}" for c in "ABCDE"]
    _sql(s, "CREATE TABLE rooms (sensor TEXT, day TEXT, room TEXT, highest REAL)",
         "INSERT INTO rooms VALUES " + ", ".join(f"('T-{i}', '{DAY}', 'Hall number {i}', 9.0)" for i in range(80)))
    for i, n in enumerate(names):
        B.add_rule(s.ws.root, {**ROOM, "id": f"k{i}", "name": n}, s.ws.warehouse, NOW, ME)
    s.work()
    home = _page(s, "/")
    assert "2 more kinds" in home and all(n in home for n in names)
    act = _page(s, "/activity", show="business")
    assert act.count("80 open") == 5 and "Nothing is hidden" not in _page(s, "/activity")
    one = _page(s, "/activity", show="business", rule="k0")
    assert "Load more" in one and "80 open of 80" in one
    # the 08:00 summary: one line per kind, with its count
    text = DG.compose(DG.collect(s.ws, s.store), "http://x", "w", "2027-01-01")[1]
    assert text.count("(80). The latest:") == 5 and text.count("This room went above") == 5


def test_a_rule_is_described_with_friendly_names_on_the_everyday_pages():
    w = N.Names({"tables": {"rooms": {"name": "Cold rooms", "columns": {"highest": {"name": "Highest temperature"}}}}})
    assert B.describe(ROOM, w) == "Highest temperature of Cold rooms is above 8"
    assert B.describe(ROOM) == "highest of rooms is above 8"


def test_a_kind_of_place_is_said_with_the_place_itself():
    row = {"location_type": "warehouse_zone", "location_id": "WH-01-Z2", "customer_name": "City Hospital"}
    assert B._said("location_type", row["location_type"], row) == "Warehouse zone WH-01-Z2"
    assert B._said("customer_name", "City Hospital", row) == "City Hospital"
    assert B._said("location_type", "warehouse_zone", {}) == "Warehouse zone"


def test_a_place_is_said_once_when_several_columns_name_it():
    """Brief X6 stage 7: "Nguyen Pharmacy, Sialkot, Retail pharmacy Nguyen Pharmacy, Sialkot, Sialkot"."""
    con = sqlite3.connect(":memory:")
    con.execute("CREATE TABLE sent (id TEXT, customer_name TEXT, customer_type TEXT, city TEXT, days REAL)")
    con.execute("INSERT INTO sent VALUES ('D1', 'Nguyen Pharmacy, Sialkot', 'retail_pharmacy', 'Sialkot', 9)")
    con.row_factory = None
    rule = B.check_shape({"id": "slow", "name": "Slow", "kind": "limit", "table": "sent", "column": "days", "direction": "above",
                          "limit": {"value": 2}, "per": ["id"], "message": "Slow."})
    got = B.evaluate_rule(con, rule, NOW)
    assert list(got[0]["about"].values()) == ["Nguyen Pharmacy, Sialkot", "Retail pharmacy"]


def test_an_alert_does_not_say_a_status_for_a_place_nor_a_number_twice():
    """Brief X6 stage 7, seen in a real workspace: "Order SO-1 was delivered 5 h late. Picked, Urgent, Delivered,
    Order ID SO-1, 11 November 2026: 5 h late"."""
    a = {"message": "Order SO-1 was delivered late.", "entity": {"order_id": "SO-1", "tracking": "T-9"}, "day": DAY, "kind": "later_than",
         "worst": 7200, "about": {"pick_status": "Picked", "priority": "Urgent", "customer_name": "City Hospital"}}
    assert B.details(a) == f"Order SO-1 was delivered late. City Hospital, Tracking T-9, {B._day(DAY)}: 2 h late."
