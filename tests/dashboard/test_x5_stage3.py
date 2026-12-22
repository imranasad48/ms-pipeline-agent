"""Brief X5, stage 3: the evidence page of "A table changed outside a load" says what differs, when the
warehouse says it changed, when the last load ended and what made the change, in plain words."""
from __future__ import annotations

import datetime as dt
import json
import re

import pytest

from pipeline_agent import names as N
from pipeline_agent import plain as P
from tests.dashboard.test_ui import get, system  # noqa: F401  (fixture)

NAMES = N.Names({"sources": {"tpl_shipment_events_json": {"name": "Shipment events"}},
                 "tables": {"trips": {"name": "Trips"}}})
MS = int(dt.datetime(2026, 12, 22, 5, 29, 14).timestamp() * 1000)


def finding(source="table.raw.tpl_shipment_events_json", **observed):
    return {"check_id": P.OUTSIDE, "source_id": source, "period": "-", "pipeline_id": "p",
            "expected_json": json.dumps({"identity": "x", "loaded_at": "2026-12-21T19:00:11"}),
            "observed_json": json.dumps({"text": "raw.tpl_shipment_events_json was changed in the warehouse and no load",
                                         **observed})}


def test_a_watched_table_goes_by_its_friendly_name():
    assert P.where(finding(), NAMES) == "Shipment events (as delivered)"
    assert P.where(finding("table.cleaned.tpl_shipment_events_json"), NAMES) == "Shipment events (cleaned)"
    assert P.where(finding("table.trips"), NAMES) == "Trips"
    assert P.where(finding("table.raw.erp_products")) == "Erp products (as delivered)"
    assert P.seen(finding(), NAMES).startswith("Shipment events (as delivered) was changed")
    other = {**finding(text="raw.tpl_shipment_events_json holds 5 rows; its loads wrote 6."), "check_id": "warehouse.content_differs"}
    short = {**finding("table.t", text="t holds 6 rows; its loads wrote 8."), "check_id": "warehouse.content_differs"}
    assert P.seen(short, NAMES) == "T holds 6 rows; its loads wrote 8." and P.seen(short) == "t holds 6 rows; its loads wrote 8."
    assert P.seen(other, NAMES) == "Shipment events (as delivered) holds 5 rows; its loads wrote 6."


@pytest.mark.parametrize("observed,differs,made_by", [
    ({"differs": ["rows"], "compared": True, "rows": 5, "loaded_rows": 6, "modified_ms": MS,
      "made_by": {"job_id": "j", "kind": "query", "user": "a@b", "write_id": None}},
     "it holds 5 rows, the last load left 6 rows", "Something else than this system: a query run from another account."),
    ({"differs": ["rows"], "compared": True, "rows": 6, "loaded_rows": 6, "modified_ms": MS, "made_by": {}},
     "as many as before, with other values", "lists no job"),
    ({"differs": ["columns", "types"], "compared": False, "rows": 6, "loaded_rows": 6, "added": ["extra"],
      "retyped": ["qty (INT64 -> STRING)"], "modified_ms": MS, "made_by": {"kind": "load", "own_account": True}},
     "Its columns (added: extra); the type of qty (INT64 -> STRING)", "this system's own account"),
    ({"differs": [], "compared": True, "modified_ms": MS, "made_by": None}, "Nothing but the time of the last change",
     "could not tell"),
    ({"identity": json.dumps([6, MS, MS]), "text": "x. Its rows are still exactly the rows the loads wrote."},
     "Nothing but the time of the last change", "older record"),
])
def test_the_four_facts(observed, differs, made_by):
    facts = dict(P.outside_facts(finding(**observed)))
    assert differs in facts["What differs"] and made_by in facts["What made the change"]
    assert facts["When the warehouse says it was changed"] == "2026-12-22T05:29:14"
    assert facts["When the last load ended"] == "2026-12-21T19:00:11"


def test_the_page_says_it_in_plain_words_and_keeps_ids_for_engineers(system):  # noqa: F811
    s = system
    found = [{                                                   # as the warehouse check gives it
        "source_id": "table.raw.rides", "check_id": P.OUTSIDE, "family": "warehouse", "severity": "warn",
        "expected": {"identity": "x", "loaded_at": "2026-12-21T19:00:11"},
        "observed": {"text": "raw.rides was changed", "differs": ["rows"], "compared": True, "rows": 5, "loaded_rows": 6,
                     "modified_ms": MS, "made_by": {"job_id": "job_abc", "kind": "query", "user": "someone@example.org",
                                                    "write_id": None}},
        "files": ["raw.rides"], "fingerprint": "outside:y"}]
    s.svc.life.apply_warehouse("trips", found, sources=["table.raw.rides"])
    inc = s.store.incidents(f"check_id='{P.OUTSIDE}'")[0]
    status, html = get(s, f"/evidence/{inc['incident_id']}")[:2]
    assert status == 200
    for t in ("What differs", "When the warehouse says it was changed", "When the last load ended", "What made the change",
              "(as delivered)", ">The table<"):
        assert t in html, t
    for t in ("The files", "Table.raw", "raw.rides", "job_abc", "someone@example.org", "2026-12-21T"):
        assert t not in html, t                                    # ids and accounts are for engineers
    eng = get(s, f"/evidence/{inc['incident_id']}", headers={"Cookie": "pa_engineer=1"})[1]
    fold = eng[eng.index("For engineers"):]
    assert "job_abc" in fold and "raw.rides" in fold
