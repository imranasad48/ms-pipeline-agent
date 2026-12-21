"""Brief X4, stage 4: the words the pages use.

4.1 the evidence page and Home read ONE definition of where a finding stands; 4.2 a failed load whose
recorded reason names the source and column of an open finding says so and links to it; 4.3 internal
text only in the engineers' fold; 4.4 one rule for naming a column; 4.5 one plural helper; 4.6 the
workspace button takes at most two lines; 4.7 Home's headline with only low-priority items.
"""
from __future__ import annotations

import datetime as dt
import json
import re
from pathlib import Path

from pipeline_agent import feed as F
from pipeline_agent import plain as P
from pipeline_agent.dashboard.data import Paths
from pipeline_agent.dashboard.ui import kit as K
from pipeline_agent.dashboard.ui import model as M
from pipeline_agent.dashboard.ui import words as WD
from tests.dashboard.test_ui import ENG, _ready, get, system, visible  # noqa: F401  (fixture)
from tests.lifecycle.test_new_column import _adder, _helmet

ROOT = Path(__file__).resolve().parents[2]


# ------------------------------------------------------------------ 4.1 one definition of where a finding stands
def test_the_evidence_page_says_what_home_says_and_links_to_the_review(system):
    s = system
    s.agent = _adder({})
    inc = _helmet(s)
    from tests.dashboard.test_ui import post
    post(s, "/incident-action", incident_id=inc["incident_id"], action="load_column", back="/")
    s.work()
    p = _ready(s)
    w = M.World(Paths.from_workspace(s.ws))
    fs = w.finding_state(w.incident(inc["incident_id"]) if hasattr(w, "incident") else
                         next(i for i in w.incidents if i["incident_id"] == inc["incident_id"]))
    assert fs["word"] == "a fix is ready for your approval" and fs["review"] == p["proposal_id"]
    home = get(s, "/")[1]
    assert "A fix is ready for your approval" in home
    ev = get(s, f"/evidence/{inc['incident_id']}")[1]
    text = visible(ev)
    assert "a fix is ready for your approval" in text                     # the same words as Home's
    assert f'href="/review/{p["proposal_id"]}"' in ev and ("Review the fix" in text or "See the review" in text)


# ------------------------------------------------------------------ 4.2 a failed load and the finding that caused it
def _world(open_):
    w = M.World.__new__(M.World)
    w.open, w.needs, w.working, w.names = open_, [], [], None
    w.by_pid = {}
    w.where = lambda inc: str(inc.get("source_id") or "")
    return w


RENAME = {"incident_id": "inc_rename", "check_id": "schema.renamed:vehicle_id->vehicleId",
          "source_id": "tpl_shipment_events_json", "pipeline_id": "delivery_performance", "status": "escalated",
          "observed_json": "{}", "expected_json": json.dumps({"column_contract": {"column": "vehicle_id"}})}
FAILED = {"incident_id": "inc_run", "check_id": "run_health.airflow_run_failed", "source_id": "",
          "pipeline_id": "delivery_performance", "status": "escalated",
          "observed_json": json.dumps({"text": "The load of delivery_performance failed while reading the sources: "
                                               "SourceError: tpl_shipment_events_json: 3pl/shipment_events_2026-08-14T11.json "
                                               "has no column 'vehicle_id' (columns: a, vehicleId) Nothing was loaded."})}


def test_a_failed_load_names_the_open_finding_with_its_source_and_column():
    w = _world([RENAME, FAILED])
    assert w.related_finding(FAILED)["incident_id"] == "inc_rename"
    said, at = w.related_sentence(FAILED)
    assert at == "/evidence/inc_rename" and "A column was renamed" in said and "vehicle_id → vehicleId" in said
    assert said.count(".") <= 2                                              # one sentence


def test_no_link_when_the_source_or_the_column_differs_or_the_finding_is_closed():
    other_src = {**RENAME, "source_id": "erp_orders"}
    other_col = {**RENAME, "check_id": "schema.renamed:driver_id->driverId",
                 "expected_json": json.dumps({"column_contract": {"column": "driver_id"}})}
    for open_ in ([other_src, FAILED], [other_col, FAILED], [FAILED]):
        assert _world(open_).related_finding(FAILED) is None
    no_text = {**FAILED, "observed_json": "{}"}
    assert _world([RENAME, no_text]).related_finding(no_text) is None
    assert _world([RENAME, FAILED]).related_finding(RENAME) is None          # only a failed load is linked


def test_a_missing_column_finding_is_matched_by_its_column():
    missing = {**RENAME, "incident_id": "inc_missing", "check_id": "schema.missing_column:vehicle_id", "expected_json": "{}"}
    assert _world([missing, FAILED]).related_finding(FAILED)["incident_id"] == "inc_missing"


# ------------------------------------------------------------------ 4.3 the triage's own words go to the fold
def test_the_triage_reason_is_said_in_plain_words():
    for why in ("no counterfactual read exists for: schema.renamed:a->b",
                "the destination differs from what the pipeline builds without the deviation: the damage reaches the table",
                "something new the triage says"):
        said = P.triage_words({"why": why})
        assert "counterfactual" not in said and "deviation" not in said and said.endswith(".")
    assert "exactly the same" in P.triage_words({"outcome": "no_change", "why": "the unpatched pipeline passes"})


# ------------------------------------------------------------------ 4.4 one rule for a column's name
class _Names:
    sources = {"rides": {}}

    def column(self, kind, ident, col):
        return {"fare_eur": "Fare", "ride_ref": "Ride number"}.get(col, "")

    def column_anywhere(self, col, sources=()):
        return ""


def test_a_column_is_named_once_with_its_real_name_beside_it():
    inc = {"source_id": "rides"}
    assert P.column_label(inc, "fare_eur", _Names()) == "“Fare” (fare_eur)"
    assert P.column_label(inc, "ride_ref->rideRef", _Names()) == "“Ride number” (ride_ref → rideRef)"
    assert P.column_label(inc, "plain_col", _Names()) == "plain_col"            # no friendly name: the real one, once
    assert P.column_label(inc, "a->b", None) == "a → b"
    seen = P.seen({"check_id": "schema.renamed:ride_ref->rideRef", "source_id": "rides", "observed_json": "{}"}, _Names())
    assert seen.count("Ride number") == 1 and "ride_ref → rideRef" in seen


# ------------------------------------------------------------------ 4.5 one plural helper
def test_counts_are_said_with_the_right_word():
    now = dt.datetime(2026, 12, 21, 12, 0)
    for secs, want in ((95, "2 minutes ago"), (91 + 0, "2 minutes ago"), (7200, "2 hours ago"), (5400, "2 hours ago"), (200000, "2 days ago")):
        assert WD.ago(now - dt.timedelta(seconds=secs), now) == want, secs
    assert K.ago(now - dt.timedelta(seconds=100), now) == "1 minute ago"                  # kit floors
    assert F.summary_line([{"acknowledged": False}]) == "1 thing was handled automatically and nobody has looked at it yet."
    assert P.seen({"check_id": "nulls.spike:x", "source_id": "s", "observed_json": json.dumps({"failing_rows": 1})}
                  ).endswith(" 1 row is affected.")


def test_no_page_builds_minutes_or_rows_by_hand():
    """The F2 faults ("Next check in 1 minutes", "1 minutes ago", "(1 rows)") came from counts written
    as "{n} minutes"; the pages and words now use words.count."""
    bad = re.compile(r"\{[^{}]*\} (minutes|hours|rows)\b(?!=)")                    # not an HTML attribute (rows="3")
    for f in ("home.py", "kit.py", "words.py", "activity.py", "review.py", "datapage.py"):
        text = (ROOT / "pipeline_agent/dashboard/ui" / f).read_text()
        assert not bad.search(text), (f, bad.search(text).group(0))


# ------------------------------------------------------------------ 4.6 the workspace button
def test_the_workspace_button_has_two_single_lines_and_its_whole_text_in_a_title(system):
    home = get(system, "/")[1]
    btn = re.search(r'<button class="ws"[^>]*>', home).group(0)
    assert 'title="' in btn and "table" in btn
    css = (ROOT / "pipeline_agent/dashboard/static/datautonomic.css").read_text()
    assert ".ws .nm,.ws .sub{white-space:nowrap;overflow:hidden;text-overflow:ellipsis}" in css


# ------------------------------------------------------------------ 4.7 the headline with only low-priority items
def test_the_headline_stays_green_and_says_a_low_priority_item_waits(system, monkeypatch):
    from pipeline_agent.dashboard.ui import dashboardspage as DP
    w = M.World(Paths.from_workspace(system.ws))
    w.tables = [w.table("trips")]
    w.needs, w.working = [], []
    monkeypatch.setattr(DP, "waiting", lambda root: [{"id": "d1"}])
    st = w.status_line()
    assert st["healthy"] and st["tone"] == "ok" and "nothing needs you" not in st["text"].lower()
    assert "1 low-priority item waits for you when you have time" in st["text"]
    monkeypatch.setattr(DP, "waiting", lambda root: [])
    assert w.status_line()["text"] == "The one table is up to date and nothing needs you."


# ------------------------------------------------------------------ 4.2 the reason of a failed load is not lost
def test_a_failed_load_keeps_its_recorded_reason_when_the_record_cannot_be_read_once(system, monkeypatch):
    """Each poll replaces a run-health finding's evidence; the reason used to be read again every
    time, and a read that failed (the error was swallowed) wrote the evidence without it, so the
    page said "stopped before it could record why". A failed read is now logged, and the reason
    recorded for the same run is kept."""
    from pipeline_agent.runtime import metadata as RM
    s = system
    pid = "trips"
    reason = ("The load of trips failed while reading the sources: SourceError: rides: rides_20270426.csv has no "
              "column 'fare_eur' (columns: fare) Nothing was loaded: the table is as its last good load left it.")
    found = {"source_id": f"airflow.{pid}", "check_id": "run_health.airflow_run_failed", "family": "run_health",
             "severity": "critical", "expected": {"latest_run_state": "success"},
             "observed": {"run_id": "r1", "state": "failed", "text": reason}, "files": [f"dag:{pid}"],
             "fingerprint": "run:r1"}
    s.svc.life.apply_run_health(pid, [found], sources=(f"airflow.{pid}",))
    assert s.svc.life.recorded_text(pid, f"airflow.{pid}", found["check_id"], "run:r1") == reason
    assert s.svc.life.recorded_text(pid, f"airflow.{pid}", found["check_id"], "run:r2") == ""   # another run: not its reason

    def broken(*a, **k):
        raise OSError("database is locked")
    monkeypatch.setattr(RM, "latest_run", broken)
    said = []
    assert RM.failure_words(s.ws.warehouse, pid, "r1", log=said.append) == ""
    assert said and "could not be read" in said[0] and "database is locked" in said[0]
    service = (ROOT / "pipeline_agent/service.py").read_text()
    assert "words = words or self.life.recorded_text(" in service             # the poller keeps it
