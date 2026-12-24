"""Brief X7, part 4: everyday pages show no raw internal text, a business alert's line says one thing, one
place, the date and the measure, and one table has one name on every page."""
from __future__ import annotations

import datetime as dt
import re
import sqlite3
import sys
from pathlib import Path

import pytest

from pipeline_agent import business as B
from pipeline_agent import names as N
from pipeline_agent import plain as P
from pipeline_agent import switcher as SW
from pipeline_agent import workspace as W
from pipeline_agent.dashboard import health_data as HD
from pipeline_agent.dashboard.ui import model as M
from pipeline_agent.dashboard.ui import switchpage
from pipeline_agent.dashboard.ui import words as UW
from pipeline_agent.dashboards import fmt as F
from pipeline_agent.dashboards import grafana as GF
from pipeline_agent.state import Store
from tests.dashboard.test_ui import ENG, get, system, visible  # noqa: F401
from tests.dashboard.test_x2_stage2 import chrome  # noqa: F401

RAW = "SourceError: stock_count: manual/stock_count_2026-W45.xlsx has no column 'warehouse' (columns: Zone, Batch, Counted)"
TRIAGE = "no change needed (triage: the unpatched pipeline builds the same table from all the files with and without the deviation)"


# ------------------------------------------------------------------ 4.1
def test_a_failed_run_is_said_in_plain_words_and_the_error_is_for_engineers(system):  # noqa: F811
    con = sqlite3.connect(system.ws.warehouse)
    con.execute("UPDATE _pa_runs SET status='failed', error=?", (RAW,))
    con.commit()
    con.close()
    HD.clear_cache()
    page = visible(get(system, "/activity")[1])
    assert "A delivered file does not have a column the pipeline expects" in page and "SourceError" not in page and "(columns" not in page
    assert "SourceError" in get(system, "/activity", ENG)[1]
    assert "SourceError" not in P.run_failed("SourceError: something never seen") and "plain words" in P.run_failed("X")


def test_the_history_of_a_finding_that_needed_nothing_says_so(system):  # noqa: F811
    st = Store(system.ws.root / "state" / "incidents.db")
    iid = st.insert_incident(pipeline_id="trips", source_id="trips", check_id="nulls.spike:minutes", period="2027-03-09", severity="info",
                             check_family="nulls", files=["trips_2027-03-09.csv"], incident_id_="inc_eeee0001",
                             detected_at="2027-03-10T00:00:00", observed={})
    for x in ("heal job j-20261224-101010-aaaa queued", "heal job j-20261224-101010-aaaa (attempt 1 of 2)", TRIAGE):
        st.note(iid, x)
    st.transition(iid, "resolved", TRIAGE, resolution="no_change_needed")
    page = visible(get(system, f"/evidence/{iid}")[1])
    assert "Checked: nothing needed to change. The table comes out the same" in page
    assert "working on a fix" not in page and "triage" not in page and "unpatched" not in page
    assert "unpatched pipeline" in get(system, f"/evidence/{iid}", ENG)[1]


SEEN = ["raised", TRIAGE, "no change needed (the agent found nothing to change and the unpatched pipeline passes every check)",
        "checked: loading this data as delivered and with the deviation taken out gives exactly the same table",
        "checked: it could not be shown that the load is unaffected", "policy: this check is not healed automatically",
        "the heal did not produce an approvable fix (FAILED_VALIDATION) (p-abcdef12-20261224101010)",
        "waiting for a person: your treatment policy (default) says to ask first", "triage job j-1 queued (no agent: policy)",
        "waiting for a person: the default says to tell you at once and wait; the loads of this table are held until you decide",
        "policy: the load of this source period is held; nothing is healed while it is held", "load started: run anyway__2026T1",
        "new occurrence: the evidence changed and the check still fails", "heal job j-1 queued with the person's instruction",
        "load anyway: a person released the hold on trips (by Ada via dashboard)", "seen and acknowledged by Ada via dashboard",
        "treat this differently: asked by Ada via dashboard: keep both rows", "closed by Ada via cli: it is known",
        "reported by a person: the agent recommends no change (p-1); only a person closes it",
        "the condition is gone; it was waiting for a person's decision, and what was seen is no longer present"]


@pytest.mark.parametrize("raw", SEEN)
def test_every_recorded_event_reads_as_plain_words(raw):
    said = P.event(raw, lambda pid: "Rides")
    assert said != raw and said[0].isupper(), said
    for pattern in UW.INTERNAL_PATTERNS:
        import re
        assert not re.search(pattern, said), (pattern, said)
    for word in ("heal", "policy (", "via ", "staged", "deviation"):
        assert word not in said, said


def test_an_event_names_the_table_and_the_person():
    assert P.event('the load of trips is held until this incident resolves or a person chooses "load anyway"', lambda p: "Rides") == \
        "The load of Rides is held until this is settled or you choose “Load anyway”."
    assert P.event("load anyway: a person released the hold on trips (by Ada Byron via dashboard)", lambda p: "Rides") == \
        "Ada Byron chose “Load anyway” for Rides."


def test_the_page_check_fails_an_everyday_page_that_shows_internal_words(chrome):  # noqa: F811
    sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "tools"))
    from ui_checks import LAYOUT_JS, faults

    def check(text, view="plain"):
        pg = chrome.new_page(viewport={"width": 1440, "height": 900})
        pg.set_content(f'<!doctype html><body data-view="{view}"><div class="app"><main class="page"><p>{text}</p></main></div></body>')
        out = faults(pg.evaluate(LAYOUT_JS, 1440))
        pg.close()
        return [x for x in out if x.startswith("internal")]
    assert check(RAW) and check(TRIAGE) and not check(RAW, "engineer")
    assert not check("The load failed because a file has an error. Checked: nothing needed to change.")


# ------------------------------------------------------------------ 4.2
def test_a_business_alert_says_one_thing_one_place_the_date_and_the_measure():
    con = sqlite3.connect(":memory:")
    con.execute("CREATE TABLE c (site_name TEXT, site_code TEXT, zone_name TEXT, zone_code TEXT, contact_name TEXT, storage_note TEXT, "
                "drug_name TEXT, batch_no TEXT, count_day TEXT, counted REAL, booked REAL)")
    con.execute("INSERT INTO c VALUES ('North Depot','WH-06','Quarantine Zone 3','WH-06-Z3','Mary Field','Keep cold and dry','Aspirin 10 mg',"
                "'B-77','2026-11-02',90,100)")
    rule = B.check_shape({"id": "short", "name": "Short", "kind": "limit", "table": "c", "column": "counted", "direction": "below",
                          "limit": {"column": "booked"}, "per": ["site_code", "zone_code", "batch_no", "count_day"],
                          "message": "Fewer were counted than are booked."})
    [m] = B.evaluate_rule(con, rule, dt.datetime(2026, 11, 11))
    said = B.details({**m, "message": rule["message"], "table_name": "c"}, rule)
    assert said == ("Fewer were counted than are booked. Aspirin 10 mg, Batch no B-77, North Depot, 2 November 2026: "
                    "Counted 90 (booked 100).")


# ------------------------------------------------------------------ 4.3, 4.5
def test_a_load_that_is_waited_for_is_called_what_the_workspace_calls_its_table(tmp_path):
    (tmp_path / "d").mkdir()
    ws = W.init(tmp_path / "w", tmp_path / "d", name="w", git=False)
    (ws.contracts / "stock_count.yaml").write_text("pipeline_id: stock_count\ndestination: {table: count_check}\n")
    (ws.contracts / "shared").mkdir(exist_ok=True)
    N.path(ws.contracts).write_text("tables:\n  count_check: {name: Weekly count check}\n")
    [x] = SW.waiting_for(ws, [{"pipeline": "stock_count", "started": None, "usual": None}])
    assert x["name"] == "Weekly count check"
    page = switchpage._waiting([x])
    assert "no estimate yet" in page and "nothing is known" not in page


def test_names_are_offered_only_for_what_has_none():
    doc = {"tables": {"a": {"name": "New A"}, "b": {"name": "New B"}}, "sources": {"s": {"name": "S"}}}
    assert N.only_missing(doc, {"tables": {"a": {"name": "Mine"}}}) == {"tables": {"b": {"name": "New B"}}, "sources": {"s": {"name": "S"}}}


# ------------------------------------------------------------------ 4.4
def test_a_single_number_too_long_for_its_panel_is_said_short_there():
    assert F.short(15_853_420_133.25, "PKR") == "15.85 billion PKR" and F.short(999_999_999_999) == "1 trillion"
    assert F.too_long(15_853_420_133.25, "sum") and not F.too_long(3758, "count") and not F.too_long(12.5, "share")
    ch = {"id": "c1", "title": "Purchase spend", "sentence": "All we spent, in PKR.", "table": "t", "kind": "number",
          "measure": {"kind": "sum", "column": "cost"}, "checks": {"first_rows": [[15_853_420_133.25]], "rows": 1}}
    assert F.currency(ch) == "PKR"
    p = GF._panel({"id": "d"}, ch, {}, 1, {"x": 0, "y": 0, "w": 8, "h": 4})
    [col] = p["targets"][0]["columns"]
    assert (col["selector"], col["type"]) == ("short", "string") and p["options"]["reduceOptions"]["fields"] == "/.*/"
    small = GF._panel({"id": "d"}, {**ch, "checks": {"first_rows": [[3758]], "rows": 1}}, {}, 1, {"x": 0, "y": 0, "w": 8, "h": 4})
    assert small["targets"][0]["columns"][0]["selector"] == "value"


def test_no_session_is_started_when_everything_has_a_name(tmp_path, capsys, monkeypatch):
    """Seen on Hand test: `pa names propose --missing` ran an agent although nothing was missing."""
    from pipeline_agent import cli
    from pipeline_agent.setup import words as SWO
    (tmp_path / "d").mkdir()
    ws = W.init(tmp_path / "w", tmp_path / "d", name="w", git=False)
    (ws.contracts / "one.yaml").write_text("pipeline_id: one\ndestination: {table: count_check}\n")
    (ws.contracts / "shared").mkdir(exist_ok=True)
    monkeypatch.setattr(SWO, "propose", lambda *a, **k: pytest.fail("a session was started"))
    monkeypatch.chdir(ws.root)
    N.path(ws.contracts).write_text("tables: {}\n")
    assert SWO.unnamed(ws) == ["count_check"]
    N.path(ws.contracts).write_text("tables:\n  count_check: {name: Weekly count check}\n")
    assert SWO.unnamed(ws) == []
    assert cli.main(["names", "propose", "--missing", "--out", str(tmp_path / "n.yaml")]) == 0
    assert "nothing to propose" in capsys.readouterr().out


def test_a_changed_type_is_said_without_the_storage_s_words():
    """Seen on Hand test's review page: “int64” becomes “string”; system qty in ranges: removed."""
    from pipeline_agent.dashboard.ui import change as CH
    from pipeline_agent.dashboard.ui import words as WO
    got = CH.differences({"expected_schema": {"system_qty": "int64", "day": "date"}, "ranges": {"system_qty": {"min": 0}}},
                         {"expected_schema": {"system_qty": "string", "day": "date"}, "ranges": {}})
    assert got == ["“System qty” is expected as text, not as a whole number", "the usual range of “System qty” is no longer checked"]
    assert WO.scrub("so the int64 declaration read every value as empty") == "so the whole-number declaration read every value as empty"
    assert any(re.search(p, "an int64") for p in WO.INTERNAL_PATTERNS)
