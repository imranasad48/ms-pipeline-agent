"""Brief X4, stage 1: Change on a draft (the same draft, its next version), the checks shown once, one
formatting rule, friendly headings, Grafana's layout by rule, and dates in the workspace's time zone."""
from __future__ import annotations

import datetime as dt
import json
import re

from pipeline_agent.assistant import actions as AA
from pipeline_agent.dashboard.data import Paths
from pipeline_agent.dashboard.ui import model as M
from pipeline_agent.dashboards import agent as AG
from pipeline_agent.dashboards import checks as CK
from pipeline_agent.dashboards import definition as D
from pipeline_agent.dashboards import fmt as F
from pipeline_agent.dashboards import grafana as GF
from pipeline_agent.dashboards import serve as DS
from tests.dashboard.test_ui import get, post, system, visible  # noqa: F401
from tests.dashboards.test_x3_stage3 import BAD, DAY, DOCK, FARE, LIST, _draft, _wait, agent  # noqa: F401

CAT = {"tables": {"trips": {"name": "Trips", "columns": {
    "started_at": {"name": "Started at", "kind": "time"}, "dock_from": {"name": "Dock from", "kind": "text"},
    "fare_eur": {"name": "Fare (EUR)", "kind": "number"}, "minutes": {"name": "Minutes", "kind": "number"}}}}}


# ------------------------------------------------------------------ 1.3 one formatting rule
def test_one_formatting_rule_for_shares_whole_numbers_and_other_numbers():
    assert F.number(9.663791, "share") == "9.66%" and F.number(9.7, "share") == "9.7%" and F.number(0, "share") == "0%"
    assert F.number(3758, "count") == "3,758" and F.number(3758.0, "sum") == "3,758"
    assert F.number(1882.784999, "sum") == "1,882.78" and F.number(38.8, "avg") == "38.8"
    assert F.number(1234567.891) == "1,234,567.89" and F.number(None) == "" and F.number("North") == "North"
    for v in (0.1 + 0.2, 2 / 3, 12345.678901, 1e-7):
        out = F.number(v, "avg")
        assert not re.search(r"\.\d{3,}", out) and "e-" not in out                 # never a raw float
    assert F.grafana_field("share") == {"unit": "percent", "decimals": 2}
    assert F.grafana_field("count") == {"unit": "locale", "decimals": 0}
    assert F.grafana_field("avg") == {"unit": "locale", "decimals": 2}


def test_the_checks_own_words_use_the_rule_and_the_plural_helper():
    ok, said = CK.reconcile({"measure": {"kind": "share"}}, [9.663791, 10], [10, 10], None)
    assert ok and said == "a single figure: 9.66%"
    ok, said = CK.reconcile({"measure": {"kind": "count"}}, [3758, 1], [3758, 3758], [1, 3758, 3758, 3758, 0, 0])
    assert ok and said == "the one group adds up to 3,758; the total is 3,758"


# ------------------------------------------------------------------ 1.4 headings
def test_grouped_tables_and_axes_are_headed_with_the_grouping_s_and_the_measure_s_names():
    assert F.headings(DAY, CAT) == ("Day", "Count")
    assert F.headings(dict(DAY, group={"by": "time", "column": "started_at", "grain": "week"}), CAT)[0] == "Week"
    assert F.headings(DOCK, CAT) == ("Dock from", "Count")
    assert F.headings(LIST, CAT) == ("Dock from", "Average minutes")
    out = GF.render({"id": "t-1", "title": "T", "sentence": "S.", "charts": [dict(LIST, checks={"rows": 4})]},
                    CAT, "http://x", dt.date(2026, 11, 11), "UTC")
    cols = out["panels"][0]["targets"][0]["columns"]
    assert [c["text"] for c in cols] == ["Dock from", "Average minutes"] and "Group" not in json.dumps(out)


# ------------------------------------------------------------------ 1.5 layout by rule
def _num(i):
    return dict(FARE, id=f"n{i}", title=f"Number {i}", checks={})


def test_grafana_layout_numbers_in_even_rows_of_up_to_four_charts_two_to_a_row_tables_full_width():
    assert GF.number_rows(1) == [1] and GF.number_rows(4) == [4] and GF.number_rows(5) == [3, 2]
    assert GF.number_rows(6) == [3, 3] and GF.number_rows(7) == [4, 3] and GF.number_rows(9) == [3, 3, 3]
    for n in range(1, 11):
        charts = [_num(i) for i in range(n)] + [dict(DAY, checks={}), dict(DOCK, checks={"rows": 5}),
                                                 dict(DAY, id="c9", title="Again", checks={}),
                                                 dict(LIST, checks={"rows": 8})]
        out = GF.render({"id": "t-1", "title": "T", "sentence": "S.", "charts": charts}, CAT, "http://x",
                        dt.date(2026, 11, 11), "Asia/Karachi")
        rows: dict = {}
        for p in out["panels"]:
            rows.setdefault(p["gridPos"]["y"], []).append(p)
        for y, ps in rows.items():
            assert sum(p["gridPos"]["w"] for p in ps) == 24, (n, y)                # no half-empty row
            assert len({p["gridPos"]["w"] for p in ps}) == 1                         # equal panels
            kinds = {p["type"] for p in ps}
            if kinds == {"stat"}:
                assert len(ps) <= 4
            elif "table" in kinds:
                assert len(ps) == 1 and ps[0]["gridPos"]["w"] == 24
            else:
                assert len(ps) <= 2
    lone = GF.render({"id": "t", "title": "T", "sentence": "S.", "charts": [dict(DAY, checks={})] * 3}, CAT, "x",
                     dt.date(2026, 11, 11))
    assert [p["gridPos"]["w"] for p in lone["panels"]] == [12, 12, 24]              # the one left alone: full width
    t = [p for p in out["panels"] if p["type"] == "table"][0]
    by = {o["matcher"]["options"]: {x["id"]: x["value"] for x in o["properties"]} for o in t["fieldConfig"]["overrides"]}
    assert by["Average minutes"]["custom.align"] == "right" and by["Dock from"]["custom.minWidth"] >= 200
    assert [c["selector"] for c in t["targets"][0]["columns"]] == ["group", "value"]          # the name first
    # ... and kept first on the page: Infinity's backend parser does not keep the declared order (X4, stage 7)
    assert t["transformations"] == [{"id": "organize", "options": {"indexByName": {"Dock from": 0, "Average minutes": 1},
                                                                   "excludeByName": {}, "renameByName": {}}}]
    many = GF.render({"id": "t", "title": "T", "sentence": "S.", "charts": [dict(DOCK, checks={"rows": 40})]}, CAT, "x",
                     dt.date(2026, 11, 11))
    few = GF.render({"id": "t", "title": "T", "sentence": "S.", "charts": [dict(DOCK, checks={"rows": 5})]}, CAT, "x",
                    dt.date(2026, 11, 11))
    assert many["panels"][0]["options"]["showValue"] == "never" and few["panels"][0]["options"]["showValue"] == "always"
    assert few["panels"][0]["options"]["text"]["valueSize"] >= 12


# ------------------------------------------------------------------ 1.6 dates in the workspace's time zone
def test_a_week_s_label_in_grafana_s_data_equals_the_draft_s_in_the_workspace_s_time_zone():
    from zoneinfo import ZoneInfo
    week = dict(DAY, group={"by": "time", "column": "started_at", "grain": "week"},
                checks={"span": ["2026-08-10", "2026-11-09"]})
    for tz in ("Asia/Karachi", "UTC", "America/Los_Angeles", "Pacific/Auckland"):
        out = GF.render({"id": "t", "title": "T", "sentence": "S.", "charts": [week]}, CAT, "x", dt.date(2026, 11, 11), tz)
        assert out["timezone"] == tz
        start = dt.datetime.fromisoformat(out["time"]["from"].replace("Z", "+00:00")).astimezone(ZoneInfo(tz))
        assert (start.date().isoformat(), start.hour, start.minute) == ("2026-08-10", 0, 0)   # not 05:00
        # the reporting endpoint's data, as Grafana reads its time column ("at"), falls on the draft's day
        [col] = [c for c in out["panels"][0]["targets"][0]["columns"] if c["type"] == "timestamp"]
        stamp = F.week_stamp("2026-08-10", tz)
        ms = dt.datetime.fromisoformat(stamp.replace("Z", "+00:00")).timestamp() * 1000
        assert col["selector"] == "at" and F.stamp_day(ms, tz) == "2026-08-10"


def test_the_endpoint_gives_grafana_the_time_group_at_midnight_in_the_workspace_s_zone(system):
    from pipeline_agent.dashboards import catalog as DC
    from pipeline_agent.runtime.storage import workspace as SW
    s = system
    week = dict(DAY, group={"by": "time", "column": "started_at", "grain": "week"})
    live = SW.live(s.ws)
    w = M.world(Paths.from_workspace(s.ws))
    cat = DC.build(w, live)
    doc = CK.try_dashboard({"title": "T", "sentence": "S.", "charts": [week]}, cat, live)
    D.save(s.ws.root, {**doc, "id": "weeks-abc123", "status": "draft"})
    out = DS.chart_rows(s.ws.root, live, cat, "weeks-abc123", "c2", tz="Asia/Karachi")
    first = doc["charts"][0]["checks"]["first_rows"][0][0]                           # the draft's week
    assert out["data"][0]["group"] == first and out["data"][0]["at"] == f"{first}T00:00:00.000+05:00"
    ms = dt.datetime.fromisoformat(out["data"][0]["at"]).timestamp() * 1000
    assert F.stamp_day(ms, "Asia/Karachi") == first


# ------------------------------------------------------------------ 1.1 Change on a draft, 1.2 checks once
def test_change_revises_the_same_draft_shows_its_version_and_reason_and_records_the_request(system, agent):
    s = system
    agent(s, [{"title": "Trips", "sentence": "How the trips go.", "charts": [FARE, DAY]}])
    AG.start_draft(s.ws.root, "How are the trips going?", "Ada")
    _wait(s)
    d = _draft(s)
    code, page = get(s, f"/dashboards/{d['id']}")
    acts = re.search(r'id="decide".*?<div class="acts"[^>]*>(.*?)</div></div>', page, re.S).group(1)
    assert [x for x in re.findall(r">(Accept|Change|Discard)<", acts)] == ["Accept", "Change", "Discard"]
    code, box = get(s, f"/dashboards/{d['id']}?change=1")
    assert "What should be different?" in box and f'action="/dashboards/{d["id"]}/change"' in box and ">Send<" in box
    agent(s, [{"title": "Trips", "sentence": "How the trips go, by dock.", "charts": [FARE, DAY, DOCK, BAD]}])
    code, to, msg, err, _ = post(s, f"/dashboards/{d['id']}/change", q="Add the busiest docks, please")
    assert not err and to == f"/dashboards/{d['id']}"
    _wait(s)
    [v2] = [x for x in D.all_(s.ws.root) if x["status"] == "draft"]
    assert v2["id"] == d["id"] and v2["version"] == 2 and v2["request"] == "How are the trips going?"
    assert [c["title"] for c in v2["charts"]] == ["Fares", "Trips a day", "Busiest docks"]
    assert [x["chart"]["title"] for x in v2["dropped"]] == ["Bikes"]
    assert all(len(c["checks"]["results"]) == len(CK.CHECKS) for c in v2["charts"])        # every chart checked again
    asked = (AG.work_dir(s.ws.root) / "standin_asked.jsonl").read_text().splitlines()
    first = next(x for x in asked if "Add the busiest docks" in x)
    assert "DRAFT" in first and "Trips a day" in first                     # the agent is given the draft to change
    code, page = get(s, f"/dashboards/{d['id']}")
    t = visible(page)
    assert "Version 2 · changed because: “Add the busiest docks, please”" in t
    rec = [r for r in D.read_record(s.ws.root) if r["kind"] == "change_asked"]
    assert rec and rec[0]["request"] == "Add the busiest docks, please" and rec[0]["by"] == s.svc.settings.actor
    # the checks are shown once, with how many charts passed each; a left-out chart says which, in plain words
    card = re.search(r'id="checks".*?</section>', page, re.S).group(0)
    assert card.count("data-check=") == len(CK.CHECKS) and "of 4 charts passed" in visible(card)
    assert "Left out: the column it measures is empty" in visible(card) or "Left out: it asks for" in visible(card)
    assert page.count("Passed 5 of 5") == 3
    assert "Group" not in visible(re.search(r'id="charts".*', page, re.S).group(0)).split("For engineers")[0]


def test_a_draft_being_revised_shows_the_previous_version_and_cannot_be_accepted(system, agent):
    s = system
    agent(s, [{"title": "Trips", "sentence": "How the trips go.", "charts": [FARE]}])
    AG.start_draft(s.ws.root, "How are the trips going?", "Ada")
    _wait(s)
    d = _draft(s)
    AG.drafting_file(s.ws.root).write_text(json.dumps({"request": "per week", "who": "Ada", "revises": d["id"],
                                                       "started_at": "2026-11-11T10:00:00"}))
    code, page = get(s, f"/dashboards/{d['id']}")
    assert "Being revised" in page and "data-revising" in page and "Fares" in page
    code, to, msg, err, _ = post(s, f"/dashboards/{d['id']}/accept")
    assert err and "being changed" in msg and D.load(s.ws.root, d["id"])["status"] == "draft"
    AG.drafting_file(s.ws.root).unlink()


def test_the_assistant_s_change_action_opens_the_same_change_box_for_a_draft(system, agent):
    s = system
    agent(s, [{"title": "Trips", "sentence": "How the trips go.", "charts": [FARE]}])
    AG.start_draft(s.ws.root, "How are the trips going?", "Ada")
    _wait(s)
    d = _draft(s)
    w = M.world(Paths.from_workspace(s.ws))
    card = AA.check(w, "make_dashboard", {"request": "show it per week", "dashboard_id": d["id"]})
    assert card["link"].startswith(f"/dashboards/{d['id']}?change=1") and "show+it+per+week" in card["link"]
    code, page = get(s, card["link"].split("#")[0])
    assert "What should be different?" in page and "show it per week" in page


# ------------------------------------------------------------------ stage 2: Dashboards in the engineer view
def test_the_engineer_menu_has_dashboards_between_health_and_rules():
    from pipeline_agent.dashboard.ui import kit as K
    assert [lb for _, lb, _ in K.ENGINEER] == ["Overview", "Pipelines", "Incidents", "Proposals", "Health", "Dashboards",
                                               "Rules", "System"]


def test_the_engineer_dashboards_page_is_the_same_list_dark_with_the_detail_open_and_a_service_tab(system, agent):
    from tests.dashboard.test_ui import ENG
    s = system
    agent(s, [{"title": "Trips", "sentence": "How the trips go.", "charts": [FARE, DAY]}])
    AG.start_draft(s.ws.root, "How are the trips going?", "Ada")
    _wait(s)
    d = _draft(s)
    get(s, f"/reporting/dashboards/{d['id']}/charts/c1")
    code, lst = get(s, "/dashboards", ENG)
    assert code == 200 and 'data-mode="dark"' in lst and f'href="/dashboards/{d["id"]}"' in lst and "Ask for a dashboard" in lst
    assert 'aria-current=page>' in lst and re.search(r'class="on" aria-current=page>.*?Dashboards', lst)
    code, one = get(s, f"/dashboards/{d['id']}", ENG)
    assert 'data-mode="dark"' in one and one.count('<details class="eng-q" open>') == 2
    for word in ("SELECT", "Rows returned", "Bytes from the dry run", "Cache", "rows kept since",
                 f"/reporting/dashboards/{d['id']}/charts/c1", "Grafana uid", 'id="dash-eng"', "agent run",
                 "How are the trips going?", "data-readonly"):
        assert word in one or word in visible(one), word
    assert sum(one.count(f"<span>{said}</span>") for _, said in CK.CHECKS) >= 2 * len(CK.CHECKS)
    for act in (">Accept<", ">Change<", ">Discard<"):
        assert act in one
    code, svc = get(s, "/dashboards?tab=service", ENG)
    assert code == 200 and GF.IMAGE_DIGEST in svc and GF.DATASOURCE_UID in svc and "localhost:3000" in svc
    code, old = get(s, "/system?tab=dashboards", ENG)                    # the old address redirects there
    assert code == 200 and GF.IMAGE_DIGEST in old and 'href="/system?tab=dashboards"' not in old
    code, sysp = get(s, "/system", ENG)
    assert "tab=dashboards" not in sysp
