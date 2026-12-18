"""The reporting endpoint of the workspace service (brief X3, stage 2, part 4): one chart's rows as
JSON by dashboard and chart id, an optional time range, no SQL, only drafts and live dashboards, and
its queries counted as the dashboards', never as a person's."""
from __future__ import annotations

import json
import urllib.parse

from pipeline_agent.dashboard import query as Q
from pipeline_agent.dashboard.data import Paths
from pipeline_agent.dashboard.ui import model as M
from pipeline_agent.dashboards import catalog as DC
from pipeline_agent.dashboards import definition as D
from pipeline_agent.runtime.storage import workspace as SW
from tests.dashboard.test_ui import get, system  # noqa: F401  (the bike-share workspace with its service)

DID = "trips-abc123"


def _save(s, status="draft"):
    return D.save(s.ws.root, {
        "id": DID, "title": "Trips", "sentence": "How the trips go.", "status": status,
        "charts": [{"id": "c1", "title": "Trips a day", "sentence": "Trips started each day.", "table": "trips",
                    "measure": {"kind": "count"}, "group": {"by": "time", "column": "started_at", "grain": "day"},
                    "kind": "line"},
                   {"id": "c2", "title": "Fares", "sentence": "All fares together.", "table": "trips",
                    "measure": {"kind": "sum", "column": "fare_eur"}, "kind": "number"}]})


def _json(s, path):
    code, body = get(s, path)
    return code, json.loads(body)


def test_the_catalog_is_the_ready_tables_with_their_friendly_names_and_kinds(system):
    w = M.world(Paths.from_workspace(system.ws))
    c = DC.build(w, SW.live(system.ws))
    assert list(c["tables"]) == ["trips"]                         # the tables not loaded yet are not offered
    cols = c["tables"]["trips"]["columns"]
    assert cols["started_at"]["kind"] == "time" and cols["fare_eur"]["kind"] == "number"
    assert cols["bike_ref"]["kind"] == "text" and cols["started_at"]["name"] == w.column_name("table", "trips", "started_at")
    assert "loaded_at" not in cols


def test_a_chart_s_rows_are_served_as_json_and_logged_as_the_dashboards(system):
    s = system
    _save(s)
    code, out = _json(s, f"/reporting/dashboards/{DID}/charts/c1")
    assert code == 200 and out["columns"] == ["group", "value"] and out["kind"] == "line"
    assert sum(r["value"] for r in out["data"]) == 2107
    code, one = _json(s, f"/reporting/dashboards/{DID}/charts/c2")
    assert code == 200 and len(one["rows"]) == 1 and not one["cached"]
    code, again = _json(s, f"/reporting/dashboards/{DID}/charts/c2")
    assert again["cached"] and again["rows"] == one["rows"]
    days = [r["group"] for r in out["data"]]
    code, part = _json(s, f"/reporting/dashboards/{DID}/charts/c1?from={days[0]}&to={days[0]}")
    assert code == 200 and [r["group"] for r in part["data"]] == [days[0]]
    log = Q.load_log(Paths.from_workspace(s.ws).query_log_db)
    assert log["rows"] == [] and log["totals"]["dashboards"] == 3         # not one counted as a person's


def test_the_endpoint_takes_no_sql_and_serves_only_drafts_and_live_dashboards(system):
    s = system
    _save(s)
    sql = urllib.parse.quote("SELECT * FROM trips")
    code, out = _json(s, f"/reporting/dashboards/{DID}/charts/c2?sql={sql}&q={sql}")
    assert code == 200 and out["columns"] == ["value"]                   # anything but from/to is ignored
    assert _json(s, "/reporting/query?sql=" + sql)[0] == 404
    assert _json(s, f"/reporting/dashboards/{DID}/charts/nope")[0] == 404
    assert _json(s, "/reporting/dashboards/..%2F..%2Fsecret/charts/c1")[0] == 404
    assert _json(s, f"/reporting/dashboards/{DID}/charts/c1?from=yesterday&to=today")[0] == 400
    D.remove(s.ws.root, DID)
    assert _json(s, f"/reporting/dashboards/{DID}/charts/c1")[0] == 404
    _save(s, status="removed")
    assert _json(s, f"/reporting/dashboards/{DID}/charts/c1")[0] == 404
    _save(s, status="live")
    assert _json(s, f"/reporting/dashboards/{DID}/charts/c1")[0] == 200
