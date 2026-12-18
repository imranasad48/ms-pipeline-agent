"""The Health area on the bike-share fixture and on an empty workspace: the four pages, their
filters and links, the replay label, and the read-only query box with its log."""
from __future__ import annotations

import datetime as dt
import re
import sqlite3
import sys
import urllib.error
import urllib.parse
import urllib.request

import pytest

from pipeline_agent import clock as CK
from pipeline_agent import workspace as W
from pipeline_agent.dashboard import health_data as HD
from pipeline_agent.dashboard import query as Q
from pipeline_agent.dashboard.data import Paths
from pipeline_agent.dashboard.pages import build_site, route
from tests.bikeshare.world import TEST_DAY
from tests.lifecycle.test_bikeshare_lifecycle import Sys

PAGES = ("ingestion", "storage", "quality", "querying")
ROW_LISTS = ("files", "runs", "incidents", "checks", "quarantine")
# words of datasets this package has been run on: none may be part of a page's own wording
FOREIGN = ("supply", "shipment", "sensor", "vendor", "warehouse_zone", "erp_", "crm_", "iot_", "bike", "trips", "rides",
           "dock", "telemetry")


@pytest.fixture
def system(tmp_path):
    for m in ("trips", "trips.pipeline"):
        sys.modules.pop(m, None)
    HD.clear_cache()
    s = Sys(tmp_path)
    s.detect()
    s.af.trigger("trips", "first")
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
    return Paths.from_workspace(ws)


def _page(paths, path, **q):
    code, html = route(paths, path, {k: [v] for k, v in q.items()})
    assert code == 200, (path, q, code)
    return html


def _nav_ok(html: str, sub: str) -> bool:
    return ('<nav class="nav"' in html and re.search(r'aria-current=page>(<svg.*?</svg>)?Health(</a>|<span)', html)
            and re.search(rf'<nav class="subnav".*<a href="/health/{sub}[^"]*" aria-current=page>', html, re.S)) is not None


@pytest.mark.parametrize("sub", PAGES)
def test_each_page_renders_on_the_fixture_with_navigation_statement_and_numbers(system, sub):
    html = _page(Paths.from_workspace(system.ws), f"/health/{sub}")
    assert _nav_ok(html, sub) and 'class="statement' in html and len(re.findall(r'class="tile[ "]', html)) >= 6
    assert '<script src="http' not in html and "http://" not in html and "https://" not in html      # works offline
    for secret in ("api.json", "incidents.db?", "token"):
        assert secret not in html


@pytest.mark.parametrize("sub", PAGES)
def test_each_page_renders_on_an_empty_workspace_with_honest_empty_states(empty, sub):
    html = _page(empty, f"/health/{sub}")
    assert _nav_ok(html, sub) and 'class="statement' in html
    text = re.sub(r"<style>.*?</style>", "", html, flags=re.S).lower()
    assert not [w for w in FOREIGN if w in text]                 # nothing on a page is specific to one dataset
    expected = {"ingestion": "No source is declared by a contract yet", "storage": "There is no warehouse yet",
                "quality": "Nothing has been checked yet", "querying": "There is no warehouse to query yet"}[sub]
    assert expected in html and "<polyline" not in html          # no chart is drawn from nothing
    for sub2 in ROW_LISTS:
        assert route(empty, f"/health/{sub2}")[0] == 200


def test_ingestion_shows_arrivals_schedule_volume_runs_and_what_is_missing_or_held(system):
    s = system
    paths = Paths.from_workspace(s.ws)
    html = _page(paths, "/health/ingestion")
    assert "Arrival grid" in html and "every day" in html and "incremental" in html
    # the fixture's clock stands two days after its last files: the day in between is missing
    assert re.search(r"3 of \d+ sources have a late, missing or incomplete file", html)
    assert "Pipeline runs" in html and ">succeeded<" in html
    d = HD.ingestion(paths, HD.scope_of(paths, {}))
    rides = next(x for x in d["sources"] if x["source_id"] == "rides")
    assert rides["rows"] and rides["bytes"] and rides["counts"][HD.MISSING] == 1
    assert rides["latest"]["state"] == HD.ARRIVING              # today's file is not due yet
    # on the last day of the history everything due has arrived, on time
    CK.set_time(s.ws.root, dt.datetime.combine(TEST_DAY, dt.time(12)))
    s.detect()
    HD.clear_cache()
    html = _page(paths, "/health/ingestion")
    assert re.search(r"All \d+ sources delivered every file that is due", html) and "No load is held" in html
    # a file goes missing and the clock passes its due time: missing in the grid, the load held
    s.rides().unlink()
    CK.advance(s.ws.root, CK.parse_duration("1d"))
    s.detect()
    HD.clear_cache()
    html = _page(paths, "/health/ingestion")
    assert re.search(r"1 of \d+ sources have a late, missing or incomplete file", html) and "c-critical" in html
    assert "Loads held now" in html and "freshness.missing_file" in html and ">H<" in html
    files = _page(paths, "/health/files", state="missing")
    assert "1 file(s) missing" in files and s.rides().name in files
    s.af.trigger("trips", "held")
    HD.clear_cache()
    assert ">held<" in _page(paths, "/health/runs", status="held")


def test_filters_narrow_and_unknown_values_give_an_empty_state(system):
    paths = Paths.from_workspace(system.ws)
    scope_all = HD.scope_of(paths, {})
    everything = HD.ingestion(paths, scope_all)["sources"]
    one = HD.ingestion(paths, HD.scope_of(paths, {"source": ["rides"]}))["sources"]
    assert len(everything) > 1 and [x["source_id"] for x in one] == ["rides"]
    html = _page(paths, "/health/ingestion", source="rides")
    assert "source: rides &times;" in html and "Volume per period: rides" in html and "Rows per file" in html
    assert "No source matches this filter" in _page(paths, "/health/ingestion", pipeline="no_such_pipeline")
    assert "No destination table matches" in _page(paths, "/health/storage", pipeline="no_such_pipeline")
    wide = HD.ingestion(paths, HD.scope_of(paths, {"range": ["all"]}))["totals"]["files"]
    narrow = HD.ingestion(paths, HD.scope_of(paths, {"range": ["7"]}))["totals"]["files"]
    assert 0 < narrow < wide
    assert HD.scope_of(paths, {"range": ["bogus"]}).range == HD.DEFAULT_RANGE


def test_every_link_on_the_pages_resolves(system):
    s = system
    paths = Paths.from_workspace(s.ws)
    seen = set()
    for sub in PAGES:
        for href in re.findall(r'href="(/[^"#]*)', _page(paths, f"/health/{sub}")):
            seen.add(href.replace("&amp;", "&"))
    assert any(h.startswith("/health/files") for h in seen) and any(h.startswith("/health/runs") for h in seen)
    for href in sorted(seen):
        if href.startswith(("/new", "/jobs", "/setup", "/switch", "/workspaces", "/view", "/static", "/assistant")):
            continue          # the generation pages need the job manager; the frame's own addresses are the server's
        u = urllib.parse.urlparse(href)
        from pipeline_agent.dashboard.ui import serve as UI
        q = urllib.parse.parse_qs(u.query)
        got = UI.get(paths, u.path, q, True)                        # the pages of dashboard/ui first, as the server
        if got is not None and got[2] == "redirect":
            u = urllib.parse.urlparse(got[1])
            got = UI.get(paths, u.path, urllib.parse.parse_qs(u.query), True)
        assert (got[0] if got is not None else route(paths, u.path, q)[0]) == 200, href


def test_replay_mode_is_labelled_and_data_axes_use_the_workspace_clock(system):
    s = system
    paths = Paths.from_workspace(s.ws)
    frozen = CK.load(s.ws.root).now()
    html = _page(paths, "/health/ingestion")
    assert '<span class="tag warn">replay</span>' in html and frozen.strftime("%Y-%m-%d %H:%M") in html
    assert "source periods, workspace clock" in html and "wall clock" in html
    assert "not shown under a replayed clock" in _page(paths, "/health/quality")
    scope = HD.scope_of(paths, {})
    assert scope.replay and scope.clock_now == frozen and scope.data_from() == frozen.date() - dt.timedelta(days=29)
    CK.go_live(s.ws.root)
    HD.clear_cache()
    html = _page(paths, "/health/ingestion")
    assert "The workspace clock is the wall clock" in html and ">replay<" not in html


def test_storage_shows_tables_schema_growth_quarantine_and_starts_recording_table_states(system):
    import yaml
    s = system
    paths = Paths.from_workspace(s.ws)
    html = _page(paths, "/health/storage")
    assert "<code>trips</code>" in html and "full_refresh" in html and "free on the volume" in html
    assert "first recording" in html and "_pa_table_states" in html and "No row is in quarantine" in html
    con = sqlite3.connect(s.ws.warehouse)
    n, size = con.execute("SELECT COUNT(*), MIN(warehouse_bytes) FROM _pa_table_states").fetchone()
    con.close()
    assert n == 1 and size > 0
    raw = yaml.safe_load((s.ws.contracts / "trips.yaml").read_text())
    raw["quarantine"] = [{"id": "impossible_minutes", "source": "rides", "rule": "out_of_range", "column": "minutes",
                          "min": 0, "max_fraction": 0.2}]
    (s.ws.contracts / "trips.yaml").write_text(yaml.safe_dump(raw, sort_keys=False))
    rows = s.world.ride_rows(TEST_DAY)
    rows[0]["minutes"] = -7
    s.world.write_rides(TEST_DAY, rows)
    s.af.trigger("trips", "contained")
    HD.clear_cache()
    html = _page(paths, "/health/storage")
    assert "impossible_minutes" in html and "/health/quarantine?pipeline=trips&amp;rule=impossible_minutes" in html
    behind = _page(paths, "/health/quarantine", pipeline="trips", rule="impossible_minutes")
    assert "1 row(s) set aside" in behind and rows[0]["ride_ref"] in behind
    st = HD.storage(paths, HD.scope_of(paths, {}))
    assert len(st["growth"]["trips"]) == 2 and len(st["states"]) == 2


def test_quality_shows_checks_incidents_healing_and_coverage(system):
    s = system
    paths = Paths.from_workspace(s.ws)
    rows = s.world.ride_rows(TEST_DAY)
    for r in rows[:3]:
        r["minutes"] = -7
    s.world.write_rides(TEST_DAY, rows)
    s.detect()
    s.af.trigger("trips", "bad")
    HD.clear_cache()
    html = _page(paths, "/health/quality")
    assert re.search(r"\d+ incidents are open", html) and "Checks that failed" in html
    assert "minutes_not_negative" in html and "Coverage: check families per source" in html and "value_range" in html
    assert "Opened and resolved per day" in html and "time to resolve" in html
    d = HD.quality(paths, HD.scope_of(paths, {}))
    assert d["checks"]["failed"] >= 1 and d["checks"]["rate"] < 100 and len(d["active"]) >= 1
    behind = _page(paths, "/health/checks", pipeline="trips", check="minutes_not_negative", failed="1")
    assert "1 check result(s)" in behind and ">fail<" in behind
    listed = _page(paths, "/health/incidents", state="open", family=d["active"][0]["check_family"])
    assert d["active"][0]["incident_id"] in listed
    assert d["active"][0]["incident_id"] not in _page(paths, "/health/incidents", family="no_such_family")


# ------------------------------------------------------------------ the query box
def _post(port, sql, output="page", origin=None):
    req = urllib.request.Request(f"http://127.0.0.1:{port}/health/query", method="POST",
                                 data=urllib.parse.urlencode({"sql": sql, "output": output}).encode(),
                                 headers={"Origin": origin} if origin else {})
    try:
        with urllib.request.urlopen(req) as r:
            return r.status, r.headers.get("Content-Type", ""), r.read().decode()
    except urllib.error.HTTPError as ex:
        return ex.code, ex.headers.get("Content-Type", ""), ex.read().decode()


def _log(ws) -> list:
    con = sqlite3.connect(ws.state / "query_log.db")
    con.row_factory = sqlite3.Row
    try:
        return [dict(r) for r in con.execute("SELECT * FROM queries ORDER BY id")]
    finally:
        con.close()


def test_the_query_box_only_reads_the_warehouse_and_every_attempt_is_logged(system, monkeypatch, tmp_path):
    s = system
    port = s.svc.srv.server_address[1]
    before = sqlite3.connect(s.ws.warehouse).execute("SELECT COUNT(*) FROM trips").fetchone()[0]
    other = tmp_path / "other.db"
    code, _, html = _post(port, "SELECT COUNT(*) AS n FROM trips")
    assert code == 200 and f"<td>{before}</td>" in html and "read <code>trips</code>" in html
    refused = {
        "a write": "DELETE FROM trips",
        "an update": "UPDATE trips SET minutes = 0",
        "a second statement": "SELECT 1; DROP TABLE trips",
        "an attached database": f"ATTACH DATABASE '{other}' AS other",
        "the state database": f"ATTACH DATABASE '{s.ws.incidents_db}' AS st",
        "a pragma that changes state": "PRAGMA journal_mode = WAL",
        "a pragma that writes": "PRAGMA user_version = 7",
        "a new table": "CREATE TABLE x (a)",
        "a temporary table": "CREATE TEMP TABLE x AS SELECT * FROM trips",
    }
    for what, sql in refused.items():
        code, _, html = _post(port, sql)
        assert code == 400 and "<b>refused</b>" in html, what
    code, _, html = _post(port, "WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM c WHERE x < 1500) SELECT x FROM c")
    assert code == 200 and "Only the first 1,000 rows are shown" in html and (
        re.search(r'<table class="result">(.*?)</table>', html, re.S).group(1).count("<tr>") == 1001)
    monkeypatch.setattr(Q, "TIME_LIMIT_S", 0.3)
    code, _, html = _post(port, "WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM c) SELECT COUNT(*) FROM c")
    assert code == 400 and "<b>time limit</b>" in html and "Stopped after the time limit" in html
    code, ctype, body = _post(port, "SELECT 1 AS a, 'x,y' AS b", output="csv")
    assert code == 200 and ctype.startswith("text/csv") and body.splitlines() == ["a,b", '1,"x,y"']
    assert _post(port, "SELECT 1", origin="http://evil.example")[0] == 403           # the same check as every form
    # nothing was changed, nothing else was opened
    con = sqlite3.connect(s.ws.warehouse)
    assert con.execute("SELECT COUNT(*) FROM trips").fetchone()[0] == before
    assert con.execute("PRAGMA user_version").fetchone()[0] == 0 and con.execute("PRAGMA journal_mode").fetchone()[0] != "wal"
    assert not con.execute("SELECT name FROM sqlite_master WHERE name='x'").fetchall()
    con.close()
    assert not other.exists()
    # the log: every attempt, with who, duration, rows, tables and how it ended
    log = _log(s.ws)
    assert len(log) == 1 + len(refused) + 3                                          # the cross-origin POST never ran
    assert [r["status"] for r in log[1:1 + len(refused)]] == ["refused"] * len(refused)
    assert log[0]["status"] == "ok" and log[0]["rows"] == 1 and log[0]["tables_json"] == '["trips"]'
    assert all(r["actor"] == s.ws.user for r in log) and all(r["duration_ms"] >= 0 for r in log)
    assert (log[-3]["status"], log[-3]["cut_off"], log[-3]["rows"]) == ("row limit", 1, 1000)
    assert (log[-2]["status"], log[-2]["cut_off"]) == ("time limit", 1) and log[-1]["output"] == "csv"
    HD.clear_cache()
    page = _page(Paths.from_workspace(s.ws), "/health/querying")
    assert "Query log, newest first" in page and "Slowest queries" in page and "Most-read tables" in page
    assert f"{len(log)} queries were run from this page" in page and f"{len(refused)} refused, 2 cut off" in page
    assert "DELETE FROM trips" in page


def test_query_guard_without_a_server(tmp_path):
    db = tmp_path / "w.db"
    con = sqlite3.connect(db)
    con.execute("CREATE TABLE t (a, b)")
    con.executemany("INSERT INTO t VALUES (?, ?)", [(i, "x" * 600) for i in range(50)])
    con.commit()
    con.close()
    assert Q.run(tmp_path / "none.db", "SELECT 1").status == Q.FAILED
    assert Q.run(db, "").status == Q.REFUSED and Q.run(db, "selec").status == Q.FAILED
    assert Q.run(db, "SELECT load_extension('x')").status == Q.REFUSED
    assert Q.run(db, "BEGIN").status == Q.REFUSED and Q.run(db, "VACUUM").status == Q.REFUSED
    r = Q.run(db, "SELECT * FROM t", row_limit=10)
    assert r.status == Q.CUT_ROWS and r.cut_off and len(r.rows) == 10 and r.tables == ["t"] and r.ok
    assert len(Q.cell_text(r.rows[0][1])) == Q.CELL_CHARS + 1
    slow = Q.run(db, "WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM c) SELECT COUNT(*) FROM c",
                 time_limit_s=0.2)
    assert slow.status == Q.CUT_TIME and 150 <= slow.duration_ms < 2000
    Q.record(tmp_path / "log.db", "SELECT * FROM t", r, actor="someone")
    Q.record(tmp_path / "log.db", "x", slow, actor="someone")
    log = Q.load_log(tmp_path / "log.db")
    assert log["totals"]["queries"] == 2 and log["totals"]["cut_off"] == 2 and log["tables"][0] == ("t", 1)
    assert log["slowest"][0]["status"] == Q.CUT_TIME and Q.load_log(tmp_path / "absent.db")["totals"]["queries"] == 0


def test_examples_are_written_from_the_workspace_tables_and_run(system):
    paths = Paths.from_workspace(system.ws)
    ex = HD.example_queries(HD.browser(paths))
    assert len(ex) >= 3 and any('"trips"' in sql for _, sql in ex)
    for _, sql in ex:
        assert Q.run(paths.warehouse, sql).status == Q.OK, sql
    html = _page(paths, "/health/querying", table="trips")
    assert "First 20 rows" in html and "Table trips" in html
    assert "No table “nope”" in _page(paths, "/health/querying", table="nope")
    assert "SELECT 1 AS prefilled" in _page(paths, "/health/querying", sql="SELECT 1 AS prefilled")   # shown, not run


def test_the_static_build_has_the_four_pages_without_the_query_box(system, tmp_path):
    paths = Paths.from_workspace(system.ws)
    paths.site = tmp_path / "site"
    names = {p.name for p in build_site(paths)}
    assert {"health.html", "health-storage.html", "health-quality.html", "health-querying.html"} <= names
    html = (paths.site / "health-querying.html").read_text()
    assert "<textarea" not in html and "needs the live server" in html
    for name in ("health.html", "health-storage.html", "health-quality.html", "health-querying.html"):
        for href in re.findall(r'href="([^"#]+)', (paths.site / name).read_text()):
            assert (paths.site / href).is_file(), (name, href)
