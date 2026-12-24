"""Generate a pipeline from the browser: catalog, validation, staged jobs, install, load, history.

Everything uses tests/dashboard/fake_generator.py in temp dirs. The real generation agent is
never run (no LLM, no network, no subscription usage)."""
from __future__ import annotations

import csv
import http.client
import json
import os
import re
import sqlite3
import subprocess
import sys
import threading
import time
import urllib.parse
from pathlib import Path
from types import SimpleNamespace

import pytest
import yaml

from tests.helpers import inert_settings
from pipeline_agent.dashboard.catalog import build_catalog
from pipeline_agent.dashboard.data import Paths
from pipeline_agent.dashboard.jobs import GenConfig, JobManager, Refused, now_iso, validate_request
from pipeline_agent.generation import job as G
from pipeline_agent.dashboard.pages import route, static_routes
from pipeline_agent.dashboard.server import make_server
from tests.dashboard.fake_airflow import FakeAirflow
from pipeline_agent.healing.settings import Settings

FAKE = Path(__file__).with_name("fake_generator.py")
PROMPT = "Load the daily customer snapshots into one table, one row per customer."


def gen(mode: str) -> list:
    return [sys.executable, str(FAKE), "--mode", mode]


def _csv(path: Path, header: list, rows: list) -> None:
    with open(path, "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(header)
        w.writerows(rows)


@pytest.fixture
def gw(tmp_path):
    repo = tmp_path / "repo"
    (repo / "contracts").mkdir(parents=True)
    (repo / "pipelines" / "orders").mkdir(parents=True)
    (repo / "pipelines" / "orders" / "pipeline.py").write_text("X = 1\n")
    (repo / "pipelines" / "orders_dag.py").write_text("# orders dag\n")
    (repo / "contracts" / "orders.yaml").write_text(yaml.safe_dump({
        "pipeline_id": "orders", "version": 1, "destination": {"table": "orders"},
        "sources": [{"id": "so", "path_pattern": "${DATA_ROOT}/crm/sales_orders_*.csv"}],
        "validation_checks": [{"id": "c1"}]}))
    data = tmp_path / "data"
    (data / "crm").mkdir(parents=True)
    for i, d in enumerate(("2026-08-14", "2026-08-15", "2026-08-16")):
        _csv(data / "crm" / f"customers_{d}.csv", ["id", "name"], [[f"c{i}{j}", f"n{j}"] for j in range(4)])
        _csv(data / "crm" / f"sales_orders_{d}.csv", ["order_id"], [[i]])
    (data / "erp").mkdir()
    con = sqlite3.connect(data / "erp" / "erp.db")
    con.execute("CREATE TABLE products (a, b, c, d, e)")
    con.execute("CREATE TABLE suppliers (a, b, c)")
    con.commit()
    con.close()
    (data / "3pl").mkdir()
    (data / "3pl" / "fleet.json").write_text("[]")
    wh = tmp_path / "wh.db"
    con = sqlite3.connect(wh)
    con.execute("CREATE TABLE orders (x)")
    con.execute("CREATE TABLE customers (keep)")
    con.execute("INSERT INTO customers VALUES ('original')")
    con.commit()
    con.close()
    cfg = GenConfig(repo_root=repo, data_root=data, warehouse=wh, jobs_dir=tmp_path / "jobs",
                    history=tmp_path / "history.jsonl", generator=gen("ok"), time_limit_s=60, kill_grace_s=1,
                    airflow_warehouse=wh, airflow_poll_s=0.02,
                    restricted_files=("error_manifest.*",))
    af = FakeAirflow(repo, data, wh)
    paths = Paths(manifests=repo / "contracts", warehouse=wh, incidents=tmp_path / "none.db",
                  proposals=tmp_path / "index.json", eval_summary=tmp_path / "none.md", site=tmp_path / "site",
                  history=cfg.history)
    return SimpleNamespace(repo=repo, data=data, wh=wh, cfg=cfg, paths=paths, tmp=tmp_path, af=af)


def form(pid="customers_daily", sources=("crm/customers_*.csv",), prompt=PROMPT) -> dict:
    return {"source": list(sources), "pipeline_id": [pid], "prompt": [prompt]}


def tree(root: Path) -> dict:
    """The whole workspace folder's pipelines/ + contracts/ content (bytes), ignoring bytecode caches."""
    out = {}
    for top in ("pipelines", "contracts"):
        for p in sorted((root / top).rglob("*")):
            rel = p.relative_to(root).as_posix()
            if "__pycache__" in rel:
                continue
            out[rel] = p.read_bytes() if p.is_file() else "dir"
    return out


def until(cond, timeout=20.0):
    end = time.time() + timeout
    while time.time() < end:
        if cond():
            return True
        time.sleep(0.05)
    raise AssertionError("condition not reached")


def tables(db: Path) -> set:
    con = sqlite3.connect(db)
    try:
        return {r[0] for r in con.execute("SELECT name FROM sqlite_master WHERE type='table'")}
    finally:
        con.close()


# ------------------------------------------------------------------ catalog
def test_catalog_groups_files_tables_and_coverage(gw):
    cat = build_catalog(gw.data, gw.repo / "contracts", gw.cfg.restricted_files)
    by = {s["key"]: s for s in cat}
    assert set(by) == {"crm/customers_*.csv", "crm/sales_orders_*.csv", "erp/erp.db#products",
                       "erp/erp.db#suppliers", "3pl/fleet.json"}
    c = by["crm/customers_*.csv"]
    assert c["count"] == 3 and c["date_range"] == ("2026-08-14", "2026-08-16") and c["covered_by"] == []
    assert by["crm/sales_orders_*.csv"]["covered_by"] == ["orders"]
    assert by["erp/erp.db#products"]["columns"] == 5 and by["erp/erp.db#suppliers"]["columns"] == 3
    assert [bool(s["covered_by"]) for s in cat] == sorted(bool(s["covered_by"]) for s in cat)  # uncovered first
    assert c["suggest"] == "customers" and by["erp/erp.db#products"]["suggest"] == "erp_products"
    assert "error_manifest" not in json.dumps(cat)


def test_catalog_week_files_and_never_error_manifest(tmp_path):
    (tmp_path / "manual").mkdir()
    for w in ("2026-W33", "2026-W35"):
        (tmp_path / "manual" / f"stock_count_{w}.xlsx").write_text("x")
    (tmp_path / "error_manifest.json").write_text("{}")
    (tmp_path / "manual" / "error_manifest.csv").write_text("x")
    cat = build_catalog(tmp_path, tmp_path / "nomanifests", ("error_manifest.*",))
    assert [(s["key"], s["count"], s["date_range"]) for s in cat] == \
        [("manual/stock_count_*.xlsx", 2, ("2026-W33", "2026-W35"))]


# ------------------------------------------------------------------ validation
@pytest.mark.parametrize("f,needle", [
    (form(sources=["crm/nope_*.csv"]), "Unknown source"),
    (form(sources=["../../etc/passwd"]), "Unknown source"),
    (form(sources=["crm/../../../etc/passwd"]), "Unknown source"),
    (form(sources=["/etc/passwd"]), "Unknown source"),
    (form(sources=[]), "at least one source"),
    (form(pid="Bad-Id"), "lowercase"),
    (form(pid="1abc"), "lowercase"),
    (form(pid="../x"), "lowercase"),
    (form(pid="orders"), "already exists"),
    (form(pid="json"), "shadow"),
    (form(prompt="   "), "Describe"),
    (form(prompt="x" * 4001), "limit"),
])
def test_validation_refuses(gw, f, needle):
    _, errors = validate_request(gw.cfg, f)
    assert any(needle in e for e in errors), errors
    m = JobManager(gw.cfg, gw.af)
    before = tree(gw.repo)
    with pytest.raises(Refused):
        m.submit(f)
    assert tree(gw.repo) == before and m.list() == []


def test_existing_dag_without_manifest_also_blocks_id(gw):
    (gw.repo / "pipelines" / "legacy_dag.py").write_text("#\n")
    _, errors = validate_request(gw.cfg, form(pid="legacy"))
    assert any("already exists" in e for e in errors)


def test_brief_keeps_prompt_and_names_id_and_sources(gw):
    from pipeline_agent.generation.instructions import task_text
    req, errors = validate_request(gw.cfg, form(sources=["crm/customers_*.csv", "erp/erp.db#products"]))
    assert not errors
    b = task_text(req["prompt"], req["pipeline_id"], req["sources"])
    assert PROMPT in b and "Pipeline id: customers_daily" in b
    assert "- crm/customers_*.csv" in b and "- erp/erp.db#products" in b
    st = G.prepare(gw.tmp / "jx", req, gw.repo, gw.data, gw.cfg.restricted_files)
    prof = (st / "context" / "profile.md").read_text()                # the facts the agent decides from
    assert "## crm/customers_*.csv" in prof and "${DATA_ROOT}/crm/customers_{YYYY}-{MM}-{DD}.csv" in prof
    assert "## erp/erp.db#products" in prof
    assert sorted(p.name for p in (st / "context" / "contracts").iterdir()) == ["orders.yaml"]


# ------------------------------------------------------------------ happy path
def test_happy_path_generates_loads_records_and_shows(gw, monkeypatch):
    monkeypatch.setenv("PIPELINE_AGENT_USER", "alice")
    m = JobManager(gw.cfg, gw.af)
    jid = m.submit(form())
    job = m.wait(jid, 60)
    assert job["status"] == "succeeded", job["error"]
    assert job["rows_loaded"] == 12 and job["destination_table"] == "customers_daily_t" and job["exit_code"] == 0
    assert "customers_daily_t" in tables(gw.wh) and "_pa_runs" in tables(gw.wh)
    for f in ("pipelines/customers_daily/pipeline.py", "pipelines/customers_daily_dag.py", "contracts/customers_daily.yaml"):
        assert (gw.repo / f).exists()
    assert (gw.repo / "pipelines" / "customers_daily_dag.py").read_text() == G.dag_file_text("customers_daily")
    assert [(c["check_id"], c["passed"]) for c in job["checks"]] == [("has_rows", True), ("id_unique", True)]
    log = m.read_log(jid, 0, whole_lines=False)[0]
    assert "FINAL STATUS: SUCCESS" in log and "succeeded: 12 rows in 'customers_daily_t'" in log
    assert log.index("PASSED") < log.index("installed into the workspace") < log.index("airflow:")
    run_id = f"dashboard__{jid}"
    assert job["airflow_run_id"] == run_id and job["airflow_state"] == "success" and job["dag_enabled"] is True
    assert [c[0] for c in gw.af.calls if c[0] in ("unpause", "trigger", "pause")] == ["unpause", "trigger"]
    assert ("trigger", "customers_daily", run_id) in gw.af.calls and gw.af.paused == {"customers_daily": False}
    assert "error_manifest" not in log and "line withheld" in log
    hist = [json.loads(x) for x in gw.cfg.history.read_text().splitlines()]
    assert len(hist) == 1
    h = hist[0]
    assert (h["pipeline_id"], h["actor"], h["channel"], h["outcome"], h["rows_loaded"]) == \
        ("customers_daily", "alice", "dashboard", "succeeded", 12)
    assert (h["airflow_run_id"], h["airflow_state"]) == (run_id, "success")
    assert h["sources"] == ["crm/customers_*.csv"] and h["prompt"] == PROMPT and h["started_at"] and h["finished_at"]
    code, html = route(gw.paths, "/pipeline/customers_daily", {}, live=True)
    assert code == 200 and "Created by <b>alice</b> via dashboard" in html and PROMPT in html
    assert "pipelines/customers_daily_dag.py" in html and f"/jobs/{jid}" in html
    assert "12" in html                                                    # row count on the page
    code, html = route(gw.paths, "/pipeline/orders", {}, live=True)
    assert "Provenance: not recorded" in html
    gov = route(gw.paths, "/governance", {}, live=True)[1]
    assert "Pipeline provenance" in gov and "alice via dashboard" in gov and "not recorded" in gov


# ------------------------------------------------------------------ failures roll back
@pytest.mark.parametrize("mode,needle", [
    ("report_fail", "FINAL STATUS: FAILED could not infer a key"),
    ("crash", "exited with code 3"),
    ("no_status", "without reporting"),
    ("bad_check", "check few_rows failed"),
    ("extra_file", "unexpected file pipelines/helper.py"),
    ("table_clash", "already exists in the warehouse"),
    ("airflow_fails", "The Airflow run failed at task 'transform'"),
])
def test_failure_restores_dags_and_manifests(gw, mode, needle):
    if mode == "airflow_fails":                    # passes validation, is installed, then fails in Airflow
        gw.af.outcome = "failed"
    else:
        gw.cfg.generator = gen(mode)
    before = tree(gw.repo)
    tables_before = tables(gw.wh)
    m = JobManager(gw.cfg, gw.af)
    jid = m.submit(form())
    job = m.wait(jid, 60)
    assert job["status"] == "failed" and needle in job["error"], job["error"]
    assert tree(gw.repo) == before                                    # exactly as before
    assert (gw.cfg.jobs_dir / jid / "staging" / "pipelines" / "customers_daily" / "pipeline.py").exists()
    assert job["installed"] is False
    log = m.read_log(jid, 0, whole_lines=False)[0]
    if mode == "airflow_fails":
        assert "installed files removed from the workspace" in log and gw.af.paused["customers_daily"] is True
    else:
        assert "installed into the workspace" not in log and "the workspace is unchanged" in log
    if mode == "bad_check":                                           # every check reported on its own
        assert [(c["check_id"], c["passed"]) for c in job["checks"]] == [
            ("has_rows", True), ("id_unique", True), ("few_rows", False)]
    assert tables(gw.wh) - {"_pa_runs", "_pa_run_sources", "_pa_run_files", "_pa_check_results"} == tables_before
    con = sqlite3.connect(gw.wh)
    assert con.execute("SELECT keep FROM customers").fetchall() == [("original",)]
    con.close()
    assert json.loads(gw.cfg.history.read_text().splitlines()[-1])["outcome"] == "failed"
    assert m.active() is None


def test_cancel_stops_process_group_and_restores(gw):
    gw.cfg.generator = gen("sleep")
    before = tree(gw.repo)
    m = JobManager(gw.cfg, gw.af)
    jid = m.submit(form())
    until(lambda: "working 3" in m.read_log(jid)[0])
    pid = m.get(jid)["pid"]
    assert m.get(jid)["status"] == "generating"
    m.cancel(jid)
    job = m.wait(jid, 30)
    assert job["status"] == "cancelled" and "Cancelled" in job["error"]
    assert tree(gw.repo) == before
    assert (gw.cfg.jobs_dir / jid / "staging" / "contracts" / "customers_daily.yaml").exists()
    until(lambda: subprocess.run(["ps", "-p", str(pid)], capture_output=True).returncode != 0, 10)


def test_time_limit_fails_and_restores(gw):
    gw.cfg.generator = gen("sleep")
    gw.cfg.time_limit_s = 1.0
    before = tree(gw.repo)
    m = JobManager(gw.cfg, gw.af)
    job = m.wait(m.submit(form()), 30)
    assert job["status"] == "failed" and "Time limit" in job["error"]
    assert tree(gw.repo) == before


def test_second_job_refused_while_one_runs(gw):
    gw.cfg.generator = gen("sleep")
    m = JobManager(gw.cfg, gw.af)
    jid = m.submit(form())
    with pytest.raises(Refused) as ex:
        m.submit(form(pid="other_one"))
    assert "already running" in ex.value.args[0][0]
    m.cancel(jid)
    assert m.wait(jid, 30)["status"] == "cancelled"
    gw.cfg.generator = gen("ok")
    assert m.wait(m.submit(form(pid="other_one")), 60)["status"] == "succeeded"   # free again


def test_restart_mid_job_marks_interrupted_and_restores(gw):
    gw.cfg.generator = gen("sleep")
    before = tree(gw.repo)
    procs = []

    class Crashes(JobManager):        # starts the generator, then "the server dies"
        def _run(self, job_id):
            job = self.get(job_id)
            jd = self.job_dir(job_id)
            req = {k: job[k] for k in ("kind", "pipeline_id", "sources", "prompt")}
            st = G.prepare(jd, req, Path(self.cfg.repo_root), self.cfg.data_root, self.cfg.restricted_files)
            self._update(job_id, status="generating", started_at=now_iso())
            p = subprocess.Popen(self.cfg.job_argv(jd), cwd=st, stdout=subprocess.DEVNULL, start_new_session=True)
            procs.append(p)
            self._update(job_id, pid=p.pid)

    jid = Crashes(gw.cfg, gw.af).submit(form())
    until(lambda: (gw.cfg.jobs_dir / jid / "staging" / "contracts" / "customers_daily.yaml").exists())
    assert json.loads((gw.cfg.jobs_dir / jid / "job.json").read_text())["status"] == "generating"
    m2 = JobManager(gw.cfg, gw.af)                                           # server restart
    job = m2.get(jid)
    assert job["status"] == "interrupted" and "server stopped" in job["error"]
    procs[0].wait(10)                                                 # orphan was stopped
    assert tree(gw.repo) == before
    assert (gw.cfg.jobs_dir / jid / "staging" / "pipelines" / "customers_daily" / "pipeline.py").exists()
    assert json.loads(gw.cfg.history.read_text().splitlines()[-1])["outcome"] == "interrupted"
    assert m2.active() is None


def test_prompt_with_shell_metacharacters_is_data(gw):
    nasty = ('Load customers"; touch PWNED; $(touch PWNED2) `touch PWNED3` && echo $HOME | tee x \' ; '
             "rm -rf ./dags & > /dev/null\nsecond line \\n {braces} %s")
    m = JobManager(gw.cfg, gw.af)
    jid = m.submit(form(prompt=nasty))
    job = m.wait(jid, 60)
    assert job["status"] == "succeeded", job["error"]
    log = m.read_log(jid, 0, whole_lines=False)[0]
    assert nasty in log.split("PROMPT-BEGIN\n", 1)[1]                 # arrived verbatim (request.json)
    assert json.loads((gw.cfg.jobs_dir / jid / "request.json").read_text())["prompt"] == nasty.strip()
    for p in (gw.repo, Path.cwd(), gw.tmp):
        assert not any((p / n).exists() for n in ("PWNED", "PWNED2", "PWNED3", "x"))
    assert (gw.repo / "pipelines" / "orders" / "pipeline.py").exists()


# ------------------------------------------------------------------ HTTP
@pytest.fixture
def server(gw):
    m = JobManager(gw.cfg, gw.af)
    srv = make_server(gw.paths, inert_settings(gw.tmp), 0, jobs=m)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    yield gw, m, srv.server_address[1]
    srv.shutdown()
    srv.server_close()


def _req(port, method, path, body=None, headers=None):
    c = http.client.HTTPConnection("127.0.0.1", port, timeout=10)
    c.request(method, path, body=urllib.parse.urlencode(body, doseq=True) if body is not None else None,
              headers={"Content-Type": "application/x-www-form-urlencoded", **(headers or {})})
    r = c.getresponse()
    data = r.read().decode()
    c.close()
    from pipeline_agent.dashboard.flash import cookie_of
    from tests.web import told
    where = r.getheader("Location")
    return r.status, where and told(where, cookie_of(r.headers)), data


def test_new_page_lists_catalog_and_nav_cta(server):
    gw, _, port = server
    status, _, html = _req(port, "GET", "/new")
    assert status == 200 and "crm/customers_*.csv" in html and "erp/erp.db#products" in html
    assert "no pipeline yet" in html and 'href="/pipeline/orders"' in html
    assert html.index("crm/customers_*.csv") < html.index("crm/sales_orders_*.csv")   # uncovered first
    assert "error_manifest" not in html.replace("error_manifest.*", "")              # only the rule text
    top = html.split('<header class="top">', 1)[1].split("</header>", 1)[0]
    assert 'href="/new"' not in top                                       # brief X2: only on the Pipelines page
    assert 'href="/new"' not in _req(port, "GET", "/overview")[2].split('</header>', 1)[0]   # not in the Overview's top bar either
    assert not re.search(r"\b(alert|confirm|prompt)\(", html)


def test_generate_over_http_end_to_end(server):
    gw, m, port = server
    status, loc, _ = _req(port, "POST", "/generate", form())
    assert status == 303 and loc.startswith("/jobs/g-")
    jid = loc.rsplit("/", 1)[1]
    m.wait(jid, 60)
    status, _, html = _req(port, "GET", loc)
    assert status == 200 and "succeeded" in html and 'href="/pipeline/customers_daily"' in html
    assert "was not triggered" not in html and f"dashboard__{jid}" in html and "runs it on its schedule" in html
    assert "/opt/pa/data" in html                                  # which path the Airflow run read
    poll = json.loads(_req(port, "GET", f"{loc}/poll?offset=0")[2])
    assert poll["status"] == "succeeded" and poll["terminal"] and "FINAL STATUS: SUCCESS" in poll["log"]
    assert json.loads(_req(port, "GET", f"{loc}/poll?offset={poll['offset']}")[2])["log"] == ""
    status, _, html = _req(port, "GET", "/pipeline/customers_daily")
    assert status == 200 and "Created by" in html
    assert jid in _req(port, "GET", "/system?tab=jobs")[2]            # System › Jobs (brief X1)


def test_http_refusals(server):
    gw, m, port = server
    s, _, _ = _req(port, "POST", "/generate", form(), {"Origin": "http://evil.example"})
    assert s == 403 and m.list() == []
    s, _, html = _req(port, "POST", "/generate", form(sources=["../../etc/passwd"]))
    assert s == 400 and "Unknown source" in html and PROMPT in html          # form kept
    s, _, html = _req(port, "POST", "/generate", form(pid="orders"))
    assert s == 400 and "already exists" in html
    assert _req(port, "GET", "/jobs/g-nope")[0] == 404
    assert _req(port, "GET", "/jobs/../../etc/passwd")[0] == 404
    assert _req(port, "POST", "/jobs/g-20260101-000000-abcd/cancel", {})[0] == 404
    assert m.list() == []


def test_server_responsive_and_cancel_over_http_while_job_runs(server):
    gw, m, port = server
    gw.cfg.generator = gen("sleep")
    _, loc, _ = _req(port, "POST", "/generate", form())
    jid = loc.rsplit("/", 1)[1]
    until(lambda: "working 2" in m.read_log(jid)[0])
    t = time.time()
    assert _req(port, "GET", "/")[0] == 200 and time.time() - t < 5
    s, _, html = _req(port, "POST", "/generate", form(pid="another"))
    assert s == 409 and "already running" in html
    html = _req(port, "GET", loc)[2]
    assert "Cancel job" in html and 'id="log"' in html and "fetch(" in html
    poll = json.loads(_req(port, "GET", f"{loc}/poll?offset=0")[2])
    assert poll["status"] == "generating" and not poll["terminal"] and "working" in poll["log"]
    s, loc2, _ = _req(port, "POST", f"{loc}/cancel", {})
    assert s == 303 and loc2 == loc
    assert m.wait(jid, 30)["status"] == "cancelled"
    html = _req(port, "GET", loc)[2]
    assert "Cancelled" in html and "Cancel job" not in html


def test_pipeline_page_shows_latest_run_and_two_step_replace_and_remove(server):
    gw, m, port = server
    _, loc, _ = _req(port, "POST", "/generate", form())
    assert m.wait(loc.rsplit("/", 1)[1], 60)["status"] == "succeeded"
    html = _req(port, "GET", "/pipeline/customers_daily")[2]
    assert "Latest run" in html and "rows written" in html and "<code>has_rows</code>" in html
    assert "<code>id_unique</code>" in html and 'class="tag ok">pass<' in html and "<code>crm_customers</code>" in html
    assert "Replace&hellip;" in html and "Remove&hellip;" in html and PROMPT in html   # prompt prefilled
    # step 2 missing: nothing happens
    s, where, _ = _req(port, "POST", "/pipeline/customers_daily/remove", {"confirm_id": "customers"})
    assert s == 303 and "err=1" in where and (gw.repo / "contracts" / "customers_daily.yaml").exists()
    s, where, _ = _req(port, "POST", "/pipeline/customers_daily/replace", {"prompt": PROMPT})
    assert s == 303 and "err=1" in where and len(m.list()) == 1
    # confirmed replace: a replace job, same table
    s, where, _ = _req(port, "POST", "/pipeline/customers_daily/replace", {"prompt": PROMPT, "confirm": "replace"})
    job = m.wait(where.rsplit("/", 1)[1], 60)
    assert (job["kind"], job["status"], job["destination_table"]) == ("replace", "succeeded", "customers_daily_t")
    jhtml = _req(port, "GET", where)[2]
    assert "Validation of the staged pipeline" in jhtml and "was replaced" in jhtml
    # confirmed remove
    s, where, _ = _req(port, "POST", "/pipeline/customers_daily/remove", {"confirm_id": "customers_daily"})
    job = m.wait(where.rsplit("/", 1)[1], 60)
    assert (job["kind"], job["status"]) == ("remove", "succeeded")
    assert not (gw.repo / "contracts" / "customers_daily.yaml").exists()
    assert "customers_daily_t" not in tables(gw.wh)
    assert _req(port, "GET", "/pipeline/customers_daily")[0] == 404
    assert json.loads(gw.cfg.history.read_text().splitlines()[-1])["outcome"] == "removed"


def test_static_build_has_no_generation_pages_or_links(gw):
    names = set(static_routes(gw.paths))
    assert not any(n.startswith(("new", "jobs")) for n in names)
    for name, (path, q) in static_routes(gw.paths).items():
        html = route(gw.paths, path, q, live=False)[1]
        assert 'href="/new"' not in html and 'href="/jobs' not in html and "New pipeline" not in html


def test_dates_never_wrap_in_tables(gw):
    from pipeline_agent.dashboard.layout import table
    html = table(["date", "ts", "x"], [["2026-11-09", "2026-11-09 02:30", "abc"]])
    assert html.count('class="nowrap"') == 2



# ------------------------------------------------------------------ inspection root + guards
REPO_ROOT = Path(__file__).resolve().parents[2]


def test_job_passes_its_own_data_root_to_the_agent(gw):
    m = JobManager(gw.cfg, gw.af)
    jid = m.submit(form())
    job = m.wait(jid, 60)
    assert job["status"] == "succeeded", job["error"]
    jd = (gw.cfg.jobs_dir / jid).resolve()
    assert job["command"][-2:] == ["--job-dir", str(jd)]
    ctx = json.loads((jd / "staging" / "context" / "job.json").read_text())
    assert ctx["data_root"] == str(gw.data.resolve()) and ctx["restricted"] == ["error_manifest.*"]
    default = GenConfig(repo_root=gw.repo, data_root=gw.data, warehouse=gw.wh, jobs_dir=gw.tmp / "j",
                        history=gw.tmp / "h.jsonl").job_argv(gw.tmp / "j" / "x")
    assert default[1:4] == ["-m", "pipeline_agent.generation", "agent"] and default[-2] == "--job-dir"


def test_agent_cli_reads_flag_then_env(gw, monkeypatch):
    """The agent subprocess takes one flag, --job-dir; the data root and restricted patterns come from
    the job the dashboard prepared (context/job.json), never from the environment, and its session is
    contained to the job's staging folder."""
    import claude_agent_sdk
    from pipeline_agent.generation.__main__ import main as gen_main
    with pytest.raises(SystemExit):                        # no --job-dir: refuse
        gen_main(["agent"])
    req, errors = validate_request(gw.cfg, form())
    assert not errors
    jd = gw.tmp / "jcli"
    st = G.prepare(jd, req, gw.repo, gw.data, ("error_manifest.*", "secret_*"))
    seen = {}

    async def fake_query(prompt, options):
        seen.update(prompt=prompt, options=options)
        return
        yield                                              # an async generator that yields nothing

    monkeypatch.setattr(claude_agent_sdk, "query", fake_query)
    monkeypatch.setenv("PIPELINE_GEN_DATA_ROOT", "/env/root")          # ignored: the job decides
    assert gen_main(["agent", "--job-dir", str(jd)]) == 0
    opts = seen["options"]
    assert str(gw.data.resolve()) in opts.system_prompt and "/env/root" not in opts.system_prompt
    assert "error_manifest.*, secret_*" in opts.system_prompt
    assert opts.cwd in (str(st), st) and opts.sandbox["filesystem"]["allowWrite"] == [str(st)]
    assert PROMPT in seen["prompt"] and json.loads((jd / "refusals.json").read_text()) == []


def test_agent_prompt_uses_the_workspace_data_root_everywhere():
    from pipeline_agent.generation.instructions import system_prompt
    custom = system_prompt("p1", "PROFILE-TEXT", "/abs/demo_root", "SELFTEST-CMD", ["error_manifest.*"])
    assert "data_generation" not in custom and "/opt/" not in custom and "@@" not in custom
    assert "/abs/demo_root" in custom and "SELFTEST-CMD" in custom and "PROFILE-TEXT" in custom
    assert "${DATA_ROOT}/" in custom                               # contract placeholder kept literally
    assert "contracts/p1.yaml" in custom and "pipelines/p1/pipeline.py" in custom
    assert "# Pipeline runtime" in custom and "Contract format" in custom.replace("contract format", "Contract format")
    assert "error_manifest.*" in custom                          # restricted patterns are named ...
    assert "error_manifest" not in system_prompt("p1", "", "/abs/demo_root", "x")   # ... only when configured


def test_containment_decides_every_tool_call(tmp_path):
    from pipeline_agent.generation.containment import Containment
    st, data = tmp_path / "job" / "staging", tmp_path / "data"
    (st / "context").mkdir(parents=True)
    (data / "deep").mkdir(parents=True)
    (data / "deep" / "error_manifest.json").write_text("{}")
    box = Containment(staging=st, read_roots=(data,), restricted=("error_manifest.*",),
                      deny_read=(str(tmp_path / "ws" / "contracts"),))
    ok = lambda tool, **inp: box.check(tool, inp) is None                      # noqa: E731
    assert ok("Write", file_path="contracts/p.yaml") and ok("Edit", file_path=str(st / "pipelines/p/pipeline.py"))
    assert not ok("Write", file_path=str(tmp_path / "ws" / "contracts" / "p.yaml"))
    assert not ok("Write", file_path="../../ws/contracts/p.yaml")                # relative escape
    assert not ok("Write", file_path="context/profile.md")                       # read-only part
    assert not ok("Write", file_path=str(data / "x.csv"))
    assert ok("Read", file_path=str(data / "a.csv")) and ok("Read", file_path="context/profile.md")
    assert not ok("Read", file_path=str(data / "deep" / "error_manifest.json"))
    assert not ok("Read", file_path=str(tmp_path / "ws" / "contracts" / "other.yaml"))
    assert not ok("Glob", pattern="**/*", path=str(data)) and ok("Glob", pattern="**/*.py")
    assert not ok("Grep", pattern="x", path=str(data))
    assert not ok("Bash", command="cat data/deep/error_manifest.json")
    assert not ok("Bash", command="ls", dangerouslyDisableSandbox=True)
    assert not ok("Bash", command="docker compose ps") and ok("Bash", command="python -m x selftest")
    assert not ok("WebFetch", url="https://example.com") and not ok("Task", prompt="x")
    sb = box.sandbox()
    assert sb["enabled"] and sb["allowUnsandboxedCommands"] is False and sb["filesystem"]["allowWrite"] == [str(st.resolve())]
    assert str((data / "deep" / "error_manifest.json").resolve()) in sb["filesystem"]["denyRead"]
    assert str(tmp_path / "ws" / "contracts") in sb["filesystem"]["denyRead"]
    opts = box.options("SYS", max_turns=3)
    assert opts.cwd == str(st.resolve()) and opts.permission_mode == "dontAsk" and opts.setting_sources == []
    assert sorted(opts.tools) == ["Bash", "Edit", "Glob", "Grep", "Read", "Write"]
    m = opts.hooks["PreToolUse"][0]
    assert m.on_failure == "block" and m.matcher is None
    import asyncio
    out = asyncio.run(m.hooks[0]({"tool_name": "Write", "tool_input": {"file_path": "/etc/x"}}, None, None))
    assert out["hookSpecificOutput"]["permissionDecision"] == "deny" and box.log


def test_answer_key_in_data_root_refuses_generation(gw):
    (gw.data / "erp" / "deep").mkdir()
    (gw.data / "erp" / "deep" / "error_manifest.json").write_text('{"secret": true}')
    _, errors = validate_request(gw.cfg, form())
    assert any("answer key" in e for e in errors)
    m = JobManager(gw.cfg, gw.af)
    before = tree(gw.repo)
    with pytest.raises(Refused) as ex:
        m.submit(form())
    assert "answer key" in ex.value.args[0][0] and "deep" not in ex.value.args[0][0]
    assert m.list() == [] and tree(gw.repo) == before
    cat = build_catalog(gw.data, gw.repo / "contracts", gw.cfg.restricted_files)
    assert "error_manifest" not in json.dumps(cat)                # still never listed


def test_answer_key_appearing_after_submit_stops_before_agent_starts(gw):
    import pipeline_agent.dashboard.jobs as J
    m = JobManager(gw.cfg, gw.af)
    orig = J.validate_request

    def checked(*a, **k):                    # the file shows up between validation and launch
        out = orig(*a, **k)
        (gw.data / "error_manifest.csv").write_text("x")
        return out

    J.validate_request = checked
    try:
        job = m.wait(m.submit(form()), 30)
    finally:
        J.validate_request = orig
    assert job["status"] == "failed" and "answer key" in job["error"] and job["exit_code"] is None
    assert "fake generator starting" not in m.read_log(job["job_id"], 0, whole_lines=False)[0]


def test_default_time_limit_is_40_minutes(monkeypatch):
    monkeypatch.delenv("PIPELINE_GEN_TIME_LIMIT_MIN", raising=False)
    kw = dict(repo_root=Path("w"), data_root=Path("d"), warehouse=Path("wh"), jobs_dir=Path("j"), history=Path("h"))
    assert GenConfig(**kw).time_limit_s == 40 * 60
    monkeypatch.setenv("PIPELINE_GEN_TIME_LIMIT_MIN", "5")
    assert GenConfig(**kw).time_limit_s == 5 * 60


def test_cli_apply_refused_while_generating(tmp_path):
    from pipeline_agent.dashboard.jobs import active_job_on_disk, refuse_if_generating
    d = tmp_path / "jobs" / "g-20261128-010101-abcd"
    d.mkdir(parents=True)
    job = {"job_id": d.name, "pipeline_id": "p", "status": "generating", "pid": os.getpid()}
    (d / "job.json").write_text(json.dumps(job))
    with pytest.raises(SystemExit) as ex:
        refuse_if_generating(tmp_path / "jobs")
    assert "approve after it finishes" in str(ex.value)
    job.update(pid=2 ** 22 + 12345)                                 # recorded process is gone
    (d / "job.json").write_text(json.dumps(job))
    assert active_job_on_disk(tmp_path / "jobs") is None
    job.update(status="succeeded", pid=os.getpid())
    (d / "job.json").write_text(json.dumps(job))
    refuse_if_generating(tmp_path / "jobs")                          # no exception


# ------------------------------------------------------------------ the test area (a workspace)
def test_in_a_workspace_the_first_run_loads_the_test_area_before_live_and_leaves_it_clean(gw, tmp_path):
    from pipeline_agent import workspace as W
    from pipeline_agent.runtime.storage import workspace as SW
    ws = W.init(tmp_path / "ws", gw.data, name="shop", timezone="UTC", git=False,
                restricted_files=["error_manifest.*"], extra={"detection": {"settle_seconds": 0}})
    cfg = GenConfig(repo_root=ws.root, data_root=gw.data, warehouse=ws.warehouse, jobs_dir=tmp_path / "wjobs",
                    history=tmp_path / "whistory.jsonl", generator=gen("ok"), time_limit_s=60, kill_grace_s=1,
                    airflow_warehouse=ws.warehouse, airflow_poll_s=0.02, restricted_files=("error_manifest.*",))
    af = FakeAirflow(ws.root, gw.data, ws.warehouse)
    seen = {}
    real = af._execute

    def execute(dag_id, run_id=None):
        if str(run_id).startswith("test~"):
            # Airflow was just told to run the DAG, so it also starts the run its schedule says is
            # due, at the same moment as the try: that run must not load live
            try:
                real(dag_id, "scheduled__2026-01-01T00:00:00+00:00")
            except Exception as ex:                       # noqa: BLE001  (a held run is skipped, not failed)
                seen["scheduled_error"] = repr(ex)
        real(dag_id, run_id)
        if str(run_id).startswith("test~"):              # after the try, before the live load
            seen["live_tables"] = tables(ws.local_warehouse) if ws.local_warehouse.exists() else set()
            seen["scopes"] = SW.scopes(ws)
            seen["trial"] = (ws.state / "internal" / "trials.json").read_text()
    af._execute = execute
    m = JobManager(cfg, af)
    jid = m.submit(form())
    job = m.wait(jid, 60)
    assert job["status"] == "succeeded", (job["error"], af.logs)
    runs = [c[2] for c in af.calls if c[0] == "trigger"]
    assert len(runs) == 2 and runs[0].startswith("test~job_") and runs[1] == f"dashboard__{jid}"
    assert "customers_daily_t" not in seen["live_tables"]            # the try wrote nothing to live
    from pipeline_agent.runtime import metadata as M
    assert M.run_status(ws.warehouse, "customers_daily", "scheduled__2026-01-01T00:00:00+00:00") == "held"
    assert jid in seen["trial"]                                      # while the try ran, the pipeline was on trial
    assert json.loads((ws.state / "internal" / "trials.json").read_text()) == {}     # and is not any more
    assert any(s.endswith("__first") for s in seen["scopes"])
    assert job["test_area"]["test_rows"] == 12 and job["test_area"]["live_rows"] is None
    assert "customers_daily_t" in tables(ws.local_warehouse) and job["rows_loaded"] == 12
    assert SW.scopes(ws) == []                                       # and nothing stays in the test area
    log = m.read_log(jid, 0, whole_lines=False)[0]
    assert log.index("in the test area (live is not touched)") < log.index("now loads the live area")
