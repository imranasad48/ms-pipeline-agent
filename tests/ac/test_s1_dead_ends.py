"""Brief AC, stage 1: in every state a table, a file, a finding, a fix or a build can be in, a page offers a way out."""
from __future__ import annotations

import sys
from pathlib import Path

import pytest

from pipeline_agent import state as S
from pipeline_agent.dashboard.data import Paths
from tests.dashboard.test_ui import get, system           # noqa: F401  (fixture)

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "tools"))
import dead_ends as DE                                    # noqa: E402


def _look(s):
    return DE.dead_ends(Paths.from_workspace(s.ws), lambda p: get(s, p)[1])


def test_a_page_without_an_action_is_a_dead_end_and_the_menu_is_no_way_out():
    menu = '<form method="post" action="/assistant/ask"><button>Ask</button></form><a class="btn" href="/activity">Activity</a>'
    for page, ways in [
            (menu, 0), (menu + '<form method="post" action="/incident-action"><button>Close</button></form>', 1),
            ('<form method="post" action="/incident-action"><button disabled>Close</button></form>', 0),
            ('<form method="get" action="/data"><button>Search</button></form>', 0),
            ('<a class="btn primary" href="/review/p-1">Review the fix</a>', 1)]:
        assert len(DE.look(f"<main>{page}</main>").ways()) == ways, page
    assert DE.look('<main><p data-limit>This is a limit of the product.</p></main>').limit
    two = '<main><div data-books="refused"><form method="post" action="/x"><button>a</button></form></div><div data-books="held"><p>none</p></div></main>'
    assert DE.look(two, 'data-books="refused"').ways() and not DE.look(two, 'data-books="held"').ways()


def test_a_workspace_as_it_stands_has_no_dead_end(system):                                   # noqa: F811
    seen, dead = _look(system)
    assert dead == [] and any(x["what"].startswith("table") for x in seen)      # two of its tables were never loaded


def _finding(s, check, status, needs=1, source="rides", pid="trips", family="schema", **more):
    iid = s.store.insert_incident(pipeline_id=pid, source_id=source, check_id=check, period=more.pop("period", "2027-04-20"), severity="warn",
                                  check_family=family, expected={}, observed=more.pop("observed", {}), files=[], fingerprint="f",
                                  backlog=False, reason="raised")
    if status != S.OPEN:
        s.store.transition(iid, status, more.get("reason") or "it was tried", needs_human=needs)
    else:
        s.store.update_incident(iid, needs_human=needs)
    return iid


KINDS = [
    ("schema.renamed:a->b", "rides", "schema"), ("nulls.spike:minutes", "rides", "nulls"), ("freshness.missing_file", "rides", "freshness"),
    ("run_health.airflow_run_failed", "airflow.trips", "run_health"), ("run_health.change_unconfirmed", "airflow.trips", "run_health"),
    ("run_health.table_missing", "warehouse.trips", "run_health"), ("run_health.load_stale", "warehouse.trips", "run_health"),
    ("run_health.dag_paused", "airflow.trips", "run_health"), ("warehouse.changed_outside_load", "table.ready.trips", "warehouse"),
    ("pipeline.own_clock", "pipeline.trips", "run_health"), ("checks.failed:schema", "rides", "checks"),
    ("checks.not_run:minutes", "rides", "checks"), ("person.report", "rides", "person")]


@pytest.mark.parametrize("status", ["open", "escalated", "heal_failed"])
def test_every_finding_that_waits_for_a_person_has_a_way_out(system, status):                 # noqa: F811
    ids = [_finding(system, check, status, source=source, family=family, period="-" if "." in source else "2027-04-20")
           for check, source, family in KINDS]
    seen, dead = _look(system)
    assert all(any(iid in x["name"] for x in seen) for iid in ids)
    assert [x["name"] for x in dead] == []


def test_a_page_that_loses_its_actions_is_reported(system, monkeypatch):                      # noqa: F811
    from pipeline_agent.dashboard.ui import acts, home
    iid = _finding(system, "nulls.spike:minutes", "heal_failed")
    monkeypatch.setattr(acts, "person_actions", lambda *a, **k: "")
    monkeypatch.setattr(home, "need_actions", lambda *a, **k: "")
    _, dead = _look(system)
    assert any(iid in x["name"] for x in dead)


# ------------------------------------------------------------------ builds
from tests.dashboard.test_generate import _req, gw, server      # noqa: E402,F401  (fixtures)


def _job(gw, status, kind="generate", pid="customers_daily"):    # noqa: F811
    import json
    d = Path(gw.cfg.jobs_dir) / "g-20270101-000000-aaaa"
    d.mkdir(parents=True)
    (d / "job.json").write_text(json.dumps({
        "job_id": d.name, "kind": kind, "pipeline_id": pid, "status": status, "error": "the agent stopped", "sources": ["crm/customers_*.csv"],
        "prompt": "One row per customer.", "created_at": "2027-01-01T00:00:00+00:00", "actor": "p", "covered_by": [],
        "started_at": "2027-01-01T00:00:00+00:00", "finished_at": "2027-01-01T00:01:00+00:00", "exit_code": 1, "rows_loaded": None,
        "destination_table": None, "created_table": None, "installed": False, "restored": [], "checks": [], "warnings": [], "brief": "",
        "time_limit_s": 900, "data_root": "", "warehouse": "", "command": [], "airflow_run_id": None, "channel": "dashboard"}))
    (d / "log.txt").write_text("")
    return d.name


@pytest.mark.parametrize("kind, pid", [("generate", "customers_daily"), ("replace", "orders"), ("orchestrate", "orders")])
def test_a_build_that_failed_offers_the_same_request_again(server, monkeypatch, kind, pid):   # noqa: F811
    gw, m, port = server
    jid = _job(gw, "failed", kind, pid)
    page = _req(port, "GET", f"/jobs/{jid}")[2]
    assert any(w.startswith(f"/jobs/{jid}/again") for w in DE.look(page).ways())
    asked = []
    monkeypatch.setattr(m, "submit", lambda form, kind="generate": asked.append((form["pipeline_id"], form["prompt"], kind)) or "g-new")
    monkeypatch.setattr(m, "submit_orchestrate", lambda p: asked.append(p) or "g-new")
    code, where, _ = _req(port, "POST", f"/jobs/{jid}/again", {})
    assert code == 303 and "/jobs/g-new" in str(where)
    assert asked == ([pid] if kind == "orchestrate" else [([pid], ["One row per customer."], kind)])


def test_a_build_that_succeeded_is_not_started_again(server):    # noqa: F811
    gw, m, port = server
    jid = _job(gw, "succeeded")
    from pipeline_agent.dashboard.jobs import Refused
    with pytest.raises(Refused):
        m.submit_again(jid)
