"""Brief AC, stage 1: a build that would take a column away from a table in use, or change what it holds, shows the
difference and waits for approval."""
from __future__ import annotations

import sqlite3

import pytest

from pipeline_agent.dashboard.jobs import JobManager, Refused, column_loss
from tests.dashboard.test_generate import _req, form, gw, server      # noqa: F401  (fixtures)


def columns(wh, table):
    con = sqlite3.connect(wh)
    try:
        return [r[1] for r in con.execute(f"PRAGMA table_info({table})")]
    finally:
        con.close()


@pytest.fixture
def built(gw):                                                           # noqa: F811
    m = JobManager(gw.cfg, gw.af)
    assert m.wait(m.submit(form()), 60)["status"] == "succeeded"
    con = sqlite3.connect(gw.wh)                                         # the table in use has one column more than the new one will
    with con:
        con.execute("ALTER TABLE customers_daily_t ADD COLUMN phone TEXT")
        con.execute("UPDATE customers_daily_t SET phone='0'")
    con.close()
    return gw, m


def replace(m):
    return m.wait(m.submit({"pipeline_id": ["customers_daily"], "prompt": ["the same, please"]}, kind="replace"), 60)


def test_nothing_is_installed_until_a_person_approves_the_lost_column(built):
    gw, m = built                                                        # noqa: F811
    job = replace(m)
    assert job["status"] == "succeeded" and job["awaiting_approval"] and not job["installed"]
    assert job["difference"]["removed"] == ["phone"] and "phone" in columns(gw.wh, "customers_daily_t")
    done = m.wait(m.submit_approved(job["job_id"]), 60)
    assert done["status"] == "succeeded", done["error"]
    assert "phone" not in columns(gw.wh, "customers_daily_t")
    with pytest.raises(Refused):
        m.submit_approved(job["job_id"])                                 # decided once


def test_keeping_the_table_as_it_is_ends_it(built):
    gw, m = built                                                        # noqa: F811
    job = replace(m)
    m.decline(job["job_id"])
    assert not m.get(job["job_id"])["awaiting_approval"] and "phone" in columns(gw.wh, "customers_daily_t")
    with pytest.raises(Refused):
        m.submit_approved(job["job_id"])


def test_a_replacement_that_loses_nothing_is_not_asked_about(gw):        # noqa: F811
    m = JobManager(gw.cfg, gw.af)
    assert m.wait(m.submit(form()), 60)["status"] == "succeeded"
    assert replace(m)["installed"]


@pytest.mark.parametrize("was, now, lost", [([1, 2.5], [3], False), ([1], ["1"], True), ([None], ["x"], False), (["a"], [None], False)])
def test_what_a_column_holds_is_compared_by_its_values(was, now, lost):
    from pipeline_agent.runtime.storage.workspace import compare

    class T:
        def __init__(self, vals):
            self.vals = vals

        def rows(self, name):
            return ["c"], [(v,) for v in self.vals]

        def each(self, name, fn):
            return fn(*self.rows(name))
    assert bool(column_loss(compare(T(now), T(was), "t"))) == lost


def test_the_page_of_the_job_shows_the_difference_and_both_decisions(server):       # noqa: F811
    gw, m, port = server
    _, loc, _ = _req(port, "POST", "/generate", form())
    assert m.wait(loc.rsplit("/", 1)[1], 60)["status"] == "succeeded"
    con = sqlite3.connect(gw.wh)
    with con:
        con.execute("ALTER TABLE customers_daily_t ADD COLUMN phone TEXT")
    con.close()
    job = replace(m)
    html = _req(port, "GET", f"/jobs/{job['job_id']}")[2]
    assert "phone" in html and f"/jobs/{job['job_id']}/approve" in html and f"/jobs/{job['job_id']}/decline" in html
    s, where, _ = _req(port, "POST", f"/jobs/{job['job_id']}/approve", {})
    assert s == 303 and m.wait(where.rsplit("/", 1)[1], 60)["installed"]
