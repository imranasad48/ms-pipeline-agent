"""Every BigQuery call has a time limit on the connection (brief T2: a read on a connection that died
without closing blocked the supply-chain service's Airflow poller for two days). The client library
names no timeout for most calls; the session gives them one, and leaves one that is named alone."""
from __future__ import annotations

import pytest

pytest.importorskip("google.cloud.bigquery")

from google.auth.credentials import AnonymousCredentials  # noqa: E402
from google.auth.transport.requests import AuthorizedSession  # noqa: E402

from pipeline_agent.runtime.storage import bigquery as B  # noqa: E402


def test_a_call_without_a_timeout_gets_one_and_a_named_one_is_kept(monkeypatch):
    seen = []
    monkeypatch.setattr(AuthorizedSession, "request", lambda self, method, url, *a, **kw: seen.append(kw.get("timeout")))
    s = B.timed_session(AnonymousCredentials())
    s.request("GET", "https://bigquery.googleapis.com/x", timeout=None)
    s.request("GET", "https://bigquery.googleapis.com/x")
    s.request("GET", "https://bigquery.googleapis.com/x", timeout=7)
    assert seen == [B.HTTP_TIMEOUT, B.HTTP_TIMEOUT, 7]


def test_the_client_sends_its_calls_through_that_session():
    api = B.GoogleApi("a-project", "a_dataset", "US", credentials=AnonymousCredentials())
    assert isinstance(api.client._http, AuthorizedSession)
    assert type(api.client._http).request is not AuthorizedSession.request


def test_status_says_when_the_poller_has_stood_still():
    import datetime as dt

    from pipeline_agent.cli import poller_stale
    now = dt.datetime(2026, 12, 14, 12, 0, 0)
    assert poller_stale("2026-12-14T11:59:00", now) == ""
    assert "STALE: no poll for 40.6 h" in poller_stale("2026-12-12T19:21:12", now)
