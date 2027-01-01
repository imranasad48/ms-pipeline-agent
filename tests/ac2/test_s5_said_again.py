"""Brief AC2, stage 5: what the owner says of a source is answered on the page where it was said, and can be said again."""
from __future__ import annotations

import html
import http.client
import urllib.parse

import pytest

from tests.dashboard.test_ui import system as pages  # noqa: F401  (fixture)
from tests.lifecycle.test_bikeshare_outcomes import system  # noqa: F401  (fixture)


@pytest.mark.parametrize("back", ["/data", "/data/in/rides", "/data/trips", "/health", "/activity", "/settings"])
def test_every_page_shows_what_the_button_just_pressed_did(pages, back):      # noqa: F811
    def ask(how, path, body=None, head=None):
        con = http.client.HTTPConnection("127.0.0.1", pages.port, timeout=60)
        con.request(how, path, body, head or {})
        r = con.getresponse()
        return r, html.unescape(r.read().decode())
    r, _ = ask("POST", "/source-says", urllib.parse.urlencode({"source_id": "rides", "pattern": "ledger/rides_{YYYY}{MM}{DD}.csv", "back": back}),
               {"Content-Type": "application/x-www-form-urlencoded"})
    assert r.status == 303
    cookie = r.getheader("Set-Cookie").split(";")[0]
    _, text = ask("GET", back, head={"Cookie": cookie})
    assert 'id="flash"' in text and "nothing is different" in text
    _, text = ask("GET", back, head={"Cookie": cookie})
    assert 'id="flash"' not in text                                     # said once


def test_what_was_refused_can_be_said_again(system):      # noqa: F811
    s = system
    s.af.trigger("trips", "first")
    first = s.svc.source_says("rides", {"zone": "Europe/Rome"})
    s.work()
    old = s.store.incident(first["incident_id"])
    assert old["status"] == "proposal_ready"
    s.svc.reject_proposal(old["proposal_id"], "not yet", channel="test")
    again = s.svc.source_says("rides", {"zone": "Europe/Rome"})             # the same words, after a no
    s.work()
    inc = s.store.incident(again["incident_id"])
    assert inc["status"] == "proposal_ready" and inc["proposal_id"] != old["proposal_id"]
    other = s.svc.source_says("rides", {"zone": "Europe/Oslo"})             # other words, while the change still waits
    s.work()
    now = s.store.incident(other["incident_id"])
    assert now["status"] == "proposal_ready" and now["proposal_id"] != inc["proposal_id"] and "Oslo" in now["observed_json"]
    from pipeline_agent.healing.proposals import _read_index
    assert _read_index(s.svc.settings)[inc["proposal_id"]]["status"] == "SUPERSEDED"
