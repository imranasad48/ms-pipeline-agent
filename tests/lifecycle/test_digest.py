"""The daily digest (brief V1, part 6): one email a day with what was handled automatically, what
was set aside, business alerts and what waits for a decision; sendable on demand; nothing is
listed in two digests; the immediate emails go on as before."""
from __future__ import annotations

import datetime as dt
import email
import sys

import pytest

from pipeline_agent import business as B
from pipeline_agent import digest as D
from pipeline_agent import treatment as T
from tests.bikeshare.world import TEST_DAY
from tests.lifecycle.test_bikeshare_outcomes import _rewrite
from tests.lifecycle.test_bikeshare_rules import FARE, _raise
from tests.lifecycle.test_business_rules import LONG, NOW
from tests.lifecycle.test_new_column import COLS
from tests.lifecycle.test_treatment_policy import ME, Sys3


@pytest.fixture
def system(tmp_path):
    for m in ("trips", "trips.pipeline"):
        sys.modules.pop(m, None)
    s = Sys3(tmp_path)
    s.agent_ran, s.jobs_seen = False, []
    s.detect()
    yield s
    s.stop()
    for m in ("trips", "trips.pipeline"):
        sys.modules.pop(m, None)


def _digests(s) -> list:
    out = []
    for p in sorted(s.outbox.glob("*.eml")) if s.outbox.exists() else []:
        m = email.message_from_bytes(p.read_bytes())
        subject = " ".join(str(m["Subject"]).split())
        if "Daily digest" in subject:
            out.append(subject + "\n" + m.get_payload(decode=True).decode())
    return out


def _a_day(s):
    """One day in the life: rows set aside under the policy, a ride the business wants to hear
    about, a finding that is only recorded, and a new column that waits for a decision."""
    T.set_treatment(s.ws.root, "value_range.out_of_bounds", "quarantine", ME, source="rides", column="fare_eur",
                    max_fraction=0.3, contracts_dir=s.ws.contracts)
    T.set_treatment(s.ws.root, "hygiene.padding", "record", ME)
    s.af.trigger("trips", "first")
    B.add_rule(s.ws.root, {**LONG, "treatment": "record"}, s.ws.warehouse, NOW, ME)
    s.work()
    rows = s.world.ride_rows(TEST_DAY)
    for i, r in enumerate(rows):
        r["helmet"] = "yes"
        if i in (4, 5, 6):
            r["fare_eur"] = round(r["fare_eur"] * 10000, 2)
    rows[9]["minutes"] = 300
    s.world.write_rides(TEST_DAY, rows, header=COLS)
    s.detect()
    _raise(s, "value_range.out_of_bounds:fare_eur", FARE)
    _raise(s, "hygiene.padding:dock_to", {"rule": "padded", "column": "dock_to"})
    s.work()
    s.work()


def test_a_digest_on_demand_says_everything_once_in_plain_language_with_links(system):
    s = system
    _a_day(s)
    assert _digests(s) == []
    out = s.svc.send_digest()
    assert out["sent"] and out["items"] >= 4
    [d] = _digests(s)
    for title in ("WAITING FOR YOUR DECISION", "BUSINESS ALERTS", "ROWS THAT WERE SET ASIDE", "HANDLED AUTOMATICALLY"):
        assert title in d
    assert "A new column appeared in Rides. It is called helmet." in d              # Home's words (brief X1, F5)
    assert "A ride longer than two hours: Bike " in d and "was out for 300 minutes" in d
    assert "3 by the rule" in d and "/quarantine/trips" in d
    assert "Stray spaces around values" in d and "Your treatment policy says this kind of finding is only recorded." in d
    assert "http://localhost:" in d and "/activity?show=business" in d and "/evidence/inc_" in d and "/incident/inc_" in d
    for internal in ("heal_queued", "needs_human", "value_range.", "hygiene.", "schema.new_column", "resolved"):
        assert internal not in d
    out = s.svc.send_digest()                                    # again at once: nothing is listed twice
    [_, d2] = _digests(s)
    assert out["items"] == 0 and "A ride longer than two hours: Bike" not in d2 and "helmet" not in d2
    assert d2.count("Nothing new since the last digest.") == 4
    assert "1 more from earlier digests are still waiting for you." in d2
    assert "1 more from earlier digests are still open." in d2


def test_the_scheduled_digest_goes_out_once_a_day_at_the_workspaces_time_and_not_when_there_is_nothing(system):
    s = system
    assert D.digest_time(s.ws) == dt.time(8, 0)
    day = dt.datetime(2027, 5, 3, 7, 59)
    assert D.tick(s.ws, s.store, "http://dash", day) is None                    # not yet eight
    out = D.tick(s.ws, s.store, "http://dash", day.replace(hour=8, minute=1))
    assert out == {"sent": False, "why": "nothing new to report", "items": 0}   # a quiet day: no email
    assert D.tick(s.ws, s.store, "http://dash", day.replace(hour=9)) is None    # decided for today
    _a_day(s)
    assert _digests(s) == []                                                    # the live clock: not due again today
    nxt = dt.datetime.combine(dt.date.today() + dt.timedelta(days=1), dt.time(8, 5))
    out = D.tick(s.ws, s.store, "http://dash", nxt)
    assert out["sent"] and out["key"] == f"digest:{nxt.date()}"
    assert D.tick(s.ws, s.store, "http://dash", nxt.replace(hour=20)) is None
    s.svc.deliver_alerts()
    s.svc.deliver_alerts()
    assert len(_digests(s)) == 1 and "http://dash/activity?show=business" in _digests(s)[0]
    s.ws.cfg.setdefault("alerts", {})["digest_time"] = "off"
    assert D.digest_time(s.ws) is None and not D.due(s.ws, s.store, nxt + dt.timedelta(days=1))


def test_immediate_emails_go_on_beside_the_digest(system):
    s = system
    T.set_treatment(s.ws.root, "value_range.out_of_bounds", "notify", ME)
    s.af.trigger("trips", "first")
    _rewrite(s, lambda rs: rs[4].update(fare_eur=round(rs[4]["fare_eur"] * 10000, 2)))
    s.detect()
    _raise(s, "value_range.out_of_bounds:fare_eur", FARE)
    s.work()
    assert len(s.mails()) == 1 and "Values outside the usual range" in s.mails()[0]      # at once
    s.svc.send_digest()
    assert len(s.mails()) == 2 and len(_digests(s)) == 1                                  # and once in the digest
    assert "Values outside the usual range" in _digests(s)[0]
    s.svc.send_digest()
    s.svc.deliver_alerts()
    assert len([m for m in s.mails() if "Values outside the usual range" in m and "digest" not in m.lower()]) == 1
    assert "Values outside the usual range" not in _digests(s)[1]


def test_pa_alerts_digest_shows_the_next_digest_without_sending(system, capsys, monkeypatch):
    from pipeline_agent.alerts.__main__ import main
    s = system
    _a_day(s)
    monkeypatch.setenv("PA_WORKSPACE", str(s.ws.root))
    assert main(["digest"]) == 0
    out = capsys.readouterr().out
    assert "the daily digest goes out at 08:00" in out and "WAITING FOR YOUR DECISION" in out and "helmet" in out
    assert _digests(s) == [] and D.collect(s.ws, s.store)["waiting"]["new"]             # showing marks nothing
    assert main(["digest", "--send"]) == 0 and "digest sent" in capsys.readouterr().out
    assert len(_digests(s)) == 1
