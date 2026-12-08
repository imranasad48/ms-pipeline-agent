"""The business sets the treatment (pipeline_agent/treatment.py): the policy file, its validation
and history, and what each treatment does to an incident, on the bike-share workspace."""
from __future__ import annotations

import json
import sys

import pytest
import yaml

from pipeline_agent import feed as F
from pipeline_agent import treatment as T
from pipeline_agent.healing.heal import run_heal
from pipeline_agent.healing.proposals import decision_record
from pipeline_agent.runtime import holds as H
from tests.lifecycle.test_bikeshare_lifecycle import DAY
from tests.lifecycle.test_bikeshare_outcomes import Sys2, _decide, _rewrite, _trips
from tests.lifecycle.test_bikeshare_rules import FARE, _raise, _rel

CHECK = "value_range.out_of_bounds:fare_eur"
ME = {"decided_by": "Noor", "decided_via": "test", "decided_at": "2027-04-28T09:00:00"}


class Sys3(Sys2):
    def heal(self, job, ids):
        self.heals.append(list(ids))
        self.jobs_seen.append(dict(job["payload"]))

        def agent(settings, case):
            assert self.agent is not None, "the agent ran although it should not have"
            self.agent_ran = True
            return self.agent(settings, case)
        pq = (job["payload"].get("policy_quarantine") or {}).get("max_fraction")
        case, verdict = run_heal(self.svc.settings, ids, agent_fn=agent, agent=job["payload"].get("agent", True),
                                 policy_quarantine=pq)
        return (case.proposal_id if case.root.exists() else None), verdict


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


def _bad_fares(s, rows=(4, 5, 6)):
    s.af.trigger("trips", "first")
    _rewrite(s, lambda rs: [rs[i].update(fare_eur=round(rs[i]["fare_eur"] * 10000, 2)) for i in rows])
    s.detect()
    return _raise(s, CHECK, FARE)


# ------------------------------------------------------------------ the policy itself
def test_the_defaults_are_todays_behaviour_and_a_new_column_asks():
    pol = T.Policy()
    assert pol.decide("freshness.missing_file", "rides").treatment == T.BLOCK
    assert pol.decide("stale.identical_to_previous", "rides").treatment == T.BLOCK
    assert pol.decide(CHECK, "rides").treatment == T.PROPOSE and not pol.decide(CHECK, "rides").explicit
    assert pol.decide("freshness.late_file", "rides").treatment == T.PROPOSE
    assert pol.decide("schema.column_order", "rides", "info").treatment == T.RECORD      # informational: recorded
    assert pol.decide("schema.new_column:colour", "rides", "info").treatment == T.ASK
    assert all(not k.startswith(("run_health.", "person.")) for k in T.kinds())
    assert {r["kind"] for r in pol.table()} == set(T.kinds())


@pytest.mark.parametrize("doc, said", [
    ({"kinds": {"schema.renamed": "quarantine"}}, "not about particular rows"),
    ({"kinds": {"schema.sorted": "ask"}}, "is not a kind of finding"),
    ({"kinds": {"nulls.spike": "ignore"}}, "is not a treatment"),
    ({"overrides": [{"kind": "nulls.spike", "treatment": "quarantine", "source": "rides", "max_fraction": 0.8}]},
     "at most 50%"),
    ({"overrides": [{"kind": "nulls.spike", "treatment": "ask", "source": "rides", "max_fraction": 0.1}]},
     "only applies to"),
    ({"overrides": [{"kind": "nulls.spike", "treatment": "ask"}]}, "for a source, a column or both"),
    ({"overrides": [{"kind": "freshness.late_file", "treatment": "ask", "column": "fare_eur"}]}, "not about a column"),
    ({"overrides": [{"kind": "nulls.spike", "treatment": "ask", "source": "scooters"}]}, "no pipeline of this workspace reads"),
    ({"overrides": [{"kind": "nulls.spike", "treatment": "ask", "source": "rides", "column": "colour"}]}, "has no column"),
    ({"overrides": [{"kind": "nulls.spike", "treatment": "ask", "source": "rides"},
                    {"kind": "nulls.spike", "treatment": "record", "source": "rides"}]}, "a second override"),
    ({"quarantine_notify_rows": 0}, "at least 1"),
])
def test_an_invalid_policy_is_rejected_with_a_message_a_person_can_act_on(doc, said):
    with pytest.raises(T.PolicyError, match=said):
        T.validate(doc, {"rides": ["ride_ref", "fare_eur"]})


def test_the_policy_is_versioned_logged_and_the_most_specific_choice_wins(system):
    s = system
    root = s.ws.root
    assert T.load(root).version == 0 and T.history(root) == []
    with pytest.raises(T.PolicyError, match="not about particular rows"):
        T.set_treatment(root, "schema.renamed", "quarantine", ME, contracts_dir=s.ws.contracts)
    assert not (root / "policy" / "treatment.yaml").exists()                     # nothing is written when invalid
    T.set_treatment(root, "value_range.out_of_bounds", "ask", ME, contracts_dir=s.ws.contracts)
    T.set_treatment(root, "value_range.out_of_bounds", "record", ME, source="rides", contracts_dir=s.ws.contracts)
    pol = T.set_treatment(root, "value_range.out_of_bounds", "quarantine", ME, source="rides", column="fare_eur",
                          max_fraction=0.2, contracts_dir=s.ws.contracts)
    assert pol.version == 3 and pol.changed_by == "Noor"
    assert yaml.safe_load((root / "policy" / "treatment.yaml").read_text())["version"] == 3
    d = pol.decide(CHECK, "rides")
    assert (d.treatment, d.max_fraction, d.explicit) == ("quarantine", 0.2, True) and "Noor" in d.origin
    assert pol.decide("value_range.out_of_bounds:minutes", "rides").treatment == "record"
    assert pol.decide("value_range.out_of_bounds:minutes", "dock_feed").treatment == "ask"
    assert d.decided()["decided_by"] == "Noor" and "standing treatment policy (version 3)" in d.decided()["decided_via"]
    hist = T.history(root)
    assert [h["version"] for h in hist] == [3, 2, 1] and all(h["by"] == "Noor" and h["at"] for h in hist)
    assert "set the affected rows aside (at most 20% of one file)" in hist[0]["change"]
    pol = T.unset(root, "value_range.out_of_bounds", ME, contracts_dir=s.ws.contracts)
    assert pol.decide("value_range.out_of_bounds:minutes", "dock_feed").treatment == T.PROPOSE and pol.version == 4
    assert s.svc.life.decide(s.store.incident(_raise(s, "value_range.out_of_bounds:minutes", FARE)["incident_id"])
                             ).treatment == "record"


# ------------------------------------------------------------------ what each treatment does
def test_record_only_ends_in_the_feed_with_triage_kept_as_evidence_and_no_agent(system):
    s = system
    T.set_treatment(s.ws.root, "value_range.out_of_bounds", "record", ME)
    inc = _bad_fares(s)
    assert (inc["status"], inc["resolution"], inc["severity"]) == ("resolved", "recorded", "info")
    assert "recorded only: your treatment policy (set by Noor (policy version 1))" in inc["reason"]
    [x] = F.entries(s.ws.incidents_db, s.ws.warehouse)
    assert x["kind"] == "recorded only" and "Your treatment policy" in x["why"]
    assert s.work() == 1 and not s.agent_ran                    # the evidence job: triage, no agent, no state change
    assert s.jobs_seen[-1].get("evidence_only") and s.store.incident(inc["incident_id"])["status"] == "resolved"
    assert any(e["reason"].startswith("checked:") for e in s.store.events(inc["incident_id"]))
    assert s.mails() == [] and s.detect()["raised"] == 0        # the same evidence is not raised again


def test_notify_immediately_records_and_emails_once_in_plain_language(system):
    s = system
    T.set_treatment(s.ws.root, "value_range.out_of_bounds", "notify", ME)
    inc = _bad_fares(s)
    assert inc["resolution"] == "recorded"
    s.work()
    [subject] = s.mails()
    assert "Values outside the usual range" in subject and "rides" in subject
    body = sorted(s.outbox.glob("*.eml"))[0].read_text()
    assert "What was seen:" in body and "you asked to be told about this at once" in body
    assert f"/incident/{inc['incident_id']}" in body and "value_range" not in body and "resolved" not in body
    s.svc.deliver_alerts()
    assert len(s.mails()) == 1


def test_ask_me_first_waits_for_a_person_and_the_system_never_decides_it(system):
    s = system
    T.set_treatment(s.ws.root, "value_range.out_of_bounds", "ask", ME)
    inc = _bad_fares(s)
    assert (inc["status"], inc["needs_human"]) == ("open", 1) and "says to ask first" in inc["reason"]
    assert s.svc.life.owned(inc)["why"] == "ask" and F.entries(s.ws.incidents_db, s.ws.warehouse) == []
    s.work()                                                    # evidence only
    assert not s.agent_ran and s.store.incident(inc["incident_id"])["status"] == "open"
    assert H.read(H.path(s.ws.state)) == {}                     # nothing is held: the pipeline keeps loading
    assert s.detect()["resolved"] == 0                          # while the data is as it was, it waits, pass after pass
    assert s.store.incident(inc["incident_id"])["status"] == "open"
    # the person decides: let the system work out a fix
    s.agent = lambda settings, case: _decide(case, "ESCALATE", "these may be real group bookings")
    out = s.svc.incident_action("heal_this", inc["incident_id"], channel="test")
    assert out["heal_jobs"] and s.work() >= 1 and s.agent_ran
    assert s.store.incident(inc["incident_id"])["status"] == "escalated"
    s.svc.incident_action("resolve", inc["incident_id"], note="real bookings", channel="test")
    assert s.store.incident(inc["incident_id"])["resolution"] == "resolved_by_person"


def _pages(s):
    from pipeline_agent.dashboard.data import Paths
    from pipeline_agent.dashboard.pages import route
    paths = Paths.from_workspace(s.ws)
    incidents = route(paths, "/incidents", live=True)[1]
    waiting = incidents.split("Waiting for your decision", 1)[1].split("</section>", 1)[0] if \
        "Waiting for your decision" in incidents else ""
    return waiting, route(paths, "/handled", {"show": ["all"]}, live=True)[1]


def test_what_waits_for_a_person_leaves_the_waiting_list_when_its_condition_is_gone_and_the_feed_says_so(system):
    """Not quietly, and not forever: with the data corrected there is nothing left to decide."""
    s = system
    T.set_treatment(s.ws.root, "value_range.out_of_bounds", "ask", ME)
    inc = _bad_fares(s)
    iid = inc["incident_id"]
    waiting, handled = _pages(s)
    assert iid in waiting and iid not in handled
    s.world.write_rides(__import__("tests.bikeshare.world", fromlist=["TEST_DAY"]).TEST_DAY)   # the data is corrected
    _, gone = s.svc.life._reconcile("trips", "rides", DAY, [], False, "data", set())
    cur = s.store.incident(iid)
    assert gone == [iid] and (cur["status"], cur["resolution"], cur["needs_human"]) == ("resolved", "condition_gone", 0)
    assert "it was waiting for a person's decision, and what was seen is no longer present" in cur["reason"]
    [entry] = F.entries(s.ws.incidents_db, s.ws.warehouse)
    assert entry["incident_id"] == iid and entry["kind"] == "was waiting for you, no longer present"
    assert entry["seen"].startswith("Some values of fare_eur are outside the range")        # what the person was shown
    assert entry["why"].startswith("It was waiting for your decision.") and "no longer present" in entry["why"]
    assert entry["can_treat"] and not entry["acknowledged"]
    waiting, handled = _pages(s)
    assert iid not in waiting
    assert iid in handled and "no longer present" in handled and "Treat this differently" in handled
    # the same holds for a blocked load: the hold ends with the condition, and the feed says what happened
    T.set_treatment(s.ws.root, "value_range.out_of_bounds", "block", ME)
    other = _raise(s, "value_range.out_of_bounds:minutes", FARE)
    s.svc.life.publish_holds()
    assert other["status"] == "escalated" and "trips" in H.read(H.path(s.ws.state))
    s.svc.life._reconcile("trips", "rides", DAY, [], False, "data", set())
    s.svc.life.publish_holds()
    assert s.store.incident(other["incident_id"])["resolution"] == "condition_gone" and H.read(H.path(s.ws.state)) == {}
    assert {x["incident_id"] for x in F.entries(s.ws.incidents_db, s.ws.warehouse)} == {iid, other["incident_id"]}
    # and for something a person sent back with an instruction whose proposal they then rejected
    s.agent = lambda settings, case: _decide(case, "ESCALATE", "cannot be done")
    out = s.svc.treat_differently(iid, "set these rows aside", channel="test")
    assert out["heal_jobs"] and s.work() >= 1
    cur = s.store.incident(iid)
    assert cur["status"] == "escalated" and s.svc.life.owned(cur)["why"] == "instruction"
    s.svc.life._reconcile("trips", "rides", DAY, [], False, "data", set())
    cur = s.store.incident(iid)
    assert (cur["status"], cur["resolution"]) == ("resolved", "condition_gone") and "no longer present" in cur["reason"]


def test_quarantine_adds_the_rule_the_finding_points_at_as_the_policy_setters_decision(system):
    s = system
    T.set_treatment(s.ws.root, "value_range.out_of_bounds", "quarantine", ME, source="rides", column="fare_eur",
                    max_fraction=0.2, contracts_dir=s.ws.contracts)
    inc = _bad_fares(s)
    assert inc["status"] == "heal_queued" and "set the affected rows aside" in inc["reason"]
    good = _trips(s)[0][0]
    assert s.work() >= 2 and not s.agent_ran                    # the heal (no agent), then the verification
    inc = s.store.incident(inc["incident_id"])
    assert (inc["status"], inc["resolution"]) == ("resolved", "fix_verified"), inc["reason"]
    rule = yaml.safe_load((s.ws.contracts / "trips.yaml").read_text())["quarantine"][-1]
    assert rule == {"id": "policy_out_of_bounds_fare_eur", "source": "rides", "rule": "out_of_range",
                    "column": "fare_eur", "max": 5000, "max_fraction": 0.2, "description": rule["description"]}
    assert _trips(s)[0][0] == good - 3 and _trips(s, "SELECT COUNT(*) FROM _pa_quarantine") == [(3,)]
    idx = json.loads((s.ws.proposals / "index.json").read_text())[inc["proposal_id"]]
    assert idx["decided_by"] == "Noor" and "standing treatment policy (version 1)" in idx["decided_via"]
    assert idx["decision"] == "CONTAIN" and idx["status"] == "APPLIED"
    v = json.loads((s.svc.settings.proposals_dir / inc["proposal_id"] / "validation.json").read_text())
    assert v["proofs"]["containment"]["expected"] == {_rel(s): {"rows": [4, 5, 6]}}          # exactly those rows
    assert any("installed under the standing treatment policy: decided by Noor" in e["reason"]
               for e in s.store.events(inc["incident_id"]))
    [run] = [x for x in F.entries(s.ws.incidents_db, s.ws.warehouse) if x["type"] == "quarantine"]
    assert run["rules"] == {"policy_out_of_bounds_fare_eur": 3}


def test_quarantine_beyond_the_largest_share_installs_nothing_and_goes_to_a_person(system):
    s = system
    T.set_treatment(s.ws.root, "value_range.out_of_bounds", "quarantine", ME, source="rides", max_fraction=0.01,
                    contracts_dir=s.ws.contracts)
    before = (s.ws.contracts / "trips.yaml").read_text()
    inc = _bad_fares(s)
    s.work()
    inc = s.store.incident(inc["incident_id"])
    assert inc["status"] in ("heal_failed", "escalated") and inc["needs_human"] == 1
    assert "could not be done safely" in inc["reason"] and (s.ws.contracts / "trips.yaml").read_text() == before
    assert not s.agent_ran


def test_block_the_load_holds_the_pipeline_until_a_person_decides(system):
    s = system
    T.set_treatment(s.ws.root, "value_range.out_of_bounds", "block", ME)
    inc = _bad_fares(s)
    assert (inc["status"], inc["needs_human"]) == ("escalated", 1) and "blocked until a person decides" in inc["reason"]
    s.svc.life.publish_holds()                                  # as every detection pass does
    held = H.read(H.path(s.ws.state))
    assert [h["incident_id"] for h in held["trips"]] == [inc["incident_id"]]
    s.work()
    assert any("the load is blocked until you decide" in p.read_text() for p in s.outbox.glob("*.eml"))
    s.svc.load_anyway(inc["incident_id"], channel="test")
    assert H.read(H.path(s.ws.state)) == {}


def test_the_policy_page_and_governance_show_and_change_the_policy(system):
    import urllib.parse
    import urllib.request

    from pipeline_agent.dashboard.data import Paths
    from pipeline_agent.dashboard.pages import route
    s = system
    paths = Paths.from_workspace(s.ws)
    port = s.svc.srv.server_address[1]

    def post(path, **form):
        req = urllib.request.Request(f"http://127.0.0.1:{port}{path}", method="POST",
                                     data=urllib.parse.urlencode(form).encode())
        with urllib.request.urlopen(req) as r:
            return urllib.parse.unquote_plus(r.geturl())

    page = route(paths, "/policy")[1]
    assert "ask me first" in page and "A new column appeared" in page and "Every change to this policy" in page
    assert "Not saved" in post("/policy/set", kind="schema.renamed", treatment="quarantine")
    assert "not about particular rows" in post("/policy/set", kind="schema.renamed", treatment="quarantine")
    assert "Saved" in post("/policy/set", kind="hygiene.padding", treatment="record")
    assert "Saved" in post("/policy/set", kind="nulls.spike", treatment="quarantine", source="rides", column="fare_eur",
                           max_percent="10")
    pol = T.load(s.ws.root)
    assert pol.kinds == {"hygiene.padding": "record"} and pol.overrides[0]["max_fraction"] == 0.1 and pol.version == 2
    assert all(h["via"] == "dashboard" for h in T.history(s.ws.root))
    page = route(paths, "/policy")[1]
    assert "your choice" in page and "at most 10% of one file" in page
    gov = route(paths, "/governance")[1]
    assert "Treatment policy" in gov and "Stray spaces around values" in gov and "Every change" in gov
    assert "Removed" in post("/policy/unset", kind="nulls.spike", source="rides", column="fare_eur")
    assert T.load(s.ws.root).overrides == []


def test_pa_policy_shows_sets_and_refuses(system, capsys, monkeypatch):
    from pipeline_agent import cli
    s = system
    monkeypatch.setenv("PA_WORKSPACE", str(s.ws.root))
    assert cli.main(["policy", "set", "hygiene.padding", "notify"]) == 0
    assert cli.main(["policy", "set", "schema.renamed", "quarantine"]) == 1
    assert "not about particular rows" in capsys.readouterr().out
    assert cli.main(["policy", "show"]) == 0
    out = capsys.readouterr().out
    assert "hygiene.padding" in out and "notify" in out and "(default)" in out
    assert cli.main(["policy", "history"]) == 0 and "notify me immediately" in capsys.readouterr().out
    assert decision_record("cli", "x")["decided_via"] == "cli"
