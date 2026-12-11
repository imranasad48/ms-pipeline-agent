"""What becomes of a warehouse finding (runtime/storage/watch.py) in the life cycle: an ordinary
incident, grouped per table, told at once and waiting for a person by default, its pipeline's loads
held until it is resolved, never sent to the healing agent; "rebuild this table from its sources"
and "I made this change on purpose" are recorded decisions; a workspace may have such findings
rebuilt automatically, and then they are in the "handled automatically" feed."""
from __future__ import annotations

from pipeline_agent import feed as F
from pipeline_agent import treatment as T
from pipeline_agent.healing.incidents import pick_next_incident
from pipeline_agent.lifecycle import is_eligible
from pipeline_agent.runtime import holds as H
from pipeline_agent.runtime.storage import watch as W
from tests.alerts.test_alerts import PFX, _emls, _read, mk  # noqa: F401

SRC = "table.t"
WHO = {"decided_by": "Asad", "decided_via": "dashboard", "decided_at": "2026-12-11T10:00:00"}


def wf(kind=W.CONTENT, fp="content:abc", text="t holds 6 row(s); its loads wrote 8."):
    return {"source_id": SRC, "check_id": kind, "family": "warehouse", "severity": "warn", "expected": {"rows": 8},
            "observed": {"text": text, "missing": {"p2": 2}}, "files": ["t"], "fingerprint": fp}


def look(toy, *findings):
    return toy.life.apply_warehouse("toy", list(findings), sources=[SRC])


def held(toy):
    return H.of(toy.life.holds_path, "toy")


def test_a_finding_is_told_at_once_waits_and_holds_the_loads(toy, mk):  # noqa: F811
    a = mk()
    out = look(toy, wf(), wf(W.OUTSIDE, "outside:1", "t was changed in the warehouse and no load of this system did it"))
    assert len(out.raised) == 2 and len(out.groups) == 1                     # one table, one group
    incs = toy.store.incidents("check_family='warehouse'")
    assert {(i["status"], i["needs_human"], i["backlog"]) for i in incs} == {("escalated", 1, 0)}
    assert {h["incident_id"] for h in held(toy)} == {i["incident_id"] for i in incs}
    assert a.deliver_pending() == 1                                          # one email for the table
    [m] = [_read(p) for p in _emls(mk.outbox)]
    body = m.get_payload()
    assert "The warehouse table t was changed" in m["Subject"]
    assert "t holds 6 row(s); its loads wrote 8." in body and "Rebuild this table from its sources" in body
    assert "on purpose" in body and "warehouse." not in body                 # plain words, no check ids
    look(toy, wf(), wf(W.OUTSIDE, "outside:1"))                              # the next look: nothing new
    assert a.deliver_pending() == 0


def test_a_finding_is_never_healed(toy):
    look(toy, wf())
    [inc] = toy.store.incidents("check_family='warehouse'")
    assert not is_eligible({**inc, "status": "open", "needs_human": 0}, None)
    assert toy.store.jobs(kind="heal") == []
    nxt = pick_next_incident(toy.settings)
    assert nxt is None or not nxt["check_id"].startswith("warehouse.")
    import pytest
    with pytest.raises(ValueError):
        toy.life.heal_this(inc["incident_id"], WHO)


def test_rebuild_from_sources_releases_the_hold_and_resolves_when_the_table_is_right(toy):
    look(toy, wf())
    [inc] = toy.store.incidents("check_family='warehouse'")
    out = toy.life.rebuild_table(inc["incident_id"], WHO)
    assert out == {"pipeline_id": "toy", "table": "t", "incidents": [inc["incident_id"]]}
    assert held(toy) == []                                                   # the rebuild itself is not held
    inc = toy.store.incident(inc["incident_id"])
    assert "rebuild from the sources: chosen by Asad" in inc["reason"] and inc["needs_human"] == 0
    look(toy)                                                                # after the rebuild: nothing found
    inc = toy.store.incident(inc["incident_id"])
    assert (inc["status"], inc["resolution"]) == ("resolved", "fix_verified")
    assert "rebuilt from its sources, as Asad chose via dashboard" in inc["reason"]
    assert not F.is_quiet(inc)                                               # a person's decision: not in the feed


def test_made_on_purpose_is_recorded_and_not_raised_again_for_the_same_change(toy):
    look(toy, wf(), wf(W.OUTSIDE, "outside:1"))
    iid = toy.store.incidents("check_family='warehouse'")[0]["incident_id"]
    out = toy.life.warehouse_meant(iid, "a correction from finance", WHO)
    assert len(out["incidents"]) == 2 and held(toy) == []
    for i in toy.store.incidents("check_family='warehouse'"):
        assert (i["status"], i["resolution"]) == ("resolved", "resolved_by_person")
        assert "a correction from finance" in i["reason"] and "the next full load of toy replaces" in i["reason"]
    look(toy, wf(), wf(W.OUTSIDE, "outside:1"))                              # the same change: not raised again
    assert {i["status"] for i in toy.store.incidents("check_family='warehouse'")} == {"resolved"}
    look(toy, wf(fp="content:other"))                                        # another change: raised again
    assert toy.store.incidents("check_family='warehouse' AND status<>'resolved'")


def test_a_workspace_may_have_them_rebuilt_automatically_and_then_they_are_in_the_feed(toy, mk):  # noqa: F811
    a = mk()
    T.set_treatment(toy.repo, W.CONTENT, T.REBUILD, WHO)
    out = look(toy, wf())
    assert len(out.rebuild) == 1 and held(toy) == []                        # rebuilt at once: nothing held
    assert a.deliver_pending() == 0                                          # nobody is asked
    look(toy)
    [inc] = toy.store.incidents("check_family='warehouse'")
    assert (inc["status"], inc["resolution"]) == ("resolved", "condition_gone") and F.is_quiet(inc)
    from pipeline_agent import plain as P
    why, effect = P.handled(inc)
    assert "rebuilt from its sources automatically" in why and "exactly the rows" in effect


def test_per_table_overrides(toy):
    T.set_treatment(toy.repo, W.CONTENT, T.REBUILD, WHO, source="t")       # the table's name is enough
    pol = T.load(toy.repo)
    assert pol.overrides[0]["source"] == "table.t"
    assert pol.decide(W.CONTENT, "table.t").treatment == T.REBUILD
    assert pol.decide(W.CONTENT, "table.other").treatment == T.ASK          # the default: ask
    import pytest
    for bad in ({"kinds": {W.CONTENT: T.PROPOSE}}, {"kinds": {"nulls.spike": T.REBUILD}},
                {"overrides": [{"kind": W.CONTENT, "source": "toy_csv", "treatment": T.ASK}]}):
        with pytest.raises(T.PolicyError):
            T.validate(bad)


def test_the_finding_goes_away_by_itself_and_says_so(toy):
    look(toy, wf())
    look(toy)                                                                # someone put it back
    [inc] = toy.store.incidents("check_family='warehouse'")
    assert inc["resolution"] == "condition_gone" and "waiting for a person's decision" in inc["reason"]
    assert held(toy) == []


def test_a_detection_pass_leaves_warehouse_findings_alone(toy, mk):  # noqa: F811
    """Detection ends what it no longer sees among the source periods it evaluates; a table is not
    one of them: only the warehouse checks end a warehouse finding."""
    from tests.healing.conftest import unit
    a = mk()
    look(toy, wf())
    assert a.deliver_pending() == 1
    toy.detect(unit("toy_csv"), unit("toyb_csv"), partial=False)            # a full pass: every source period
    [inc] = toy.store.incidents("check_family='warehouse'")
    assert (inc["status"], inc["occurrence"]) == ("escalated", 1)
    look(toy, wf())
    assert toy.store.incident(inc["incident_id"])["occurrence"] == 1 and a.deliver_pending() == 0
