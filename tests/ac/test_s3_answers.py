"""Brief AC, stage 3: where an answer comes from and where it is seen: a person's close, the values that are ticked,
the system's own "nothing to change", an approved change, the Rules page. Invented data."""
from __future__ import annotations

import json
import urllib.parse
import urllib.request

from pipeline_agent import normal as N
from pipeline_agent import state as S
from tests.dashboard.test_ui import get, post, system, visible  # noqa: F401  (fixture)
from tests.detection.test_x8_limits import life, unit            # noqa: F401  (fixture)

ME = {"decided_by": "Noor", "decided_via": "test", "decided_at": "2027-04-28T09:00:00"}
ORPHAN = "referential.orphan:Place->places.Place"


def raised(lc, w, n, cid, observed, **more):
    u = unit(w, n, [cid])
    rel = u["findings"][0]["files"][0]
    u["findings"][0]["observed"] = {"per_file": {rel: observed}, **more}
    lc.apply_pass({"units": [u], "partial": True})
    return next(i for i in lc.store.incidents("check_id=? AND period=?", (cid, w.day(n))))


def orphan(lc, w, n, values):
    return raised(lc, w, n, ORPHAN, {"orphan_rows": len(values)},
                  row_rule={"rule": "orphan", "column": "Place", "values": list(values)})


def test_a_close_writes_down_what_it_covers_and_only_the_values_that_are_fine(life):  # noqa: F811
    lc, w = life
    inc = orphan(lc, w, 0, ["Upton", "Seaham", 17])
    lc.store.update_incident(inc["incident_id"], needs_human=1)
    lc.close_with_note(inc["incident_id"], "two of them are new places", ME, only=["Upton", "17"])
    (rec,) = N.active(w.root).values()
    assert rec["fine"] == {"values": [17, "Upton"]} and rec["by"] == "Noor"
    assert N.fine(w.root)["counts"][0]["day"] == w.day(0)
    assert "Upton" in N.says(rec) and "Seaham" not in N.says(rec)


def test_no_value_ticked_closes_and_answers_nothing(life):  # noqa: F811
    lc, w = life
    inc = orphan(lc, w, 0, ["Upton", "Seaham"])
    lc.store.update_incident(inc["incident_id"], needs_human=1)
    assert lc.close_with_note(inc["incident_id"], "seen", ME, only=[])["status"] == S.RESOLVED
    assert N.active(w.root) == {}


def test_the_systems_own_nothing_to_change_never_accepts_a_code_or_a_share(life):  # noqa: F811
    lc, w = life
    codes = orphan(lc, w, 0, ["Upton"])
    repeats = raised(lc, w, 1, "duplicates.key:Place", {"extra_copies": 9, "rows": 10})
    kind = raised(lc, w, 2, "schema.type_change:Lost", {"shapes": ["text"], "texts": ["none"], "bad_values": 1, "non_null": 4})
    for inc in (codes, repeats, kind):
        lc._no_change(lc.store.incident(inc["incident_id"]), "p_1")
    assert [r["check_id"] for r in N.active(w.root).values()] == ["schema.type_change:Lost"]


def change(lc, w, incs, pid, **kw):
    for i in incs:
        lc.store.transition(i["incident_id"], S.PROPOSAL_READY, "test", proposal_id=pid)
    return lc.applied(pid, "p", installed=True, **kw)


def test_what_an_approved_fix_was_made_for_is_expected_from_then_on_and_not_when_it_fails(life):  # noqa: F811
    lc, w = life
    drift = raised(lc, w, 0, "hygiene.format_drift:Place", {"variants": 1, "of": 9},
                   row_rule={"rule": "variant", "column": "Place", "of": {"UPTON": "Upton"}})
    kind = raised(lc, w, 0, "schema.type_change:Lost", {"shapes": ["nested values"], "texts": [], "bad_values": 1, "non_null": 4})
    codes = orphan(lc, w, 0, ["Seaham"])
    job = change(lc, w, [drift, kind, codes], "p_fix")
    assert {r["check_id"] for r in N.active(w.root).values()} == {"schema.layout", "hygiene.format_drift:Place", "schema.type_change:Lost"}
    assert {r["by"] for r in N.active(w.root).values()} == {N.CHANGE}
    lc.verify_finished(lc.store.job(job), False, "the load failed")
    assert N.active(w.root) == {}


def test_a_change_that_only_sets_rows_aside_makes_nothing_expected(life):  # noqa: F811
    lc, w = life
    drift = raised(lc, w, 0, "hygiene.format_drift:Place", {"variants": 1, "of": 9},
                   row_rule={"rule": "variant", "column": "Place", "of": {"UPTON": "Upton"}})
    change(lc, w, [drift], "p_aside", fixed=False)
    assert N.active(w.root) == {}


def test_the_page_lists_the_values_and_the_rules_page_what_was_answered(system):  # noqa: F811
    s = system
    s.detect()
    cid = "referential.orphan:bike_id->bikes.bike_id"
    values = [f"B{n:03d}" for n in range(45)]
    from tests.bikeshare.world import TEST_DAY
    rel = f"rides/rides_{TEST_DAY}.csv"
    s.svc.life.apply_pass({"partial": True, "units": [
        {"source_id": "rides", "period": str(TEST_DAY), "signature": "x", "cause": "data", "evidence": {rel: "x"},
         "parts": {"files": "x", "deps": "d", "arrival": "x"},
         "findings": [{"check_id": cid, "family": "referential", "severity": "warn", "files": [rel], "expected": {},
                       "observed": {"per_file": {rel: {"orphan_rows": 45}},
                                    "row_rule": {"rule": "orphan", "column": "bike_id", "values": values}}}]}]})
    (inc,) = s.store.incidents("check_id=?", (cid,))
    for j in s.store.query("SELECT job_id FROM jobs WHERE status='queued'"):
        s.store.finish_job(j["job_id"], S.CANCELLED, {})
    s.store.transition(inc["incident_id"], S.ESCALATED, "a person has to say", needs_human=1)
    from pipeline_agent.dashboard.ui.acts import values_asked
    box = values_asked(s.store.incident(inc["incident_id"]))
    assert box.count('name="fine"') == 40 and "and the 5 others" in box
    form = [("action", "close"), ("incident_id", inc["incident_id"]), ("note", "they are new bikes"), ("back", "/"),
            ("fine_asked", "1"), ("fine", "B000"), ("fine", "B001"), ("fine_rest", "1")]
    req = urllib.request.Request(f"http://127.0.0.1:{s.port}/incident-action", method="POST", data=urllib.parse.urlencode(form).encode())
    with urllib.request.urlopen(req, timeout=60) as r:
        assert r.status == 200
    (rec,) = N.active(s.ws.root).values()
    assert rec["fine"]["values"] == ["B000", "B001", *values[40:]]
    page = visible(get(s, "/rules")[1])
    assert "These values of bike_id are fine: B000, B001" in page and "they are new bikes" in page and "Take it back" in page
    code, *_ = post(s, "/policy/normal-undo", key=next(iter(N.active(s.ws.root))), back="/rules")
    assert N.active(s.ws.root) == {}


def test_an_old_answer_without_a_bound_still_counts(tmp_path):
    (tmp_path / "policy").mkdir()
    (tmp_path / "policy" / N.FILE).write_text(json.dumps(
        {"op": "accept", "key": "s|volume.row_count|2027-01-01", "source": "s", "check_id": "volume.row_count", "period": "2027-01-01",
         "files": ["in/a.csv"], "shas": {}, "by": "Noor", "how": "x"}) + "\n")
    assert N.fine(tmp_path) == {} and N.by_source(tmp_path)["s"]["volume.row_count"] == {"in/a.csv": ["2027-01-01", None]}


def test_what_the_agent_explained_once_costs_no_second_run_and_is_quiet_after_one_word(life):  # noqa: F811
    lc, w = life
    lc.store.set_meta("x", "y") if hasattr(lc.store, "set_meta") else None
    first = orphan(lc, w, 0, ["Upton", "Seaham"])
    lc._no_change(lc.store.incident(first["incident_id"]), "p_1")
    assert len(N.explained(w.root)) == 1 and N.active(w.root) == {}

    def next_day(n, values):
        u = unit(w, n, [ORPHAN])
        rel = u["findings"][0]["files"][0]
        u["findings"][0]["observed"] = {"per_file": {rel: {"orphan_rows": 1}}, "row_rule": {"rule": "orphan", "column": "Place", "values": values}}
        out = lc.apply_pass({"units": [u], "partial": False, "unit_keys": [f"counts|{w.day(n)}"]})
        return out, lc.store.incidents("check_id=? AND period=?", (ORPHAN, w.day(n)))[0]
    out, inc = next_day(5, ["Upton"])
    if inc["backlog"]:
        lc.store.update_incident(inc["incident_id"], backlog=0)
        assert lc._known_already([lc.store.incident(inc["incident_id"])]) == []
        inc = lc.store.incident(inc["incident_id"])
    assert not out.heal_jobs and inc["status"] == S.RESOLVED and w.day(0) in inc["reason"] and inc["proposal_id"] == "p_1"
    out, other = next_day(6, ["Upton", "Whitby"])                            # a value nobody explained goes its usual way
    assert lc._known_already([other]) == [other]
    lc.fine_from_now_on(first["incident_id"], "new places", ME)
    (rec,) = N.active(w.root).values()
    assert rec["fine"] == {"values": ["Seaham", "Upton"]} and N.explained(w.root) == []
