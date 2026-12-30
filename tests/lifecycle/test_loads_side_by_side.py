"""Brief T3: a proposal's test loads run side by side and are started ahead of need. The proof is
the same proof: a wrong fix, a containment of the wrong rows and a deviation that reaches the table
are still refused, with one load at a time (as before) and with two."""
from __future__ import annotations

import json
import sys
import threading
import time

import pytest

from pipeline_agent.healing import checks as CK
from pipeline_agent.healing import heal as HL
from pipeline_agent.runtime.storage import workspace as SW
from tests.lifecycle.test_bikeshare_lifecycle import RENAMED, alias_agent, rename
from tests.lifecycle.test_bikeshare_outcomes import Sys2, _contract, _decide, _rewrite, _tried


@pytest.fixture(params=[1, 3], ids=["one load at a time", "three loads at once"])
def system(tmp_path, request):
    for m in ("trips", "trips.pipeline"):
        sys.modules.pop(m, None)
    s = Sys2(tmp_path)
    s.agent_ran = False
    s.svc.settings.loads_at_once = request.param
    s.detect()
    yield s
    s.stop()
    for m in ("trips", "trips.pipeline"):
        sys.modules.pop(m, None)


def _validation(s, inc) -> dict:
    [p] = list(s.svc.settings.proposals_dir.glob("p-*"))
    return json.loads((p / "validation.json").read_text())


def _nothing_left_in_the_test_area(s) -> bool:
    return not [x for x in SW.scopes(s.ws) if x.startswith("p_")]


def test_the_default_is_three_loads_at_once(tmp_path):
    for m in ("trips", "trips.pipeline"):
        sys.modules.pop(m, None)
    s = Sys2(tmp_path)
    try:
        assert s.svc.settings.loads_at_once == 3 and s.ws.limits["test_loads_at_once"] == 3
    finally:
        s.stop()


def test_a_right_fix_is_ready_and_its_load_of_all_files_is_compared_with_live(system):
    s = system
    s.af.trigger("trips", "first")
    s.agent = alias_agent
    rename(s.rides())
    s.detect()
    s.work()
    inc = s.inc(RENAMED)
    assert inc["status"] == "proposal_ready", inc["reason"]
    root = s.svc.settings.proposals_dir / inc["proposal_id"]
    assert (root / "preview_compare.json").exists()                 # started ahead or not: the same evidence
    base = json.loads((root / "baseline.json").read_text())
    assert base["control"] and base["control_mode"] in ("removed", "emptied_source", "reduced_source")   # the agent's case has it
    assert "loaded from ALL the files" in (root / "proposal.md").read_text()
    assert f"{SW.scope_name(inc['proposal_id'])}__preview" in SW.scopes(s.ws)   # kept for the approval


def wrong_table_agent(settings, case):
    """Reads the renamed column, and also builds a wrong table: every ride's minutes negative."""
    alias_agent(settings, case)
    p = case.staging / "pipelines" / "trips" / "pipeline.py"
    old = '    return table[["ride_ref", '
    assert p.read_text().count(old) == 1
    p.write_text(p.read_text().replace(old, '    table["minutes"] = -table["minutes"].abs() - 1\n' + old))
    return {"ok": True, "error": None}


def test_a_fix_that_builds_a_wrong_table_is_never_ready_and_its_load_of_all_files_is_dropped(system):
    s = system
    s.af.trigger("trips", "first")
    s.agent = wrong_table_agent
    rename(s.rides())
    s.detect()
    s.work()
    inc = s.inc(RENAMED)
    assert inc["status"] == "heal_failed", inc["reason"]
    v = _validation(s, inc)
    assert v["verdict"] == "FAILED_VALIDATION" and v["after"]["validate:minutes_not_negative"] == "fail"
    assert "validate:minutes_not_negative" in v["regressions"] + v["unmasked_failures"]
    assert _nothing_left_in_the_test_area(s)                        # the load started ahead went with the rest
    assert not [t for t in threading.enumerate() if t.name.startswith("test-load-")]


def _contain_other_rows(settings, case):
    # the findings select the rides with negative minutes; this rule sets aside short rides too
    _contract(case, lambda raw: raw.update(quarantine=[
        {"id": "impossible_minutes", "source": "rides", "rule": "out_of_range", "column": "minutes",
         "max_fraction": 0.9, "min": 12}]), "set aside rides with impossible minutes")
    return _decide(case, "CONTAIN", "a few rides carry negative minutes")


def test_a_containment_of_other_rows_than_the_findings_select_is_never_ready(system):
    s = system
    s.af.trigger("trips", "first")
    rows = _rewrite(s, lambda rows: [r.update(minutes=-7) for r in rows[4:7]])
    assert [r for i, r in enumerate(rows) if 0 <= r["minutes"] < 12 and i not in (4, 5, 6)], "the fixture has short rides"
    s.detect()
    inc = s.inc("value_range.out_of_bounds:minutes")
    s.agent = _contain_other_rows
    s.work()
    inc = s.inc(inc["check_id"])
    assert _tried(s, inc), inc["reason"]
    v = _validation(s, inc)
    proof = v["proofs"]["containment"]
    assert proof["ok"] is False and proof["expected"] != proof["quarantined"]
    assert "not exactly the rows" in proof["why"]
    assert v["after"]["contain:exactly_the_failing_rows"] == "fail"
    assert f"{SW.scope_name(inc['proposal_id'])}__preview" in SW.scopes(s.ws)       # tried: a person may still approve it
    s.svc.reject_proposal(inc["proposal_id"], "not these rows")
    assert _nothing_left_in_the_test_area(s)                                        # and once it is refused, nothing stays
    assert not [t for t in threading.enumerate() if t.name.startswith("test-load-")]


def test_a_deviation_that_reaches_the_table_is_not_closed_by_triage(system):
    s = system
    s.af.trigger("trips", "first")
    _rewrite(s, lambda rows: [r.update(minutes=-7) for r in rows[4:7]])
    s.detect()
    inc = s.inc("value_range.out_of_bounds:minutes")
    s.agent = lambda settings, case: _decide(case, "ESCALATE", "cannot tell")
    s.work()
    assert s.agent_ran                                              # triage did not say "no change needed"
    assert s.inc(inc["check_id"])["status"] != "resolved"


# ------------------------------------------------------------------ the pieces
class _S:
    def __init__(self, n):
        self.loads_at_once = n


def test_together_runs_every_job_and_raises_only_when_all_have_ended():
    done = []

    def slow():
        time.sleep(0.3)
        done.append("slow")
        return "slow"

    def bad():
        raise RuntimeError("no")
    assert CK.together(_S(2), slow, lambda: "quick") == ["slow", "quick"]
    done.clear()
    with pytest.raises(RuntimeError):
        CK.together(_S(2), bad, slow)
    assert done == ["slow"]                                         # the other load was not left running
    order = []
    CK.together(_S(1), lambda: order.append(1), lambda: order.append(2))
    assert order == [1, 2]


def test_no_more_loads_run_at_the_same_moment_than_the_setting_allows():
    s, now, most = _S(2), [0], [0]
    lock = threading.Lock()

    def load():
        with CK.slot(s):
            with lock:
                now[0] += 1
                most[0] = max(most[0], now[0])
            time.sleep(0.15)
            with lock:
                now[0] -= 1
    CK.together(s, *[load] * 5)
    assert most[0] == 2


def test_a_load_started_ahead_answers_only_for_exactly_its_inputs(tmp_path):
    calls = []

    def run(settings, root, pid, steps, data, work, tag, rewrite=None):
        calls.append((tag, rewrite.read_text() if rewrite else None))
        return {"results": {"step:load": "pass"}, "by": len(calls)}
    plan = tmp_path / "plan.json"
    plan.write_text("[1]")
    a = CK.Ahead(_S(2), run)
    a.start(None, "root", "p", [], "data", tmp_path, "without_rows", rewrite=plan)
    assert a.run(None, "root", "p", [], "data", tmp_path, "without_rows", rewrite=plan)["by"] == 1
    assert len(calls) == 1                                          # asked for what was started: not run twice
    a.start(None, "root", "p", [], "data", tmp_path, "without_rows", rewrite=plan)
    plan.write_text("[2]")                                          # another plan: another load
    assert a.run(None, "root", "p", [], "data", tmp_path, "without_rows", rewrite=plan)["by"] == 3
    assert calls[-1] == ("without_rows", "[2]")
    one = CK.Ahead(_S(1), run)
    one.start(None, "root", "p", [], "data", tmp_path, "x")
    assert len(calls) == 3                                          # one at a time: nothing starts ahead


def test_a_load_started_ahead_that_fails_fails_where_its_result_is_asked(tmp_path):
    def run(*a, **k):
        raise TimeoutError("the load took too long")
    a = CK.Ahead(_S(2), run)
    a.start(None, "root", "p", [], "data", tmp_path, "patched")
    with pytest.raises(TimeoutError):
        a.run(None, "root", "p", [], "data", tmp_path, "patched")


def test_a_run_told_to_stop_ends_with_what_it_started(tmp_path):
    from pipeline_agent.generation import validate as V
    stop = threading.Event()
    threading.Timer(0.5, stop.set).start()
    t0 = time.monotonic()
    got = V._run_until([sys.executable, "-c", "import time; time.sleep(60)"], None, str(tmp_path), 120, stop)
    assert got is None and time.monotonic() - t0 < 10
    done = V._run_until([sys.executable, "-c", "print('ok')"], None, str(tmp_path), 120, threading.Event())
    assert done.returncode == 0 and done.stdout.strip() == "ok"
    with pytest.raises(Exception, match="timed out"):
        V._run_until([sys.executable, "-c", "import time; time.sleep(60)"], None, str(tmp_path), 0.5, threading.Event())


def test_a_dropped_load_of_all_files_never_takes_a_place(monkeypatch):
    ran = []
    monkeypatch.setattr(HL, "full_load", lambda settings, case, stop=None: ran.append(1) or CK.slot(settings, stop).__enter__())
    monkeypatch.setattr(CK.Places, "LATER_S", 30.0)
    f = HL.FullLoadAhead(_S(7), None, later=True)
    time.sleep(0.3)
    f.drop()
    assert ran == [1] and not f.thread.is_alive() and isinstance(f.box.get("error"), CK.Stopped)


def test_a_load_that_can_wait_lets_the_loads_the_verdict_waits_for_go_first(monkeypatch):
    monkeypatch.setattr(CK.Places, "LATER_S", 0.2)
    places, order = CK.Places(1), []
    places.take()                                                   # the only place is taken

    def want(name, later):
        places.take(later=later)
        order.append(name)
        time.sleep(0.05)
        places.give()
    later = threading.Thread(target=want, args=("control", True))
    later.start()
    time.sleep(0.5)                                                 # the control has waited longest
    first = threading.Thread(target=want, args=("patched", False))
    first.start()
    time.sleep(0.2)
    places.give()
    later.join(), first.join()
    assert order == ["patched", "control"]


def test_a_load_started_ahead_and_not_asked_for_is_ended(tmp_path):
    seen = {}

    def run(settings, root, pid, steps, data, work, tag, rewrite=None, stop=None):
        seen["started"] = True
        seen["stopped"] = stop.wait(20)
        raise CK.Stopped()
    a = CK.Ahead(_S(2), run)
    a.start(None, "root", "p", [], "data", tmp_path, "control")
    time.sleep(0.2)
    assert a.started("control")
    t0 = time.monotonic()
    a.drop("control")
    assert seen == {"started": True, "stopped": True} and time.monotonic() - t0 < 5 and not a.started("control")


def test_the_process_of_a_load_told_to_stop_is_ended(tmp_path):
    stop = threading.Event()
    threading.Timer(0.5, stop.set).start()
    t0 = time.monotonic()
    with pytest.raises(CK.Stopped):
        CK._child([sys.executable, "-c", "import time; time.sleep(60)"], None, 120, stop)
    assert time.monotonic() - t0 < 10
    assert CK._child([sys.executable, "-c", "print('ok')"], None, 120, threading.Event()).stdout.strip() == "ok"


def test_no_change_is_decided_without_the_control_and_by_the_same_two_loads(system, monkeypatch):
    s = system
    s.af.trigger("trips", "first")
    _rewrite(s, lambda rows: rows.reverse())                        # reaches no table: triage closes it
    s.detect()
    real, ended = HL.run_pipeline, []

    def spy(settings, root, pid, steps, data, work, tag, rewrite=None, stop=None):
        res = real(settings, root, pid, steps, data, work, tag, rewrite=rewrite, stop=stop)
        ended.append(tag)
        return res
    monkeypatch.setattr(HL, "run_pipeline", spy)
    s.work()
    assert not s.agent_ran
    # the proof's two loads ran to their end, then the same two over the whole table (brief X6, 1.4: "nothing
    # needed to change" is said only when it holds for the whole table); the control was never among them
    assert sorted(ended) == ["baseline", "counterfactual", "whole_as_delivered", "whole_without"]
    [rec] = [json.loads(p.read_text()) for p in HL.triage_dir(s.svc.settings).glob("*.json")]
    assert rec["outcome"] == "no_change" and rec["comparison"]["equal"]
    assert _nothing_left_in_the_test_area(s)                        # also nothing of a control that was ended
    assert not [t for t in threading.enumerate() if t.name.startswith("test-load-")]
