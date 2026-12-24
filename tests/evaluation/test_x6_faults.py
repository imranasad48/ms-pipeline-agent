"""The fault tool in a workspace no evaluation knows (brief X6, stage 6): the cases are worked out from the
workspace's own sources, the real detection sees each, and the answer key stays with the scorer."""
import json
import os
import sys

import pytest

from pipeline_agent.detection import __main__ as DM
from pipeline_agent.evaluation import __main__ as EM
from pipeline_agent.evaluation import demo
from pipeline_agent.evaluation import faults as F
from pipeline_agent.evaluation import settings as S
from tests.lifecycle.test_bikeshare_lifecycle import Sys


@pytest.fixture
def bikes(tmp_path, monkeypatch):
    """The bike-share workspace, no evaluation at all."""
    for m in ("trips", "trips.pipeline"):
        sys.modules.pop(m, None)
    monkeypatch.setenv("PIPELINE_AGENT_HOME", str(tmp_path / "home")) if "PIPELINE_AGENT_HOME" in os.environ else None
    monkeypatch.setattr(S, "HOME", None)
    monkeypatch.setattr(S, "RESULTS_DIR", None)
    s = Sys(tmp_path / "sys")
    assert DM.main(["learn", "--workspace", str(s.ws.root)]) == 0   # as every set-up workspace has
    monkeypatch.setattr(demo, "_ws", lambda: s.ws)
    yield s
    s.stop()
    for m in ("trips", "trips.pipeline"):
        sys.modules.pop(m, None)


def test_the_list_names_the_workspaces_own_sources_and_says_why_a_fault_does_not_apply(bikes):
    plan = {c.type: c for c in F.plan(bikes.ws)}
    own = set(F.context(bikes.ws)["specs"])
    assert len(plan) == len(F.TYPES) and all(c.source_id in own for c in plan.values() if c.applies)
    assert sum(c.applies for c in plan.values()) >= 10
    for c in plan.values():
        assert c.applies or len(c.why) > 15                       # a reason in words, never an empty one
    text = demo.list_cases()
    assert "fit the sources of bike" in text and "do not apply here:" in text and "nothing is injected now" in text
    assert "supply" not in text


@pytest.mark.parametrize("part", range(3))
def test_the_real_detection_sees_every_fault_that_applies(bikes, part):
    fit = [c for c in F.plan(bikes.ws) if c.applies and c.sees][part::3]
    assert fit
    bikes.detect()
    old = {i["incident_id"] for i in bikes.store.incidents()}
    wrong = {}
    for c in fit:
        demo.inject(c.type)
        bikes.detect()
        now = [i for i in bikes.store.incidents() if i["source_id"] == c.source_id and (i["incident_id"] not in old or i["status"] != "resolved")]
        if not any(i["check_id"].startswith(c.sees) for i in now):
            wrong[c.type] = [i["check_id"] for i in now]
        assert "verified: all" in demo.restore()
        bikes.detect()
        old = {i["incident_id"] for i in bikes.store.incidents()}
    assert not wrong


def test_the_answer_key_is_outside_the_workspace_and_the_data_under_a_restricted_name(bikes, monkeypatch, tmp_path):
    from pipeline_agent import workspaces as WL
    said = demo.inject("dq_duplicate_rows")
    [key] = list((WL.home() / "answer_keys").rglob("*.json"))
    doc = json.loads(key.read_text())
    assert doc["type"] == "dq_duplicate_rows" and doc["rows"] >= 1 and doc["keys"]
    assert key.name.startswith("error_manifest")
    for root in (bikes.ws.root, bikes.world.root):
        assert root.resolve() not in key.resolve().parents
        assert not [p for p in root.rglob("error_manifest*")]
    active = (bikes.ws.state / "demo" / "active.json").read_text()
    assert "keys" not in json.loads(active) and str(key) not in said and str(key) not in active
    demo.restore()


def test_a_source_can_be_named_and_a_fault_that_does_not_fit_is_refused_with_its_reason(bikes):
    before = demo.snapshot(bikes.ws)
    no = next(c for c in F.plan(bikes.ws) if not c.applies)
    with pytest.raises(SystemExit, match="does not apply here"):
        demo.inject(no.type)
    with pytest.raises(SystemExit, match="no case for"):
        demo.inject("t_nothing")
    assert demo.snapshot(bikes.ws) == before
    demo.inject("dq_duplicate_rows", source="rides")
    [f] = json.loads((bikes.ws.state / "demo" / "active.json").read_text())["files"]
    assert "rides" in f["file"]
    demo.restore()
    assert demo.snapshot(bikes.ws) == before


def test_before_anything_was_learned_the_reason_says_so(bikes):
    import shutil
    shutil.rmtree(bikes.ws.learned)
    c = next(c for c in F.plan(bikes.ws) if c.type == "iot_flatline")
    assert not c.applies and "has not learned yet" in c.why


def test_demo_list_needs_no_evaluation_folder(bikes, capsys):
    assert not EM.main(["demo", "list"])
    assert "kinds of fault fit" in capsys.readouterr().out


def test_an_evaluation_about_other_sources_does_not_give_this_workspace_its_cases(bikes, monkeypatch, tmp_path):
    monkeypatch.setattr(S, "RESULTS_DIR", tmp_path)
    monkeypatch.setattr(demo, "cases", lambda: ({"t": {"type": "t", "mode": "detected", "source_id": "elsewhere"}}, {}, tmp_path))
    assert demo.evaluated(bikes.ws) is None
    monkeypatch.setattr(demo, "cases", lambda: ({"t": {"type": "t", "mode": "detected", "source_id": "rides"}}, {}, tmp_path))
    assert demo.evaluated(bikes.ws)[0]["t"]["source_id"] == "rides"
