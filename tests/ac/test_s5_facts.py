"""What is said about a change of columns is a fact that shows something: values which many columns hold show nothing
about any one of them. And a question to the owner is not told as a refusal."""
from __future__ import annotations

import json
from types import SimpleNamespace

from pipeline_agent import plain as P


def seen(*pairs):
    return {"per_file": {"f.csv": {"gone": sorted({g for g, _, _, _ in pairs}), "new": sorted({n for _, n, _, _ in pairs}),
                                   "share_values": [{"gone": g, "new": n, "same": s, "of": o} for g, n, s, o in pairs]}}}


def test_a_pair_that_stands_alone_is_named():
    said = P.columns_changed(seen(("town", "place", 9, 9), ("amount", "total", 7, 8)))
    assert "place holds the values town held." in said and "total holds 7 of the 8 different values amount held." in said
    assert "which is which" not in said


def test_values_that_several_columns_hold_name_no_pair():
    said = P.columns_changed(seen(("low", "min_a", 9, 9), ("low", "min_b", 9, 9), ("high", "min_a", 8, 9), ("town", "place", 5, 5)))
    assert "place holds the values town held." in said
    assert "min_a holds" not in said and "min_b holds" not in said
    assert "2 of the new columns hold values that several columns hold, so the values do not show which is which." in said


def test_a_question_to_the_owner_is_not_told_as_a_refusal(tmp_path):
    from pipeline_agent.dashboard.ui.model import World
    me = SimpleNamespace(paths=SimpleNamespace(proposals=tmp_path / "proposals"))
    d = tmp_path / "p-1"
    d.mkdir()
    (d / "validation.json").write_text("{}")
    (d / "decision.json").write_text(json.dumps({"decision": "ESCALATE", "decisions": ["Which of the two counts?"]}))
    assert "depends on your answer" in World.trial_why(me, "p-1")
    (d / "decision.json").write_text(json.dumps({"decision": "ESCALATE"}))
    assert "not something a change to the pipeline can fix" in World.trial_why(me, "p-1")
