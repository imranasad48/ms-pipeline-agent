"""Brief AC2, stage 3: an answer an agent wrote is found, also when its shell stood in another folder when it wrote it."""
from __future__ import annotations

import json
import os
from types import SimpleNamespace

import anyio


def test_an_answer_written_below_the_folder_the_shell_stood_in_is_brought_home(tmp_path):
    from pipeline_agent.agent_end import at_home
    old = tmp_path / "case" / "earlier" / "agent_out"
    old.mkdir(parents=True)
    (old / "decision.json").write_text("of an earlier run")                       # there before: no answer
    there = at_home(tmp_path, "agent_out/decision.json", "agent_out/diagnosis.md")
    assert not there()
    new = tmp_path / "case" / "files" / "agent_out"
    new.mkdir(parents=True)
    (new / "decision.json").write_text("the answer")
    (new / "diagnosis.md").write_text("why")
    (new.parent / "decision.json").write_text("another file of that name")
    assert there() and (tmp_path / "agent_out" / "decision.json").read_text() == "the answer"
    assert (tmp_path / "agent_out" / "diagnosis.md").read_text() == "why" and (old / "decision.json").exists()


def test_an_answer_at_its_place_is_left_alone(tmp_path):
    from pipeline_agent.agent_end import at_home
    there = at_home(tmp_path, "note.json")
    (tmp_path / "x").mkdir()
    (tmp_path / "note.json").write_text("here")
    (tmp_path / "x" / "note.json").write_text("there")
    assert there() and (tmp_path / "note.json").read_text() == "here"


def test_the_repair_agents_decision_counts_wherever_its_shell_stood(tmp_path, monkeypatch):
    """Seen: the agent looked at the files in their folder and wrote its answer from there."""
    from pipeline_agent.healing import agent as A
    staging = tmp_path / "staging"
    (staging / "case" / "raw_files").mkdir(parents=True)
    (staging / "agent_out").mkdir()

    async def query(prompt, options):
        d = staging / "case" / "raw_files" / "agent_out"
        os.makedirs(d)
        (d / "decision.json").write_text(json.dumps({"decision": "NO_CHANGE"}))
        yield type("ResultMessage", (), {"content": []})()
    monkeypatch.setattr(A, "query", query)
    monkeypatch.setattr(A, "build_prompts", lambda s, c: ("", ""))
    monkeypatch.setattr(A, "containment", lambda s, c: SimpleNamespace(options=lambda *a, **k: None, log=[]))
    got = anyio.run(A.run_agent, None, SimpleNamespace(staging=staging, root=tmp_path))
    assert got["ok"] and json.loads((staging / "agent_out" / "decision.json").read_text())["decision"] == "NO_CHANGE"
