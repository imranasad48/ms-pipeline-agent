"""Where a heal's seconds go (brief T3): spans are recorded only when asked for, by every process
of the chain into one file, and never fail the work they time."""
from __future__ import annotations

import json
import subprocess
import sys
from pathlib import Path

import pytest

from pipeline_agent import timeline as TL


def test_nothing_is_recorded_unless_a_file_is_named(tmp_path, monkeypatch):
    monkeypatch.delenv(TL.ENV, raising=False)
    with TL.span("dbt: run") as note:
        note["built"] = ["t"]
    TL.mark("agent: says")
    assert not TL.on() and not list(tmp_path.iterdir())


def test_spans_of_a_process_and_of_the_processes_it_starts_land_in_one_file(tmp_path, monkeypatch):
    f = tmp_path / "timeline.jsonl"
    monkeypatch.setenv(TL.ENV, str(f))
    with TL.span("test load", tag="patched"):
        subprocess.run([sys.executable, "-c",
                        "from pipeline_agent import timeline as TL\n"
                        "with TL.span('dbt: run') as n:\n    n['built'] = ['cleaned_a', 'ready_b']\n"],
                       env={**TL.env_for("patched"), "PYTHONPATH": str(Path(TL.__file__).resolve().parents[1])},
                       check=True)
    TL.mark("agent: tool call", tool="Read")
    ev = TL.read(f)
    assert [e["what"] for e in ev] == ["test load", "dbt: run", "agent: tool call"]
    inner = ev[1]
    assert inner["run"] == "patched" and inner["pid"] != ev[0]["pid"] and ev[0]["t0"] <= inner["t0"] <= inner["t1"] <= ev[0]["t1"]
    s = TL.summary(ev)
    assert s["builds"] == {"cleaned_a": 1, "ready_b": 1} and set(s["runs"]) == {"patched"}
    assert set(s["by_kind"]) == {"test load", "dbt", "agent"}
    text = TL.render(ev, min_seconds=0)
    assert "tables built: cleaned_a x1, ready_b x1" in text and "agent: tool call" in text


def test_a_failing_step_is_timed_and_still_fails_and_a_file_that_cannot_be_written_is_ignored(tmp_path, monkeypatch):
    f = tmp_path / "timeline.jsonl"
    monkeypatch.setenv(TL.ENV, str(f))
    with pytest.raises(ValueError):
        with TL.span("phase: validate"):
            raise ValueError("no")
    assert json.loads(f.read_text())["error"] == "ValueError"
    monkeypatch.setenv(TL.ENV, str(tmp_path / "no" / "such" / "folder" / "t.jsonl"))
    with TL.span("phase: load"):
        pass                                                        # the work goes on
    assert TL.read(tmp_path / "missing.jsonl") == [] and TL.render([]) == "nothing was recorded"
