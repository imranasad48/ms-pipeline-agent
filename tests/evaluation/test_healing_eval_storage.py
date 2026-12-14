"""A full healing evaluation removes each case's cloud scratch datasets once the case is judged, and
whatever is left when the report is written (brief T2: left behind, they filled a project's free
storage until a real load was refused). --keep-storage keeps them."""
from __future__ import annotations

import json
from types import SimpleNamespace

from pipeline_agent.evaluation import healing_eval as HE


def _fake(monkeypatch, tmp_path, calls):
    root = tmp_path / "case"
    root.mkdir()
    (root / "plan.json").write_text(json.dumps({}))
    (root / "heal_run.json").write_text("{}")
    ctx = SimpleNamespace(cases_path=tmp_path / "cases.json", base=tmp_path, root=lambda t: root,
                          cases=lambda: {"t1": {}})
    (tmp_path / "clean_pass.json").write_text("{}")
    (tmp_path / "cases.json").write_text("{}")
    monkeypatch.setattr(HE, "Ctx", lambda *a, **k: ctx)
    monkeypatch.setattr(HE, "heal", lambda c, t: calls.append("heal"))
    monkeypatch.setattr(HE, "judge", lambda c, t: calls.append("judge"))
    monkeypatch.setattr(HE, "collect", lambda c, t: calls.append("collect"))
    monkeypatch.setattr(HE, "report", lambda c, t: calls.append("report") or "text")
    monkeypatch.setattr(HE, "remove_case_storage", lambda c, f: calls.append("remove case") or ["x"])
    monkeypatch.setattr(HE, "remove_scratch_storage", lambda c: calls.append("remove rest") or [])


def test_a_full_run_removes_each_cases_storage_once_judged(tmp_path, monkeypatch):
    calls = []
    _fake(monkeypatch, tmp_path, calls)
    assert HE.run(["t1"], cases=tmp_path / "cases.json") == "text"
    assert calls == ["heal", "judge", "remove case", "collect", "report", "remove rest"]


def test_keep_storage_and_single_stages_keep_it(tmp_path, monkeypatch):
    calls = []
    _fake(monkeypatch, tmp_path, calls)
    HE.run(["t1"], cases=tmp_path / "cases.json", keep_storage=True)
    HE.run(["t1"], stage="judge", cases=tmp_path / "cases.json")
    assert "remove case" not in calls and "remove rest" not in calls
