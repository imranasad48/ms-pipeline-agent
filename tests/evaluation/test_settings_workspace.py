"""The workspace an evaluation evaluates is the one the command runs in (brief T2: a run from a copy
of a workspace evaluated the workspace named in evaluation.yaml instead, without saying so)."""
from __future__ import annotations

from pipeline_agent import workspace as W
from pipeline_agent.evaluation import settings as S


def test_the_workspace_the_command_runs_in_is_evaluated_and_evaluation_yaml_is_the_default(tmp_path, monkeypatch):
    data = tmp_path / "data"
    data.mkdir()
    named = W.init(tmp_path / "named", data, git=False)
    here = W.init(tmp_path / "copy", data, git=False)
    home = tmp_path / "evaluation"
    home.mkdir()
    (home / "evaluation.yaml").write_text(f"workspace: {named.root}\n")
    saved = {k: getattr(S, k) for k in ("HOME", "WORKSPACE", "RESULTS_DIR", "SCENARIOS_DIR", "MAPPING_PATH",
                                        "GENERATOR_DIR", "DEFAULT_SEED", "DEFAULT_END_DATE")}
    try:
        monkeypatch.chdir(tmp_path)
        monkeypatch.delenv("PA_WORKSPACE", raising=False)
        monkeypatch.delenv("PA_EVALUATION_DIR", raising=False)
        S.configure(home)
        assert S.WORKSPACE == named.root                      # outside any workspace: evaluation.yaml's
        monkeypatch.setenv("PA_WORKSPACE", str(here.root))
        S.configure(home)
        assert S.WORKSPACE == here.root                       # inside one: that one
    finally:
        for k, v in saved.items():
            setattr(S, k, v)
