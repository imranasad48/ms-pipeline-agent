"""How dbt is started for a run's tests (brief T3). Compiling the tests and asking the one query
build nothing, so dbt is told not to list the build's datasets first, and the tests are compiled
sixteen at a time. The command that BUILDS is started as it always was."""
from __future__ import annotations

from pipeline_agent.dbt import checking as CHK
from pipeline_agent.dbt import engine as E
from tests.dbt.rig import DbtRig


def test_only_the_commands_that_build_nothing_skip_the_listing(tmp_path, monkeypatch):
    seen = []
    real = E.run_dbt

    def spy(project, command, *a, **k):
        seen.append(list(command))
        return real(project, command, *a, **k)
    monkeypatch.setattr(E, "run_dbt", spy)
    rig = DbtRig(tmp_path, days=2)
    res = rig.run()
    assert all(v == "pass" for k, v in res["results"].items() if k.startswith("step:")), res
    by = {}
    for c in seen:
        by.setdefault(c[0], []).append(c)
    assert by["run"] and all("--no-populate-cache" not in c and "--threads" not in c for c in by["run"])
    [compile_] = by["compile"]
    assert "--no-populate-cache" in compile_ and compile_[compile_.index("--threads") + 1] == str(CHK.COMPILE_THREADS)
    assert by["show"] and all("--no-populate-cache" in c and "--threads" not in c for c in by["show"])
