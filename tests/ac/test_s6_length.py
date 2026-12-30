"""The checks of a wide source are long: no load depends on their text fitting into one argument or one query."""
from __future__ import annotations

import subprocess

from pipeline_agent.dbt import checking as CHK
from pipeline_agent.runtime import metadata as M
from tests.dbt.test_dbt_affordable import DAYS, DbtRig

ONE_ARGUMENT = 128 * 1024                                          # what Linux takes, where the loads run


def _long(rig, n: int, letters: int) -> None:
    """``n`` checks of the business, each with a query of so many letters."""
    import yaml
    f = rig.contracts / "trips.yaml"
    doc = yaml.safe_load(f.read_text())
    for i in range(n):
        name = f"long_{i}"
        doc["validation_checks"].append({"id": name, "type": "custom", "description": "a long one"})
        (rig.pipes / "trips" / "tests" / f"{name}.sql").write_text(
            "select * from {{ ref('trips') }} where minutes < 0\n/* " + "x" * letters + " */\n")
    f.write_text(yaml.safe_dump(doc, sort_keys=False))


def _started(monkeypatch) -> list:
    seen, real = [], subprocess.run

    def run(cmd, *a, **k):
        seen.append([str(x) for x in cmd])
        return real(cmd, *a, **k)
    monkeypatch.setattr(subprocess, "run", run)
    return seen


def test_long_checks_travel_through_no_argument(tmp_path, monkeypatch):
    rig = DbtRig(tmp_path, days=DAYS)
    _long(rig, 2, 90_000)
    seen = _started(monkeypatch)
    res = rig.run()
    assert res["ok"], res["errors"]
    assert max(len(x) for cmd in seen for x in cmd) < ONE_ARGUMENT
    run = M.latest_run(rig.loc.warehouse, "trips")
    assert {c["check_id"]: c["passed"] for c in run["checks"]}["long_1"]


def test_checks_too_long_for_one_query_are_asked_in_several(tmp_path, monkeypatch):
    rig = DbtRig(tmp_path, days=DAYS)
    _long(rig, 4, 60_000)
    monkeypatch.setattr(CHK, "QUERY_MAX", 150_000, raising=False)
    asked = []
    real = CHK._show
    monkeypatch.setattr(CHK, "_show", lambda project, sql, *a: (asked.append(len(sql)), real(project, sql, *a))[1])
    res = rig.run()
    assert res["ok"], res["errors"]
    assert len(asked) == 2 and max(asked) <= 150_000
    run = M.latest_run(rig.loc.warehouse, "trips")
    assert {f"long_{i}" for i in range(4)} <= {c["check_id"] for c in run["checks"] if c["passed"]}


def test_a_check_longer_than_the_limit_is_asked_by_itself():
    got = CHK.together("bigquery", {"a": "select 1", "b": "select " + "1" * 900, "c": "select 2", "d": "select 3"}, 600)
    assert [sorted(g) for g in got] == [["a"], ["b"], ["c", "d"]]
