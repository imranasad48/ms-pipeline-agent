"""Brief AC2, stage 1: two changes that wait at the same moment can both be approved. Invented data: rides, whose new files
bring two new columns."""
from __future__ import annotations

import json

import pytest
import yaml

from pipeline_agent import state as S
from pipeline_agent.healing import forward as FW
from pipeline_agent.healing import proposals as PR
from tests.ac.test_s3_answers import ME, life, orphan  # noqa: F401  (fixture)

BASE = """select
  r.ride_ref,
  r.minutes
from {{ ref('cleaned_rides') }} r
"""


def test_two_columns_at_the_end_of_one_query_both_stand():
    live = BASE.replace("r.minutes\n", "r.minutes,\n  r.helmet\n")
    mine = BASE.replace("r.minutes\n", "r.minutes,\n  r.basket\n").replace("from {{", "from  {{")
    assert " ".join(FW.text(BASE, live, mine).split()) == \
        "select r.ride_ref, r.minutes, r.helmet, r.basket from {{ ref('cleaned_rides') }} r"
    assert FW.text(BASE, live, live) == live and FW.text(BASE, BASE, mine) == mine


def test_one_place_with_two_contents_is_nobodys_guess():
    with pytest.raises(FW.Clash):
        FW.text(BASE, BASE.replace("r.minutes", "r.minutes * 60"), BASE.replace("r.minutes", "round(r.minutes, 0)"))
    with pytest.raises(FW.Clash):
        FW.value({"a": {"max": 5}}, {"a": {"max": 6}}, {"a": {"max": 7}})
    with pytest.raises(FW.Clash):
        FW.value({"a": 1, "b": 2}, {"a": 1}, {"a": 1, "b": 3})


def test_a_contract_takes_what_both_added():
    base = {"version": 3, "sources": [{"id": "rides", "expected_schema": {"ref": "string"}}],
            "validation_checks": [{"id": "cols", "params": {"columns": ["ref"]}}, {"id": "old", "params": {}}]}
    live, mine = json.loads(json.dumps(base)), json.loads(json.dumps(base))
    live["version"] = mine["version"] = 4
    live["sources"][0]["expected_schema"]["helmet"] = "string"
    mine["sources"][0]["expected_schema"]["basket"] = "int64"
    live["validation_checks"][0]["params"]["columns"].append("helmet")
    mine["validation_checks"][0]["params"]["columns"].append("basket")
    del mine["validation_checks"][1]
    mine["validation_checks"].append({"id": "new", "params": {}})
    got = FW.value(base, live, mine)
    assert got == {"version": 5, "sources": [{"id": "rides", "expected_schema": {"ref": "string", "helmet": "string", "basket": "int64"}}],
                   "validation_checks": [{"id": "cols", "params": {"columns": ["ref", "helmet", "basket"]}}, {"id": "new", "params": {}}]}


class Two:
    """Two proposals of one table made from the same files, with the validation and the installation stood in for."""

    def __init__(self, tmp_path, monkeypatch, first=("minutes\n", "minutes,\n  helmet\n"), second=("minutes\n", "minutes,\n  basket\n"),
                 passes=True):
        self.ws, self.tried = tmp_path / "ws", []
        for d in ("contracts", "pipelines/rides/models", "proposals"):
            (self.ws / d).mkdir(parents=True)
        self.c, self.m = "contracts/rides.yaml", "pipelines/rides/models/rides.sql"
        (self.ws / self.c).write_text(yaml.safe_dump({"version": 1, "columns": ["minutes"]}))
        (self.ws / self.m).write_text("select\n  minutes\nfrom x\n")
        from pipeline_agent.healing.settings import Settings
        ws = self.ws

        class Place(Settings):
            def live_path(self, rel):
                return ws / rel
        self.settings = Place(repo_root=ws, data_root=ws, incidents_db=ws / "i.db", warehouse_db=ws / "w.db",
                              proposals_dir=ws / "proposals", contracts_dir=ws / "contracts")
        for pid, (old, new), col in (("p1", first, "helmet"), ("p2", second, "basket")):
            root = self.settings.proposals_dir / pid
            for base in ("originals", "staging"):
                for r in (self.c, self.m):
                    (root / base / r).parent.mkdir(parents=True, exist_ok=True)
                    (root / base / r).write_text((self.ws / r).read_text())
            (root / "staging" / self.m).write_text((self.ws / self.m).read_text().replace(old, new))
            (root / "staging" / self.c).write_text(yaml.safe_dump({"version": 2, "columns": ["minutes", col]}))
            (root / "case.json").write_text(json.dumps({"runtime": True, "pipeline_id": "rides", "live_files": [self.c, self.m],
                                                        "original_sha256": {r: PR.fingerprint(self.ws / r) for r in (self.c, self.m)}}))
            PR.update_index(self.settings, pid, status=PR.READY)

        def validate(settings, root, pid):
            self.tried.append((root.name, (root / "staging" / self.m).read_text()))
            if not passes and root.name == "p2":
                raise SystemExit("the staged pipeline does not pass validation")

        def install(settings, root, pid, checked=False):
            for r in (self.c, self.m):
                (self.ws / r).write_text((root / "staging" / r).read_text())
        monkeypatch.setattr(PR, "validate_runtime_proposal", validate)
        monkeypatch.setattr(PR, "install_runtime_proposal", install)


def test_both_approvals_go_in_and_the_second_is_tried_as_it_will_be(tmp_path, monkeypatch):
    t = Two(tmp_path, monkeypatch)
    PR.apply_proposal(t.settings, "p1")
    PR.apply_proposal(t.settings, "p2")
    assert " ".join((t.ws / t.m).read_text().split()) == "select minutes, helmet, basket from x"
    assert yaml.safe_load((t.ws / t.c).read_text()) == {"version": 3, "columns": ["minutes", "helmet", "basket"]}
    assert t.tried[-1][0] == "p2" and "helmet" in t.tried[-1][1]                   # what was tried is what was installed
    assert "helmet" not in (t.settings.proposals_dir / "p2" / "as_proposed" / t.m).read_text()


@pytest.mark.parametrize("how", ["they clash", "together they fail"])
def test_a_second_approval_that_does_not_fit_is_worked_out_again_by_itself(tmp_path, monkeypatch, how):
    t = Two(tmp_path, monkeypatch, passes=how != "together they fail",
            **({"second": ("minutes\n", "minutes * 60\n"), "first": ("minutes\n", "minutes / 60\n")} if how == "they clash" else {}))
    asked = []

    class Life:
        def applied(self, *a, **k):
            pass

        def worked_out_again(self, pid, why, decided):
            asked.append((pid, why))
            return ["job"]
    PR.apply_proposal(t.settings, "p1", lifecycle=Life())
    before = (t.ws / t.m).read_text()
    with pytest.raises(SystemExit, match="worked out again now") as ex:
        PR.apply_proposal(t.settings, "p2", lifecycle=Life())
    assert asked and asked[0][0] == "p2" and "force-drift" not in str(ex.value) and (t.ws / t.m).read_text() == before


def test_the_same_is_asked_again_in_the_same_words(life):  # noqa: F811
    lc, w = life
    inc = orphan(lc, w, 0, ["Upton"])
    lc.store.transition(inc["incident_id"], S.PROPOSAL_READY, "test", proposal_id="p-9")
    lc._own(inc, "instruction", ME, instruction="Load the new column `basket`.", pressed="Load it", tables=["p"])
    jobs = lc.worked_out_again("p-9", "both change x", ME)
    now = lc.store.incident(inc["incident_id"])
    assert len(jobs) == 1 and now["status"] == S.HEAL_QUEUED and now["proposal_id"] is None
    own = lc.owned(now)
    assert own["instruction"].startswith("Load the new column `basket`.") and own["pressed"] == "Load it" and own["tables"] == ["p"]
    assert lc.worked_out_again("p-9", "again", ME) == []
