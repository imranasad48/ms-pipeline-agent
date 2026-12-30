"""An approved change that says a column's few values are written with other words from now on: the check of its values
expects them, on the Rules page and to be taken back (brief AC, stage 3). Invented data."""
from __future__ import annotations

import datetime as dt
import json
from types import SimpleNamespace

import pytest

from pipeline_agent import normal as N
from pipeline_agent.detection.config import load_config
from pipeline_agent.healing import source_change as SC
from pipeline_agent.lifecycle import Lifecycle
from tests.ac.test_s3_promises import LAST, Rig, col, put

CFG = load_config(workspace=False)


def mapped(monkeypatch, old, new, reason="the vendor spells it anew", dtype="string"):
    prof = lambda name, vals, rel: SimpleNamespace(records=[{"size": v} for v in vals], delivered=[name], columns=["size"], bad_values={}, rel=rel)      # noqa: E731
    monkeypatch.setattr(SC, "specs_under", lambda *a: {"sales": SimpleNamespace(expected_schema={"size": dtype}, dated=False)})
    monkeypatch.setattr(SC, "new_names", lambda *a: [("sales", "size", "grade")])
    monkeypatch.setattr(SC.P, "place", lambda *a: ("", ""))
    reads = iter([[prof("grade", new, "b.csv")], [prof("size", old, "a.csv")]])
    monkeypatch.setattr(SC, "_records", lambda *a: next(reads))
    settings = SimpleNamespace(data_root="x", detection_config=lambda: CFG, restricted_files=())
    case = SimpleNamespace(originals="o", staging="s", affected_files=["b.csv"])
    return SC.mapping_proof(settings, case, {"sales.size": reason} if reason else {})["sales.size"]


def test_the_new_words_are_written_down_with_the_pair(monkeypatch):
    p = mapped(monkeypatch, ["Large", "Small"] * 20, ["L", "S"] * 20)
    assert p["ok"] and p["words"] == ["L", "S"] and (p["source"], p["column"]) == ("sales", "size")


@pytest.mark.parametrize("old,new,reason", [
    (["Large", "Small"] * 20, ["L", "S"] * 20, ""),                                        # nobody said why: no word is approved
    (["Large", "Small"] * 20, [f"x{i}" for i in range(40)], "numbers of their own"),       # not a column of a few words
    ([f"a{i}" for i in range(40)], [f"a{i}" for i in range(40)], "the same")])
def test_no_word_is_taken_where_the_change_does_not_say_it(monkeypatch, old, new, reason):
    assert "words" not in mapped(monkeypatch, old, new, reason)


def closed(tmp):
    rig = Rig(tmp, closed_sets=["code"])
    rig.history()
    put(col("code", lambda k: "nth" if k % 2 else "sth"))(rig, LAST)
    return rig


def test_the_next_file_with_these_words_is_no_finding_until_it_is_taken_back(tmp_path):
    rig = closed(tmp_path)
    check = "referential.unknown_value:code"
    assert check in rig.found(LAST)
    (tmp_path / "p" / "p-1").mkdir(parents=True)
    pair = {"ok": True, "source": "sales", "column": "code", "words": ["nth", "sth"]}
    (tmp_path / "p" / "p-1" / "validation.json").write_text(json.dumps({"proofs": {"mapped": {"sales.code": pair}}}))
    me = SimpleNamespace(settings=SimpleNamespace(proposals_dir=tmp_path / "p"), root=rig.root, log=print,
                         store=SimpleNamespace(query=lambda *a: []))
    me._normal = lambda *a, **k: Lifecycle._normal(me, *a, **k)
    me._new_words = lambda *a: Lifecycle._new_words(me, *a)
    inc = {"incident_id": "i1", "source_id": "sales", "check_id": "schema.columns_changed", "period": str(rig.day(LAST)),
           "affected_files_json": "[]", "observed_json": "{}"}
    Lifecycle._expected(me, [inc], "p-1")
    assert check not in rig.found(LAST)
    [rec] = [r for r in N.active(rig.root).values() if r["check_id"] == check]
    assert rec["by"] == N.CHANGE and rec["fine"] == {"values": ["nth", "sth"]} and "p-1" in rec["how"]
    Lifecycle._expected(me, [inc], "p-1", "the approved change did not hold")
    assert check in rig.found(LAST)


def test_a_change_that_only_sets_rows_aside_teaches_no_word(tmp_path):
    me = SimpleNamespace(settings=SimpleNamespace(proposals_dir=tmp_path), root=tmp_path, log=print, _new_words=lambda *a: pytest.fail("asked"))
    Lifecycle._expected(me, [], "p-1", fixed=False)
