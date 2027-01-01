"""Brief AC, stage 4: what the agent says and what speaks against a change is on the page; a comparison stays useful when
a key changes its type; a build that fails for one reason is not tried again and again."""
from __future__ import annotations

import json
from types import SimpleNamespace

import pytest

from pipeline_agent.dashboard.ui import change as C
from pipeline_agent.generation import notes as NT
from pipeline_agent.runtime.storage import workspace as SW
from pipeline_agent.setup import build as B


class Held:
    def __init__(self, cols, rows):
        self._t = (cols, rows)

    def rows(self, table):
        return self._t

    def each(self, table, fn):
        return fn(*self._t)


# ------------------------------------------------------------------ a key that changes its type
def test_a_key_that_changes_its_type_still_names_the_same_rows():
    live = Held(["code", "name", "n"], [("12", "a", 1), ("13", "b", 2), ("0014", "c", 3)])
    test = Held(["code", "name", "n"], [(12, "a", 1), (13, "b", 5), (14, "c", 3)])
    got = SW.compare(test, live, "t", key=["code"])
    assert (got["same"], got["changed"], got["added"], got["removed"]) == (1, 1, 1, 1)       # "0014" is not 14
    assert got["columns_retyped"][0]["column"] == "code" and not got["identical"]


def test_only_the_type_changed_is_said_as_that():
    live = Held(["code", "n"], [("12", 1), ("13", 2)])
    test = Held(["code", "n"], [(12, 1), (13, 2)])
    got = SW.compare(test, live, "t", key=["code"])
    assert got["same"] == 2 and got["columns_retyped"][0]["same_values"] and not got["identical"]
    assert any("with the same values" in x for x in C.compared(got, "T"))


# ------------------------------------------------------------------ the objection, in words
def refused(v):
    return C.refused({"before": {}, "after": {}, "regressions": [], "unresolved_targets": [], "unmasked_failures": [], **v},
                     lambda s: s.title(), {})


def test_the_exact_objection_is_said():
    assert "Nothing failed before the change" in refused({"target_keys": [], "outcome": "TRIED_NOT_PROVEN"})[0]
    got = refused({"target_keys": ["shown:limit"], "unresolved_targets": ["shown:limit"], "proofs": {
        "shown": {"limit": {"ok": False, "says": "The heads stay under the limit", "why": "it passes on the table as it is too"}}}})
    assert got == ["The check that was to show the problem (“The heads stay under the limit”) does not show it: "
                   "it passes on the table as it is too."]
    assert refused({"target_keys": ["x"], "stopped": "it could not be loaded"})[0].startswith("It cannot be offered at all")


def test_a_rule_the_change_rewrites_is_named_as_what_failed_before():
    """Something did fail before, so "nothing failed" would be wrong; it is no proof all the same."""
    v = {"target_keys": [], "redefined_targets": ["step:validate", "validate:till_open"], "outcome": "TRIED_NOT_PROVEN",
         "before": {"step:validate": "fail", "validate:till_open": "fail"}}
    [said] = refused(v)
    assert "a rule that the change itself rewrites" in said and "no proof" in said and "Nothing failed" not in said
    [said] = refused({**v, "redefined_targets": ["validate:till_open", "validate:sold_twice"]})
    assert "the rules are right as rewritten" in said and "they pass now" in said


def test_what_the_agent_asks_the_owner_is_kept_word_for_word():
    assert C.decide({"decisions": ["Which clock is it?", " "]}) == ["Which clock is it?"]
    assert C.decide(None) == []


# ------------------------------------------------------------------ the notes of a build
def test_the_notes_of_the_installed_build_are_read(tmp_path):
    for jid, status, text in (("g-1", "succeeded", "old"), ("g-2", "succeeded", "new"), ("g-3", "failed", "never")):
        (tmp_path / jid / "staging").mkdir(parents=True)
        (tmp_path / jid / "job.json").write_text(json.dumps({"pipeline_id": "p", "status": status}))
        (tmp_path / jid / "staging" / NT.FILE).write_text(json.dumps({"decisions": [text], "warnings": []}))
    assert NT.of_table(tmp_path, "p")["decisions"] == ["new"]
    assert NT.of_table(tmp_path, "q") == {} and NT.read(tmp_path / "none") == {}


def test_the_notes_are_on_the_tables_page():
    from pipeline_agent.dashboard.ui.datapage import notes_section
    html = notes_section({"decisions": ["One row is one visit <b>"], "warnings": []})
    assert "One row is one visit &lt;b&gt;" in html and "only you can confirm" in html
    assert notes_section({}) == ""


# ------------------------------------------------------------------ the same failure is not tried again and again
@pytest.mark.parametrize("a, b, same", [
    ("g-20270301-01 did not pass validation: check keyed failed: 12 rows share a key", "g-20270302-77 did not pass validation: "
     "check keyed failed: 99 rows share a key", True),
    ("did not pass validation: check keyed failed: x", "did not pass validation: check ranges failed: x", False)])
def test_two_tries_that_stopped_for_one_reason_are_seen_as_that(a, b, same):
    assert (B.same_reason(a) == B.same_reason(b)) is same


def doc(**tables):
    return {"plan": {"tables": [{"id": k, "name": k.title(), "sources": ["s"] if k != "far" else ["other"]} for k in tables]},
            "build": {"tables": tables}}


def test_a_reason_another_table_of_the_source_already_met_is_known():
    why = "did not pass validation: check keyed failed: 12 rows share a key"
    d = doc(one={"status": "failed", "error": why}, two={"status": "running", "error": ""}, far={"status": "running", "error": ""})
    assert B.known_already(d, "two", why.replace("12", "40")) == "One"
    assert B.known_already(d, "far", why) == "" and B.known_already(d, "two", "something else") == ""
    d["build"]["tables"]["two"]["before"] = "something else"               # its own earlier press of “Try again”
    assert B.known_already(d, "two", "something else") == "Two"


# ------------------------------------------------------------------ the review page
def test_the_review_page_of_a_tried_change(tmp_path):
    """Objection, what the agent asks and warns about, every table; approval only in the Engineer view, typed."""
    from pipeline_agent.dashboard.ui import review as R
    inc = {"incident_id": "inc_1", "check_id": "person.report", "source_id": "counts", "pipeline_id": "lands", "period": "2027-03-03",
           "status": "escalated", "observed_json": json.dumps({"report": "too high"}), "expected_json": "{}", "affected_files_json": "[]",
           "detected_at": "2027-03-03T00:00:00", "severity": "warn"}
    prop = {"proposal_id": "p-1", "pipeline_id": "lands", "status": R.TRIED, "decision": "FIX", "check_id": "person.report", "diff": "",
            "redefined": {}}
    f = {"proposal": prop, "incident": inc, "pipeline_id": "lands", "table": "Lands", "contain": False, "pending": False, "files": [],
         "redefined": {}, "need": [], "records": {"compare": None, "test_area": [], "validation": None}, "rewrites": [], "tried": True,
         "objections": ["Nothing failed before the change"], "decisions": ["Is ten right?"], "warnings": ["Old figures move"],
         "changes": [], "purpose": "It loads.", "tested": [], "compared": [], "tables": [],
         "costs": {"first": "", "lines": [], "later": []}, "counted": False, "look": []}
    w = SimpleNamespace(needs=[{"proposal": prop, "incident": inc, "kind": "stuck", "choices": []}], now=None, names=None,
                        where=lambda i: "Counts", diagnosis_of=lambda p: "", d={}, paths=None, ws=None)
    import datetime as dt
    import unittest.mock as m
    w.now = dt.datetime(2027, 3, 4)
    with m.patch.object(R, "review_facts", lambda *a, **k: f), m.patch.object(R.P, "seen", lambda *a: "too high"), \
            m.patch.object(R.U, "page", lambda *a, **k: a[2]):
        plain, eng = R.render_review(w, "p-1", False), R.render_review(w, "p-1", True)
    for text in ("Nothing failed before the change", "Is ten right?", "Old figures move", "objection"):
        assert text in plain and text in eng
    assert 'action="/approve"' not in plain and "mode=engineer" in plain
    assert 'action="/approve"' in eng and 'name="unproven"' in eng and "approve all the same" in eng
