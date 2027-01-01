"""Brief AC2, stage 3: what a change costs stands beside it in numbers, also for the files that come while it waits, and a second
look at it is written by a run that never sees how the change came about. Invented data: places, their lands and heads."""
from __future__ import annotations

import json
import threading
import time
from types import SimpleNamespace

import pytest

from pipeline_agent.healing import proposals as PR
from pipeline_agent.healing import verdict as V
from pipeline_agent.healing.heal import run_heal
from tests.ac.test_s4_proof import CLAIM, World, less_ten, report
from tests.healing.x8_world import OLD, done, edit, said

TOTAL = {"heads": {"how": "total", "of": ["counts", "Head Count"]}}
LIMIT = {"id": "too_many", "rule": "out_of_range", "source": "counts", "column": "Head Count", "max": 500, "max_fraction": 0.2,
         "description": "More than 500 heads in one place are a mistake"}


def counted(monkeypatch, alerts=(), charts=()):
    """What the workspace knows of its figures: the heads are added up."""
    from pipeline_agent.healing import consequences as CQ
    monkeypatch.setattr(CQ, "_made", lambda s: {"lands": TOTAL, "places": {"heads": {"how": "row", "of": ["counts", "Head Count"]}}})
    monkeypatch.setattr(CQ, "_rules", lambda root: list(alerts))
    monkeypatch.setattr(CQ, "_charts", lambda root: list(charts))
    return CQ


def aside(w, rule=LIMIT, **kw):
    """A change that sets rows with too many heads aside in both tables."""
    w.write(3, rows=[*w.rows(3)[:5], ["Weir", "Land2", 900, 0]])
    iid = w.finding("values.outlier:Head Count", 3, rule={"rule": "out_of_range", "column": "Head Count", "max": 500}, family="values")

    def agent(settings, case):
        for t in ("lands", "places"):
            edit(case.staging / "contracts" / f"{t}.yaml", lambda d: d.update(quarantine=[dict(rule)]))
        return done(case, "CONTAIN_PENDING", tables={})
    return run_heal(w.settings, iid, agent_fn=agent, **kw)


# ------------------------------------------------------------------ in numbers
def test_the_rows_and_the_amounts_a_rule_takes_out_are_counted(tmp_path, monkeypatch):
    CQ = counted(monkeypatch, alerts=[{"id": "r1", "name": "Few heads", "table": "lands"}])
    case, verdict = aside(World(tmp_path))
    assert verdict in (V.READY, V.TRIED), said(case)
    doc = CQ.read(case.root)
    [a] = doc["aside"]
    assert (a["rows"], a["totals"]) == (1, {"Head Count": 900.0}) and [(x["rows"], x["of"], x["stops"]) for x in a["files"]] == [(1, 6, False)]
    w = CQ.words(doc)
    assert "takes 1 row out" in w["first"] and "900" in w["first"] and "“Few heads”" in w["first"] and "If they are real" in w["first"]
    assert any("1 row" in x and "in the 4 files" in x and "20% of the rows" in x for x in w["lines"])
    assert w["first"] in said(case)                                                    # also where an engineer reads it


def test_the_same_rule_is_held_against_the_files_that_come_while_it_waits(tmp_path, monkeypatch):
    CQ = counted(monkeypatch)
    w = World(tmp_path)
    case, _ = aside(w)
    assert CQ.follow(w.settings, [case.proposal_id]) == 0                               # nothing came
    w.write(4, rows=[["Mill", "Land0", 700, 0], ["Tower", "Land1", 800, 0], ["Weir", "Land2", 90, 0]])
    w.write(5)
    assert CQ.follow(w.settings, [case.proposal_id]) == 2 and CQ.follow(w.settings, [case.proposal_id]) == 0
    later = CQ.words(CQ.read(case.root))["later"]
    assert "2 rows of 3" in later[0] and "1,500" in later[0] and "would stop" in later[0]
    assert "0 rows of 6" in later[1] and "stop" not in later[1]


def test_the_service_holds_what_waits_against_new_files_and_only_then(monkeypatch):
    from pipeline_agent.healing import consequences as CQ
    from pipeline_agent.service import Service
    got = []
    monkeypatch.setattr(PR, "list_proposals", lambda s: [{"proposal_id": n, "status": st} for n, st in (("a", V.READY), ("b", V.TRIED), ("c", "REJECTED"))])
    monkeypatch.setattr(CQ, "follow", lambda s, ids: got.append(ids))
    me = SimpleNamespace(settings=None, log=print, _following=threading.Lock())
    assert Service.follow_waiting(me, {"units": [{"cause": "recheck"}]}) is None
    Service.follow_waiting(me, {"units": [{"cause": "new"}]}).join(10)
    assert got == [["a", "b"]]


def test_values_that_change_are_counted_by_column():
    from pipeline_agent.runtime.storage import workspace as SW
    held = lambda rows: type("H", (), {"rows": lambda s, t: (["k", "n", "x"], rows), "each": lambda s, t, fn: fn(["k", "n", "x"], rows)})()    # noqa: E731
    got = SW.compare(held([("a", 1, 0.1 + 0.2), ("b", 5, 1.0), ("c", 3, None)]), held([("a", 1, 0.3), ("b", 2, 1.0), ("c", 4, 2.0)]), "t", key=["k"])
    assert got["changed"] == 2 and got["cells"] == {"n": 2, "x": 1} and got["key"] == ["k"]


def test_what_cannot_be_counted_is_said(tmp_path):
    from pipeline_agent.healing import consequences as CQ
    assert CQ.words({}) == {"first": "", "lines": [], "later": []}
    w = CQ.words({"tables": [], "later": [], "counted": {}, "aside": [{"rule": LIMIT, "source": "counts", "rows": 0, "files": [], "totals": {}, "looked_at": [],
                                                                     "unknown": "the file is gone"}]})
    assert "could not be counted: the file is gone" in w["lines"][0]


# ------------------------------------------------------------------ the second look
def look(text):
    def ask(root):
        ask.root, ask.files = root, {p.relative_to(root / "case").as_posix(): p.read_text() for p in (root / "case").rglob("*") if p.is_file()}
        (root / "note.json").write_text(text)
    return ask


GOOD = json.dumps({"costs": "One place with 900 heads is no longer counted.", "against": ["A fair was held there that day."]})


def test_the_second_look_is_given_the_change_its_test_and_its_costs_and_not_the_reasoning(tmp_path, monkeypatch):
    counted(monkeypatch)
    ask = look(GOOD)
    case, verdict = aside(World(tmp_path), look_fn=ask)
    assert {"finding.json", "owner.json", "change.diff", "test.json", "consequences.json"} <= set(ask.files)
    text = "\n".join(ask.files.values())
    assert "out_of_range" in ask.files["change.diff"] and "500" in ask.files["change.diff"]
    for secret in ("are a mistake", "Seen and changed", "root_cause", "change_log"):    # the author's description, diagnosis, decision, log
        assert secret not in text
    assert '"Head Count": 900.0' in ask.files["consequences.json"] and any(f.startswith("files/") for f in ask.files)
    assert "One place with 900 heads" in said(case) and "Against it: A fair was held" in said(case)
    rec = json.loads((case.root / "second_look.json").read_text())
    assert rec["ok"] and case.proposal_id and verdict in (V.READY, V.TRIED)


@pytest.mark.parametrize("text", ["no json", "{}", json.dumps({"against": ["x"]})])
def test_a_second_look_that_does_not_come_is_said_and_changes_nothing(tmp_path, monkeypatch, text):
    counted(monkeypatch)
    case, verdict = aside(World(tmp_path), look_fn=look(text))
    assert verdict in (V.READY, V.TRIED)
    assert "There is no second look at this change" in said(case)


def test_a_made_up_agent_asks_for_no_second_look_and_a_failed_change_gets_none(tmp_path):
    w = World(tmp_path)
    called = []

    def broken(settings, case):
        p = case.staging / "pipelines" / "lands" / "models" / "lands.sql"
        p.write_text(p.read_text().replace("Head_Count", "No_Such_Column"))
        return done(case, **CLAIM)
    case, verdict = run_heal(w.settings, report(w), agent_fn=broken, look_fn=lambda root: called.append(root))
    assert verdict == V.FAILED and not called and not (case.root / "second_look.json").exists()


def test_remarks_are_taken_out_and_text_in_quotes_stays():
    from pipeline_agent.healing.reviewer import without_remarks
    sql = "-- this is surely right\nselect a /* believe me */, '--x' as b -- trust\nfrom t\n"
    assert without_remarks("pipelines/p/models/p.sql", sql) == "select a , '--x' as b\nfrom t\n"


def test_the_second_look_may_write_nothing_but_its_note(tmp_path):
    """It is read-only: the case lies there to be read, and nothing outside its folder can be written."""
    from pipeline_agent.generation.containment import Containment
    from pipeline_agent.healing import reviewer as RV
    import inspect
    assert 'readonly=("case",)' in inspect.getsource(RV._ask)
    box = Containment(staging=tmp_path, readonly=("case",))
    assert box.check("Write", {"file_path": str(tmp_path / "note.json")}) is None
    assert box.check("Write", {"file_path": str(tmp_path / "case" / "change.diff")}) and box.check("Write", {"file_path": str(tmp_path.parent / "x")})


# ------------------------------------------------------------------ the page
def page(monkeypatch, eng=False, **more):
    import datetime as dt
    from pipeline_agent.dashboard.ui import review as R
    from pipeline_agent.healing import consequences as CQ
    from pipeline_agent.healing import reviewer as RV
    inc = {"incident_id": "inc_1", "check_id": "values.outlier:heads", "source_id": "counts", "pipeline_id": "lands", "period": "2027-03-03",
           "status": "proposal_ready", "observed_json": "{}", "expected_json": "{}", "affected_files_json": "[]", "detected_at": "2027-03-03T00:00:00", "severity": "warn"}
    prop = {"proposal_id": "p-9", "pipeline_id": "lands", "status": V.READY, "decision": "CONTAIN_PENDING", "check_id": "values.outlier:heads", "diff": "", "redefined": {}}
    doc = {"tables": [], "later": [{"file": "counts_5.csv", "rows": 9, "of": 10, "totals": {}, "stops": True, "rule": "r"}],
           "counted": {"tables": ["lands"], "charts": [], "alerts": []},
           "aside": [{"rule": LIMIT, "source": "counts", "rows": 1, "files": [], "totals": {"Head Count": 900.0}, "looked_at": ["x"], "text": ""}]}
    f = {"proposal": prop, "incident": inc, "pipeline_id": "lands", "table": "Lands", "contain": True, "pending": True, "files": [], "redefined": {}, "need": [],
         "records": {"compare": None, "test_area": [], "validation": None}, "rewrites": [], "tried": False, "objections": [], "decisions": [], "warnings": [],
         "changes": [], "purpose": "It loads.", "tested": [], "compared": [], "tables": [], "costs": CQ.words(doc), "counted": True,
         "look": RV.words({"ok": True, "costs": "It costs a place.", "against": []}), **more}
    w = SimpleNamespace(needs=[{"proposal": prop, "incident": inc, "kind": "fix", "choices": []}], now=dt.datetime(2027, 3, 4), names=None, where=lambda i: "Counts",
                        diagnosis_of=lambda p: "", d={}, paths=None, ws=None)
    monkeypatch.setattr(R, "review_facts", lambda *a, **k: f)
    monkeypatch.setattr(R.P, "seen", lambda *a: "too many")
    monkeypatch.setattr(R.U, "page", lambda *a, **k: a[2])
    return R.render_review(w, "p-9", eng)


def test_the_page_says_first_what_real_rows_it_would_take_out_then_the_rest(monkeypatch):
    html = page(monkeypatch)
    at = [html.index(x) for x in ("Read this first", "data-costs", "data-look", "/approve")]
    assert at == sorted(at) and "900" in html and "counts_5.csv" in html and "It costs a place." in html and "no reason against" in html
    assert "proven" not in html.lower() and "does not mean" in html


def test_a_change_the_owner_refused_before_says_so(monkeypatch):
    html = page(monkeypatch, records={"compare": None, "test_area": [], "validation": {"refused_before": {"period": "2027-03-02", "by": "Ada", "why": "they are real"}}})
    assert "data-refused-before" in html and "they are real" in html


# ------------------------------------------------------------------ an approval that takes longer
def test_an_approval_that_takes_longer_answers_runs_once_and_says_how_it_ended(monkeypatch):
    from pipeline_agent.healing import approving as APR
    go, n = threading.Event(), []

    def work():
        n.append(1)
        go.wait(10)
        raise SystemExit("the newest file does not fit")
    assert APR.start("p-9", work, 0.05)["state"] == "running" and APR.start("p-9", work, 0.05)["state"] == "running" and n == [1]
    html = page(monkeypatch)
    assert "data-approving" in html and 'action="/approve"' not in html
    go.set()
    for _ in range(200):
        if not APR.running("p-9"):
            break
        time.sleep(0.02)
    html = page(monkeypatch)
    assert "the newest file does not fit" in html and "was not carried out" in html
    assert APR.start("p-8", lambda: ["a"], 5)["got"] == ["a"] and APR.refusal("p-8") == ""
