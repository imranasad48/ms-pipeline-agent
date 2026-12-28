"""Brief X9, E2: a person leaves out named rows of one file, as a staged change with its proof; a closed finding
can be opened again."""
from __future__ import annotations

import json
from collections import Counter

import pytest
import yaml

from pipeline_agent import lifecycle as LC
from pipeline_agent import normal
from pipeline_agent import plain as P
from pipeline_agent import state as S
from pipeline_agent.contracts.schema import validate_contract
from pipeline_agent.contracts import shared as SH
from pipeline_agent.dashboard.ui import acts
from pipeline_agent.healing import leave_out as LO
from pipeline_agent.healing import triage as T
from pipeline_agent.healing.checks import trial
from pipeline_agent.healing.heal import run_heal
from pipeline_agent.runtime import quarantine as Q
from pipeline_agent.service import incident_action
from pipeline_agent.state import Store
from pipeline_agent.worker import still_repeated
from tests.healing.x8_world import NEW, OLD, World, edit, said

KEY = ["Place/Name", "Land/Area"]
BY = {"decided_by": "Ada", "decided_via": "test"}


def twice(w, n=2, extra=1):
    """Day n holds its first place(s) a second time with another figure."""
    rows = w.rows(n)
    return w.write(n, rows=rows + [[*rows[i][:2], 999 + i, 0] for i in range(extra)])


def repeated(w, n=2, pid="lands"):
    return w.finding("duplicates.key:Place/Name+Land/Area", n, rule={"rule": "repeat", "key": KEY}, family="duplicates", pid=pid)


def ask(w, iid, rows, note="counted twice", file=""):
    return LO.chosen(w.settings, Store(w.db).incident(iid), file, rows, note, BY)


def test_the_rows_a_person_named_are_left_out_of_every_table_and_nothing_else_changes(tmp_path):
    w = World(tmp_path)
    rel = twice(w)
    iid = repeated(w)
    case, verdict = run_heal(w.settings, iid, agent=False, leave_out=ask(w, iid, "7"))
    assert verdict == "READY_FOR_APPROVAL", said(case)
    for pid in ("lands", "places"):
        [r] = yaml.safe_load((case.staging / "contracts" / f"{pid}.yaml").read_text())["quarantine"]
        assert (r["rule"], r["file"], r["rows"]) == ("named", rel, [7])
        assert validate_contract(SH.load(case.staging / "contracts" / f"{pid}.yaml")) == []
        assert (w.root / "contracts" / f"{pid}.yaml").read_text().count("quarantine") == 0          # staged only
    cols, rows = T.table_rows(trial(w.settings, case.work, "patched"), "lands", ("loaded_at",))
    day = [dict(zip(cols, r)) for r in rows if str(dict(zip(cols, r))["day"])[:10] == w.day(2)]
    want = Counter()
    for r in w.rows(2):
        want[r[1]] += r[2]
    assert {r["land_area"]: r["heads"] for r in day} == dict(want)
    v = json.loads((case.root / "validation.json").read_text())
    assert v["proofs"]["containment"]["ok"] and v["proofs"]["left_out"]["stays"] == []
    assert "Ada" in said(case) and "999" in said(case)                         # who, and what the row held


def test_what_was_found_and_not_named_stays_open_with_its_count(tmp_path):
    w = World(tmp_path, pids=("lands",))             # its table counts by land: a repeat stops no load
    twice(w, extra=3)
    iid = repeated(w)
    case, verdict = run_heal(w.settings, iid, agent=False, leave_out=ask(w, iid, "7"))
    assert verdict == "READY_FOR_APPROVAL", said(case)
    left = still_repeated(json.loads((case.root / "validation.json").read_text()))
    assert list(left) == [("counts", "duplicates.key:Place/Name+Land/Area")] and "2 other row(s)" in next(iter(left.values()))


def test_a_file_delivered_anew_with_other_rows_there_is_loaded_whole_and_that_is_said():
    from types import SimpleNamespace as N
    recs = [{"a": 1, "b": "x"}, {"a": 2, "b": "y"}, {"a": 3, "b": None}]
    raw = {"quarantine": [{"id": "left_out_1", "source": "s", "rule": "named", "file": "f.csv", "rows": [2], "same": [Q.mark(recs[1])],
                           "max_fraction": 0.5}]}

    def read(records, rel="f.csv"):
        files = {"s": [N(rel=rel, period="p", status="ok", records=list(records), rows=len(records), quarantined=[], corrupt=[])]}
        Q.apply(raw, {"s": N(series=None)}, files)
        return files
    got = read(recs)
    assert [r["a"] for r in got["s"][0].records] == [1, 3] and Q.outcomes(raw, got)[0]["rows"] == 1
    assert Q.check_results(raw, got)[0].message == ""
    other = read([recs[0], {"a": 9, "b": "y"}, recs[2]])
    assert len(other["s"][0].records) == 3
    [res] = Q.check_results(raw, other)
    assert res.passed and "no longer in the file" in res.message
    assert len(read(recs, "g.csv")["s"][0].records) == 3                       # another file is not concerned
    assert Q.mark({"a": 3, "b": None}) == Q.mark({"a": 3, "b": ""}) == Q.mark({"A": "3"})      # whatever the column is called


def test_the_rows_offered_are_right_when_the_file_writes_the_columns_under_other_names(tmp_path):
    w = World(tmp_path)
    rows = w.rows(2)
    w.write(2, NEW, rows + [[*rows[0][:2], 999, 0]])
    edit(w.root / "contracts" / "shared" / "sources.yaml", lambda d: d["sources"][0].update(
        aliases={c: [NEW[OLD.index(c)]] for c in OLD[:3]}))
    iid = repeated(w)
    got = LO.offer(w.root / "contracts", w.data, Store(w.db).incident(iid))
    assert [n for n, _ in got["rows"]] == [1, 7]


@pytest.mark.parametrize("text, want", [("3, 7-9", [3, 7, 8, 9]), ("2", [2]), ("4 - 5;1", [1, 4, 5]), ("", [])])
def test_row_numbers_are_read_as_a_person_writes_them(text, want):
    assert LO.numbers(text) == want


@pytest.mark.parametrize("rows, why", [("0", "first row of the file is 1"), ("9-3", "first row"), ("x", "not a row number"),
                                       ("99", "there is no row 99"), ("", "say which rows"), ("1-7", "all rows")])
def test_a_wrong_choice_is_refused_in_plain_words_and_starts_nothing(tmp_path, rows, why):
    w = World(tmp_path)
    twice(w)
    iid, life = repeated(w), LC.Lifecycle(Store(w.db), w.root / "contracts")
    with pytest.raises(SystemExit, match=why):
        incident_action(w.settings, life, "leave_out", iid, rows=rows)
    assert life.store.incident(iid)["status"] == "open" and not life.store.query("SELECT * FROM jobs")


def test_the_decision_queues_a_change_without_an_agent_and_the_page_offers_the_rows(tmp_path):
    w = World(tmp_path)
    twice(w)
    iid, life = repeated(w), LC.Lifecycle(Store(w.db), w.root / "contracts")
    got = LO.offer(w.root / "contracts", w.data, life.store.incident(iid))
    assert [n for n, _ in got["rows"]] == [1, 7] and got["of"] == 7             # both of the two that share the key
    out = incident_action(w.settings, life, "leave_out", iid, "counted twice", rows="7")
    [job] = life.store.query("SELECT * FROM jobs")
    p = json.loads(job["payload_json"]) if "payload_json" in job else job["payload"]
    assert out["status"] == S.HEAL_QUEUED and p["agent"] is False and p["leave_out"]["rows"] == [7]
    assert LC.person_can_also(life.store.incident(iid), None)["leave_out"]      # not twice at once


def test_a_closed_finding_can_be_opened_again_and_only_a_person_closes_it_then(tmp_path):
    w = World(tmp_path)
    twice(w)
    iid, life = repeated(w), LC.Lifecycle(Store(w.db), w.root / "contracts")
    with pytest.raises(ValueError, match="not closed"):
        life.reopen(iid, "", BY)
    life.close_with_note(iid, "it is fine", BY)
    inc = life.reopen(iid, "it was not fine", BY)
    assert (inc["status"], inc["needs_human"], inc["accepted_fingerprint"], inc["resolution"]) == ("open", 1, None, None)
    assert "Ada" in inc["reason"] and "it was not fine" in inc["reason"]
    assert "only a person closes it" in P.goes_away(inc)
    life._reconcile("lands", "counts", w.day(2), [], False, "data", set())      # the condition is gone: still theirs
    assert life.store.incident(iid)["status"] == "open"
    assert life.close_with_note(iid, "now it is", BY)["status"] == S.RESOLVED


def test_opening_again_takes_back_what_the_closing_made_normal(tmp_path):
    w = World(tmp_path)
    life = LC.Lifecycle(Store(w.db), w.root / "contracts")
    iid = w.finding("volume.row_count", 2, family="volume", per_file_rows={f"counts/counts_{w.day(2)}.csv": 6})
    life.store.update_incident(iid, expected_json=json.dumps({"min": 10, "max": 20}))
    life.close_with_note(iid, "a small day", BY)
    made = normal.active(w.root)
    life.reopen(iid, "", BY)
    assert made and not normal.active(w.root)


def test_the_page_offers_the_two_decisions_where_they_apply():
    inc = {"status": "resolved", "check_id": "duplicates.key:a", "affected_files_json": json.dumps(["f.csv"])}
    assert LC.person_can_also(inc, None) == {"leave_out": "it is closed: open it again first", "reopen": None}
    inc["status"] = "open"
    assert LC.person_can_also(inc, None)["leave_out"] is None and LC.person_can_also(inc, None)["reopen"]
    assert LC.person_can_also({**inc, "check_id": "run_health.load_failed"}, None)["leave_out"]
    assert acts._leave_out


def test_the_rows_a_person_left_out_are_not_told_to_wait_for_a_look(tmp_path, monkeypatch):
    from pathlib import Path

    from pipeline_agent import setaside as SA
    from pipeline_agent.dashboard import setaside as page
    rule = {"id": "left_out_1", "source": "s", "rule": "named", "file": "a/f.csv", "rows": [14], "same": ["x"], "max_fraction": 0.1}
    monkeypatch.setattr(SA, "history", lambda w: [])
    monkeypatch.setattr(SA, "now", lambda w, p="": [{"rule_id": "left_out_1", "rule": "named", "rows": 1, "source_id": "s"}])
    monkeypatch.setattr(SA, "contract_rules", lambda c, p: {"left_out_1": rule})
    monkeypatch.setattr(SA, "rows", lambda *a: [{"reason": "r", "source_file": "a/f.csv", "period": "p", "row": 13, "original": "{}"}])
    monkeypatch.setattr(page, "_decided", lambda *a: None)
    from types import SimpleNamespace as N
    html = page.render_set_aside(N(warehouse=tmp_path, manifests=tmp_path, incidents=Path("x")), "t", ["t"])
    assert "waiting for you to look" not in html and "Take these rows in again" in html and "These rows are bad" not in html
    assert ">14<" in html and "row 14" in html
    assert "none" not in SA.means({"rule": "named"}).lower()                    # the rule is gone, its history is not
