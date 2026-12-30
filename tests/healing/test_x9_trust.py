"""Brief X9, stage A: what a fix states it changes is held against it in every table of the source, the person
sees every table and every warning, and a refusal says its true reason."""
from __future__ import annotations

import json

import pytest
import yaml

from pipeline_agent import lifecycle as LC
from pipeline_agent import normal
from pipeline_agent import state as S
from pipeline_agent import workspace as W
from pipeline_agent.contracts import shared as SH
from pipeline_agent.dashboard.ui import change as C
from pipeline_agent.healing import agent as A
from pipeline_agent.healing.heal import run_heal
from pipeline_agent.state import Store
from tests.healing.x8_world import NAMES, NEW, OLD, World, aliased, done, edit, said

WIDE = OLD + ["Weight"]


def heavy(w, n=3):
    w.write(n, WIDE, [r + [f"{i}.5"] for i, r in enumerate(w.rows(n))])


def adds(case, *pids):
    """The new column, declared for the source and carried into the tables of ``pids``."""
    edit(case.staging / "contracts" / "shared" / "sources.yaml", lambda d: (
        d["sources"][0]["expected_schema"].update(Weight="float64"), d["sources"][0].update(optional_columns=["Weight"])))
    for pid in pids:
        p = case.staging / "pipelines" / pid / "models" / f"{pid}.sql"
        t = p.read_text()
        p.write_text(t.replace(" from {{", (", sum(Weight)" if "group by" in t else ", Weight") + " as weight from {{"))


def load_it(w, iid, *tables):
    Store(w.db).set_meta("owned:" + iid, json.dumps({"instruction": "load the column Weight", "occurrence": 1, "by": "a person",
                                                     "at": "2027-04-01T00:00:00", "tables": list(tables)}))


# ------------------------------------------------------------------ A2
def test_a_column_added_to_the_second_table_is_offered_when_it_was_chosen(tmp_path):
    w = World(tmp_path)
    heavy(w)
    iid = w.finding("schema.new_column:Weight", 3)
    load_it(w, iid, "places")

    def agent(settings, case):
        adds(case, "places")
        return done(case, tables={"places": {"columns_added": ["weight"], "columns_changed": []}}, warnings=[])
    case, verdict = run_heal(w.settings, iid, agent_fn=agent)
    assert verdict == "READY_FOR_APPROVAL", said(case)


def test_a_table_the_fix_does_not_name_must_stay_as_it_is(tmp_path):
    w = World(tmp_path)
    heavy(w)
    iid = w.finding("schema.new_column:Weight", 3)
    load_it(w, iid, "places")

    def agent(settings, case):
        adds(case, "places")
        p = case.staging / "pipelines" / "lands" / "models" / "lands.sql"
        p.write_text(p.read_text().replace("sum(Lost)", "sum(Lost) + 1"))
        return done(case, tables={"places": {"columns_added": ["weight"], "columns_changed": []}})
    case, verdict = run_heal(w.settings, iid, agent_fn=agent)
    assert verdict == "FAILED_VALIDATION", said(case)


def test_a_table_that_was_chosen_and_does_not_get_the_column_is_refused(tmp_path):
    w = World(tmp_path)
    heavy(w)
    iid = w.finding("schema.new_column:Weight", 3)
    load_it(w, iid, "lands", "places")

    def agent(settings, case):
        adds(case, "places")
        return done(case, tables={"places": {"columns_added": ["weight"], "columns_changed": []}})
    case, verdict = run_heal(w.settings, iid, agent_fn=agent)
    assert verdict == "FAILED_VALIDATION"
    v = json.loads((case.root / "validation.json").read_text())
    why = " ".join(C.refused(v, str, {}, {"lands": "Lands", "places": "Places"}))
    assert "Lands" in why and "does not gain the new column" in why


def test_a_column_other_than_the_stated_one_is_refused(tmp_path):
    w = World(tmp_path)
    w.write(3, columns=NEW)
    iid = w.finding("schema.renamed:Land/Area->Land_Area", 3)

    def agent(settings, case):
        aliased(case)
        p = case.staging / "pipelines" / "places" / "models" / "places.sql"
        p.write_text(p.read_text().replace(" from {{", ", Lost as gone, Lost as lost from {{"))
        return done(case, tables={"places": {"columns_added": ["lost"], "columns_changed": []}})
    case, verdict = run_heal(w.settings, iid, agent_fn=agent)
    assert verdict == "FAILED_VALIDATION" and "gone" in json.dumps(json.loads((case.root / "validation.json").read_text())["proofs"])


def test_which_table_a_new_column_goes_to_is_asked_when_several_read_the_source(tmp_path):
    w = World(tmp_path)
    iid = w.finding("schema.new_column:Weight", 3, status="open")
    store = Store(w.db)
    store.transition(iid, S.ESCALATED, "x", needs_human=1)
    life = LC.Lifecycle(store, w.root / "contracts")
    with pytest.raises(ValueError, match="lands, places"):
        life.load_column(iid, tables=[])
    with pytest.raises(ValueError, match="does not read this source"):
        life.load_column(iid, tables=["elsewhere"])
    assert life.load_column(iid, tables=["places"])["heal_jobs"]
    owned = json.loads(store.meta("owned:" + iid))
    assert owned["tables"] == ["places"] and "lands does not get it" in owned["instruction"]


# ------------------------------------------------------------------ A3
def test_every_table_of_the_source_is_compared_and_every_warning_is_kept(tmp_path):
    w = World(tmp_path)
    W.init(w.root, w.data, name="towns", git=False)
    w.settings.workspace_root = w.root
    # after the change one place comes in ten rows: the names are read, and one table now holds other numbers
    w.write(3, NEW, [[p, f"L{i}-{k}", 5, 0] for i, p in enumerate(["Harbour", "Mill", "Weir"]) for k in range(40)])
    iid = w.finding("schema.renamed:Land/Area->Land_Area", 3)

    def agent(settings, case):
        aliased(case)
        # what the new file holds in these two columns is not what they held before: such a pair needs its reason said
        return done(case, tables={}, warnings=["the new files hold more than one row for a place"], mapping={
            "counts.Land/Area": "the lands are counted in parts now, each with a name of its own",
            "counts.Head Count": "a part of a land has fewer heads than the whole land had"})
    case, verdict = run_heal(w.settings, iid, agent_fn=agent)
    assert verdict == "READY_FOR_APPROVAL", said(case)
    cmp_ = json.loads((case.root / "preview_compare.json").read_text())
    assert set(cmp_["others"]) == {"places"} and cmp_["others"]["places"]["test_rows"] == 3 * 6 + 120
    shown = C.all_compared(cmp_, "Lands", {"places": "Places"})
    assert [t for t, _ in shown] == ["Lands", "Places"]
    assert C.warned(json.loads((case.staging / "agent_out" / "decision.json").read_text())) == [
        "the new files hold more than one row for a place"]


def test_the_figures_say_what_a_count_of_rows_does_not(tmp_path):
    from pipeline_agent.runtime.storage.workspace import _figures
    live, test = [("a", 10), ("b", 20)], [("a", 10), ("b", 20), ("c", 1), ("d", 900)]
    [f] = _figures(["k", "n"], test, live, test[2:], ["k"])
    assert (f["total_live"], f["total_test"], f["below"], f["above"]) == (30, 931, 1, 1)
    text = " ".join(C.figures({"figures": [f], "per_delivery": {"new": 1, "rows_new": 120, "old": 3, "rows_old": 6}}))
    assert "931" in text and "about 6 in each of the 3 deliveries" in text and "about 120 in the new one" in text


# ------------------------------------------------------------------ A4
def test_a_refusal_gives_the_true_reason_and_not_an_error_from_before_the_change():
    v = {"before": {"step:extract": "fail", "shared:places:table_unchanged": "pass"},
         "after": {"step:extract": "pass", "shared:places:table_unchanged": "fail"},
         "errors_before": {"step:extract": "a column is not there"}, "errors_after": {},
         "regressions": ["shared:places:table_unchanged"], "unresolved_targets": [], "unmasked_failures": [],
         "proofs": {"shared": {"places": {"ok": False, "why": "its table places differs from what was said: 4 row(s) would be gone"}}}}
    [one] = C.refused(v, str, {}, {"places": "Places"})
    assert "Places" in one and "4 row(s)" in one and "run to the end" not in one


def test_a_load_that_stops_with_the_change_is_said_with_its_error():
    v = {"before": {}, "after": {"step:transform": "fail", "validate:k": "skipped"}, "errors_after": {"step:transform": "no such column q"},
         "regressions": [], "unresolved_targets": ["validate:k"], "unmasked_failures": [], "proofs": {}}
    [one] = C.refused(v, str, {}, {})
    assert "no such column q" in one


# ------------------------------------------------------------------ A5
def test_nothing_to_change_is_right_although_one_period_alone_is_empty_for_a_table(tmp_path):
    w = World(tmp_path)
    edit(w.root / "contracts" / "lands.yaml", lambda c: c["validation_checks"].append(
        {"id": "some", "type": "row_count", "description": "at least one row", "params": {"min": 1}}))
    p = w.root / "pipelines" / "lands" / "models" / "lands.sql"
    p.write_text(p.read_text().replace(" group by", " where Lost > 0 group by"))
    w.write(3, rows=[[r[0], r[1], r[2], 0] for r in w.rows(3)])
    iid = w.finding("volume.row_count", 3, family="volume", asked="is this right?")
    case, verdict = run_heal(w.settings, iid, agent_fn=lambda s, c: done(c, "NO_CHANGE"))
    assert verdict == "NO_CHANGE_NEEDED", said(case)


# ------------------------------------------------------------------ A6
def test_an_approved_change_makes_the_files_layout_the_expected_one(tmp_path):
    w = World(tmp_path)
    store = Store(w.db)
    iid = w.finding("schema.renamed:Land/Area->Land_Area", 3)
    store.transition(iid, S.PROPOSAL_READY, "x", proposal_id="p-1")
    life = LC.Lifecycle(store, w.root / "contracts")
    job = life.applied("p-1", "lands")
    assert w.day(3) in json.dumps(normal.by_source(w.root)["counts"]["schema.layout"])
    life.verify_finished(store.job(job), False, "it did not hold")
    assert "schema.layout" not in normal.by_source(w.root).get("counts", {})


# ------------------------------------------------------------------ A7
def test_a_repeat_goes_on_under_the_new_key(tmp_path):
    w = World(tmp_path)
    store = Store(w.db)
    life = LC.Lifecycle(store, w.root / "contracts")
    with store.tx() as con:
        con.execute("INSERT INTO units VALUES ('counts','2027-01-01','x','{}','2027-01-01')")
    rel = f"counts/counts_{w.day(3)}.csv"
    unit = {"source_id": "counts", "period": w.day(3), "cause": "data", "evidence": {rel: "e1"}}
    f = {"source_id": "counts", "severity": "critical", "files": [rel], "observed": {}, "expected": {}, "family": "duplicates"}
    life.apply_pass({"units": [{**unit, "signature": "s", "findings": [{**f, "check_id": "duplicates.key:Place/Name"}]}], "partial": True})
    [one] = store.incidents("status<>?", (S.RESOLVED,))
    life.apply_pass({"units": [{**unit, "signature": "t", "findings": [{**f, "check_id": "duplicates.key:Land/Area+Place/Name"}]}], "partial": True})
    [two] = store.incidents("status<>?", (S.RESOLVED,))
    assert two["incident_id"] == one["incident_id"] and two["check_id"] == "duplicates.key:Land/Area+Place/Name"


# ------------------------------------------------------------------ A9
def test_the_instructions_describe_no_single_case():
    text = " ".join((A.SYSTEM + open(A.__file__).read()).split()).lower()
    for words in ("withdrawal", "fahrenheit", "always off by ten", "split into more rows"):
        assert words not in text


# ------------------------------------------------------------------ what identifies a row
def _parted(tmp_path, twice=1, rows=None):
    """A file that gives every place in two parts, ``twice`` of them delivered twice with another figure."""
    w = World(tmp_path)
    for t in ("lands", "places"):                         # the tables add up or keep every row: no key of their own
        p = w.root / "contracts" / f"{t}.yaml"
        p.write_text(yaml.safe_dump({**yaml.safe_load(p.read_text()), "validation_checks": [
            {"id": "filled", "type": "not_null", "description": "every row says its day", "params": {"columns": ["day"]}}]}, sort_keys=False))
    edit(SH.path(w.root / "contracts"), lambda d: (
        d["sources"][0].update(unique=[["Place/Name", "Land/Area"]], optional_columns=["Part"]),
        d["sources"][0]["expected_schema"].update(Part="string")))
    many = rows or [r + [part] for r in w.rows(3) for part in ("north", "south")]
    w.write(3, OLD + ["Part"], many + [[*r[:3], 9, r[4]] for r in many[:twice]])
    iid = w.finding("duplicates.key:Place/Name+Land/Area", 3, rule={"rule": "repeat", "key": ["Place/Name", "Land/Area"]},
                    family="duplicates", asked="a place is its name, its area and its part")
    return w, iid


def _keyed(key):
    def agent(settings, case):
        edit(case.staging / "contracts" / "shared" / "sources.yaml", lambda d: d["sources"][0].update(unique=key))
        for t in ("lands", "places"):
            edit(case.staging / "contracts" / f"{t}.yaml", lambda d: None)
        return done(case)
    return agent


def _heal(w, iid, key):
    case, verdict = run_heal(w.settings, iid, agent_fn=_keyed(key))
    return case, verdict, json.loads((case.root / "validation.json").read_text())


def test_a_wider_key_is_offered_although_a_row_is_still_repeated_under_it(tmp_path):
    w, iid = _parted(tmp_path)
    case, verdict, v = _heal(w, iid, [["Place/Name", "Land/Area", "Part"]])
    assert verdict == "READY_FOR_APPROVAL", (v["regressions"], v["unresolved_targets"], v["proofs"])
    p = v["proofs"]["declared_key"]["counts"]
    assert (p["repeats"], p["left"]) == (7, 1)
    assert v["surfaced"] == ["detect:counts:duplicates.key:Place/Name+Land/Area+Part"]
    assert "1 are repeated under the new key too" in said(case)          # the person reads what is left


def test_a_key_that_tells_no_row_apart_is_refused(tmp_path):
    w, iid = _parted(tmp_path, twice=0, rows=[[p, f"Land{i % 3}", 130 + i, i % 2, "whole"] for i, p in enumerate(NAMES)] * 2)
    _, verdict, v = _heal(w, iid, [["Place/Name", "Land/Area", "Part"]])
    assert verdict != "READY_FOR_APPROVAL" and not v["proofs"]["declared_key"]["counts"]["ok"]


def test_a_key_that_is_only_exchanged_for_another_is_refused(tmp_path):
    w, iid = _parted(tmp_path)
    _, verdict, v = _heal(w, iid, [["Part", "Head Count", "Lost"]])
    assert verdict != "READY_FOR_APPROVAL" and "nothing would say so" in v["proofs"]["declared_key"]["counts"]["why"]


@pytest.mark.parametrize("left, status", [(1, S.ESCALATED), (0, S.RESOLVED)])
def test_a_repeat_the_approved_key_leaves_is_not_closed_by_the_verification(tmp_path, left, status):
    """The person was told that the finding stays open for what is still repeated."""
    from pipeline_agent.worker import still_repeated
    w = World(tmp_path)
    check = "duplicates.key:Land/Area+Place/Name"
    iid = w.finding(check, 3, family="duplicates")
    store = Store(w.db)
    store.transition(iid, S.PROPOSAL_READY, "x", proposal_id="p-1")
    life = LC.Lifecycle(store, w.root / "contracts")
    job = life.applied("p-1", "lands")
    v = {"proofs": {"declared_key": {"counts": {"ok": True, "left": left, "why": f"{left} are repeated", "new_check": check,
                                                "old_check": "duplicates.key:Place/Name"}}}}
    life.verify_finished(store.job(job), True, "it loaded", stays=still_repeated(v))
    inc = store.incident(iid)
    assert inc["status"] == status and bool(inc["needs_human"]) == bool(left)
    assert not left or "1 are repeated" in inc["reason"]


# ------------------------------------------------------------------ what was proven is held beside live, for every table
@pytest.mark.parametrize("wrong", [None, "a", "b"])
def test_every_table_an_approval_is_for_is_held_beside_what_was_proven(tmp_path, monkeypatch, wrong):
    """The approval's test loads of two tables shared one place: the second emptied the first, and nothing said that
    the comparison with live could not be made."""
    import sqlite3
    from types import SimpleNamespace as N

    from pipeline_agent.healing import proposals as PR
    root = tmp_path / "proposals" / "p-1"
    (root / "work").mkdir(parents=True)
    (root / "case.json").write_text(json.dumps({"pipeline_id": "a"}))
    (tmp_path / "contracts").mkdir()

    def table(path, name, value):
        con = sqlite3.connect(path)
        con.execute(f"create table {name} (k integer, v integer)")
        con.execute(f"insert into {name} values (1, ?)", (value,))
        con.commit()
        con.close()
    for t in "ab":
        (tmp_path / "contracts" / f"{t}.yaml").write_text(yaml.safe_dump({"pipeline_id": t, "sources": [], "destination": {"table": t}}))
        table(tmp_path / "live.db", t, 5)
        table(root / "work" / f"{PR._apply_tag(root, t)}_warehouse.db", t, 6 if t == wrong else 5)
    s = N(proposals_dir=tmp_path / "proposals", warehouse_db=tmp_path / "live.db", workspace_root=None,
          live_path=lambda r: tmp_path / r)
    monkeypatch.setattr(PR, "same_input", lambda *a: True)
    monkeypatch.setattr(PR, "proposal_dir", lambda *a: root)
    if wrong:
        with pytest.raises(PR.NotAsProven):
            PR.proven_beside_live(s, "p-1", "a", ["b"])
        return
    said = PR.proven_beside_live(s, "p-1", "a", ["b"])
    assert "exactly the table that was proven" in said and "b holds exactly" in said
    (root / "work" / "apply_b_warehouse.db").unlink()
    assert "b could not be held beside" in PR.proven_beside_live(s, "p-1", "a", ["b"])
