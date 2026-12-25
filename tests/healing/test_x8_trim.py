"""Brief X8, C1: a right trim is proven, a wrong one is not."""
from __future__ import annotations

import shutil


from pipeline_agent.healing.heal import run_heal
from tests.healing.x8_world import World, done, edit, said, trims


# ------------------------------------------------------------------ C1
PADDED = {"rule": "padded", "column": "Land/Area"}


def padded_world(tmp_path):
    w = World(tmp_path)
    rows = w.rows(3)
    rows[0][1] = " Land0"
    w.write(3, rows=rows)
    return w


def test_a_trim_is_proven_although_the_table_calls_the_column_otherwise(tmp_path):
    w = padded_world(tmp_path)
    iid = w.finding("hygiene.padding:Land/Area", 3, PADDED, "hygiene")

    def agent(settings, case):
        trims(case)
        return done(case)
    case, verdict = run_heal(w.settings, iid, agent_fn=agent)
    assert verdict == "READY_FOR_APPROVAL", said(case)


def test_a_change_that_leaves_the_padding_is_not_proven(tmp_path):
    w = padded_world(tmp_path)
    iid = w.finding("hygiene.padding:Land/Area", 3, PADDED, "hygiene")

    def agent(settings, case):
        p = case.staging / "pipelines" / "lands" / "models" / "lands.sql"
        p.write_text(p.read_text().replace("sum(Lost) as lost", "coalesce(sum(Lost), 0) as lost"))
        return done(case)
    case, verdict = run_heal(w.settings, iid, agent_fn=agent)
    assert verdict == "FAILED_VALIDATION"


def test_a_fix_in_one_of_the_two_tables_is_not_the_answer_for_both(tmp_path):
    w = padded_world(tmp_path)
    iid = w.finding("hygiene.padding:Land/Area", 3, PADDED, "hygiene")

    def agent(settings, case):
        trims(case, ["lands"])
        return done(case)
    case, verdict = run_heal(w.settings, iid, agent_fn=agent)
    assert verdict == "FAILED_VALIDATION" and "places" in said(case)


def test_no_basis_is_asked_for_when_no_flagged_value_changes_and_still_when_one_does(tmp_path):
    w = padded_world(tmp_path)
    ids = [w.finding("hygiene.padding:Land/Area", 3, PADDED, "hygiene"),
           w.finding("value_range:Head Count", 3, {"rule": "out_of_range", "column": "Head Count", "max": 134}, "value_range")]

    def trim_only(settings, case):
        trims(case)
        return done(case)
    case, verdict = run_heal(w.settings, ids, agent_fn=trim_only)
    assert verdict == "READY_FOR_APPROVAL" and "No flagged value is changed" in said(case), said(case)

    def and_a_value(settings, case):
        trims(case)
        for pid in ("lands", "places"):
            p = case.staging / "pipelines" / pid / "models" / f"{pid}.sql"
            p.write_text(p.read_text().replace("Head_Count", "least(Head_Count, 134)").replace("least(Head_Count, 134) as heads", "least(Head_Count, 134) as heads"))
        return done(case)
    shutil.rmtree(w.settings.proposals_dir)
    case, verdict = run_heal(w.settings, ids, agent_fn=and_a_value)
    assert verdict == "FAILED_VALIDATION"


def new_spelling(tmp_path):
    """The day a file writes its land names otherwise: `places` cannot say the zone any more and its check stops the
    load, while a true, high number in the same file is flagged too. Both tables carry that number under its own name."""
    w = World(tmp_path)
    for pid, model in (("places", "select Place_Name as place, Land_Area as land_area, _period as day, Head_Count as head_count, "
                                  "case when Land_Area like 'Land%' then replace(Land_Area, 'Land', '') end as zone "
                                  "from {{ ref('cleaned_counts') }}\n"),
                       ("lands", "select Place_Name as place, Land_Area as land_area, _period as day, Head_Count as head_count "
                                 "from {{ ref('cleaned_counts') }}\n")):
        (w.root / "pipelines" / pid / "models" / f"{pid}.sql").write_text(model)
    edit(w.root / "contracts" / "places.yaml", lambda d: d["validation_checks"].append(
        {"id": "zoned", "type": "not_null", "description": "every place has a zone", "params": {"columns": ["zone"]}}))
    rows = [[p, land.replace("Land", "Area "), n, lost] for p, land, n, lost in w.rows(3)]
    rows[2][2] = 900
    w.write(3, rows=rows)
    ids = [w.finding("volume.row_count", 3, family="volume", pid="places"),
           w.finding("value_range:Head Count", 3, {"rule": "out_of_range", "column": "Head Count", "max": 134}, "value_range", pid="places")]
    return w, ids


def test_a_fix_of_what_stopped_the_load_is_proven_although_a_true_value_was_flagged_too(tmp_path):
    w, ids = new_spelling(tmp_path)

    def fix(settings, case, head="Head_Count"):
        p = case.staging / "pipelines" / "places" / "models" / "places.sql"
        p.write_text(p.read_text().replace("then replace(Land_Area, 'Land', '') end",
                                           "then replace(Land_Area, 'Land', '') when Land_Area like 'Area %' then replace(Land_Area, 'Area ', '') end")
                     .replace("Head_Count as head_count", f"{head} as head_count"))
        return done(case)
    case, verdict = run_heal(w.settings, ids, agent_fn=fix)
    assert verdict == "READY_FOR_APPROVAL" and "No flagged value is changed" in said(case), said(case)
    # the same fix that also makes the flagged number another one is still asked what says so
    shutil.rmtree(w.settings.proposals_dir)
    case, verdict = run_heal(w.settings, ids, agent_fn=lambda s, c: fix(s, c, "least(Head_Count, 134)"))
    assert verdict == "FAILED_VALIDATION" and "basis" in said(case), said(case)
