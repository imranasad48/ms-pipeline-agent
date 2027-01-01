"""What a person sent back can end in a change that was tried and is not proven: it waits for them, once, with its page.
And a proof objects to changed values only when the change touches them (brief AC, stage 4)."""
from __future__ import annotations

import json
from types import SimpleNamespace

import pytest

from pipeline_agent.healing import triage as T


def test_a_change_from_a_persons_words_is_shown_once_and_can_be_opened():
    from pipeline_agent.dashboard.ui.model import World
    incs = [{"incident_id": f"i{n}", "occurrence": 1, "status": "escalated", "proposal_id": "p-1", "check_id": f"nulls.spike:c{n}",
             "source_id": "stock", "pipeline_id": "shelves", "period": "2027-01-04", "detected_at": "2027-01-04T00:00:00",
             "observed_json": "{}", "check_family": "nulls"} for n in range(3)]
    change = {"proposal_id": "p-1", "status": "TRIED_NOT_PROVEN", "pipeline_id": "shelves"}
    me = SimpleNamespace(ready=[], tried=[change], holds={}, open=incs, incidents=incs, names=None,
                         sent_back=lambda: {i["incident_id"]: {"why": "instruction", "occurrence": 1, "instruction": "Leave them empty."} for i in incs},
                         where=lambda i: "Stock", pipeline_table=lambda p: p, _versions=lambda: [],
                         ways_out=lambda i: [("treat", "stuck")], _sent_back_need=lambda i, b: pytest.fail("told as impossible"))
    got = World._needs(me)
    assert len(got) == 1 and got[0]["proposal"] is change                 # its review page opens from this
    assert "tried, and there is an objection to it" in got[0]["title"] and "Leave them empty." in got[0]["text"]


def case(tmp_path, before, after, *checks):
    for d, text in (("originals", before), ("staging", after)):
        f = tmp_path / d / "pipelines" / "shelves" / "models" / "shelves.sql"
        f.parent.mkdir(parents=True)
        f.write_text(text)
    return SimpleNamespace(targets=list(checks), incident=checks[0], live_files=["pipelines/shelves/models/shelves.sql"],
                           originals=tmp_path / "originals", staging=tmp_path / "staging", pipeline_id="shelves")


EMPTY = {"check_id": "nulls.spike:weight", "observed_json": json.dumps({"row_rule": {"rule": "null", "column": "weight"}})}
LAYOUT = {"check_id": "schema.columns_changed", "observed_json": "{}"}
SQL = "select shop,\n  weight,\n  colour\nfrom stock\n"


def test_a_change_that_names_no_flagged_column_changed_no_flagged_value(tmp_path):
    got = T.values_not_touched(case(tmp_path, SQL, SQL.replace("colour", "coalesce(colour, tint) as colour"), LAYOUT, EMPTY), None)
    assert got["ok"] and got["values_unchanged"] and "weight" in got["why"]


def test_a_change_that_names_one_still_owes_its_reason(tmp_path):
    assert T.values_not_touched(case(tmp_path, SQL, SQL.replace("  weight", "  coalesce(weight, 0) as weight"), LAYOUT, EMPTY), None) is None


def test_a_finding_about_values_alone_still_owes_its_reason(tmp_path):
    assert T.values_not_touched(case(tmp_path, SQL, SQL + "where colour is not null\n", EMPTY), None) is None


@pytest.mark.parametrize("change,touched", [
    ("select shop, w, colour from a union all select shop, tint as w, colour from a", False),      # one more part of a union
    ("select shop, coalesce(w, 0) as w, colour from a", True),                                      # by the name it was given
    ("select shop, w, colour from a where colour is not null", True),                               # rows are left out
    ("select shop, w, upper(colour) as colour from a", False),
    ("select shop, w, colour from other", True),
    ("select shop, w, colour from a -- weight", False),
    ("select shop, w, colour, (select max(w) from a) as top from a", True)])
def test_what_a_rewritten_model_touches(change, touched):
    from pipeline_agent.healing.touched import touches
    head = "with a as (select shop, weight as w, colour from stock), b as (select shop, tint, colour from more)\n"
    assert touches(head + "select shop, w, colour from a", head + change, ["weight"]) is touched


def test_a_change_that_touches_no_value_is_not_told_as_one_that_does():
    from pipeline_agent.dashboard.ui import change as C
    v = {"verdict": "READY_FOR_APPROVAL", "proofs": {"basis": {"ok": True, "values_unchanged": True, "why": "nothing names it"}}}
    said = " ".join(C.tested(v, None, lambda s: s, {}, None, {}))
    assert "they load as they were delivered" in said and "other values" not in said
