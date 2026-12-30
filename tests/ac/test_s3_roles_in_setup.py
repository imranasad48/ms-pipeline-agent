"""What setup says of a column: a number that happens to lie inside another source's numbers refers to nothing, a link
that is understood does, and a running number is no measured quantity (brief AC, stage 3). Invented data."""
from __future__ import annotations

from pipeline_agent import roles as RO
from pipeline_agent.dashboard.ui import setuppage as SP
from pipeline_agent.profiling import profile as PR
from pipeline_agent.setup import identity as ID


def test_a_number_inside_other_numbers_is_no_identifier():
    prof = {"columns": [{"name": "hour", "type": "int64", "role": RO.MEASUREMENT, "role_why": "its values are numbers that go up and down"},
                        {"name": "slip", "type": "int64", "role": RO.MEASUREMENT, "role_why": "x", "near_unique_within_file": "98%"}],
            "references": [{"column": "hour", "parent": "sales/s_*.csv", "parent_column": "no", "parent_column_unique_within_each_file": True}]}
    PR._identifiers(prof)
    hour, slip = prof["columns"]
    assert hour["role"] == RO.MEASUREMENT and "sales" not in hour["role_why"]
    assert slip["role"] == RO.IDENTIFIER and slip["role_why"] == "almost no value comes twice in a file"
    assert {x["column"] for x in prof["identifier_columns"]} == {"hour", "slip"}            # still never offered as a list of values


def test_a_running_number_is_not_asked_about_as_an_amount():
    column = {"name": "entry", "type": "int64", "role": RO.RUNNING, "min": 5, "max": 90000, "distinct": 300}
    assert not ID.is_quantity("entry", {"columns": [column]})
    assert ID.is_quantity("entry", {"columns": [{**column, "role": RO.MEASUREMENT}]})


def test_a_link_that_is_understood_says_what_a_column_refers_to():
    cols = [{"name": n, "type": t, "role": r, "role_why": "seen", "examples": []} for n, t, r in
            (("shop", "string", RO.CATEGORY), ("hour", "int64", RO.MEASUREMENT))]
    doc = {"sources": {"sales": {"id": "sales", "facts": {"columns": cols}, "understanding": {
        "name": "Sales", "columns": {}, "links": [{"column": "shop", "to": "shops", "to_column": "code"}]}},
        "shops": {"id": "shops", "facts": {}, "understanding": {"name": "Shops"}}}}
    page = SP._panel(doc, "sales", False, False)
    assert "I take it as: identifier, because it refers to a record of Shops." in page
    assert "I take it as: measurement" in page and "reference child" not in page
