"""A column that has held nested values from the first file on is one of nested values, whatever the contract calls it;
a value that is not nested is what does not fit it (brief AC, stage 3). Invented data."""
from __future__ import annotations

from tests.ac.test_s3_promises import LAST, Rig

SCHEMA = {"no": "string", "at": "datetime", "code": "string", "amount": "float64", "slip": "string"}


def _nested(i, rows):
    return [{**r, "slip": {"tax": 1.5, "lines": [1, 2]}} for r in rows]


def _rig(tmp_path):
    return Rig(tmp_path, format="jsonl", path_pattern="${DATA_ROOT}/in/s_{YYYY}-{MM}-{DD}.csv", expected_schema=SCHEMA)


def _found(r, i):
    return [f for k, f in r.found(i).items() if k == "schema.type_change:slip"]


def test_nested_from_the_first_file_on_is_no_finding(tmp_path):
    r = _rig(tmp_path)
    r.history(_nested)
    r.put(LAST, _nested(LAST, r.rows(LAST)))
    assert _found(r, LAST) == [] and _found(r, 3) == []


def test_words_where_nested_values_always_were_are_told(tmp_path):
    r = _rig(tmp_path)
    r.history(_nested)
    r.put(LAST, [{**x, "slip": "see the paper"} for x in r.rows(LAST)])
    [f] = _found(r, LAST)
    seen = next(iter(f["observed"]["per_file"].values()))
    assert seen["shapes"] == ["text"] and seen["bad_values"] == seen["non_null"] == 24 and "see the paper" in seen["examples"][0]


def test_nested_values_in_a_column_of_words_are_still_told(tmp_path):
    r = _rig(tmp_path)
    r.history(lambda i, rows: [{**x, "slip": "a word"} for x in rows])
    r.put(LAST, _nested(LAST, r.rows(LAST)))
    [f] = _found(r, LAST)
    assert next(iter(f["observed"]["per_file"].values()))["shapes"] == ["nested values"]
