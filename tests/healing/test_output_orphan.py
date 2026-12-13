"""An orphan finding re-evaluated on a destination table (brief T2). Its values are the keys as
delivered; padded and unpadded are one value to the row rule, so a destination whose padded keys
were cleaned is judged against the parent's keys: a cleaned key the parent knows passes, one it
does not know fails, a key left padded fails. Without the parent's keys the strict reading stays."""
from __future__ import annotations

import json
import sqlite3

from pipeline_agent.healing.triage import FAIL, PASS, output_status

INC = {"check_id": "referential.orphan:code->products.id",
       "observed_json": json.dumps({"row_rule": {"rule": "orphan", "column": "code",
                                                 "values": ["\tP-1", "P-2 ", "P-9 "]}})}
PARENTS = {"P-1", "P-2", "P-3"}


def _status(tmp_path, codes, parents=PARENTS):
    db = tmp_path / "wh.db"
    con = sqlite3.connect(db)
    con.execute("CREATE TABLE counts (code TEXT, qty INTEGER)")
    con.executemany("INSERT INTO counts VALUES (?, ?)", [(c, 1) for c in codes])
    con.commit()
    con.close()
    return output_status(INC, db, "counts", parent_keys=parents)


def test_keys_cleaned_to_parent_keys_pass(tmp_path):
    assert _status(tmp_path, ["P-1", "P-2", "P-3"]) == PASS


def test_a_key_left_padded_fails(tmp_path):
    assert _status(tmp_path, ["P-1", "P-2 ", "P-3"]) == FAIL


def test_a_cleaned_key_the_parent_does_not_know_fails(tmp_path):
    assert _status(tmp_path, ["P-1", "P-2", "P-9"]) == FAIL


def test_without_the_parent_keys_the_strict_reading_stays(tmp_path):
    assert _status(tmp_path, ["P-1", "P-2", "P-3"], parents=None) == FAIL
