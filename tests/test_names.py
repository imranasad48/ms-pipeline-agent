"""Friendly names and meanings (pipeline_agent/names.py): validated against the contracts, used by
the plain pages in place of ids, and WORDS ONLY: on a loaded bike-share workspace, saving or
changing them changes no table, no check result, no detection result, no learned value and nothing
a load decides by (the proof the brief asks for), for a dbt pipeline and for a Python one."""
from __future__ import annotations

import hashlib
import json
import sqlite3
import sys

import pytest
import yaml

from pipeline_agent import names as N
from pipeline_agent.healing.proposals import decision_record
from tests.lifecycle.test_bikeshare_dbt import DbtSys
from tests.lifecycle.test_bikeshare_outcomes import Sys2

WORDS = {
    "sources": {
        "rides": {"name": "Ride ledger", "meaning": "Every ride a customer took.", "row": "One row is one ride.",
                  "columns": {"ride_ref": {"name": "Ride number", "meaning": "The number printed on the receipt."},
                              "fare_eur": {"name": "Fare", "meaning": "What the customer paid, in euros."}}},
        "dock_feed": {"name": "Dock status feed", "meaning": "What each dock reported that day."},
    },
    "tables": {
        "trips": {"name": "Trips", "meaning": "One line per ride, with the dock it started from.",
                  "row": "One row is one ride.",
                  "columns": {"ride_ref": {"name": "Ride number"}, "minutes": {"name": "Length in minutes"}}},
    },
}


def decided():
    return decision_record("test", "tester")


# ------------------------------------------------------------------ validation
@pytest.fixture
def contracts(tmp_path):
    d = tmp_path / "contracts"
    d.mkdir()
    (d / "p.yaml").write_text(yaml.safe_dump({
        "contract_version": 2, "pipeline_id": "p",
        "sources": [{"id": "orders", "format": "csv", "path_pattern": "${DATA_ROOT}/o_{YYYY}-{MM}-{DD}.csv",
                     "schedule": {"cadence": "daily", "period": "filename", "available_after_hours": 24},
                     "expected_schema": {"id": "string", "amount": "float64"}}],
        "validation_checks": [{"id": "cols", "type": "columns", "description": "the columns",
                               "params": {"columns": ["id", "total"]}}],
        "destination": {"table": "order_totals", "load_time_column": "loaded_at"}}))
    return d


def test_names_are_validated_against_what_the_contracts_declare(contracts):
    good = {"sources": {"orders": {"name": "Orders", "meaning": "What was ordered.", "row": "One row is one order.",
                                   "columns": {"amount": {"name": "Amount", "meaning": "What it cost."}}}},
            "tables": {"order_totals": {"name": "Order totals", "columns": {"total": {"name": "Total"},
                                                                         "loaded_at": {"name": "Loaded at"}}}}}
    assert N.validate(good, contracts) == []
    bad = {"sources": {"orders": {"name": "Orders", "title": "x", "columns": {"nope": {"name": "N"}}},
                       "ghost": {"name": "Ghost"}},
           "tables": {"order_totals": {"name": "line one\nline two", "meaning": "m" * 300,
                                       "columns": {"amount": {"name": "Amount"}}}},
           "extra": 1}
    errors = "\n".join(N.validate(bad, contracts))
    for expect in ("unknown field 'extra'", "sources.orders: unknown field 'title'",
                   "sources.orders.columns.nope: the source has no column with this id",
                   "sources.ghost: no contract declares a source with this id",
                   "tables.order_totals.name: must be one line", "tables.order_totals.meaning: is 300 characters long",
                   "tables.order_totals.columns.amount: the table has no column with this id"):
        assert expect in errors, (expect, errors)
    two = {"sources": {"orders": {"name": "Same"}}, "tables": {"order_totals": {"name": "Same"}}}
    assert N.validate(two, contracts) == []                    # a source and a table may share a name ...
    (contracts / "q.yaml").write_text((contracts / "p.yaml").read_text().replace("pipeline_id: p", "pipeline_id: q")
                                      .replace("order_totals", "other_totals").replace("id: orders", "id: orders2")
                                      .replace("o_{YYYY}", "o2_{YYYY}"))
    twice = {"sources": {"orders": {"name": "Orders"}, "orders2": {"name": "orders"}}}
    assert "two sources a person could not tell apart" in "\n".join(N.validate(twice, contracts))   # ... two sources not


def test_a_save_that_is_not_valid_writes_nothing_and_a_valid_one_is_logged(contracts):
    with pytest.raises(N.NamesError) as ex:
        N.save(contracts, {"sources": {"ghost": {"name": "Ghost"}}}, decided())
    assert "no contract declares" in str(ex.value) and not N.path(contracts).exists()
    N.save(contracts, {"sources": {"orders": {"name": "  Orders  ", "columns": {"amount": {"name": "Amount"}}}}}, decided())
    words = N.load(contracts)
    assert words.name("source", "orders") == "Orders" and words.column("source", "orders", "amount") == "Amount"
    assert words.name("source", "nothing") == "" and words.column("table", "order_totals", "total") == ""
    [h] = N.history(contracts)
    assert h["by"] == "tester" and h["via"] == "test" and h["changed"] == 2
    N.save(contracts, N.merged(words.doc(), {"tables": {"order_totals": {"name": "Order totals"}}}), decided())
    assert N.load(contracts).name("source", "orders") == "Orders"          # merged over, not replaced
    assert [h["changed"] for h in N.history(contracts)] == [1, 2]
    kept, dropped = N.pruned({"sources": {"orders": {"name": "O", "columns": {"amount": {"name": "A"}, "gone": {"name": "G"}}},
                                          "ghost": {"name": "G"}}}, N.declared(contracts))
    assert list(kept["sources"]) == ["orders"] and list(kept["sources"]["orders"]["columns"]) == ["amount"]
    assert dropped == ["the column gone of orders", "the source ghost"]


# ------------------------------------------------------------------ words only: the proof
def _digest(path) -> str:
    return hashlib.sha1(path.read_bytes()).hexdigest()


def _tables(db) -> dict:
    """Every table of a warehouse file with its rows (the load-time columns and the system's own
    clocks left out: two loads never agree on those)."""
    con = sqlite3.connect(db)
    try:
        out = {}
        for (t,) in con.execute("SELECT name FROM sqlite_master WHERE type='table' ORDER BY name"):
            if t.startswith("_pa_"):
                continue
            cols = [r[1] for r in con.execute(f'PRAGMA table_info("{t}")') if r[1] not in ("ingested_at", "loaded_at")]
            out[t] = sorted(con.execute("SELECT " + ", ".join(f'"{c}"' for c in cols) + f' FROM "{t}"').fetchall(), key=repr)
        return out
    finally:
        con.close()


def _state(s) -> dict:
    """Everything a change of words must leave as it is."""
    from pipeline_agent.runtime import metadata as M
    from pipeline_agent.runtime.storage import workspace as SW
    run = M.latest_run(s.ws.warehouse, "trips")
    checks = sorted((c["check_id"], bool(c["passed"]), c.get("rows_checked"), c.get("failing_rows")) for c in run["checks"])
    layers = {}
    for layer in SW.LAYERS:
        st = SW.live(s.ws, layer)
        if st.exists() and layer != "ready":
            layers[layer] = {t: sorted(st.fetch(t)[1], key=repr) for t in st.tables() if not t.startswith("_pa_")}
    incidents = sorted((i["check_id"], i["source_id"], i["period"], i["status"], i["severity"], i["fingerprint"])
                       for i in s.store.incidents("1=1", ()))
    return {"ready": _tables(s.ws.warehouse), "layers": layers, "checks": checks, "run_status": run["status"],
            "rows_written": run.get("rows_written"), "incidents": incidents,
            "learned": {p.name: _digest(p) for p in sorted(s.ws.learned.glob("*.yaml"))},
            "contracts": {p.name: _digest(p) for p in sorted(s.ws.contracts.glob("*.yaml"))},
            "pipeline_files": {str(p.relative_to(s.ws.pipelines)): _digest(p)
                               for p in sorted(s.ws.pipelines.rglob("*")) if p.is_file() and "__pycache__" not in p.parts}}


def _fingerprint(s) -> str:
    """What decides whether the table must be built again (the plan of the latest load)."""
    from pipeline_agent.runtime import incremental as INC
    return str((INC.read_state(s.ws.warehouse, "trips")["meta"] or {}).get("fingerprint"))


@pytest.mark.parametrize("cls", [DbtSys, Sys2], ids=["dbt", "python"])
def test_a_change_of_names_changes_no_table_no_check_and_no_detection_result(tmp_path, cls):
    for m in ("trips", "trips.pipeline"):
        sys.modules.pop(m, None)
    s = cls(tmp_path)
    try:
        s.detect()
        s.af.trigger("trips", "before")
        s.work()
        before, fp = _state(s), _fingerprint(s)
        assert before["run_status"] == "succeeded" and before["ready"]["trips"] and before["checks"]
        dbt_before = None
        if cls is DbtSys:
            from pipeline_agent.dbt import workspace as DW
            dbt_before = DW.sync(s.ws, log=lambda *_: None)["fingerprint"]

        N.save(s.ws.contracts, WORDS, decided())                 # the words are given ...
        if cls is DbtSys:
            made = DW.sync(s.ws, log=lambda *_: None)
            assert made["fingerprint"] == dbt_before and not made["changed"]     # ... the project is the same build
            text = (DW.folder(s.ws) / "models" / "ready" / "trips" / "trips.yml").read_text()
            assert "description: Trips. One line per ride, with the dock it started from. One row is one ride." in text
            assert "Ride number. The number printed on the receipt." in \
                (DW.folder(s.ws) / "models" / "raw" / "sources.yml").read_text()
        summary = s.detect()                                       # ... detection looks again ...
        s.af.trigger("trips", "after_names")                       # ... and the table is loaded again
        s.work()
        after = _state(s)
        assert after == before, {k: (before[k], after[k]) for k in before if before[k] != after[k]}
        assert _fingerprint(s) == fp                               # nothing that decides a rebuild moved
        assert not summary.get("opened")

        changed = json.loads(json.dumps(WORDS))                    # ... and are changed again
        changed["sources"]["rides"]["name"] = "Rides of the day"
        changed["tables"]["trips"]["columns"]["minutes"] = {"name": "Minutes ridden", "meaning": "How long the ride took."}
        N.save(s.ws.contracts, changed, decided())
        s.detect()
        s.af.trigger("trips", "after_change")
        s.work()
        assert _state(s) == before and _fingerprint(s) == fp

        # what the plain pages call things now
        from pipeline_agent.dashboard.data import Paths
        from pipeline_agent.dashboard.ui import model as UM
        w = UM.World(Paths.from_workspace(s.ws))
        assert w.source_name("rides") == "Rides of the day" and w.table_name("trips") == "Trips"
        assert w.source_name("telemetry") == "Telemetry"           # no words given: the id as words, as before
        assert w.column_name("table", "trips", "minutes") == "Minutes ridden"
        assert w.column_name("table", "trips", "fare_eur") == "Fare"       # carried from the source it comes from
        assert w.column_name("source", "rides", "bike_ref") == "Bike ref"
    finally:
        s.stop()
        for m in ("trips", "trips.pipeline"):
            sys.modules.pop(m, None)


def test_a_finding_is_told_with_the_columns_friendly_name():
    from pipeline_agent import plain as P
    words = N.Names(WORDS)
    inc = {"check_id": "value_range.out_of_bounds:fare_eur", "source_id": "rides", "period": "2027-04-26",
           "observed_json": "{}"}
    # brief X4, 4.4: the friendly name once, with the real name beside it
    assert "fare_eur" in P.seen(inc) and "“Fare” (fare_eur)" in P.seen(inc, words) and P.seen(inc, words).count("Fare") == 1
    assert P.where(inc) == "rides, 2027-04-26" and P.where(inc, words) == "Ride ledger, 2027-04-26"
    renamed = {**inc, "check_id": "schema.renamed:ride_ref->rideRef"}
    assert "“Ride number” (ride_ref → rideRef)" in P.seen(renamed, words)          # both real names (X4, 4.4)


def test_a_sentence_written_with_ids_is_said_with_the_names():
    names = N.Names({"sources": {"day_book": {"name": "Day book", "columns": {"entry_no": {"name": "Entry number"}}}},
                     "tables": {"all_entries": {"name": "All entries", "columns": {
                         "booked_at": {"name": "Booked at"}, "entry_no": {"name": "Entry number"}}}}})
    assert N.reword(names, "booked_at is an ISO datetime", "table", "all_entries") == "Booked at is an ISO datetime"
    assert N.reword(names, "Every row of all_entries has its entry_no.", "table", "all_entries") == \
        "Every row of all entries has its entry number."
    # what is not an id of the workspace, and what has no underscore, stays as written
    assert N.reword(names, "Every amount is a number; unknown_thing stays", "table", "all_entries") == \
        "Every amount is a number; unknown_thing stays"
    assert N.reword(None, "booked_at is set") == "booked_at is set"
    from pipeline_agent import plain as P
    inc = {"check_id": "referential.orphan:entry_no->day_book.entry_no", "source_id": "day_book", "observed": "{}"}
    assert "(Entry number, looked up in Day book)" in P.seen(inc, names)
    assert "entry_no->day_book.entry_no" in P.seen(inc)            # without names: as before
