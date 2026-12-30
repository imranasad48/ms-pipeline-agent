"""A fix may repair what the system believes about a source: how its files are named, when they come, which delivered
column is which (brief AC, stage 5). The agent proposes; the rules say whether it holds."""
from __future__ import annotations

import datetime as dt
import json

import pytest
import yaml

from pipeline_agent.contracts import periods as P
from pipeline_agent.contracts.schema import validate_contract
from pipeline_agent.detection import watch
from pipeline_agent.detection.checks.context import Context
from pipeline_agent.detection.config import load_config
from pipeline_agent.detection.manifest import build_manifest, compile_source
from pipeline_agent.detection.schedule import due_before, expected_files
from pipeline_agent.healing import source_change as SC
from pipeline_agent.ledger import places
from tests.bikeshare.world import TEST_DAY
from tests.lifecycle.test_bikeshare_lifecycle import DAY
from tests.lifecycle.test_bikeshare_outcomes import _contract, _decide, _tried, _trips, system      # noqa: F401  (fixture)

D = dt.date.fromisoformat


def source(**more) -> dict:
    return {"id": "sales", "format": "csv", "path_pattern": "${DATA_ROOT}/in/sales_{YYYY}-{MM}-{DD}.csv",
            "schedule": {"cadence": "weekly", "weekday": 2, "period": "filename", "available_after_hours": 30},
            "expected_schema": {"no": "string", "amount": "float64"}, **more}


def contract(*sources) -> dict:
    return {"contract_version": 2, "pipeline_id": "t", "sources": list(sources), "destination": {"table": "t"},
            "orchestration": {"schedule": "@daily", "start_date": "2027-01-01"},
            "validation_checks": [{"id": "rows", "type": "row_count", "description": "x", "params": {"min": 1}}]}


def put(root, *names):
    for n in names:
        (root / n).parent.mkdir(parents=True, exist_ok=True)
        (root / n).write_text("no,amount\n1,2.5\n")


# ------------------------------------------------------------------ a source is judged by what was so on the day
CHANGED = {"path_pattern": "${DATA_ROOT}/in/export_{YYYY}{MM}{DD}.csv",
           "schedule": {"cadence": "weekly", "weekday": 0, "period": "filename", "available_after_hours": 30},
           "earlier": [{"until": "2027-03-31", "path_pattern": "${DATA_ROOT}/in/sales_{YYYY}-{MM}-{DD}.csv", "weekday": 2}]}


def test_every_file_is_placed_by_what_was_so_on_the_day_it_carries(tmp_path):
    put(tmp_path, "in/sales_2027-03-24.csv", "in/sales_2027-03-31.csv", "in/export_20270405.csv", "in/export_20270412.csv",
        "in/sales_2027-04-07.csv", "in/export_20270329.csv")
    assert validate_contract(contract(source(**CHANGED))) == []
    spec = compile_source(source(**CHANGED))
    assert [r for r, _ in P.files(spec, tmp_path)] == ["in/sales_2027-03-24.csv", "in/sales_2027-03-31.csv", "in/export_20270405.csv",
                                                       "in/export_20270412.csv"]
    got = {p.rel: p.kind for p in places({"sales": spec}, tmp_path)}
    assert got["in/sales_2027-04-07.csv"] == got["in/export_20270329.csv"] == "unplaced"        # the names of the other time
    assert [f.rel for f in expected_files(spec, D("2027-03-31"), tmp_path)] == ["in/sales_2027-03-31.csv"]
    assert [f.rel for f in expected_files(spec, D("2027-04-05"), tmp_path)] == ["in/export_20270405.csv"]
    assert expected_files(spec, D("2027-04-07"), tmp_path) == []
    assert due_before(spec, D("2027-04-05")) == D("2027-03-31") and due_before(spec, D("2027-04-12")) == D("2027-04-05")


def test_what_was_so_earlier_is_checked_like_the_rest_of_the_contract():
    def errors(**more):
        return " ".join(validate_contract(contract(source(**{**CHANGED, **more}))))
    assert "says nothing that was different" in errors(earlier=[{"until": "2027-03-31"}])
    assert "YYYY-MM-DD" in errors(earlier=[{"until": "March", "weekday": 2}])
    assert "end on the same day" in errors(earlier=[{"until": "2027-03-31", "weekday": 2}, {"until": "2027-03-31", "weekday": 3}])
    assert "weekday" in errors(earlier=[{"until": "2027-03-31", "weekday": 9}])


def test_a_source_without_a_changed_past_keeps_its_fingerprint():
    a, b = compile_source(source()), compile_source(source(**CHANGED))
    assert "earlier" not in json.dumps(source()) and a.fingerprint != b.fingerprint and a.eras() == [(None, None, a)]


# ------------------------------------------------------------------ a part of the path is a column
PARTS = {"path_pattern": "${DATA_ROOT}/in/{shop}/{shop}_{YYYY}-{MM}-{DD}.csv", "parts": {"shop": ["north", "south"]},
         "schedule": {"cadence": "daily", "period": "filename", "available_after_hours": 30},
         "expected_schema": {"no": "string", "amount": "float64", "shop": "string"}}


def test_folders_of_one_layout_are_one_source_with_the_folder_as_a_column(tmp_path):
    from pipeline_agent.detection.readers import profile_file
    put(tmp_path, "in/north/north_2027-03-01.csv", "in/south/south_2027-03-01.csv", "in/north/south_2027-03-01.csv",
        "in/west/west_2027-03-01.csv")
    assert validate_contract(contract(source(**PARTS))) == []
    spec = compile_source(source(**PARTS))
    assert [r for r, _ in P.files(spec, tmp_path)] == ["in/north/north_2027-03-01.csv", "in/south/south_2027-03-01.csv"]
    due = expected_files(spec, D("2027-03-01"), tmp_path)
    assert [f.rel for f in due] == ["in/north/north_2027-03-01.csv", "in/south/south_2027-03-01.csv"]
    prof = profile_file(due[1], spec, ())
    assert prof.columns == ["no", "amount", "shop"] and prof.records[0]["shop"] == "south"
    lost = {p.rel: p for p in places({"sales": spec}, tmp_path) if p.kind == "unplaced"}
    from pipeline_agent.ledger import reason
    assert "“west” in the place of the shop" in reason(lost["in/west/west_2027-03-01.csv"], spec)      # told, never taken in


def test_a_part_needs_its_known_values_and_its_column():
    def errors(**more):
        return " ".join(validate_contract(contract(source(**{**PARTS, **more}))))
    assert "must list the known values of shop" in " ".join(validate_contract(contract(source(**{k: v for k, v in PARTS.items() if k != "parts"}))))
    assert "must be a string column" in errors(expected_schema={"no": "string", "amount": "float64"})
    assert "is named by no path pattern" in errors(parts={"shop": ["north"], "town": ["a"]})


# ------------------------------------------------------------------ is a mapped pair the same content?
CFG = load_config(workspace=False)


@pytest.mark.parametrize("old, new, dtype, ok, said", [
    ([["north", "south"] * 9], ["south", "north", "north"], "string", True, "held before"),
    ([["north", "south"] * 9], ["N", "S", "N"], "string", False, "none of them"),                       # spelled anew: a reason is needed
    ([[f"A-{i}" for i in range(40)]], [f"B-{i}" for i in range(9)], "string", True, "written like"),
    ([[f"A-{i}" for i in range(40)]], ["2027-01-01", "2027-01-02"], "string", False, "written like"),
    ([[3, 9, 14, 20, 33, 41, 8, 12.5]], [11, 7, 30], "float64", True, "nine of ten"),
    ([[3, 9, 14, 20, 33, 41, 8, 12.5]], [660, 420, 1800], "float64", False, "nine of ten"),             # sixty times as much: another unit
    ([[100, 101, 104], [110, 111, 114], [120, 121, 124]], [130, 131, 134], "float64", True, "moved by up to 10"),      # it rises, and goes on rising
    ([[100, 101, 104], [110, 111, 114], [120, 121, 124]], [1300, 1310, 1340], "float64", False, "moved by up to 10"),
    ([[]], ["x"], "string", False, "no value to compare"),
])
def test_a_pair_of_columns_is_compared_by_what_the_column_held(old, new, dtype, ok, said):
    got, why, _ = SC.alike(old, new, dtype, CFG)
    assert got is ok and said in why, why


# ------------------------------------------------------------------ the whole way: a file nobody placed, one fix, one approval
NEW_NAME = f"ledger/journeys_{DAY}.csv"


def other_name(s, change=lambda rows: rows) -> None:
    """The vendor names the day's file differently (and may change its columns with it)."""
    s.rides().unlink()
    rows = change(s.world.ride_rows(TEST_DAY))
    (s.world.root / NEW_NAME).write_text("\n".join(";".join(map(str, r)) for r in [list(rows[0]), *(r.values() for r in rows)]) + "\n")


def renames_the_source(until="2027-04-25", aliases=None, mapping=None, **decision):
    def agent(settings, case):
        facts = json.loads((case.staging / "case" / "source_files.json").read_text())["rides"]
        assert [x["file"] for x in facts["files_without_a_place"]] == [NEW_NAME] and facts["files_with_a_place"]
        agent.facts = facts

        def edit(raw):
            [src] = [x for x in raw["sources"] if x["id"] == "rides"]
            if until:
                src["earlier"] = [{"until": until, "path_pattern": src["path_pattern"]}]
            src["path_pattern"] = "${DATA_ROOT}/ledger/journeys_{YYYY}-{MM}-{DD}.csv"
            if aliases:
                src["aliases"] = aliases
        _contract(case, edit, "the ledger's files have another name since 26 April 2027")
        out = _decide(case, "FIX", "the files are named differently now")
        p = case.staging / "agent_out" / "decision.json"
        p.write_text(json.dumps({**json.loads(p.read_text()), **({"mapping": mapping} if mapping else {})}))
        return out
    return agent


def validation(s, inc) -> dict:
    return json.loads((s.svc.settings.proposals_dir / inc["proposal_id"] / "validation.json").read_text())


def unplaced(s) -> dict:
    [inc] = s.store.incidents("check_id=?", ("files.unplaced",))
    assert inc["proposal_id"], [(j["status"], j.get("error")) for j in s.store.jobs(kind="heal")]
    return inc


def test_a_file_under_a_new_name_is_placed_by_an_approved_change_of_the_contract(system):      # noqa: F811
    s = system
    s.af.trigger("trips", "first")
    before = _trips(s)[0][0]
    other_name(s)
    s.agent = renames_the_source()
    s.detect()
    s.work()
    inc = unplaced(s)
    assert inc["status"] == "proposal_ready", (inc["reason"], validation(s, inc))
    v = validation(s, inc)
    assert v["proofs"]["placed"]["rides"]["ok"] and v["proofs"]["added"]["ok"] and v["proofs"]["stated"]["ok"] and v["proofs"]["whole"]["ok"]
    assert "placed:rides" in v["target_keys"]
    lost_day = _trips(s, f"SELECT COUNT(*) FROM trips WHERE ride_date='{DAY}'")
    s.svc.apply_proposal(inc["proposal_id"], confirm_redefined=["source:rides"], channel="test")
    s.work()
    inc = unplaced(s)
    assert (inc["status"], inc["resolution"]) == ("resolved", "fix_verified"), inc["reason"]
    assert _trips(s)[0][0] == before and _trips(s, f"SELECT COUNT(*) FROM trips WHERE ride_date='{DAY}'") == lost_day
    s.detect()
    assert unplaced(s)["status"] == "resolved"


def test_a_change_that_takes_the_place_of_the_earlier_files_is_not_proven(system):      # noqa: F811
    s = system
    s.af.trigger("trips", "first")
    other_name(s)
    s.agent = renames_the_source(until="")                 # every file from before the change would belong nowhere
    s.detect()
    s.work()
    inc = unplaced(s)
    assert inc["status"] != "proposal_ready"
    why = validation(s, inc)["proofs"]["placed"]["rides"]["why"]
    assert "would lose it" in why


def test_a_new_layout_is_mapped_in_the_same_change_and_a_pair_that_does_not_fit_needs_its_reason(system):      # noqa: F811
    s = system
    s.af.trigger("trips", "first")
    other_name(s, lambda rows: [{("cost" if k == "fare_eur" else k): (round(v * 100) if k == "fare_eur" else v) for k, v in r.items()} for r in rows])
    s.agent = renames_the_source(aliases={"fare_eur": ["cost"]})
    s.detect()
    s.work()
    inc = unplaced(s)
    p = validation(s, inc)["proofs"]["mapped"]["rides.fare_eur"]
    assert _tried(s, inc) and not p["ok"] and "nine of ten" in p["why"], (inc["reason"], p)
    assert s.agent.facts["what_the_newest_hold"][0]["columns_gone"] == ["fare_eur"]
    # the vendor sends the file once more; now the unit is said, and the pair holds what the column held
    (s.world.root / NEW_NAME).write_text("".join((s.world.root / NEW_NAME).read_text().splitlines(keepends=True)[:-1]))
    s.agent = renames_the_source(aliases={"fare_eur": [{"name": "cost", "divide_by": 100}]})
    s.detect()
    s.work()
    inc = unplaced(s)
    assert inc["status"] == "proposal_ready", (inc["reason"], validation(s, inc).get("stopped"), validation(s, inc)["regressions"], validation(s, inc)["errors_after"])
    assert validation(s, inc)["proofs"]["mapped"]["rides.fare_eur"]["alike"]


def test_a_reason_the_agent_states_is_shown_with_the_pair(system):      # noqa: F811
    s = system
    other_name(s, lambda rows: [{("bike" if k == "bike_ref" else k): v for k, v in r.items()} for r in rows])
    spec = {"rides": compile_source(next(x for x in yaml.safe_load((s.ws.contracts / "trips.yaml").read_text())["sources"] if x["id"] == "rides"))}
    changed = {"rides": compile_source({**source(), "id": "rides", "aliases": {"no": ["bike", "no"]}})}
    assert SC.new_names(spec, changed) == [("rides", "no", "bike")]


# ------------------------------------------------------------------ what a change of layout says, and does not say
def test_columns_gone_and_new_are_one_finding_with_the_facts(tmp_path):
    raw = contract(source(schedule={"cadence": "daily", "period": "filename", "available_after_hours": 30}, expected_schema={"no": "string", "town": "string", "amount": "float64"}))
    (tmp_path / "in").mkdir()
    rows = [(i, f"t{i}", i * 1.5) for i in range(12)]
    for day, head in (("2027-03-01", "no,town,amount"), ("2027-03-02", "no,place,total")):
        (tmp_path / "in" / f"sales_{day}.csv").write_text(head + "\n" + "\n".join(",".join(map(str, r)) for r in rows) + "\n")
    ctx = Context(tmp_path, tmp_path / "w.db", load_config(workspace=False))
    out = watch.run_pass([build_manifest(raw)], ctx, None, dt.datetime(2027, 3, 2, 23))
    got = [f for u in out["units"] for f in u["findings"] if f["family"] == "schema"]
    assert [f["check_id"] for f in got] == ["schema.columns_changed"]
    said = got[0]["observed"]["per_file"]["in/sales_2027-03-02.csv"]
    assert (said["gone"], said["new"]) == (["town", "amount"], ["place", "total"])
    assert {(x["gone"], x["new"]) for x in said["share_values"]} == {("town", "place"), ("amount", "total")}
    assert "renamed" not in json.dumps(got) and "paired" not in json.dumps(got)


# ------------------------------------------------------------------ the owner says it on the page of the source
def test_the_owner_says_how_files_are_named_and_it_goes_through_the_same_trial(system):      # noqa: F811
    s = system
    s.af.trigger("trips", "first")
    before = _trips(s)[0][0]
    other_name(s)
    s.agent = lambda settings, case: _decide(case, "ESCALATE", "I do not know")
    s.detect()
    s.work()
    s.agent = lambda settings, case: pytest.fail("no agent is needed to write down what the owner says")
    with pytest.raises(ValueError, match="nothing is different"):
        s.svc.source_says("rides", {"pattern": "ledger/rides_{YYYY}{MM}{DD}.csv"})
    with pytest.raises(ValueError, match="cannot be written like that"):
        s.svc.source_says("rides", {"pattern": "ledger/journeys_*.csv"})
    out = s.svc.source_says("rides", {"pattern": "ledger/journeys_{YYYY}-{MM}-{DD}.csv", "since": DAY})
    s.work()
    inc = s.store.incident(out["incident_id"])
    assert inc["status"] == "proposal_ready", (inc["reason"], inc["proposal_id"] and validation(s, inc))
    s.svc.apply_proposal(inc["proposal_id"], confirm_redefined=["source:rides"], channel="test")
    s.work()
    s.detect()                                              # the next look at the folder, seconds later
    assert (s.store.incident(out["incident_id"])["resolution"], unplaced_any(s)["status"]) == ("fix_verified", "resolved")
    assert _trips(s)[0][0] == before


def unplaced_any(s) -> dict:
    [inc] = s.store.incidents("check_id=?", ("files.unplaced",))
    return inc


def test_a_clock_the_owner_names_changes_the_moments_and_nothing_else(system):      # noqa: F811
    s = system
    s.af.trigger("trips", "first")
    out = s.svc.source_says("rides", {"zone": "Europe/Rome"})
    s.work()
    inc = s.store.incident(out["incident_id"])
    assert inc["status"] == "proposal_ready", (inc["reason"], inc["proposal_id"] and validation(s, inc))


def test_the_page_of_a_source_says_how_it_is_delivered_and_takes_another_word():
    from pipeline_agent.dashboard.ui import change as CH
    a, b = source(), source(**CHANGED, time_zone="Europe/Rome", aliases={"amount": [{"name": "pence", "divide_by": 100}]})
    said = " ".join(CH.differences(a, b))
    assert "named “in/export_{YYYY}{MM}{DD}.csv”, not “in/sales_{YYYY}-{MM}-{DD}.csv”" in said
    assert "expected on Mondays, not on Wednesdays" in said and "until 2027-03-31 it stays as it was" in said
    assert "the clock of Europe/Rome" in said and "“pence” is read as “amount”, its values divided by 100" in said
