"""Brief X6, stage 1: a correct repair can pass its proof, and nothing is lost silently.

The three repairs the hand test saw refused, each in a small workspace of its own: a fix of what
identifies a row (fault 2), a fix beside a check the trial slice can never pass (fault 3), and a
comparison of two loads whose averages differ in their last digit (fault 4). And fault 7: "nothing
needed to change" is said of the whole table, never of one file."""
from __future__ import annotations

import json
import random
import shutil
import sys

import pytest
import yaml

from pipeline_agent.contracts import rowrules as RR
from pipeline_agent.healing import triage as T
from pipeline_agent.healing import verdict as V
from pipeline_agent.healing.heal import run_heal
from pipeline_agent.healing.settings import Settings
from pipeline_agent.runtime.dag import dag_file_text
from pipeline_agent.runtime.storage.samerows import unmatched
from pipeline_agent.state import Store

INC = "inc_counts001"
DAYS = ("2027-03-01", "2027-03-02", "2027-03-03", "2027-03-04")
KEEP_LAST = '''from pipeline_agent.runtime import Pipeline

pipeline = Pipeline("counts")


@pipeline.transform
def build(sources):
    c = sources.read("counts")
    c = c.drop_duplicates(subset=["product", "system_qty"], keep="last")
    names = sources.read("names").drop_duplicates(subset=["product"], keep="last")
    return c.merge(names, on="product", how="left")[["count_day", "zone", "product", "system_qty", "counted_qty", "label"]]
'''
KEEP_ALL = KEEP_LAST.replace('c.drop_duplicates(subset=["product", "system_qty"], keep="last")', "c.drop_duplicates()")


def _source(sid, columns, unique, critical):
    return {"id": sid, "format": "csv", "path_pattern": "${DATA_ROOT}/in/" + sid + "_{YYYY}-{MM}-{DD}.csv",
            "schedule": {"cadence": "daily", "period": "filename", "available_after_hours": 24},
            "expected_schema": columns, "unique": [unique], "critical_columns": critical}


class World:
    """Counts of products per day and zone, and the products' names (each day's file names only that day's)."""

    def __init__(self, tmp, checks=()):
        self.data, self.root = tmp / "data", tmp / "ws"
        (self.data / "in").mkdir(parents=True)
        (self.root / "contracts").mkdir(parents=True)
        (self.root / "pipelines" / "counts").mkdir(parents=True)
        (self.root / "warehouse").mkdir()
        rows = {d: [[d, z, f"P{i}{z}", 10 + i, 10 + i] for z in "AB" for i in range(4)] for d in DAYS}
        for n, d in enumerate(DAYS):                       # another system quantity every day: no key repeats
            for r in rows[d]:
                r[3] += 100 * n
                r[4] += 100 * n
        self.rows = rows
        for d in DAYS:
            self.write(d)
            self.names(d, [f"P{i}{z}" for z in "AB" for i in range(4)] if d == DAYS[0] else [f"X{DAYS.index(d)}"])
        self.contract = {
            "contract_version": 2, "pipeline_id": "counts", "version": 1, "brief": "What was counted.",
            "sources": [_source("counts", {"count_day": "date", "zone": "string", "product": "string",
                                           "system_qty": "int64", "counted_qty": "int64"},
                                ["product", "system_qty"], ["count_day", "zone", "product"]),
                        _source("names", {"product": "string", "label": "string"}, ["product"], ["product"])],
            "orchestration": {"schedule": "@daily", "start_date": "2027-01-01"},
            "destination": {"table": "counts", "load_time_column": "loaded_at"},
            "validation_checks": [
                {"id": "one_row_per_count", "type": "row_count", "description": "every count has its row",
                 "params": {"min": 1, "equals_distinct_of": {"source": "counts", "columns": ["product", "system_qty"]}}},
                {"id": "count_unique", "type": "unique", "description": "one row per count",
                 "params": {"columns": ["product", "system_qty"]}}, *checks]}
        self.put(self.root, self.contract, KEEP_LAST)
        self.db = tmp / "incidents.db"
        self.settings = Settings(repo_root=self.root, data_root=self.data, incidents_db=self.db,
                                 proposals_dir=self.root / "state" / "proposals",
                                 warehouse_db=self.root / "warehouse" / "wh.db", pipelines_dir=self.root / "pipelines",
                                 contracts_dir=self.root / "contracts")

    def write(self, day):
        (self.data / "in" / f"counts_{day}.csv").write_text(
            "count_day,zone,product,system_qty,counted_qty\n" + "".join(",".join(map(str, r)) + "\n" for r in self.rows[day]))

    def names(self, day, products):
        (self.data / "in" / f"names_{day}.csv").write_text(
            "product,label\n" + "".join(f"{p},Name of {p}\n" for p in products))

    @staticmethod
    def put(root, contract, code):
        (root / "contracts" / "counts.yaml").write_text(yaml.safe_dump(contract, sort_keys=False))
        (root / "pipelines" / "counts" / "pipeline.py").write_text(code)
        if (root / "pipelines").is_dir():
            (root / "pipelines" / "counts_dag.py").write_text(dag_file_text("counts"))

    def finding(self, check, rule, day, source="counts", family="duplicates", asked=None):
        Store(self.db).insert_incident(
            pipeline_id="counts", source_id=source, check_id=check, period=day, severity="warn", check_family=family,
            files=[f"in/{source}_{day}.csv"], incident_id_=INC, detected_at="2027-04-01T00:00:00",
            observed={"row_rule": rule} if rule else {})
        if asked:                                          # as "Treat differently" records it (lifecycle.py)
            Store(self.db).set_meta("owned:" + INC, json.dumps(
                {"instruction": asked, "occurrence": 1, "by": "a person", "at": "2027-04-01T00:00:00"}))


@pytest.fixture(autouse=True)
def _fresh():
    for m in ("counts", "counts.pipeline"):
        sys.modules.pop(m, None)
    yield
    for m in ("counts", "counts.pipeline"):
        sys.modules.pop(m, None)


def agent(contract_edit, code):
    def go(settings, case):
        c = case.staging / "contracts" / "counts.yaml"
        raw = yaml.safe_load(c.read_text())
        contract_edit(raw)
        raw["version"] += 1
        raw["change_log"] = ["v2: as asked"]
        c.write_text(yaml.safe_dump(raw, sort_keys=False))
        if code:
            (case.staging / "pipelines" / "counts" / "pipeline.py").write_text(code)
        (case.staging / "agent_out" / "diagnosis.md").write_text("What a count is was wrong.\n")
        (case.staging / "agent_out" / "decision.json").write_text(json.dumps(
            {"decision": "FIX", "root_cause": "x", "attempts": 1, "files_changed": []}))
        return {"ok": True, "error": None}
    return go


def _identified_by(cols):
    def edit(raw):
        raw["sources"][0]["unique"] = [list(cols)]
        for c in raw["validation_checks"]:
            if c["id"] == "one_row_per_count":
                c["params"]["equals_distinct_of"]["columns"] = list(cols)
            if c["id"] == "count_unique":
                c["params"]["columns"] = list(cols)
    return edit


NEW_KEY = ("count_day", "zone", "product")
REPEAT = {"rule": "repeat", "key": ["product", "system_qty"]}


# ------------------------------------------------------------------ fault 1: no row is lost silently
def test_a_table_that_would_lose_a_row_that_differs_fails_its_checks(tmp_path):
    from pipeline_agent.healing.checks import run_pipeline
    w = World(tmp_path)
    ok = run_pipeline(w.settings, w.root, "counts", ["extract", "transform", "validate", "load"], w.data, tmp_path / "a", "a")
    assert T.all_pass(ok["results"]), ok["errors"]
    late = DAYS[2]
    w.rows[late].append([late, "B", "P0A", 10, 7])         # a genuine later count of a product counted on the first day
    w.write(late)
    res = run_pipeline(w.settings, w.root, "counts", ["extract", "transform", "validate", "load"], w.data, tmp_path / "b", "b")
    assert res["results"]["validate:one_row_per_count"] == "fail" and res["results"]["step:load"] == "skipped"
    msg = next(c["message"] for c in res["checks"] if c["check_id"] == "one_row_per_count")
    assert "1 row of counts would be lost" in msg and "product, system_qty" in msg
    w.rows[late][-1] = list(w.rows[DAYS[0]][0])            # an exact copy is a repeat, and may go
    w.write(late)
    res = run_pipeline(w.settings, w.root, "counts", ["extract", "transform", "validate", "load"], w.data, tmp_path / "c", "c")
    assert T.all_pass(res["results"]), res["errors"]


# ------------------------------------------------------------------ fault 7: the whole table
def test_nothing_needed_to_change_is_never_said_when_two_different_records_share_a_key(tmp_path):
    w = World(tmp_path)
    day = DAYS[1]
    w.rows[day].append([day, "B", *w.rows[day][0][2:4], 1])
    w.write(day)
    w.finding("duplicates.key:product+system_qty", REPEAT, day)
    _, verdict = run_heal(w.settings, INC, agent=False)
    assert verdict == V.POLICY                              # it goes on, never "no change needed"


def test_an_exact_copy_that_changes_nothing_in_the_whole_table_needs_no_change(tmp_path):
    w = World(tmp_path)
    day = DAYS[1]
    w.rows[day].append(list(w.rows[day][0]))
    w.write(day)
    w.finding("duplicates.key:product+system_qty", REPEAT, day)
    _, verdict = run_heal(w.settings, INC, agent=False)
    rec = json.loads((w.settings.proposals_dir / "_triage" / f"{INC}.json").read_text())
    assert verdict == V.NO_CHANGE, rec
    assert rec["whole_table"]["ok"] and rec["whole_table"]["rows_a"] == 8 * len(DAYS)


def test_equal_on_one_file_and_different_in_the_whole_table_is_not_no_change(tmp_path):
    """The deviating row pushes out a row of another period: the finding's own file cannot show it."""
    w = World(tmp_path)
    day, extra = DAYS[2], [DAYS[2], "A", "P0A", 10, 3]
    w.contract["validation_checks"] = [{"id": "some", "type": "row_count", "description": "d", "params": {"min": 1}}]
    w.put(w.root, w.contract, KEEP_LAST)
    w.rows[day] = [r for r in w.rows[day]] + [extra]
    w.write(day)
    w.finding("schema.new_column:extra", {"rule": "extra_column", "column": "extra"}, day, family="schema")

    def run(settings, root, pid, steps, data_root, work, tag, rewrite=None, stop=None):
        from pipeline_agent.healing.checks import run_pipeline
        if tag == "whole_without":                         # what the table would be without the row
            other = tmp_path / "without"
            shutil.copytree(w.data, other)
            p = other / "in" / f"counts_{day}.csv"
            p.write_text("\n".join(p.read_text().splitlines()[:-1]) + "\n")
            return run_pipeline(settings, root, pid, steps, other, work, tag)
        return run_pipeline(settings, root, pid, steps, data_root, work, tag, rewrite=rewrite)
    from pipeline_agent.healing.case import assemble_case
    case = assemble_case(w.settings, INC)
    base = run(w.settings, case.originals, "counts", case.steps, case.scoped_root, case.work, "baseline")
    rec = T.triage(w.settings, case, {"pipeline": base["results"]}, run)
    assert rec["comparison"]["equal"] and not rec["whole_table"]["ok"]
    assert rec["outcome"] == "not_triaged" and "whole table differs" in rec["why"]


# ------------------------------------------------------------------ fault 2: a fix of the identifier
def test_a_fix_of_what_identifies_a_row_is_proven_although_it_changes_its_own_checks(tmp_path):
    """The files no longer show the problem (it was restored), as in the hand test."""
    w = World(tmp_path)
    w.finding("duplicates.key:product+system_qty", REPEAT, DAYS[1],
              asked="A count is one product in one zone on one day")
    case, verdict = run_heal(w.settings, INC, agent_fn=agent(_identified_by(NEW_KEY), KEEP_ALL))
    v = json.loads((case.root / "validation.json").read_text())
    assert verdict == V.READY, (case.root / "proposal.md").read_text()
    proof = v["proofs"]["identifier"]["counts"]
    assert proof["ok"] and proof["rows_with_probe"] == proof["rows"] + 1
    assert v["proofs"]["whole"]["ok"]
    assert set(v["target_keys"]) == {"identifier:every_record_is_kept:counts", "whole_data:every_check_passes"}
    assert {"validate:one_row_per_count", "validate:count_unique"} <= set(v["non_evidence"])   # they still prove nothing


def test_a_new_identifier_without_a_model_that_keeps_the_records_is_refused(tmp_path):
    w = World(tmp_path)
    w.finding("duplicates.key:product+system_qty", REPEAT, DAYS[1], asked="A count is one product in one zone on one day")
    case, verdict = run_heal(w.settings, INC, agent_fn=agent(_identified_by(NEW_KEY), None))   # the model still drops them
    v = json.loads((case.root / "validation.json").read_text())
    assert verdict == V.FAILED and not v["proofs"]["identifier"]["counts"]["ok"]


def test_an_identifier_with_fewer_columns_is_refused(tmp_path):
    w = World(tmp_path)
    w.finding("duplicates.key:product+system_qty", REPEAT, DAYS[1], asked="one row per product")
    case, verdict = run_heal(w.settings, INC, agent_fn=agent(_identified_by(["product"]), KEEP_ALL))
    assert verdict == V.FAILED


# ------------------------------------------------------------------ fault 3: a check the slice can never pass
LABELS = {"id": "labels_present", "type": "not_null", "description": "every count has its product's name",
          "params": {"columns": ["label"]}}
POSITIVE = {"id": "counted_not_negative", "type": "range", "description": "a count is zero or more",
            "params": {"column": "counted_qty", "min": 0}}
TWO = KEEP_LAST.replace("import Pipeline\n", "import Pipeline\nimport pandas as pd\n").replace(
    'c = sources.read("counts")', 'c = pd.concat([sources.read("counts"), sources.read("late")])')
CLIP = TWO.replace("    names =", "    c = c[c[\"counted_qty\"] >= 0]\n    names =")


def _slice_world(tmp_path):
    w = World(tmp_path, checks=[LABELS, POSITIVE])
    day = DAYS[1]                                           # its names are only in the first day's file
    w.rows[day].append([day, "C", "P1B", 999, -4])
    w.write(day)
    for d in DAYS:                                          # a second source that also needs the first day's names
        (w.data / "in" / f"late_{d}.csv").write_text(
            f"count_day,zone,product,system_qty,counted_qty\n{d},A,P2A,{5000 + DAYS.index(d)},1\n")
    w.contract["sources"].append({**w.contract["sources"][0], "id": "late",
                                  "path_pattern": "${DATA_ROOT}/in/late_{YYYY}-{MM}-{DD}.csv"})
    w.contract["validation_checks"] = [c for c in w.contract["validation_checks"] if c["id"] != "one_row_per_count"]
    w.put(w.root, w.contract, TWO)
    w.finding("schema.type_change:counted_qty", None, day, family="schema")
    return w


def test_a_check_that_fails_on_the_slice_without_the_fault_is_no_target_and_is_shown_on_all_files(tmp_path):
    w = _slice_world(tmp_path)
    case, verdict = run_heal(w.settings, INC, agent_fn=agent(lambda raw: None, CLIP))
    v = json.loads((case.root / "validation.json").read_text())
    assert "validate:labels_present" in v["scope_artifacts"] and v["after"]["validate:labels_present"] == "fail"
    assert verdict == V.READY, (case.root / "proposal.md").read_text()
    assert "validate:counted_not_negative" in v["target_keys"] and "validate:labels_present" not in v["target_keys"]
    assert v["excused"] == ["step:validate", "validate:labels_present"] and v["proofs"]["whole"]["ok"]


def test_a_check_set_aside_on_the_slice_still_has_to_pass_on_all_the_files(tmp_path):
    w = _slice_world(tmp_path)
    spoils = CLIP.replace('how="left")', 'how="left").assign(label=None)')      # the fix empties the names
    case, verdict = run_heal(w.settings, INC, agent_fn=agent(lambda raw: None, spoils))
    v = json.loads((case.root / "validation.json").read_text())
    assert verdict == V.FAILED and not v["proofs"]["whole"]["ok"]
    assert "labels_present" in v["proofs"]["whole"]["why"]


# ------------------------------------------------------------------ fault 4: the last digit of an average
def test_the_same_readings_added_in_another_order_are_the_same_average():
    rnd = random.Random(7)
    vals = [round(rnd.uniform(-20, 12), 2) for _ in range(181)]

    def average(xs):                                        # added one after the other, as an engine does
        total = 0.0
        for x in xs:
            total += x
        return total / len(xs)
    seen = {average(rnd.sample(vals, len(vals))) for _ in range(50)}
    assert len(seen) > 1                                    # the arithmetic really gives other last digits
    a, b = min(seen), max(seen)
    assert unmatched([("d1", 181, a), ("d2", 3, 1.5)], [("d2", 3, 1.5), ("d1", 181, b)]) == ([], [])


def test_two_loads_of_the_same_data_compare_equal_and_a_changed_one_does_not(tmp_path):
    import sqlite3

    def load(name, avg):
        with sqlite3.connect(tmp_path / name) as con:
            con.execute("CREATE TABLE t (day TEXT, readings INTEGER, average REAL)")
            con.executemany("INSERT INTO t VALUES (?,?,?)", [("d1", 181, avg), ("d2", 3, 1.5)])
        con.close()
        return tmp_path / name
    a = -5.417955801104973
    other = a + 8.9e-16                                     # the next number a float can hold
    assert a != other
    same = T.compare(load("a.db", a), load("b.db", other), "t")
    assert same["equal"], same
    moved = T.compare(tmp_path / "a.db", load("c.db", a + 0.01), "t")
    assert not moved["equal"] and moved["only_in_a"] == moved["only_in_b"] == 1


@pytest.mark.parametrize("a, b", [
    (17_839_111_657.27, 17_839_111_657.28), (4.63, 4.64), (0.0, 1e-9), (1.0, None), (5.0, "5.0"), (4.6396, 4.63961)])
def test_a_real_difference_stays_a_difference(a, b):
    assert unmatched([("x", a)], [("x", b)]) == ([("x", a)], [("x", b)])


def test_each_row_is_the_counterpart_of_one_other_only():
    left, right = unmatched([("x", 1.1), ("x", 1.1 + 2e-16)], [("x", 1.1)])
    assert len(left) == 1 and right == []


# ------------------------------------------------------------------ what a repeat is
def test_only_an_exact_copy_is_a_repeat():
    rows = [{"k": 1, "v": 2}, {"k": 1, "v": "2"}, {"k": 1, "v": 3}]
    rule = {"rule": "repeat", "key": ["k"]}
    assert RR.counterfactual(rule, rows[:2], ["k", "v"])[0] == rows[:1]
    assert RR.counterfactual(rule, rows, ["k", "v"]) is None and RR.differing(rule, rows) == [2]


def test_a_record_that_only_compared_one_file_does_not_claim_the_whole_table():
    from pipeline_agent import plain as PL
    old = PL.handled({"resolution": "no_change_needed", "reason": "builds the same 70 row(s) of t with and without it"})
    new = PL.handled({"resolution": "no_change_needed", "reason": "builds the same 70 row(s) of t from all the files with "
                                                                  "and without the deviation"})
    assert "exactly what it would have been" not in old[1] and "was not compared" in old[0]
    assert "exactly what it would have been" in new[1]


def test_rows_that_share_a_key_and_differ_are_not_called_copies():
    from pipeline_agent import plain as PL
    inc = {"check_id": "duplicates.key:batch_no", "source_id": "s", "period": "2026-W41",
           "observed_json": __import__("json").dumps({"duplicate_keys": 1, "rows_that_differ": 1})}
    assert "not a copy" in PL.seen(inc) and "every row is kept" in PL.seen(inc)


def test_a_record_to_try_is_found_when_the_old_and_the_new_identifier_share_no_column():
    """Found on Hand test: every value of the new identifier was taken from one other record, which is that
    record's own identifier and so never a new one: a correct repair was refused."""
    from pipeline_agent.healing.triage import _probe_rows
    rows = [{"product": f"P{i}", "qty": 10 + i, "day": "2026-11-04", "zone": f"Z{i % 2}", "batch": f"B{i}", "by": "ab"[i % 2]}
            for i in range(4)]
    new = ["day", "zone", "batch", "by"]
    got = _probe_rows(rows, ["product", "qty"], new)
    assert got and (got["other"]["product"], got["other"]["qty"]) == (got["base"]["product"], got["base"]["qty"])
    assert tuple(got["other"][c] for c in new) not in {tuple(r[c] for c in new) for r in rows}
    assert _probe_rows([rows[0]], ["product", "qty"], new) is None
