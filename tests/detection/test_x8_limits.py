"""Brief X8, stage D: limits that follow the accepted deliveries, what somebody called normal, numbers in the
cells of a text column, and a first delivery whose history never costs an agent run."""
from __future__ import annotations

import datetime as dt
import json

import pytest
import yaml

from pipeline_agent import lifecycle as LC
from pipeline_agent import state as S
from pipeline_agent.detection import learn as L
from pipeline_agent.detection import watch
from pipeline_agent.detection.checks.context import Context
from pipeline_agent.detection.config import load_config
from pipeline_agent.detection.engine import check_source
from pipeline_agent.detection.manifest import compile_source
from pipeline_agent.state import Store

START = dt.date(2027, 1, 4)                       # a Monday


class Src:
    """One source of numbered rows; ``learn(n)`` learns once from its first n deliveries, as a build does."""

    def __init__(self, tmp, cadence="weekly", key=True, ranges=None):
        self.tmp, self.step = tmp, dt.timedelta(days=7 if cadence == "weekly" else 1)
        (tmp / "in").mkdir(exist_ok=True)
        self.raw = {"id": "sales", "format": "csv", "path_pattern": "${DATA_ROOT}/in/s_{YYYY}-{MM}-{DD}.csv",
                    "schedule": {"cadence": cadence, "period": "filename", **({"weekday": 0} if cadence == "weekly" else {})},
                    "expected_schema": {"no": "string", "amount": "float64", "note": "string"},
                    "ranges": ranges or {"amount": {"learn": True}}, **({"unique": [["no"]]} if key else {})}
        self.spec = compile_source(self.raw)
        self.cfg = load_config(workspace=False)
        self.cfg["learned"], self.cfg["accepted"] = {}, {}
        self.n = 0

    def day(self, i):
        return START + i * self.step

    def put(self, i, rows, top=100.0, empty=0.0, repeats=0):
        recs = [f"{i}-{r},{top if r == 0 else 10.0 + r % 7},{'' if r < empty * rows else 'x'}" for r in range(rows)]
        recs += recs[1:1 + repeats]
        (self.tmp / "in" / f"s_{self.day(i)}.csv").write_text("no,amount,note\n" + "".join(r + "\n" for r in recs))
        self.n = max(self.n, i + 1)

    def ctx(self):
        return Context(self.tmp, "", self.cfg)

    def learn(self, n):
        self.cfg["learned"] = {"sales": L.learn_source(self.spec, self.ctx(), dates=[self.day(i) for i in range(n)])}

    def found(self, i):
        return {f.check_id: f for f in check_source(self.spec, self.day(i), self.ctx())}

    def accept(self, i, cid):
        self.cfg["accepted"].setdefault("sales", {}).setdefault(cid, {})[f"in/s_{self.day(i)}.csv"] = [watch.period_key(self.spec, self.day(i)), None]


ROWS = "volume.row_count"
AMOUNT = "value_range.out_of_bounds:amount"


def test_growth_is_no_finding_and_a_halving_after_it_is(tmp_path):
    s = Src(tmp_path)
    counts = [round(200 * 1.05 ** i) for i in range(50)]
    for i, n in enumerate(counts):
        s.put(i, n)
    s.put(50, counts[-1] // 2)
    s.learn(20)
    assert [i for i in range(20, 50) if ROWS in s.found(i)] == []
    f = s.found(50)[ROWS]
    assert f.expected["rows_per_file"]["min"] > counts[-1] / 2 and f.expected["usual_rows"] > counts[20]


def test_one_tiny_or_huge_early_delivery_sets_no_limit(tmp_path):
    s = Src(tmp_path)
    for i in range(24):
        s.put(i, {1: 0, 2: 1, 3: 5000}.get(i, 400 + i % 5))
    s.put(24, 190)
    s.put(25, 1200)
    s.learn(20)
    assert ROWS in s.found(24) and ROWS in s.found(25) and ROWS not in s.found(23)


def test_the_weeks_and_the_months_rhythm_is_no_finding_and_a_break_in_it_is(tmp_path):
    s = Src(tmp_path, "daily")
    def usual(i):
        d = s.day(i)
        return 900 if (d + dt.timedelta(days=1)).day == 1 else 60 if d.weekday() >= 5 else 400
    for i in range(110):
        s.put(i, usual(i) + i % 3)
    s.learn(35)
    quiet = [i for i in range(35, 110) if ROWS in s.found(i)]
    assert [str(s.day(i)) for i in quiet] == ["2027-02-28"]          # the second month end ever; the third is known
    s.put(110, 25 if usual(110) == 400 else 2)
    assert ROWS in s.found(110)


def test_a_larger_amount_is_a_finding_until_somebody_says_it_is_normal(tmp_path):
    s = Src(tmp_path)
    for i in range(30):
        s.put(i, 100, top=100.0 + i % 4)
    for i in (30, 31):
        s.put(i, 100, top=180.0)
    s.put(32, 100, top=4000.0)
    s.learn(20)
    assert AMOUNT in s.found(30) and AMOUNT in s.found(31)          # not answered: still a finding a week later
    s.accept(30, AMOUNT)
    assert AMOUNT not in s.found(30) and AMOUNT not in s.found(31)
    assert AMOUNT in s.found(32)                                     # a real break still is one


def test_slowly_more_empty_values_is_no_finding_and_a_jump_is(tmp_path):
    s = Src(tmp_path)
    for i in range(40):
        s.put(i, 200, empty=0.10 + 0.008 * i)
    s.put(40, 200, empty=0.75)
    s.learn(10)
    assert [i for i in range(10, 40) if "nulls.spike:note" in s.found(i)] == []
    assert "nulls.spike:note" in s.found(40)


def test_repeated_rows_where_nothing_identifies_a_row(tmp_path):
    s = Src(tmp_path, key=False)
    for i in range(20):
        s.put(i, 300, repeats=6 + i % 3)
    s.put(20, 300, repeats=7)
    s.put(21, 300, repeats=250)                                      # the same delivery nearly twice in one file
    s.learn(15)
    assert "duplicates.row" not in s.found(20) and "duplicates.row" in s.found(21)
    (tmp_path / "b").mkdir()
    clean = Src(tmp_path / "b", key=False)
    for i in range(12):
        clean.put(i, 300, repeats=1 if i == 11 else 0)
    clean.learn(10)
    assert "duplicates.row" in clean.found(11)                       # never seen before: one is a finding


def test_a_declared_key_keeps_its_zero_tolerance(tmp_path):
    s = Src(tmp_path)
    for i in range(20):
        s.put(i, 300, repeats=5)
    s.learn(15)
    assert "duplicates.key:no" in s.found(19)


def test_the_numbers_of_a_file_are_read_once_and_kept(tmp_path, monkeypatch):
    from pipeline_agent.detection import recent as RC
    s = Src(tmp_path)
    for i in range(12):
        s.put(i, 50)
    ctx = Context(tmp_path, "", s.cfg, facts_dir=tmp_path / "facts")
    first = RC.history(s.spec, ctx)
    assert len(first) == 12 and (tmp_path / "facts" / "sales.json").is_file()
    monkeypatch.setattr(RC, "cached_profile", lambda *a, **k: pytest.fail("read again"))
    again = Context(tmp_path, "", s.cfg, facts_dir=tmp_path / "facts")
    assert RC.history(s.spec, again) == [tuple(x) for x in first]


def test_what_was_said_to_be_normal_is_looked_at_again_from_that_delivery_on(tmp_path):
    s = Src(tmp_path)
    for i in range(15):
        s.put(i, 100)
    s.learn(10)
    class M:                                                        # one manifest of one source
        sources, references = [s.spec], []
    def units():
        ctx = s.ctx()
        files, listing = watch.scan({"sales": s.spec}, ctx.data_root)
        return {k[1]: u["signature"] for k, u in watch.build_units([M], ctx, files, listing, dt.datetime(2027, 4, 12, 23)).items()}
    before = units()
    s.accept(12, ROWS)
    after = units()
    changed = sorted(p for p in before if before[p] != after[p])
    key = [watch.period_key(s.spec, s.day(i)) for i in range(15)]
    assert changed[0] == key[12] and set(key[:12]).isdisjoint(changed)


# ------------------------------------------------------------------ D4
def test_a_number_in_a_cell_of_a_text_column_is_no_change_of_type(tmp_path):
    import openpyxl
    def book(code, qty):
        wb = openpyxl.Workbook()
        wb.active.append(["code", "qty"])
        for c, q in zip(code, qty):
            wb.active.append([c, q])
        wb.save(tmp_path / "in" / "b_2027-01-04.xlsx")
    (tmp_path / "in").mkdir()
    spec = compile_source({"id": "b", "format": "xlsx", "path_pattern": "${DATA_ROOT}/in/b_{YYYY}-{MM}-{DD}.xlsx",
                           "schedule": {"cadence": "daily", "period": "filename"}, "expected_schema": {"code": "string", "qty": "int64"}})
    ids = lambda: {f.check_id for f in check_source(spec, START, Context(tmp_path, "", load_config(workspace=False)))}
    book([85048, "79323P", 22041], [1, 2, 3])
    assert "schema.type_change:code" not in ids()
    book(["a", "b", "c"], [1, "two", 3])
    assert "schema.type_change:qty" in ids()


# ------------------------------------------------------------------ D2 and D5: the life cycle
@pytest.fixture
def life(tmp_path):
    from tests.healing.x8_world import World
    w = World(tmp_path)
    return LC.Lifecycle(Store(w.db), w.root / "contracts"), w


def unit(w, n, findings=(), cause="new", files="f", deps="d", **more):
    rel = f"counts/counts_{w.day(n)}.csv"
    return {"source_id": "counts", "period": w.day(n), "signature": f"{files}{deps}", "cause": cause, "evidence": {rel: files},
            "parts": {"files": files, "deps": deps, "arrival": files},
            "findings": [{"check_id": c, "family": c.split(".")[0], "severity": "warn", "files": [rel], "expected": {}, "observed": {}}
                         for c in findings], **more}


def test_the_first_deliverys_history_costs_no_agent_whoever_asks_later(life):
    lc, w = life
    out = lc.apply_pass({"units": [unit(w, n, ["nulls.spike:Lost"]) for n in range(4)], "partial": True})
    assert not out.heal_jobs
    # another table that reads the source, or a parent, comes later: the same files, looked at again
    out = lc.apply_pass({"units": [unit(w, n, ["nulls.spike:Lost", "referential.orphan:Lost"], "data", deps="e") for n in range(4)], "partial": True})
    assert not out.heal_jobs and {i["backlog"] for i in lc.store.incidents("1=1", ())} == {1}
    # a file of that history delivered again is news
    out = lc.apply_pass({"units": [unit(w, 2, ["volume.row_count"], "data", files="g")], "partial": True})
    assert len(out.heal_jobs) == 1, [(i["check_id"], i["backlog"], i["status"], i["reason"]) for i in lc.store.incidents("period=?", (w.day(2),))]


def test_closing_as_nothing_wrong_counts_as_normal_is_recorded_and_can_be_taken_back(life):
    from pipeline_agent import normal as N
    lc, w = life
    lc.apply_pass({"units": [unit(w, 0)]})
    lc.apply_pass({"units": [unit(w, 3, ["volume.row_count"])], "partial": True})
    iid = lc.store.incidents("check_id=?", ("volume.row_count",))[0]["incident_id"]
    lc.store.transition(iid, S.ESCALATED, "a person decides", needs_human=1)
    lc.close_with_note(iid, "a public holiday", {"decided_by": "a person", "decided_via": "dashboard"})
    [(k, rec)] = N.active(w.root).items()
    assert rec["by"] == "a person" and "holiday" in rec["how"]
    assert N.by_source(w.root) == {"counts": {"volume.row_count": {f"counts/counts_{w.day(3)}.csv": [w.day(3), None]}}}
    N.undo(w.root, k, "a person")
    assert N.by_source(w.root) == {} and [r["op"] for r in N.history(w.root)] == ["accept", "undo"]


def test_only_a_check_with_a_limit_is_widened(life):
    from pipeline_agent import normal as N
    lc, w = life
    lc.apply_pass({"units": [unit(w, 0)]})
    lc.apply_pass({"units": [unit(w, 3, ["duplicates.key:Lost"])], "partial": True})
    lc._no_change(lc.store.incidents("1=1", ())[0], None)
    assert N.active(w.root) == {}
