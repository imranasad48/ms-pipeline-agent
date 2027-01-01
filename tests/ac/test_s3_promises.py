"""Brief AC, stage 3: every kind of check keeps the same promises. For every kind: it is raised, a person says it is
fine, the same in the next delivery is quiet, and what goes beyond the answer is raised again."""
from __future__ import annotations

import dataclasses
import datetime as dt
import json

import pytest

from pipeline_agent import normal as N
from pipeline_agent import plain as P
from pipeline_agent.detection import kinds as KD
from pipeline_agent.detection import learn as L
from pipeline_agent.detection.checks.context import Context
from pipeline_agent.detection.config import load_config
from pipeline_agent.detection.manifest import Manifest, Reference, compile_source
from pipeline_agent.detection.watch import run_pass

START = dt.date(2027, 1, 4)
LAST = 20                                     # days 0..19 are the history; the finding comes on day 20


class Rig:
    """A shop's daily file (and, where a case needs it, the list its codes refer to), checked as a pass checks it."""

    def __init__(self, tmp, **over):
        self.tmp, self.root = tmp / "data", tmp / "ws"
        for d in ("in", "ref"):
            (self.tmp / d).mkdir(parents=True, exist_ok=True)
        self.root.mkdir()
        raw = {"id": "sales", "format": "csv", "path_pattern": "${DATA_ROOT}/in/s_{YYYY}-{MM}-{DD}.csv",
               "schedule": {"cadence": "daily", "period": "filename", "available_after_hours": 26},
               "expected_schema": {"no": "string", "at": "datetime", "code": "string", "amount": "float64"}, **over}
        self.spec = compile_source(raw)
        self.codes = compile_source({"id": "codes", "format": "csv", "path_pattern": "${DATA_ROOT}/ref/codes.csv",
                                     "schedule": {"cadence": "static", "period": "none"}, "expected_schema": {"code": "string"}})
        (self.tmp / "ref/codes.csv").write_text("code\n" + "\n".join(("north", "south", "eastern", "western")) + "\n")
        self.refs, self.learned = (), {}

    def day(self, i):
        return START + dt.timedelta(days=i)

    def rows(self, i, n=24):
        d = self.day(i)
        return [{"no": f"{i}-{r}", "at": f"{d}T{r % 24:02d}:00:00", "code": ("north", "south", "eastern", "western")[r % 4],
                 "amount": f"{10 + (r + i) % 9}.5"} for r in range(n)]

    def path(self, i):
        return self.tmp / "in" / f"s_{self.day(i)}.csv"

    def put(self, i, rows=None, header=None):
        rows = self.rows(i) if rows is None else rows
        if self.spec.format == "jsonl":
            return self.path(i).write_text("".join(json.dumps({**r, "amount": 1.5}) + "\n" for r in rows))
        header = header or list(rows[0] if rows else self.spec.expected_schema)
        self.path(i).write_text("\n".join([",".join(header), *(",".join(str(r.get(c, "")) for c in header) for r in rows)]) + "\n")

    def history(self, change=lambda i, rows: rows, n=LAST):
        for i in range(n):
            self.put(i, change(i, self.rows(i)))
        self.learned = {"sales": L.learn_source(self.spec, self.ctx(), dates=[self.day(i) for i in range(n)])}

    def ctx(self):
        cfg = load_config(workspace=False)
        cfg["learned"], cfg["accepted"], cfg["fine"] = self.learned, N.by_source(self.root), N.fine(self.root)
        return Context(self.tmp, "", cfg)

    def found(self, i, hour=9):
        m = Manifest("shop", (self.spec, *((self.codes,) if self.refs else ())), "shop", "", references=self.refs)
        as_of = dt.datetime.combine(self.day(i) + dt.timedelta(days=2), dt.time(hour))
        got = run_pass([m], self.ctx(), None, as_of)
        assert got["errors"] == []
        return {f["check_id"]: {**f, "source_id": "sales", "period": u["period"]} for u in got["units"]
                if u["source_id"] == "sales" and u["period"] in (str(self.day(i)), "silence") for f in u["findings"]}

    def fine(self, finding, only=None, by="Noor"):
        return N.accept(self.root, finding, by, "closed with a note: this is right", only=only)


# ------------------------------------------------------------------ one case per kind: (contract, history, what a day shows)
def col(name, value, every=1, only=None):
    """A delivery in which a column holds ``value`` in every so-many-th row."""
    def rows(rig, i):
        out = rig.rows(i)
        for k, r in enumerate(out[:only] if only else out):
            if k % every == 0:
                r[name] = value(k) if callable(value) else value
        return out
    return rows


def put(rows):
    return lambda rig, i: rig.put(i, rows(rig, i))


def text(make):
    return lambda rig, i: rig.path(i).write_text(make(rig, i))


def moved(rows_):
    """The first ``rows_`` records swapped pairwise: that many times a step back."""
    def rows(rig, i):
        out = rig.rows(i)
        for k in range(0, rows_ * 2, 2):
            out[k], out[k + 1] = out[k + 1], out[k]
        return out
    return rows


def shifted(minutes):
    def rows(rig, i):
        out = rig.rows(i)
        t = dt.datetime.combine(rig.day(i), dt.time()) - dt.timedelta(minutes=minutes)
        return [{**out[0], "at": t.isoformat()}, *out[1:]]
    return rows


def dropped(first, last):
    return lambda rig, i: [r for r in rig.rows(i) if not first <= int(r["at"][11:13]) < last]


def frozen(n):
    return lambda rig, i: [{**r, "amount": "12.5" if k < n else r["amount"], "code": "north"} for k, r in enumerate(rig.rows(i))]


def without(name):
    return lambda rig, i: [{k: v for k, v in r.items() if k != name} for r in rig.rows(i)]


def renamed(old, new):
    return lambda rig, i: [{(new if k == old else k): v for k, v in r.items()} for r in rig.rows(i)]


def lines(bad):
    def make(rig, i):
        rig.put(i)
        return "{broken\n" * bad + "".join(json.dumps({**r, "amount": 1.5}) + "\n" for r in rig.rows(i))
    return make


def many(n):
    return lambda rig, i: rig.rows(i, n)


def repeated(n):
    return lambda rig, i: rig.rows(i) + [{**r, "amount": "3.5"} for r in rig.rows(i)[:n]]


def twice(n):
    return lambda rig, i: rig.rows(i) + rig.rows(i)[:n]


def again(day):
    """The same content as an earlier day's."""
    return lambda rig, i: rig.path(i).write_text(rig.path(day).read_text())


def nothing(rig, i):
    rig.path(i).unlink(missing_ok=True)


KEY = {"unique": [["no"]]}
JSONL = {"format": "jsonl"}
RANGE = {"ranges": {"amount": {"learn": True}}}
SERIES = {"series": {"entity_column": "code", "time_column": "at", "value_columns": ["amount"]}}
IN_ORDER = {"ordering": {"time_column": "at", "sorted": True}}
WITHIN = {"ordering": {"time_column": "at", "within_period": True}}
one = lambda rows: (lambda i, rs: [{**r, "code": "north"} for r in rs])             # noqa: E731

# kind: (contract, the history changed or None, what the day shows, what goes beyond the answer; None: any other file)
CASES = {
    "schema.missing_column:code": ({}, None, put(without("code")), None),
    "schema.columns_changed": ({}, None, put(renamed("amount", "amount_eur")), put(renamed("code", "shop"))),
    "schema.new_column:shop": ({}, None, put(lambda rig, i: [{**r, "shop": "a"} for r in rig.rows(i)]), None),
    "schema.type_change:amount": ({}, None, put(col("amount", "NA", 5)), put(col("amount", "broken", 5))),
    "schema.column_order": ({}, None, put(lambda rig, i: [dict(reversed(r.items())) for r in rig.rows(i)]),
                            put(lambda rig, i: [{k: r[k] for k in ("code", "no", "amount", "at")} for r in rig.rows(i)])),
    "schema.corrupt_line": (JSONL, None, text(lines(1)), text(lines(6))),
    "volume.row_count": ({}, None, put(many(90)), put(many(400))),
    "nulls.spike:code": ({}, None, put(col("code", "", 3)), put(col("code", "", 1, only=22))),
    "value_range.out_of_bounds:amount": (RANGE, None, put(col("amount", "80.5", 9)), put(col("amount", "9000.5", 9))),
    "duplicates.row": ({}, None, put(twice(2)), put(twice(20))),
    "duplicates.key:no": (KEY, None, put(repeated(1)), put(repeated(12))),
    "ordering.non_monotonic:at": (IN_ORDER, None, put(moved(1)), put(moved(9))),
    "ordering.out_of_window:at": (WITHIN, None, put(shifted(5)), put(shifted(900))),
    "referential.orphan:code->codes.code": ("refs", None, put(col("code", "upland", 6)), put(col("code", "seaside", 6))),
    "referential.unknown_value:code": ({"closed_sets": ["code"]}, None, put(col("code", "upland", 6)), put(col("code", "seaside", 6))),
    "hygiene.near_miss:code": ("refs", None, put(col("code", "eastorn", 6)), put(col("code", "westorn", 6))),
    "hygiene.format_drift:code": ("refs", None, put(col("code", "Eastern", 6)), put(col("code", "WESTERN", 6))),
    "hygiene.padding:code": ({}, None, put(col("code", " north", 12)), put(col("code", " north", 1))),
    "series.cadence_gap": (SERIES, one, put(lambda rig, i: [{**r, "code": "north"} for r in dropped(8, 12)(rig, i)]),
                           put(lambda rig, i: [{**r, "code": "north"} for r in dropped(3, 20)(rig, i)])),
    "series.flatline:amount": (SERIES, one, put(frozen(9)), put(frozen(20))),
    "series.steps_missing:at": ({}, None, put(dropped(8, 12)), put(dropped(3, 20))),
    "checks.not_run:weight": ({"ranges": {"weight": {"learn": True}}}, None, put(lambda rig, i: rig.rows(i)), None),
    "stale.identical_to_previous": ({"delivery": "snapshot", "max_unchanged_periods": 1}, None, "run", None),
}
# names with words of their own that no check raises: counters of what was evaluated, and the answer about a layout
NAMES_ONLY = {"schema.header", "schema.layout", "stale.unchanged_periods", "value_range.column", "value_range.constant_column"}
SAME_FILE = {                                 # the answer is about this one file; any other one is a finding as before
    "freshness.missing_file": nothing,
    "freshness.unreadable_file": lambda rig, i: rig.path(i).write_bytes(b"\xff\xfe\x00\x01" * 40),
}


def rig_for(tmp, contract, history):
    refs = contract == "refs"
    rig = Rig(tmp, **({} if refs else contract))
    if refs:
        rig.refs = (Reference(("sales", "code"), (("codes", "code"),)),)
    rig.history(history(None) if history else (lambda i, rows: rows))
    return rig


@pytest.mark.parametrize("cid", [c for c, v in CASES.items() if v[2] != "run"])
def test_raised_answered_quiet_and_raised_again_beyond_the_answer(tmp_path, cid):
    contract, history, shows, beyond = CASES[cid]
    rig = rig_for(tmp_path, contract, history)
    shows(rig, LAST)
    got = rig.found(LAST)
    assert cid in got, sorted(got)
    rec = rig.fine(got[cid])
    assert rec is not None and rec["by"] == "Noor"
    if cid != "schema.column_order":                         # its own delivery is told once; the next ones are quiet
        assert cid not in rig.found(LAST)
    shows(rig, LAST + 1)
    assert cid not in rig.found(LAST + 1)
    if beyond is not None:
        beyond(rig, LAST + 2)
        assert cid in rig.found(LAST + 2)
    (key,) = N.active(rig.root)
    N.undo(rig.root, key, "Noor")
    assert cid in rig.found(LAST + 1)                        # taken back, it is checked as before


@pytest.mark.parametrize("cid", sorted(SAME_FILE))
def test_an_answer_about_one_file_covers_that_file_only(tmp_path, cid):
    rig = rig_for(tmp_path, {}, None)
    SAME_FILE[cid](rig, LAST)
    got = rig.found(LAST)
    assert cid in got, sorted(got)
    rig.fine(got[cid])
    assert cid not in rig.found(LAST)
    if cid == "freshness.missing_file":
        assert cid in rig.found(LAST + 1)
    else:
        rig.path(LAST + 1).write_bytes(b"\xff\xfe\x07\x01" * 50)
        assert cid in rig.found(LAST + 1)


def test_unchanged_content_that_is_fine_is_quiet_until_it_changes(tmp_path):
    cid = "stale.identical_to_previous"
    rig = rig_for(tmp_path, {"delivery": "snapshot", "max_unchanged_periods": 1}, None)
    for i in range(LAST, LAST + 6):
        again(LAST - 1)(rig, i)
    got = rig.found(LAST + 2)
    assert cid in got
    rig.fine(got[cid])
    assert cid not in rig.found(LAST + 2) and cid not in rig.found(LAST + 5)
    rig.put(LAST + 6)
    for i in (LAST + 7, LAST + 8):
        again(LAST + 6)(rig, i)
    assert cid in rig.found(LAST + 8)                        # other content that stays the same is told


def test_an_empty_delivery_that_is_fine_may_come_again(tmp_path):
    rig = rig_for(tmp_path, {}, None)
    for i in (LAST, LAST + 1):
        rig.path(i).write_text("")
    got = rig.found(LAST)
    rig.fine(got["freshness.empty_file"])
    assert "freshness.empty_file" not in rig.found(LAST) and "freshness.empty_file" not in rig.found(LAST + 1)


def test_a_source_that_ended_is_quiet_until_it_sends_something_again(tmp_path):
    rig = rig_for(tmp_path, {"schedule": {"cadence": "irregular", "period": "filename", "max_silence_days": 5}}, None)
    got = rig.found(LAST + 8)
    assert "freshness.silence" in got
    rig.fine(got["freshness.silence"])
    assert "freshness.silence" not in rig.found(LAST + 30)
    rig.put(LAST + 31)
    assert "freshness.silence" in rig.found(LAST + 50)


# ------------------------------------------------------------------ the interface itself
def test_every_kind_the_product_can_raise_implements_every_part(tmp_path):
    known = set(P.KINDS) - NAMES_ONLY
    assert known == set(KD.KINDS), known ^ set(KD.KINDS)
    severities = set(load_config(workspace=False)["severity"])
    assert severities <= set(KD.KINDS), severities - set(KD.KINDS)
    rig = Rig(tmp_path)
    cfg = rig.ctx().config
    for name, k in KD.KINDS.items():
        assert k.needs and k.after in KD.AFTER, name
        state, why = k.can_run(cfg, rig.spec)
        assert state and why, name
        said = k.expects(cfg, rig.spec)
        assert said and all(x["from"] and x["what"] for x in said), name
        if k.no_answer:
            assert len(k.no_answer) > 20 and k.bound is None, f"{name}: say why no answer can hold"
            continue
        if k.how == KD.LIMIT:
            continue
        assert k.bound and k.says, f"{name}: how does it take 'this is fine'?"
        assert k.covers or k.how == KD.VALUES, f"{name}: nothing reads the answer"


def test_a_kind_without_a_part_is_noticed():
    k = dataclasses.replace(KD.KINDS["duplicates.key"], covers=None)
    assert not (k.covers or k.how == KD.VALUES)


def test_every_kind_that_can_be_answered_has_a_case_here():
    here = {c.split(":")[0] for c in CASES} | set(SAME_FILE) | {"freshness.empty_file", "freshness.silence"}
    elsewhere = {"schema.header_row_shift", "schema.sheet_renamed",      # the same answer as column_order: the layout
                 "freshness.truncated_file", "freshness.incomplete_file", # the same bound as unreadable_file
                 "mix.changed", "result.far_out", "result.more_than_there", "result.assumed_rule",
                 "freshness.late_file", "checks.waits"}                   # below: their answers, on the finding itself
    assert {n for n, k in KD.KINDS.items() if not k.no_answer and not k.retired} == here | elsewhere


@pytest.mark.parametrize("cid, shown, same, more", [
    ("freshness.late_file", {"hours_late": 5.0}, {"hours_late": 4.0}, {"hours_late": 9.0}),
    ("freshness.truncated_file", {"sha": "a1"}, {"sha": "a1"}, {"sha": "b2"}),
    ("mix.changed:code", {"shares": {"a": 0.7, "b": 0.3}, "allowed": 0.2}, {"shares": {"a": 0.6, "b": 0.4}}, {"shares": {"a": 0.2, "b": 0.8}}),
    ("result.far_out:hours", {"most": 9000.0}, {"most": 8000.0}, {"most": 90000.0}),
    ("result.more_than_there:hours", {"times": 1.5}, {"times": 1.5}, {"times": 2.5}),
    ("result.assumed_rule:hours_in_range", {"rows": 4}, {"rows": 4}, {"rows": 5}),
    ("checks.waits:code", {"why": "the list is not there", "checks_not_run": ["references to unknown records"]},
     {"why": "the list is not there", "checks_not_run": ["references to unknown records"]},
     {"why": "the list cannot be read", "checks_not_run": ["references to unknown records"]})])
def test_what_an_answer_covers(cid, shown, same, more):
    k = KD.of(cid)
    b = json.loads(json.dumps(KD.bound_of({"check_id": cid, "observed": {"per_file": {"in/a.csv": shown}}, "expected": {}})))
    assert k.covers(same, b, "in/b.csv") and not k.covers(more, b, "in/c.csv")
    assert KD.says(cid, b)


def test_only_the_values_a_person_named_are_fine(tmp_path):
    rig = rig_for(tmp_path, "refs", None)
    def two(rig, i):
        rows = rig.rows(i)
        rows[0]["code"], rows[1]["code"] = "upland", "seaside"
        return rows
    rig.put(LAST, two(rig, LAST))
    cid = "referential.orphan:code->codes.code"
    rig.fine(rig.found(LAST)[cid], only=["upland"])
    left = rig.found(LAST)[cid]
    assert left["observed"]["row_rule"]["values"] == ["seaside"]
    assert "upland" in N.says(next(iter(N.active(rig.root).values())))


def test_the_system_itself_answers_only_where_a_wrong_answer_hides_nothing():
    """The agent's "nothing to change" widens no limit on lateness, no share of repeats, and accepts no code."""
    for cid in ("freshness.late_file", "duplicates.key:no", "referential.orphan:code", "freshness.missing_file", "schema.corrupt_line"):
        assert KD.answerable(cid) and not KD.itself(cid)
    assert KD.itself("schema.type_change:amount") and KD.itself("volume.row_count")


def test_a_number_is_never_a_misspelt_word():
    from pipeline_agent.detection.checks.hygiene import Known
    assert Known(["1100", "north"]).classify(["110.0", "nortj"], 4)[1] == {"nortj": "north"}
