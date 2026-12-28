"""Brief X9, A1, A6, A7: the checks go on under a column's declared name, a check that cannot run says so, an
approved layout is the expected one, and repeats are seen when part of the key is empty."""
from __future__ import annotations

import datetime as dt

import pytest

from pipeline_agent.contracts import rowrules as RR
from pipeline_agent.detection.checks.context import Context
from pipeline_agent.detection.checks.referential import check_referential
from pipeline_agent.detection.config import load_config
from pipeline_agent.detection.engine import check_source, profile_source
from pipeline_agent.detection.manifest import Reference, compile_source

DAY = dt.date(2027, 3, 2)


def spec_of(**more):
    raw = {"id": "f", "format": "csv", "path_pattern": "${DATA_ROOT}/in/f_{YYYY}-{MM}-{DD}.csv",
           "schedule": {"cadence": "daily", "period": "filename"},
           "expected_schema": {"code": "string", "part": "string", "size": "float64", "at": "string"},
           "unique": [["code", "part"]], "ranges": {"size": {"min": 0, "max": 100}},
           "ordering": {"time_column": "at", "within_period": True}}
    raw.update(more)
    return compile_source(raw)


def found(tmp, spec, header, rows, day=DAY, accepted=None):
    (tmp / "in").mkdir(exist_ok=True)
    (tmp / "in" / f"f_{day}.csv").write_text("\n".join(",".join(map(str, r)) for r in [header, *rows]) + "\n")
    cfg = load_config(workspace=False)
    cfg["learned"], cfg["accepted"] = {}, accepted or {}
    return {f.check_id: f for f in check_source(spec, day, Context(tmp, "", cfg))}


ROWS = [["a", "x", 5, "2027-03-02"], ["b", "x", 6, "2027-03-02"], ["a", "x", 5, "2027-03-02"], ["c", "y", 900, "2027-02-11"]]
HEAD = ["code", "part", "size", "at"]
ALIASES = {"code": ["kode"], "size": ["groesse"], "at": ["am"]}


def test_every_check_goes_on_under_an_approved_new_name(tmp_path):
    before = found(tmp_path, spec_of(), HEAD, ROWS)
    after = found(tmp_path, spec_of(aliases=ALIASES), ["kode", "part", "groesse", "am"], ROWS)
    assert {"duplicates.key:code+part", "value_range.out_of_bounds:size"} <= set(before)
    assert any(c.startswith("ordering.") for c in before)
    assert set(after) == set(before)                              # nothing is lost with the name, nothing is new


def test_a_check_whose_column_the_file_does_not_have_says_it_could_not_run(tmp_path):
    spec = spec_of(expected_schema={"code": "string", "part": "string", "size": "float64"})     # "at" is not declared
    got = found(tmp_path, spec, HEAD[:3], [r[:3] for r in ROWS])
    assert "checks.not_run:at" in got and got["checks.not_run:at"].severity == "warn"
    [per] = got["checks.not_run:at"].observed["per_file"].values()
    assert per["why"] and per["checks_not_run"]


def test_a_missing_column_names_the_checks_that_could_not_run(tmp_path):
    got = found(tmp_path, spec_of(), ["code", "part", "at"], [[r[0], r[1], r[3]] for r in ROWS])
    [per] = got["schema.missing_column:size"].observed["per_file"].values()
    assert per["checks_not_run"] == ["values outside the usual range"]


def test_a_time_nobody_can_read_is_said(tmp_path):
    got = found(tmp_path, spec_of(), HEAD, [[c, p, s, "soon"] for c, p, s, _ in ROWS])
    assert "checks.not_run:at" in got


def test_a_reference_that_waits_for_its_parent_is_said(tmp_path):
    from types import SimpleNamespace as N
    (tmp_path / "in").mkdir()
    (tmp_path / "in" / f"f_{DAY}.csv").write_text("code,part\na,x\nq,x\n")
    f, g = (compile_source({"id": sid, "format": "csv", "path_pattern": "${DATA_ROOT}/in/" + sid + "_{YYYY}-{MM}-{DD}.csv",
                            "schedule": {"cadence": "daily", "period": "filename"}, "expected_schema": cols})
            for sid, cols in (("f", {"code": "string", "part": "string"}), ("g", {"kode": "string"})))
    cfg = load_config(workspace=False)
    cfg["learned"], cfg["accepted"] = {}, {}
    ctx = Context(tmp_path, "", cfg)

    def ids(column):
        m = N(pipeline_id="p", sources=(f, g), references=(Reference(("f", column), (("g", "kode"),)),))
        got = check_referential([m], DAY, ctx, lambda s: profile_source(s, DAY, ctx))
        return {x.check_id: x.severity for fs in got.values() for x in fs}
    assert ids("code") == {"checks.waits:code": "info"}                    # the parent's file is not there
    assert ids("codex") == {"checks.not_run:codex": "warn"}                # nothing has such a column


# ------------------------------------------------------------------ A7
def test_a_key_with_an_empty_part_still_names_a_record(tmp_path):
    rows = [["", "x", 5, "2027-03-02"], ["", "x", 5, "2027-03-02"], ["", "y", 5, "2027-03-02"], ["", "", 1, "2027-03-02"], ["", "", 1, "2027-03-02"]]
    got = found(tmp_path, spec_of(), HEAD, rows)
    [per] = got["duplicates.key:code+part"].observed["per_file"].values()
    assert per["duplicate_keys"] == 1                             # ("", x) twice; a record without any part has no key
    assert RR.key_of(("a", "b"), {"a": None, "b": None}) is None


def test_a_file_without_a_column_of_the_key_has_no_repeats_but_equal_rows(tmp_path):
    """The missing column is a finding of its own; what is left of the key does not tell two records apart."""
    head = ["code", "size", "at"]
    got = found(tmp_path, spec_of(), head, [["k", 5, "2027-03-02"], ["k", 6, "2027-03-02"]])
    assert "schema.missing_column:part" in got and "duplicates.key:code+part" not in got
    got = found(tmp_path, spec_of(), head, [["k", 5, "2027-03-02"], ["k", 5, "2027-03-02"], ["k", 6, "2027-03-02"]])
    [per] = got["duplicates.key:code+part"].observed["per_file"].values()
    assert per["extra_copies"] == 1


# ------------------------------------------------------------------ A6
def test_an_approved_layout_is_expected_from_its_delivery_on(tmp_path):
    turned = ["at", "size", "code", "part"]
    rows = [[f"c{i}", "x", 5, "2027-03-02"] for i in range(4)]
    back = lambda d: [[d, r[2], r[0], r[1]] for r in rows]                                   # noqa: E731
    spec, first = spec_of(), f"in/f_{DAY}.csv"
    assert "schema.column_order" in found(tmp_path, spec, turned, back("2027-03-02"))
    said = {"f": {"schema.layout": {first: ["2027-03-02", None]}}}
    assert "schema.column_order" in found(tmp_path, spec, turned, back("2027-03-02"), accepted=said)      # told once, where it changed
    later = DAY + dt.timedelta(days=1)
    assert "schema.column_order" not in found(tmp_path, spec, turned, back(later), day=later, accepted=said)
    # another order after it is another change; a file from before it is judged by what was expected then
    other = found(tmp_path, spec, HEAD, [[*r[:3], later] for r in rows], day=later, accepted=said)
    assert "schema.column_order" in other
    early = DAY - dt.timedelta(days=1)
    assert "schema.column_order" not in found(tmp_path, spec, HEAD, [[*r[:3], early] for r in rows], day=early, accepted=said)


def test_every_number_of_the_pairing_of_names_can_be_changed_per_source():
    cfg = load_config(workspace=False)
    assert {"rename_min_values", "rename_min_shared", "rename_clear_by", "rename_look_back"} <= set(cfg["schema"])
