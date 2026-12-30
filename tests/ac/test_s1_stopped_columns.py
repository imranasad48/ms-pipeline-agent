"""A column that may be missing and stops coming is told once, with its name: it is allowed, and not silent (brief AC,
stage 1). Invented data."""
from __future__ import annotations

from pipeline_agent import worth as WO
from pipeline_agent.detection import notable
from pipeline_agent.detection.engine import check_source, profile_source
from tests.ac.test_s3_promises import LAST, Rig


def notes_of(tmp, optional, last=lambda r: r, before=lambda r: r):
    schema = {"no": "string", "at": "datetime", "code": "string", "amount": "float64", "tint": "string"}
    rig = Rig(tmp, expected_schema=schema)
    full = lambda i, rows: [{**r, "tint": "red"} for r in rows]                       # noqa: E731
    rig.history(lambda i, rows: [before(r) if i == LAST - 1 else r for r in full(i, rows)])
    rig.put(LAST, [last(r) for r in full(LAST, rig.rows(LAST))])
    ctx = rig.ctx()
    ctx.config = {**ctx.config, "columns_said": {rig.spec.source_id: {"optional": optional}}}
    found = check_source(rig.spec, rig.day(LAST), ctx)
    return [n for n in notable.of_delivery(rig.spec, ctx, profile_source(rig.spec, rig.day(LAST), ctx), found) if n["kind"] == notable.STOPPED]


def without(r):
    return {k: v for k, v in r.items() if k != "tint"}


def test_it_is_told_with_its_name(tmp_path):
    [n] = notes_of(tmp_path, ["tint"], last=without)
    assert n["columns"] == ["tint"]
    title, text = WO.says({**n, "period": "2027-03-04"}, "Stock")
    assert title == "A column stopped coming" and "does not have the column tint, which the delivery before still had" in text


def test_it_is_told_when_it_stops_and_not_every_day_after(tmp_path):
    assert notes_of(tmp_path, ["tint"], last=without, before=without) == []


def test_nothing_is_said_of_a_column_that_came_or_that_has_a_finding_of_its_own(tmp_path):
    assert notes_of(tmp_path / "a", ["tint"]) == []
    assert notes_of(tmp_path / "b", [], last=without) == []
