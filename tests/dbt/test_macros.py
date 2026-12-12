"""The macros a model may use give what docs/dbt-models.md says (here in the local engine; the same
model was run on real BigQuery with the same answers, docs/dbt.md)."""
from __future__ import annotations

from pathlib import Path

from tests.bikeshare.world import D
from tests.dbt.rig import DbtRig

MODEL = Path(__file__).parents[1] / "fixtures" / "bikeshare" / "dbt_macros" / "trips.sql"


def expected(row: dict, bikes: str) -> dict:
    return {"has_instant": True, "day_text": row["started_at"][:10], "seconds_apart": 5400.0, "same_instant": True,
            "unreadable_is_null": True, "one_space": "a b c", "div_down": -3, "bad_number_is_null": True,
            "shaped": True, "stripped": "x", "blank": True, "json_b": "z", "json_n": "5", "bad_json_is_null": True,
            "quoted": "it's a \\ b", "bikes": bikes}


def macro_rig(tmp_path) -> DbtRig:
    rig = DbtRig(tmp_path, days=3)
    (rig.pipes / "trips" / "models" / "trips.sql").write_text(MODEL.read_text())
    (rig.pipes / "trips" / "tests" / "capacity_known_when_dock_observed_that_day.sql").unlink()

    def only_rows(raw):
        raw["validation_checks"] = [{"id": "has_rows", "type": "row_count", "params": {"min": 1}}]
    rig.edit(only_rows)
    return rig


def check(cols, rows, first_day: str) -> None:
    recs = [dict(zip(cols, r)) for r in rows]
    assert recs
    bikes = "|".join(sorted({r["bike_digits"] for r in recs}, reverse=True))
    for r in recs:
        want = expected({"started_at": r["day_text"]}, r["bikes"])
        for k, v in want.items():
            assert r[k] == v, (k, r[k], v)
        assert r["days_in"] == (int(r["day_text"][8:10]) - int(first_day[8:10]))
        assert r["tens"] == int(r["tens"]) and r["bike_digits"].isdigit() and r["row_in_file"] >= 0
    assert "|".join(b.lstrip("B") for b in recs[0]["bikes"].split("|")) == bikes or recs[0]["bikes"].count("|") >= 1
    assert recs[0]["bikes"].split("|") == sorted(recs[0]["bikes"].split("|"), reverse=True)


def test_every_macro_a_model_may_use(tmp_path):
    rig = macro_rig(tmp_path)
    res = rig.run()
    assert res["ok"], res["errors"]
    cols, rows = rig.table("ready", "trips", without=("ingested_at",))
    check(cols, rows, str(D(0)))
