"""Messy variants of real deliveries (pipeline_agent/dbt/messy.py): what they are made of, that the
same files always give the same variants, and that a converted pipeline which treats white space
another way than the Python pipeline is told apart from one that does not."""
from __future__ import annotations

import csv
import json
import shutil
import sqlite3

import pytest
import yaml

from pipeline_agent.contracts import shared as SH
from pipeline_agent.dbt import messy as MS
from tests.dbt.rig import DbtRig

TYPES = {"code": "string", "qty": "int64", "price": "float64", "day": "date", "at": "datetime"}
ROWS = [{"code": f"Ab-{i}", "qty": str(i), "price": f"{i}.5", "day": f"2026-03-{i + 1:02d}",
         "at": f"2026-03-{i + 1:02d}T06:00:00"} for i in range(8)]


def source(fmt: str, pattern: str, **reader) -> dict:
    return {"id": "s", "format": fmt, "path_pattern": "${DATA_ROOT}/" + pattern, "expected_schema": dict(TYPES),
            "reader": reader}


def csv_world(tmp, days=3):
    root = tmp / "data"
    root.mkdir()
    for d in range(1, days + 1):
        with open(root / f"s_202603{d:02d}.csv", "w", newline="") as f:
            w = csv.DictWriter(f, list(TYPES), lineterminator="\n")
            w.writeheader()
            w.writerows(ROWS)
    return root, source("csv", "s_{YYYY}{MM}{DD}.csv")


def read_csv(path) -> list:
    with open(path, newline="") as f:
        return list(csv.DictReader(f))


def test_every_kind_changes_rows_and_only_as_it_says(tmp_path):
    root, s = csv_world(tmp_path)
    got = {}
    for kind in MS.KINDS:
        info = MS.write(kind, [s], root, tmp_path / kind)
        assert info["files"] == 3
        got[kind] = read_csv(tmp_path / kind / "s_20260301.csv")
        if kind == "missing":
            assert info["rows_changed"] == 0 and len(info["skipped"]) == 3      # a CSV row cannot omit a cell
        else:
            assert info["rows_changed"] > 0 and not info["skipped"], kind
    for kind in ("spaces", "tabs", "nbsp", "upper", "lower", "empty", "numbers", "dates"):
        assert got[kind][0] == ROWS[0], kind                        # every second row stays as delivered
    w = {"spaces": " ", "tabs": "\t", "nbsp": " "}
    for kind, ch in w.items():
        assert got[kind][1] == {c: f"{ch}{v}{ch}" for c, v in ROWS[1].items()}
    assert got["upper"][1] == {**ROWS[1], "code": "AB-1"} and got["lower"][1] == {**ROWS[1], "code": "ab-1"}
    assert sum(v == "" for v in got["empty"][1].values()) == 1
    assert [r["code"] for r in got["repeated"]][:4] == ["Ab-0", "Ab-1", "Ab-1", "Ab-2"] and len(got["repeated"]) == 12
    assert list(got["reordered"][0]) == list(reversed(list(TYPES))) and got["reordered"][3] == ROWS[3]
    spelled = [(r["qty"], r["price"]) for r in got["numbers"][1::2]]
    assert spelled == [("+1", "+1.5"), ("03", "3.50"), ("005", "05.5"), ("+07", "7.5e0")]
    from pipeline_agent.detection.readers import value_conforms
    assert all(value_conforms(a, "int64") and value_conforms(b, "float64") for a, b in spelled)   # the reader takes them
    assert all(float(a) == float(o["qty"]) and float(b) == float(o["price"])
               for (a, b), o in zip(spelled, ROWS[1::2]))                # another spelling, the same number
    assert [(r["day"], r["at"]) for r in got["dates"][1::2]] == [
        ("2026-03-02T00:00:00", "2026-03-02 06:00:00"), ("2026-03-04 00:00:00", "2026-03-04T06:00:00.000"),
        ("2026-03-06T00:00", "2026-03-06 06:00:00.000000"), ("2026-03-08 00:00", "2026-03-08T06:00")]
    import datetime as dt
    for new, old in zip(got["dates"][1::2], ROWS[1::2]):            # another spelling, the same day and moment
        assert dt.datetime.fromisoformat(new["day"]).date().isoformat() == old["day"]
        assert dt.datetime.fromisoformat(new["at"]) == dt.datetime.fromisoformat(old["at"])


def test_the_same_files_give_the_same_variants(tmp_path):
    root, s = csv_world(tmp_path)
    for kind in MS.KINDS:
        MS.write(kind, [s], root, tmp_path / "a")
        MS.write(kind, [s], root, tmp_path / "b")
        for f in sorted((tmp_path / "a").iterdir()):
            assert f.read_bytes() == (tmp_path / "b" / f.name).read_bytes()
            assert f.stat().st_mtime_ns == (root / f.name).stat().st_mtime_ns     # as ready to be read as the original
    assert read_csv(root / "s_20260301.csv") == ROWS                              # the deliveries are not touched


def test_a_variant_is_the_last_days_of_every_source_and_the_whole_of_an_undated_one(tmp_path):
    root, s = csv_world(tmp_path, days=20)
    (root / "ref.csv").write_text("code\nAb-1\n")
    (root / "answer_key.csv").write_text("code\nAb-1\n")
    ref = {**source("csv", "ref.csv"), "id": "ref"}
    hidden = {**source("csv", "answer_key.csv"), "id": "hidden"}
    files = MS.plan([s, ref, hidden], root, restricted=("answer_key.*",))
    assert files["s"] == [f"s_202603{d:02d}.csv" for d in range(20 - MS.WINDOW_DAYS + 1, 21)]
    assert files["ref"] == ["ref.csv"] and files["hidden"] == []                  # a restricted file is never opened


def test_the_other_formats_carry_the_same_changes(tmp_path):
    root = tmp_path / "data"
    root.mkdir()
    typed = [{"code": r["code"], "qty": int(r["qty"]), "price": float(r["price"]), "day": r["day"], "at": r["at"]}
             for r in ROWS]
    (root / "d.json").write_text(json.dumps({"meta": {"n": len(typed)}, "items": typed}))
    (root / "d.jsonl").write_text("\n".join(json.dumps(r) for r in typed) + "\nnot a record\n")
    con = sqlite3.connect(root / "d.db")
    con.execute("create table t (code text, qty integer, price real, day text, at text)")
    con.executemany("insert into t values (?,?,?,?,?)", [tuple(r.values()) for r in typed])
    con.commit()
    con.close()
    import openpyxl
    wb = openpyxl.Workbook()
    sh = wb.active
    sh.title = "Counts"
    sh.append(["Stock count"])
    sh.append([])
    sh.append(list(TYPES))
    for r in typed:
        sh.append(list(r.values()))
    wb.save(root / "d.xlsx")
    srcs = [{**source("json", "d.json", records_path="items", record_count_path="meta.n"), "id": "j"},
            {**source("jsonl", "d.jsonl"), "id": "l"},
            {**source("sqlite", "d.db", table="t"), "id": "q"},
            {**source("xlsx", "d.xlsx", sheet="Counts"), "id": "x"}]

    def read(out) -> dict:
        doc = json.loads((out / "d.json").read_text())
        lines = (out / "d.jsonl").read_text().split("\n")
        c = sqlite3.connect(out / "d.db")
        cols = [r[1] for r in c.execute("pragma table_info(t)")]
        q = [dict(zip(cols, row)) for row in c.execute("select * from t")]
        c.close()
        book = openpyxl.load_workbook(out / "d.xlsx")
        rows = [list(r) for r in book["Counts"].iter_rows(values_only=True)]
        book.close()
        assert rows[0][0] == "Stock count"                                         # what is above the header stays
        x = [dict(zip(rows[2], r)) for r in rows[3:] if any(v is not None for v in r)]
        assert doc["meta"]["n"] == len(doc["items"]) and "not a record" in lines   # the count is kept true
        return {"j": doc["items"], "l": [json.loads(ln) for ln in lines if ln.startswith("{")], "q": q, "x": x}

    for kind in MS.KINDS:
        info = MS.write(kind, srcs, root, tmp_path / kind)
        assert info["rows_changed"] > 0 and not info["skipped"], (kind, info)
    nb = read(tmp_path / "nbsp")
    for k in "jlqx":
        assert nb[k][0] == typed[0] and nb[k][1]["code"] == " Ab-1 " and nb[k][1]["qty"] == 1, k
    rep = read(tmp_path / "repeated")
    assert all(len(rep[k]) == 12 and rep[k][1] == rep[k][2] == typed[1] for k in "jlqx")
    miss = read(tmp_path / "missing")
    assert "qty" not in miss["j"][3] and "qty" not in miss["l"][3]               # the second changed row: its second column
    assert miss["q"][3]["qty"] is None and miss["x"][3]["qty"] is None and miss["q"][3]["code"] == "Ab-3"
    turned = read(tmp_path / "reordered")
    assert all(list(turned[k][0]) == list(reversed(list(TYPES))) for k in "jlqx")
    assert all({c: r[c] for c in TYPES} == typed[2] for r in (turned[k][2] for k in "jlqx"))
    num = read(tmp_path / "numbers")
    for k in "jl":                                           # (a database column of whole numbers keeps 1 as 1)
        assert num[k][1]["qty"] == 1.0 and isinstance(num[k][1]["qty"], float), k  # a typed 1 delivered as 1.0
        assert num[k][3] == typed[3] and num[k][1]["price"] == 1.5               # nothing typed becomes text


# ------------------------------------------------------------------ both pipelines on the variants
PY_STRIPS = '''    table = rides.merge(capacity, on=["_period", "dock_from"], how="left")
    table["bike_ref"] = table["bike_ref"].str.strip()
'''


def staged(tmp_path, strip_sql: str):
    """The bike-share pipeline twice: in Python, stripping the bike's reference, and in dbt with
    ``strip_sql`` in its place."""
    rig = DbtRig(tmp_path / "rig", days=4)
    st, prev = tmp_path / "staging", tmp_path / "previous"
    shutil.copytree(rig.pipes, st / "pipelines")
    shutil.copytree(rig.contracts, st / "contracts")
    model = st / "pipelines" / "trips" / "models" / "trips.sql"
    text = model.read_text()
    assert "r.ride_ref, r.bike_ref," in text
    model.write_text(text.replace("r.ride_ref, r.bike_ref,", f"r.ride_ref, {strip_sql} as bike_ref,"))
    prev.mkdir()
    code = (rig.py_pipes / "trips" / "pipeline.py").read_text()
    line = '    table = rides.merge(capacity, on=["_period", "dock_from"], how="left")\n'
    assert line in code
    (prev / "pipeline.py").write_text(code.replace(line, PY_STRIPS))
    shutil.copy2(rig.ref_contracts / "trips.yaml", prev / "contract.yaml")
    raw = SH.load(st / "contracts" / "trips.yaml")
    only_rows = [{"id": "has_rows", "type": "row_count", "params": {"min": 1}}]
    for p in (st / "contracts" / "trips.yaml", prev / "contract.yaml"):          # the tables decide, not a check
        doc = yaml.safe_load(p.read_text())
        doc["validation_checks"] = only_rows
        p.write_text(yaml.safe_dump(doc, sort_keys=False))
    (st / "pipelines" / "trips" / "tests" / "capacity_known_when_dock_observed_that_day.sql").unlink()
    return rig, st, prev, raw


KINDS = ("spaces", "tabs", "nbsp")


@pytest.mark.parametrize("strip_sql,agree", [("{{ pa_strip('r.bike_ref') }}", {"spaces": True, "tabs": True, "nbsp": True}),
                                             ("trim(r.bike_ref)", {"spaces": True, "tabs": False, "nbsp": True})])
def test_white_space_the_real_files_never_had_tells_two_conversions_apart(tmp_path, strip_sql, agree):
    """Both conversions equal the Python pipeline on the files as delivered. The one that strips
    with the platform's macro strips what Python strips; the local engine's own trim leaves tabs
    (the warehouse's does not), and the variant shows it with the rows that differ."""
    rig, st, prev, raw = staged(tmp_path, strip_sql)
    res = MS.compare(st, "trips", prev, list(raw["sources"]), "trips", ("ingested_at",), rig.root,
                     ("answer_key.*",), kinds=KINDS)
    rows = {r["kind"]: r for r in res.rows}
    assert rows["unchanged"]["agree"] and rows["unchanged"]["python"].loaded, rows["unchanged"]["text"]
    assert {k: rows[k]["agree"] for k in KINDS} == agree, res.lines()
    assert res.ok == all(agree.values())
    for k in KINDS:
        assert rows[k]["python"].loaded and rows[k]["dbt"].loaded and rows[k]["rows_changed"] > 0
        kept = (st / "scratch" / "messy" / k / "data").is_dir()
        assert kept != agree[k]                                     # what they disagree on stays to be looked at
    if not res.ok:
        said = "\n".join(res.errors())
        assert "on messy data (tabs: a tab before and after every text value) the two pipelines disagree" in said
        assert "bike_ref" in said and "the Python pipeline" in said, said


def test_a_load_the_warehouse_stopped_is_neither_agreement_nor_disagreement():
    """A quota or a dropped connection is not a pipeline refusing the files: the variant was not
    compared, and a conversion is not accepted on a comparison that was not made."""
    py = MS.Outcome(True, rows=5)
    quota = MS.Outcome(False, stopped_at="load", why="Forbidden: 403 Quota exceeded: Your project exceeded quota for "
                                                     "free storage for projects.")
    row = MS.judge("warehouse", "mixed", py, quota, "t")
    assert not row["agree"] and not row["compared"] and "could not be compared" in row["text"]
    res = MS.Result([row])
    assert not res.ok and "NOT COMPARED" in res.lines()[0] and "disagree" not in res.errors()[0]
    refused = MS.Outcome(False, stopped_at="validate", why="check(s) failed: keys_not_null")
    row = MS.judge("empty", "one value emptied", py, refused, "t")
    assert not row["agree"] and row["compared"] and "DISAGREE" in MS.Result([row]).lines()[0]
    both = MS.judge("empty", "one value emptied", refused, refused, "t")
    assert both["agree"] and both["compared"]
