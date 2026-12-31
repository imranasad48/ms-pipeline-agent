"""Brief AC2, stage 1: a table may count a delivered row once per entry of a list, when it says so, and the platform counts
the entries itself in the delivered data. Invented data: sales of a shop, and the tags of its products."""
from __future__ import annotations

import shutil
import sys

import pytest
import yaml

from pipeline_agent.contracts.checktypes import validate_check
from pipeline_agent.generation import validate as V
from tests.dbt import three_tables as TT

MODEL = """select coalesce(t.entry, 'none') as tag, count(*) as n, sum(s.qty) as qty
from {{ ref('cleaned_sales') }} s left join {{ pa_entries(ref('cleaned_shops'), 'tags', %s) }} t on s.shop = t.shop
group by coalesce(t.entry, 'none')
"""
TIMES = {"list": "tags", "separator": ";", "of": "shops", "on": {"shop": "shop"}}
FEW = {"shop0": "food;fresh", "shop1": "toys;gifts;paper", "shop2": ""}                    # what the shops sell


def checks(times):
    t = {"times": times} if times else {}
    return [{"id": "rows", "type": "row_count", "params": {"min": 1}},
            {"id": "n_all", "type": "reconcile", "params": {"column": "n", "source": "sales", "equals": "1", **t}},
            {"id": "qty_all", "type": "reconcile", "params": {"column": "qty", "source": "sales", "equals": "sales.qty", "where": "sales.qty > 0", **t}}]


def place(tmp_path, model, times, tags=None):
    TT.build(tmp_path)
    TT.deliver(tmp_path / "data", 0)
    (tmp_path / "data" / "shops").mkdir()
    rows = tags or list(FEW.items())
    (tmp_path / "data" / "shops" / "shops.csv").write_text("shop,tags\n" + "".join(f'{a},"{b}"\n' for a, b in rows))
    f = tmp_path / "contracts" / "shared" / "sources.yaml"
    doc = yaml.safe_load(f.read_text())
    doc["sources"].append({"id": "shops", "format": "csv", "path_pattern": "${DATA_ROOT}/shops/shops.csv", "schedule": {"cadence": "static", "period": "none"},
                           "delivery": "incremental", "expected_schema": {"shop": "string", "tags": "string"}})
    f.write_text(yaml.safe_dump(doc))
    c = tmp_path / "contracts" / "shops.yaml"
    raw = yaml.safe_load(c.read_text())
    raw["pipeline_id"], raw["destination"]["table"] = "tags", "tags"
    raw["sources"] = [{"shared": "sales"}, {"shared": "shops"}]
    raw["validation_checks"] = checks(times)
    (tmp_path / "contracts" / "tags.yaml").write_text(yaml.safe_dump(raw, sort_keys=False))
    folder = tmp_path / "pipelines" / "tags"
    shutil.copytree(tmp_path / "pipelines" / "shops", folder)
    for p in folder.rglob("*"):
        if p.name == "shops.sql":
            p.unlink()
    (folder / "pipeline.py").write_text((folder / "pipeline.py").read_text().replace('"shops"', '"tags"'))
    (folder / "models" / "tags.sql").write_text(model)
    for p in ("shops", "lines", "counts"):
        (tmp_path / "contracts" / f"{p}.yaml").unlink()
        shutil.rmtree(tmp_path / "pipelines" / p)
    return folder


def load(tmp_path):
    return TT.together(tmp_path, "r1", pids=("tags",))["tags"]


def test_rows_counted_once_per_entry_of_a_list_in_another_source_load(tmp_path):
    from pipeline_agent.runtime.storage import open_storage
    place(tmp_path, MODEL % "';'", TIMES)
    code, said = load(tmp_path)
    assert code == 0, said[-1500:]
    cols, rows = open_storage(tmp_path / "wh.db").fetch("tags")
    n = {r[cols.index("tag")]: r[cols.index("n")] for r in rows}
    assert n == {"food": 14, "fresh": 14, "toys": 13, "gifts": 13, "paper": 13, "none": 13}      # 40 sales over three shops


@pytest.mark.parametrize("model,times,said", [
    (MODEL % "';'", None, "n_all"),                                                          # not declared: rows too many
    ((MODEL % "';'").replace("left join", "join").replace("';') }} t", "';') }} t").replace("on s.shop = t.shop", "on s.shop = t.shop and t.entry <> 'toys'"),
     TIMES, "once per entry of tags"),                                                       # declared, and one entry is missing
    ("select 'all' as tag, count(*) as n, sum(qty) as qty from {{ ref('cleaned_sales') }}\n", TIMES, "once per entry of tags")])
def test_what_is_declared_is_held_against_the_data(tmp_path, model, times, said):
    place(tmp_path, model, times)
    code, text = load(tmp_path)
    assert code != 0 and said in text, text[-1500:]


def test_a_key_with_two_different_lists_cannot_be_counted_and_is_said(tmp_path):
    place(tmp_path, MODEL % "';'", TIMES, [*FEW.items(), ("shop0", "food")])
    code, text = load(tmp_path)
    assert code != 0 and "lists of different lengths" in text, text[-1500:]


def test_a_list_in_brackets_and_a_list_in_the_row_itself(tmp_path):
    f = "case when shop = 'shop1' then '[\"toys\", \"gifts\"]' else 'a, ,b,c' end"
    model = ("select r.entry, count(*) as n, sum(r.qty) as qty from {{ pa_entries('(select *, " + f.replace("'", "\\'") +
             " as l from ' ~ ref('cleaned_sales') ~ ')', 'l', ',') }} r group by r.entry\n")
    place(tmp_path, model, None)
    from pipeline_agent.runtime.storage import open_storage
    c = tmp_path / "contracts" / "tags.yaml"
    raw = yaml.safe_load(c.read_text())
    raw["validation_checks"] = raw["validation_checks"][:1]
    c.write_text(yaml.safe_dump(raw))
    code, text = load(tmp_path)
    assert code == 0, text[-1500:]
    cols, rows = open_storage(tmp_path / "wh.db").fetch("tags")
    assert {r[0]: r[1] for r in rows} == {"toys": 13, "gifts": 13, "a": 27, "b": 27, "c": 27}


def test_the_builder_accepts_it_after_its_own_trial_with_repeated_rows(tmp_path):
    folder = place(tmp_path, MODEL % "';'", TIMES)
    stage, db = tmp_path / "stage", tmp_path / "trial.db"
    shutil.copytree(tmp_path / "pipelines", stage / "pipelines")
    shutil.copytree(tmp_path / "contracts", stage / "contracts")
    res = V.run_staged(stage, "tags", tmp_path / "data", trial=db)
    assert res["results"].get("step:load") == "pass", res["output"][-1500:]
    raw = yaml.safe_load((tmp_path / "contracts" / "tags.yaml").read_text())
    raw["sources"] = yaml.safe_load((tmp_path / "contracts" / "shared" / "sources.yaml").read_text())["sources"]
    rep = V.Report("tags")
    V._repeats_kept(rep, stage, "tags", raw, tmp_path / "data", (), sys.executable, db)
    assert rep.errors == [] and any("repeated rows: kept" in x for x in rep.lines), (rep.errors, rep.lines)
    assert folder.is_dir()


def test_a_declaration_that_says_half_of_it_is_refused():
    def errors(times):
        return validate_check("c", {**checks(times)[1]}, {"sales", "shops"})
    assert errors(TIMES) == [] and errors({"list": "tags", "separator": "|"}) == []
    assert errors({"list": "tags"}) and errors({**TIMES, "on": {}}) and errors({**TIMES, "of": "nobody"})
    assert errors({"list": "tags", "separator": ";", "of": "shops"}) and errors({**TIMES, "entries": "3"})
