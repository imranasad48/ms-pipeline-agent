"""Brief AC2, stage 2: the books on values. What typing makes of the delivered text is counted per column, with each load,
and the owner can say that a word is a value. Invented data: the visits of a museum."""
from __future__ import annotations

import os
import re
import shutil
import subprocess
import sys

import pytest
import yaml

from pipeline_agent.contracts.schema import validate_contract
from pipeline_agent.dbt import values as V
from pipeline_agent.runtime.storage import open_storage
from tests.dbt import three_tables as TT

HEAD = "no,town,fee,code,seen,day"
FIRST = ["1,Rome,12.50,007,2027-03-01 09:30:00,2027-03-01", "2,N/A, 3,12,2027-03-01T10:00:00,2027-03-01 08:15", "3,n.a.,n.a.,+4,2027-03-01T11:00:00,2027-03-01",
         '4,"   ",12345678901234567,5,,', "5,NULL,1e3,6,2027-03-01T12:00:00,2027-03-01"]
MODEL = "select no, town, fee, code from {{ ref('cleaned_visits') }}\n"


def museum(tmp_path, rows=FIRST, model=MODEL, **decl):
    TT.build(tmp_path)
    for p in ("lines", "counts"):
        (tmp_path / "contracts" / f"{p}.yaml").unlink()
        shutil.rmtree(tmp_path / "pipelines" / p)
    f = tmp_path / "contracts" / "shared" / "sources.yaml"
    f.write_text(yaml.safe_dump({"sources": [
        {"id": "visits", "format": "csv", "path_pattern": "${DATA_ROOT}/visits/v_{YYYY}-{MM}-{DD}.csv", "delivery": "incremental",
         "schedule": {"cadence": "daily", "period": "filename", "available_after_hours": 24}, "unique": [["no"]],
         "expected_schema": {"no": "string", "town": "string", "fee": "float64", "code": "int64", "seen": "datetime", "day": "date"},
         "missing_values": {"fee": ["n.a."]}, **decl}]}))
    c = tmp_path / "contracts" / "shops.yaml"
    raw = yaml.safe_load(c.read_text())
    raw["sources"], raw["validation_checks"][0]["params"]["columns"] = [{"shared": "visits"}], ["no"]
    c.write_text(yaml.safe_dump(raw, sort_keys=False))
    (tmp_path / "pipelines" / "shops" / "models" / "shops.sql").write_text(model)
    put(tmp_path, 0, rows)
    return tmp_path


def put(folder, i, rows):
    p = folder / "data" / "visits" / f"v_{TT.day(i)}.csv"
    p.parent.mkdir(exist_ok=True)
    p.write_text("\n".join([HEAD, *rows]) + "\n")


def load(folder, run="r1"):
    p = subprocess.run([sys.executable, "-m", "pipeline_agent.runtime", "run", "--pipelines", str(folder / "pipelines"), "--pid", "shops", "--contracts",
                        str(folder / "contracts"), "--data-root", str(folder / "data"), "--warehouse", str(folder / "wh.db"), "--scratch",
                        str(folder / "scratch"), "--cache", str(folder / "cache"), "--as-live", "--run-id", run],
                       env={**os.environ, "PYTHONPATH": str(TT.REPO)}, capture_output=True, text=True, timeout=300)
    code, text = p.returncode, p.stdout + p.stderr
    assert code == 0, text[-1500:]
    st = open_storage(folder / "wh.db").sibling("cleaned")
    return V.of(st, "visits"), text


def test_every_kind_of_change_is_counted_at_the_first_load(tmp_path):
    doc, text = load(museum(tmp_path))
    assert doc["rows"] == 5
    c = doc["columns"]
    assert c["town"] == {"word": {"N/A": 1, "NULL": 1}, "blank": {"n": 1, "e": ""}}                 # text stays as it came otherwise
    assert c["fee"]["word"] == {"n.a.": 1} and c["fee"]["cut"] == {"n": 1, "e": " 3"}
    assert c["fee"]["digits"]["n"] == 1 and c["fee"]["written"]["n"] == 2                            # 12.50 and 1e3
    assert c["code"]["zeros"]["n"] == 2 and "word" not in c["code"]
    assert c["seen"] == {"written": {"n": 1, "e": "2027-03-01 09:30:00"}} and c["day"] == {"clock": {"n": 1, "e": "2027-03-01 08:15"}}
    assert "cleaned.visits.town: 1 value “N/A” is read as “no value”" in text


def test_later_deliveries_add_to_it(tmp_path):
    f = museum(tmp_path)
    load(f)
    put(f, 1, ["6,N/A,1,1,,", "7,Oslo,2,2,,"])
    doc, text = load(f, "r2")
    assert "new row(s) for this table" in text and doc["rows"] == 7 and doc["columns"]["town"]["word"] == {"N/A": 2, "NULL": 1}
    assert doc["columns"]["code"]["zeros"]["n"] == 2


def test_a_wide_source_is_counted_too(tmp_path):
    """The answer of a source with many columns is longer than what is kept of dbt's words."""
    global HEAD
    many = [f"answer_{i:03}" for i in range(140)]
    f, was = museum(tmp_path), HEAD
    shared = f / "contracts" / "shared" / "sources.yaml"
    raw = yaml.safe_load(shared.read_text())
    raw["sources"][0]["expected_schema"].update({c: "string" for c in many})
    shared.write_text(yaml.safe_dump(raw, sort_keys=False))
    try:
        HEAD = ",".join([was, *many])
        put(f, 0, [r + ",N/A" * len(many) for r in FIRST])
        doc, text = load(f)
    finally:
        HEAD = was
    assert doc["rows"] == 5 and all(doc["columns"][c]["word"] == {"N/A": 5} for c in many) and doc["columns"]["town"]["word"] == {"N/A": 1, "NULL": 1}
    assert "could not run together" not in text and "could not be counted" not in text


def test_rows_nobody_counted_are_said_to_be_missing():
    one = {"rows": 2, "columns": {"town": {"word": {"N/A": 1}}}}
    assert V.add_up(one, {"rows": 3, "columns": {}}) == {"rows": 5, "columns": {"town": {"word": {"N/A": 1}}}}
    assert V.add_up(one, None) == V.add_up(one, dict(V.UNCOUNTED)) == {**one, "partly": True}         # there before the books
    assert V.add_up(None, one) == V.add_up(dict(V.UNCOUNTED), one) == {**one, "partly": True}
    assert V.add_up(None, None) == V.UNCOUNTED


@pytest.mark.parametrize("decl, towns, words", [
    ({}, ["Rome", None, "n.a.", None, None], {"N/A": 1, "NULL": 1}),
    ({"read_as_values": {"town": ["N/A"]}}, ["Rome", "N/A", "n.a.", None, None], {"NULL": 1}),
    ({"missing_values": {"fee": ["n.a."], "town": ["n.a."]}}, ["Rome", None, None, None, None], {"N/A": 1, "NULL": 1, "n.a.": 1})])
def test_the_declaration_says_which_words_are_values(tmp_path, decl, towns, words):
    f = museum(tmp_path, **decl)
    doc, _ = load(f)
    got = open_storage(f / "wh.db").fetch("shops")
    assert [r[got[0].index("town")] for r in sorted(got[1])] == towns and doc["columns"]["town"]["word"] == words


def test_the_reader_of_the_files_reads_them_alike(tmp_path):
    from pipeline_agent.detection.manifest import compile_source
    from pipeline_agent.detection.readers import profile_file
    from pipeline_agent.detection.schedule import expected_files
    f = museum(tmp_path, read_as_values={"town": ["N/A"]})
    src = yaml.safe_load((f / "contracts" / "shared" / "sources.yaml").read_text())["sources"][0]
    spec = compile_source(src)
    [slot] = expected_files(spec, TT.day(0), f / "data")
    p = profile_file(slot, spec, ["", "NULL", "N/A"])
    assert p.null_counts["town"] == 2 and p.null_counts["fee"] == 1


def test_a_word_is_one_of_the_two_and_only_a_text_column_can_hold_it_as_a_value():
    src = {"id": "visits", "format": "csv", "path_pattern": "${DATA_ROOT}/v.csv", "schedule": {"cadence": "static", "period": "none"},
           "expected_schema": {"town": "string", "fee": "float64"}}
    raw = {"contract_version": 2, "pipeline_id": "x", "destination": {"table": "x"}}
    said = lambda **k: " ".join(validate_contract({**raw, "sources": [{**src, **k}]}))                # noqa: E731
    assert said(missing_values={"town": ["-"]}) == "" == said(read_as_values={"town": ["N/A"]})
    assert "cannot be a value" in said(read_as_values={"fee": ["N/A"]})
    assert "said to stand for no value as well" in said(missing_values={"town": ["-"]}, read_as_values={"town": ["-"]})


def test_the_lines_say_first_what_is_lost():
    doc = V.book([{"pa_col": "a", "pa_kind": "written", "pa_was": "1.50", "pa_n": 900}, {"pa_col": "b", "pa_kind": "word", "pa_was": "N/A", "pa_n": 1},
                  {"pa_col": "", "pa_kind": "rows", "pa_was": "", "pa_n": 1000}, {"pa_col": "c", "pa_kind": "zeros", "pa_was": "007", "pa_n": 2}])
    got = [(c, V.said(k, w, n)) for c, k, w, n in V.lines(doc)]
    assert got == [("b", "1 value “N/A” is read as “no value”"), ("c", "2 values lost their leading zeros or plus sign (for example “007”)"),
                   ("a", "900 values are written another way, and mean the same (for example “1.50”)")]
    assert not re.search("have|their", V.said("digits", "12345678901234567", 1) + V.said("zeros", "007", 1))


# ------------------------------------------------------------------ the owner answers, on the page
@pytest.fixture
def running(tmp_path, monkeypatch):
    """The bicycles of tests/dbt, in a running system on the local storage: on one day, three rides end at a dock called N/A."""
    from tests.dbt.test_dbt_service import FIX, Sys, as_dbt
    for m in ("trips", "trips.pipeline"):
        sys.modules.pop(m, None)
    s = Sys(tmp_path)
    shutil.rmtree(s.ws.pipelines / "trips")
    shutil.copytree(FIX / "trips", s.ws.pipelines / "trips", ignore=shutil.ignore_patterns("__pycache__"))
    p = s.ws.contracts / "trips.yaml"
    raw = yaml.safe_load(p.read_text())
    as_dbt(raw)
    p.write_text(yaml.safe_dump(raw, sort_keys=False))
    from tests.bikeshare.world import D
    f = s.rides(D(3))
    lines = f.read_text().splitlines()
    at = lines[0].split(";").index("dock_to")
    f.write_text("\n".join([lines[0], *[";".join("N/A" if j == at else v for j, v in enumerate(ln.split(";"))) if i < 3 else ln
                                        for i, ln in enumerate(lines[1:])]]) + "\n")
    s.detect()
    s.af.trigger("trips", "scheduled__1")
    assert s.af.runs["scheduled__1"]["state"] == "success", s.af.logs
    yield s
    s.stop()
    for m in ("trips", "trips.pipeline"):
        sys.modules.pop(m, None)


def bikes_called(s) -> int:
    cols, rows = s.ws.storage.sibling("cleaned").fetch("rides")
    return sum(r[cols.index("dock_to")] == "N/A" for r in rows)


def test_a_word_the_owner_calls_a_value_is_one_in_every_table_after_an_approval(running):
    s = running
    assert V.of_warehouse(s.ws.warehouse, "rides")["columns"]["dock_to"]["word"] == {"N/A": 3} and bikes_called(s) == 0
    with pytest.raises(ValueError, match="already"):
        s.svc.source_says("rides", {"column": "dock_to", "word": "N/A", "means": "none"})
    with pytest.raises(ValueError, match="cannot be one"):
        s.svc.source_says("rides", {"column": "minutes", "word": "N/A", "means": "value"})
    out = s.svc.source_says("rides", {"column": "dock_to", "word": "N/A", "means": "value"})
    assert out["said"] == "“N/A” in dock_to is a value"
    s.work()
    inc = s.store.incident(out["incident_id"])
    assert inc["proposal_id"] and not getattr(s, "agent_ran", False), inc["reason"]
    s.svc.apply_proposal(inc["proposal_id"], confirm_redefined=["source:rides"], channel="test",
                         **({} if inc["status"] == "proposal_ready" else {"unproven": "the owner says so"}))
    s.work()
    s.af.trigger("trips", "scheduled__2")
    assert s.af.runs["scheduled__2"]["state"] == "success", s.af.logs
    assert bikes_called(s) == 3 and "dock_to" not in V.of_warehouse(s.ws.warehouse, "rides")["columns"]
    src = next(x for x in yaml.safe_load((s.ws.contracts / "trips.yaml").read_text())["sources"] if x["id"] == "rides")
    assert src["read_as_values"] == {"dock_to": ["N/A"]} and "missing_values" not in src


def test_the_pages_show_it_and_take_the_answer(running):
    from pipeline_agent.dashboard.data import Paths
    from pipeline_agent.dashboard.ui import datapage as DP
    from pipeline_agent.dashboard.ui import model as UM
    from tests.dashboard.test_ui import visible
    w = UM.world(Paths.from_workspace(running.ws))
    table, source = DP.render_table(w, "trips", False), DP.render_source(w, "rides", False)
    for text in (table, source):
        assert "How the values were read" in visible(text) and "3 values “N/A” are read as “no value”" in visible(text)
        assert 'name="means" value="value"' in text and 'action="/source-says"' in text
    assert "Another word means “no value”" in visible(source) and "Another word means" not in visible(table)
    store = open_storage(running.ws.warehouse).sibling("cleaned")
    before = V.of(store, "rides")
    for doc, words in ((dict(V.UNCOUNTED), "could not be counted at the last load"), ({**before, "partly": True}, "were loaded before this was counted")):
        store.execute([V.record("rides", "x", doc, "2027-03-01")], ddl=V.DDL)
        assert words in visible(DP.render_table(w, "trips", False)), words
    store.execute([V.record("rides", "x", before, "2027-03-01")], ddl=V.DDL)
    # a column this table does not read is told on the page of the source, and this page says where
    f = running.ws.pipelines / "trips" / "models"
    with_dock = {p: p.read_text() for p in f.glob("*.sql")}
    assert DP._reads(w, {"pipeline_id": "trips"}, [])("dock_to") and DP._reads(w, {"pipeline_id": "no-such"}, []) is None
    for p, text in with_dock.items():
        p.write_text(text.replace("dock_to", "dock_from"))
    assert DP._reads(w, {"pipeline_id": "trips"}, ["dock_to"])("dock_to")          # all columns taken with a star: it is in the table
    only = DP.values_section(w, ["rides"], "/data/trips", reads=DP._reads(w, {"pipeline_id": "trips"}, []))
    assert "“N/A”" not in visible(only) and "1 other column this table does not use was changed by reading too" in visible(only) and "lost something" not in only


# ------------------------------------------------------------------ the same word is treated the same way in every table
def test_a_word_for_nothing_among_the_numbers_is_one_among_the_texts_too():
    from pipeline_agent.profiling import profile as PR
    texts = {"town": {"Rome", "Oslo", "NA"}, "land": {"IT", "NO", "DE", "NA"}, "note": {"a long day", "fine"}}
    assert PR.same_words(texts, {"NA"}) == {"town": ["NA"]}            # written like the codes beside it, it may be one of them
    assert PR.same_words(texts, set()) == {}


def test_the_profile_and_the_first_load_state_it(tmp_path):
    from pipeline_agent.profiling.profile import profile_sources
    from pipeline_agent.setup import landing as L
    d = tmp_path / "visits"
    d.mkdir()
    for i in (1, 2):
        (d / f"v_2027-03-0{i}.csv").write_text("no,town,fee\n" + "".join(f"{i}{k},{'NA' if k % 3 else 'Rome'},{'NA' if k % 2 else k}\n" for k in range(12)))
    [prof] = profile_sources(["visits/v_*.csv"], tmp_path, None)["sources"]
    got = {c["name"]: c for c in prof["columns"]}
    assert got["town"]["missing_values"] == ["NA"] == got["fee"]["missing_values"] and "missing_values" not in got["no"]
    assert got["town"]["null_rate"] > 0.5 and got["town"]["examples"] == ["Rome"]
    src = {"format": "csv", "facts": {"pattern": "visits/v_{YYYY}-{MM}-{DD}.csv", "columns": [{"name": c} for c in ("no", "town", "fee")]}}
    assert L.types(tmp_path, src)["missing"] == {"fee": ["NA"], "town": ["NA"]}


@pytest.mark.parametrize("sql, words", [
    ("select nullif(town, 'none given') as town from t", {"none given"}), ("select case when town = '-' then null else town end from t", {"-"}),
    ("select case when a > 1 then 2 when town in ('x', 'y') then null else town end from t", {"x", "y"}),
    ("select nullif(town, '') , nullif(n, 0), case when town = 'x' then 'y' end from t where town <> 'z'", set()),
    ("select 1 -- nullif(town, 'x')\nfrom t", set())])
def test_a_model_that_empties_a_word_is_found(sql, words):
    from pipeline_agent.generation import dbt_rules as DR
    assert DR.emptied_words(sql) == words


def test_a_new_model_may_not_empty_a_word_and_an_older_one_can_still_be_changed(tmp_path):
    from pipeline_agent.contracts import shared as SH
    from pipeline_agent.generation import dbt_rules as DR
    f = museum(tmp_path, model="select no, nullif(town, 'none') as town, fee, code from {{ ref('cleaned_visits') }}\n")
    raw = SH.load(f / "contracts" / "shops.yaml")
    [said] = DR.rules(f, "shops", raw)
    assert "missing_values" in said and "'none'" in said and "page of the source" in said
    assert DR.rules(f, "shops", raw, f / "pipelines" / "shops") == [] == DR.rules(f, "shops", raw, False)


def test_a_rule_that_sets_empty_values_aside_leaves_the_word_that_is_a_value():
    from types import SimpleNamespace as NS

    from pipeline_agent.runtime import quarantine as Q
    f = NS(status="ok", records=[{"town": "N/A"}, {"town": "NULL"}, {"town": "Rome"}], columns=["town"])
    spec = NS(aliases=None, missing_values={}, units=None, written_as=None, read_as_values={"town": ("N/A",)}, series=None)
    assert list(Q.picks({"rule": "null", "column": "town"}, f, spec, ("", "N/A", "NULL"))) == [1]
