"""Brief AC2, stage 6: a load asks the warehouse as few questions as it can, and says how many it asked."""
from __future__ import annotations

import json
import re
import types
from types import SimpleNamespace as N

import pytest

from pipeline_agent.contracts import kinds as K
from pipeline_agent.dbt import additions as AD
from pipeline_agent.dbt import derived as DV
from pipeline_agent.dbt import rule as RL
from pipeline_agent.dbt.areas import WarehouseArea
from pipeline_agent.runtime import metadata as RM


class Api:
    """A warehouse that keeps what it is asked. Tables: {name: (columns, rows)}."""

    def __init__(self, answers=None):
        self.ran, self.asked, self.viewed, self.tables, self.answers = [], [], [], {}, answers

    def run(self, sql):
        self.ran.append(sql)
        m = re.match(r"create or replace table `p\.r\.(\w+)`", sql)
        if m:
            self.tables[m[1]] = self.answers(sql)
        return {"bytes_processed": 5, "bytes_billed": 10}

    def view(self, dataset, name, sql):
        self.viewed.append((dataset, name, sql))
        return {}

    def select(self, sql, params, row_limit=1000, timeout_s=60):
        self.asked.append(sql)
        return {"rows": self.answers(sql), "bytes_processed": 5, "bytes_billed": 10}

    def rows(self, name):
        yield from self.tables[name][1]

    def head(self, name, n):
        return self.tables[name][1][:n]


def store(api, prefix):
    def info(t):
        got = api.tables.get(prefix + t)
        return None if got is None else {"columns": got[0], "rows": len(got[1])}
    return N(project="p", dataset="r", prefix=prefix, api=api, info=info, kind_of_type=lambda t: {"INT64": "int64", "FLOAT64": "float64"}.get(t, "string"))


def area_of(api):
    a = object.__new__(WarehouseArea)
    build, live = store(api, "b__"), store(api, "live__")
    a.eng = N(builds={K.READY: build, K.CLEANED: build}, stores={K.READY: live, K.CLEANED: live}, dialect="bigquery")
    a.api, a.project, a.table, a.ltc, a.work = api, "p", "visits", "loaded_at", {"live": "x"}
    a.billed = {"queries": 0, "bytes_processed": 0, "bytes_billed": 0}
    return a


def test_a_view_is_made_without_a_job_and_not_twice():
    a = area_of(Api())
    one = a.view_of("seen", "shops", "select 1 as x")
    a.run(one, a.view_of("part", "shops", "select 2 as x"))
    a.run(one)
    assert a.api.ran == [] and a.billed["queries"] == 0
    assert sorted(n for _, n, _ in a.api.viewed) == ["b__part__shops", "b__seen__shops"]
    a.run(a.view_of("seen", "shops", "select 3 as x"))                      # another content is made
    assert a.api.viewed[-1] == ("r", "b__seen__shops", "select 3 as x")


COLS = [["shop", "STRING"], ["n", "INT64"]]
BOTH = [["pa_way", "INT64"], *COLS, ["loaded_at", "TIMESTAMP"], ["pa_come", "INT64"]]


def test_the_rows_that_come_and_go_are_found_in_one_statement(tmp_path):
    api = Api(lambda sql: (BOTH, [(0, "b", 2, "2031-01-01", 2), (1, "b", 3, None, 2), (1, "c", 4, None, 2)]))
    a = area_of(api)
    api.tables["live__visits"] = ([*COLS, ["loaded_at", "TIMESTAMP"]], [("a", 1, "x"), ("b", 2, "x")])
    api.tables["b__visits"] = (COLS, [("a", 1), ("b", 3), ("c", 4)])
    come, go = a.different(RL.REBUILD, None, a.old(), [["shop", "string"], ["n", "int64"]])
    assert (come, go) == (2, 1) and len(api.ran) == 1 and api.asked == []
    assert a.rows_will(RL.REBUILD, a.old(), come, go) == 3 == a.rows_will(RL.KEYS, a.old(), come, go) and api.asked == []
    assert a.file("part", "pa_added", tmp_path / "f") == 2
    assert [json.loads(x) for x in (tmp_path / "f").read_text().splitlines()] == [["b", 3], ["c", 4]]
    assert a.file("part", "pa_gone", tmp_path / "f") == 1
    assert json.loads((tmp_path / "f").read_text()) == ["b", 2, "2031-01-01"]


def test_rows_that_only_come_are_what_was_built_and_nothing_is_asked(tmp_path):
    a = area_of(Api())
    a.api.tables["live__visits"] = ([*COLS, ["loaded_at", "TIMESTAMP"]], [("a", 1, "x")] * 5)
    a.api.tables["b__visits"] = (COLS, [("b", 3), ("c", 4)])
    assert a.different(RL.APPEND, None, a.old(), COLS) == (2, 0) and a.rows_will(RL.APPEND, a.old(), 2, 0) == 7
    assert a.file("part", "pa_added", tmp_path / "f") == 2
    assert a.api.ran == [] and a.api.asked == []


# ------------------------------------------------------------------ one question for all that is read
def test_what_is_read_after_a_build_is_one_question_a_turn_and_one_that_is_wrong_leaves_the_others():
    asked = []

    def ask_all(queries):
        asked.append(sorted(queries))
        if any("broken" in q for q in queries.values()):
            raise ValueError("no such column")
        return {k: [[len(q)]] for k, q in queries.items()}

    def one(*turns):
        got = []
        for q in turns:
            got.append((yield {"q": q})["q"][0][0])
        return got
    assert AD.together({"a": one("xx", "y"), "b": one("zzz"), "c": one()}, ask_all) == {"a": [2, 1], "b": [3], "c": []}
    assert asked == [["a.q", "b.q"], ["a.q"]]
    got = AD.together({"a": one("xx"), "b": one("broken")}, ask_all)
    assert got["a"] == [2] and isinstance(got["b"], ValueError)


def test_every_number_of_a_table_is_looked_at_in_one_query(tmp_path):
    from pipeline_agent.dbt import engine as E
    eng = E.DuckEngine({}, "x", tmp_path)

    def rows(sql):
        return eng.do([{"ask": "x", "sql": sql}])["x"]["rows"]
    eng.do([{"sql": "create table t as select 'k' || i as k, i * 1.0 as a, case when i = 7 then 9e9 when i % 3 = 0 then 0 else i end as b, "
                "null::double as c, i as d from range(200) x(i)"},
            {"sql": "create table s as select i as a, 2 * i as d from range(200) x(i)"}])
    cols, asked = [["k", "string"], ["a", "float64"], ["b", "float64"], ["c", "float64"], ["d", "int64"]], []

    def rows_of(sql):
        asked.append(sql)
        return rows(sql)
    got = DV.ask({"columns": ["a", "b", "c", "d"], "sums": {"a": (("x", "s"), "a"), "d": (("x", "s"), "d")}}, "t", cols, rows_of,
                 lambda _s, t: t, {"min_figures": 20, "beyond": 1000}, False)
    assert len(asked) == 4                                                  # all columns, the source, and the one figure that is far out (two)
    for c in "abd":
        [[n, usual, most, total]] = rows(f"select count(*), quantile_cont(abs({c}::double), 0.99), max(abs({c})), sum({c}) from t where {c} <> 0")
        assert [got[c][k] for k in ("figures", "usual", "most", "total")] == [n, usual, most, total]
    assert got["c"] == {"figures": 0, "usual": None, "most": None, "total": None}
    assert got["b"]["beyond"] == 1 and got["b"]["at"] == [{"k": "k7", "b": 9e9}] and "beyond" not in got["a"]
    assert got["a"]["there"] == {"source": "s", "column": "a", "total": 19900.0} and got["d"]["there"]["total"] == 39800.0


# ------------------------------------------------------------------ counted, kept, shown
def test_every_query_and_upload_of_a_load_is_counted_where_it_is_asked():
    from pipeline_agent.runtime.storage import jobs as J
    from pipeline_agent.runtime.storage.bigquery import Steady
    J.start()
    api = Steady(N(run=lambda _s: {"bytes_billed": 10 * J.UNIT}, select=lambda _s, dry_run=False: {"bytes_billed": 0 if dry_run else 20 * J.UNIT},
                   into=lambda _n, _s: {"bytes_billed": 30 * J.UNIT}, view=lambda *_: {}, get_table=lambda _n: None,
                   load=lambda _n, _s, rows, *_: {"bytes": 9 * len(list(rows))}))
    api.run("x"), api.select("x"), api.select("x", dry_run=True), api.into("t", "x"), api.view("d", "v", "x"), api.get_table("t")
    api.load("t", [], [(1,)], replace=True), api.load("t", [], [], replace=True)              # a table made without a row is no job
    assert J.so_far() == {"queries": 3, "uploads": 1, "bytes_billed": 60 * J.UNIT}
    assert J.words(J.so_far(), "Somewhere") == "3 queries and 1 upload in Somewhere, 60 MB billed"
    assert J.words({"queries": 0, "uploads": 0, "bytes_billed": 0}) == ""


def test_a_step_keeps_what_it_asked_and_the_load_is_the_sum_of_its_steps(tmp_path, monkeypatch):
    from pipeline_agent.runtime import child
    from pipeline_agent.runtime import context as C
    from pipeline_agent.runtime.storage import jobs as J
    db = tmp_path / "w.db"
    monkeypatch.setattr(C, "resolve", lambda _l: None)
    monkeypatch.setattr(C, "for_run", lambda *_: N(warehouse=db))
    asks = {"extract": (0, 2), "transform": (4, 1), "validate": (0, 0), "load": (1, 0)}

    class Pipe:
        id = "visits"

        def run_phase(self, phase, run_id, locations, origin=None):
            q, u = asks[phase]
            J.add(queries=q, uploads=u, bytes_billed=q * 10 * J.UNIT)
            if phase == "load" and run_id == "bad":
                raise RuntimeError("no")
    J.add(queries=99)                                                        # the program it was copied from asked these
    for phase in asks:
        child.run_phase(Pipe(), phase, "r1", log=lambda *_: None)
    got = RM.jobs_of(db, "visits")[("visits", "r1")]
    assert (got["queries"], got["uploads"], got["bytes_billed"]) == (5, 3, 50 * J.UNIT) and set(got["steps"]) == {"extract", "transform", "load"}
    with pytest.raises(child.StepFailed):
        child.run_phase(Pipe(), "load", "bad", log=lambda *_: None)
    assert RM.jobs_of(db)[("visits", "bad")]["queries"] == 1                 # a step that failed was billed too


def test_the_page_of_a_table_and_the_list_of_activity_say_it(tmp_path):
    from pipeline_agent.dashboard.ui import datapage
    from pipeline_agent.runtime.storage import jobs as J
    from tests.dbt.test_x9_new_rows import Rig
    r = Rig(tmp_path, days=4)
    assert r.run()["ok"]
    from pipeline_agent.dbt import onlynew as ON
    run = ON.work_of(RM.storage(r.loc.warehouse), "trips", loads_only=True)["run_id"]
    w = types.SimpleNamespace(paths=types.SimpleNamespace(warehouse=r.loc.warehouse))
    assert "billed" not in datapage.brought_up_to_date(w, {"pipeline_id": "trips"})          # a local file: nothing was asked of a warehouse
    for phase, q in (("transform", 6), ("validate", 1)):
        RM.record_jobs(r.loc.warehouse, "trips", run, phase, {"queries": q, "uploads": 1, "bytes_billed": q * 10 * J.UNIT})
    page = datapage.brought_up_to_date(w, {"pipeline_id": "trips"})
    assert 'id="asked"' in page and "7 queries and 2 uploads" in page and "70 MB billed" in page


def test_the_list_of_activity_says_what_a_load_asked(monkeypatch, tmp_path):
    import datetime as dt

    from pipeline_agent.dashboard import health_data as HD
    from pipeline_agent.dashboard.ui import activity
    at = dt.datetime.now(dt.timezone.utc).isoformat()
    row = {"pipeline_id": "visits", "run_id": "r1", "status": "succeeded", "started_at": at, "plan_kind": "full", "files_new": 1,
           "checks_failed": 0, "rows_written": 5, "error": None}
    monkeypatch.setattr(HD, "runs", lambda *_a, **_k: {"rows": [row]})
    monkeypatch.setattr(HD, "failed_tries", lambda *_a, **_k: [])
    db = tmp_path / "w.db"
    RM.record_jobs(db, "visits", "r1", "transform", {"queries": 2, "uploads": 0, "bytes_billed": 20 * 1024 ** 2})
    w = N(paths=N(warehouse=db), scope=None, table_name=lambda t: t, pipeline_table=lambda p: p)
    [one] = activity.load_entries(w)
    assert "2 queries in the warehouse, 20 MB billed" in one["text"]


# ------------------------------------------------------------------ the row book in the warehouse's words
MODEL = """with seen as (
    select r.ride_id, {{ pa_date(pa_from_unix('r.minutes', 'seconds', 'rides')) }} as day, {{ pa_strip('e.entry') }} as entry
    from {{ ref('cleaned_rides') }} r
    join {{ pa_entries(ref('cleaned_rides'), 'station_id', "it's") }} e on e.ride_id = r.ride_id
    where {{ pa_matches('r.ride_id', '^[a-z]+\\\\.$') }} and cast(r.ride_id as {{ pa_type('string') }}) <> 'it''s "so"'
)
select day, entry, count(*) as rides from seen group by day, entry
"""


def test_where_the_rows_went_is_asked_in_the_words_of_the_warehouse_that_has_them(tmp_path):
    from pipeline_agent.dbt import checking as CHK
    from pipeline_agent.dbt import engine as E
    from pipeline_agent.dbt import flow as FL
    from pipeline_agent.dbt import project as P
    from pipeline_agent.dbt import words as WD
    from tests.dbt.test_x9_new_rows import Rig
    r = Rig(tmp_path, days=3)
    [model] = (r.pipes / "trips" / "models").glob("trips.sql")
    model.write_text(MODEL)
    from pipeline_agent.detection.manifest import read_contract
    raw = read_contract(r.contracts / "trips.yaml")
    d = tmp_path / "here"
    P.assemble(d, {"trips": raw}, {"trips": r.pipes / "trips"})
    WD.add(d, "trips")
    eng = E.DuckEngine({}, "trips", tmp_path / "rule")
    eng.scratch.mkdir(parents=True, exist_ok=True)
    eng.extra = {"pa_places": {P.cleaned_name(str(s["id"])): {"schema": "seen", "prefix": ""} for s in raw["sources"]}}
    names = ["trips", "trips" + WD.END]
    got = E.run_dbt(d, ["compile", *CHK.QUIET_START, "--select", *names], eng.env(), eng.variables(), print)
    both = CHK.compiled(d, names)
    assert set(both) == set(names), got["output"][-800:]
    turns = FL.following_both(both["trips"], both["trips" + WD.END], lambda steps: eng._helper({"op": "do", "steps": steps}),
                              lambda _s, t: t, lambda _s, t: f"`p.d.{t}`")
    asked = next(turns)
    text = "\n".join(asked.values())
    for local in ("try_cast", "strftime", "make_timestamp", "regexp_matches", "'g'", "string_split", "list_filter", "VARCHAR", "pa_asis", "pa_closed"):
        assert local.lower() not in text.lower(), local
    for there in ("safe_cast(", "format_timestamp(", "regexp_contains(r.ride_id, r'^[a-z]+\\.$')", "`p.d.rides`", "split(cast(pa_l.`station_id` as string), 'it\\'s')",
                  "LEFT JOIN UNNEST(array(", "'it\\'s \"so\"'"):
        assert there in text, there
    try:
        turns.send({k: 7 for k in asked})
    except StopIteration as end:
        doc = end.value
    words = json.dumps(doc)
    assert "why" not in doc and doc["rows"] == 7 and "regexp_matches" in words and "pa_asis" not in words       # told in the query's own words


def test_a_moment_that_has_its_offset_is_never_read_as_a_wall_clock():
    """A warehouse works a query inside out: a CASE does not keep a row from a conversion that would fail for it."""
    from pipeline_agent.dbt import project as P
    text = (P.LIB / "macros" / "pa_types.sql").read_text()
    zoned = text[text.index("macro pa_zoned"):]
    assert '"safe_cast(replace(" ~ iso' in zoned and '"cast(replace(' not in zoned


def test_no_macro_reads_a_row_under_a_name_a_caller_may_use():
    """What a macro gives stands inside the caller's query: a name inside a subquery of it hides the caller's table of the
    same name ("o.genres" was then a field of a number)."""
    import re as rx

    from pipeline_agent.dbt import project as P
    for f in ("pa_types.sql", "pa_sql.sql"):
        text = rx.sub(r"\{#.*?#\}", "", (P.LIB / "macros" / f).read_text(), flags=rx.S)
        names = set(rx.findall(r"(?:\bas|\boffset as|\blambda) ([a-z_]+)\b(?=[),: ]|$)", text, rx.M)) - {"timestamp", "timestamptz", "string", "varchar", "datetime",
                                                                                                "date", "double", "bigint", "integer", "entry", "an"}
        assert all(n.startswith("pa_") for n in names), (f, names)


def test_the_words_of_the_warehouse_are_kept_by_a_load_and_read_by_the_next_whose_steps_know_nothing_of_each_other(tmp_path):
    from pipeline_agent.dbt import onlynew as ON
    from pipeline_agent.dbt.pipeline import DbtPipeline
    from pipeline_agent.runtime.storage import open_storage
    st = open_storage(tmp_path / "w.db")
    assert ON.words_of(st, "visits", "f1") is None
    st.execute([["INSERT OR REPLACE INTO _pa_table_words VALUES (?,?,?)", ["visits", "f1", "select 2"]]], ddl=ON.DDL)
    assert ON.words_of(st, "visits", "f1") == "select 2" and ON.words_of(st, "visits", "f2") is None       # of this very model only
    step = object.__new__(DbtPipeline)                                       # the step that builds: another program than the one that planned
    made = []
    step._read_here = lambda *_: made.append(1) or ("select 1", "select 2 as made")
    known = {"rule_sql": "select 1", "words_sql": "select 2"}
    step._own_words(None, None, "r", known, print)
    assert known["words_sql"] == "select 2" and not made
    for work in ({"rule_sql": None}, {"rule_sql": "select 0", "words_sql": None}):      # a first load; a table from before the words were kept
        step._own_words(None, None, "r", work, print)
        assert work["words_sql"] == "select 2 as made" and work["rule_sql"] in ("select 1", "select 0")
    assert len(made) == 2
