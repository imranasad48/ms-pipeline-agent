"""Where a load that adds only new rows does its work (dbt/onlynew.py), in each build engine.

An area is a set of names a build may read and write, all of them beside nothing live:

    raw       the raw rows of the deliveries this run cleans
    cleaned   what the cleaned models make of them (dbt builds these)
    base      a cleaned table as it is kept, where the engine does not hold it already
    part      every cleaned table WHOLE, as it will be after this load (a view: kept rows and new rows)
    will      the ready table whole, as it will be (a source and the table made from it may have one name)
    moved     the cleaned rows the ready table was not made from yet
    seen      what the ready model reads: all of a cleaned table, only its new rows, or the rows of the
              keys the new rows touch (a view)
    ready     what the ready model gives (dbt builds it)

The two areas differ in how a name is written and how a statement is run, and in nothing else.
"""
from __future__ import annotations

import json
import re
import shutil
from pathlib import Path

from ..columns import stored
from ..contracts import kinds as K
from ..runtime import sources as S
from ..runtime.storage import types as T
from . import engine as E
from . import project as P
from .onlynew import WHOLE

KEEP = "kept"                                  # the name the local engine's own copy is attached under


class Area:
    text = number = ""

    def __init__(self, eng, raw: dict, work: dict, keep: Path | None, settings: dict):
        self.eng, self.raw, self.work, self.keep, self.settings = eng, raw, work, keep, settings
        self.sources = {str(s["id"]): s for s in raw["sources"]}
        self.table = work["table"]
        self.ltc = raw["destination"].get("load_time_column")
        self.billed = {"queries": 0, "bytes_processed": 0, "bytes_billed": 0}
        self.rows_read = 0                     # rows that came out of a kept layer for this load

    # -- names and statements
    def ident(self, name: str) -> str:
        raise NotImplementedError

    def name(self, kind: str, table: str) -> str:
        raise NotImplementedError

    def live(self, layer: str, table: str) -> str:
        """The kept table itself, when this engine can read it where it is."""
        raise NotImplementedError

    def run(self, *statements) -> None:
        raise NotImplementedError

    def ask(self, sql: str, limit: int = 1000) -> list:
        raise NotImplementedError

    def columns(self, kind: str, table: str) -> list | None:
        """[[name, contract type]]"""
        raise NotImplementedError

    def types(self, kind: str, table: str) -> list | None:
        """[[name, the engine's own type]]"""
        raise NotImplementedError

    def file(self, kind: str, table: str, path: Path) -> int:
        """The rows of a table as a file of JSON lists; how many."""
        raise NotImplementedError

    def row_text(self, alias: str, columns: list) -> str:
        """The content of a row as one text, the same for the same content (empty values included)."""
        raise NotImplementedError

    def table_of(self, kind: str, table: str, sql: str) -> str:
        return f"create or replace table {self.name(kind, table)} as {sql}"

    def view_of(self, kind: str, table: str, sql: str) -> str:
        return f"create or replace view {self.name(kind, table)} as {sql}"

    def listed(self, columns: list, alias: str = "") -> str:
        a = f"{alias}." if alias else ""
        return ", ".join(a + self.ident(c) for c, *_ in columns)

    # -- the steps every engine takes in the same way
    def cleaned_ready(self) -> str:
        """After the cleaned models were built: every cleaned table whole, and its moved rows. Returns why the
        new rows cannot stand beside the kept ones ("" = they can)."""
        views = []
        for sid, w in self.work["sources"].items():
            base = self.base_of(sid)
            new = self.name("cleaned", sid) if w["build"] or (w["fresh"] and w["base"] == "kept") else None
            if w["build"] == WHOLE or base is None:
                views.append(self.view_of("part", sid, f"select * from {self.name('cleaned', sid)}"))
            elif new is None:
                views.append(self.view_of("part", sid, f"select * from {base}"))
            else:
                have, come = self.base_types(sid), self.types("cleaned", sid)
                if [list(x) for x in have] != [list(x) for x in come]:
                    return f"a delivery of {sid} brings other columns than the ones before it"
                cols = self.listed(have)
                views.append(self.view_of("part", sid, f"select {cols} from {base} union all select {cols} from {new}"))
            if w["moved"]:
                if new and w["build"] != WHOLE and w["moved"] == w["fresh"]:
                    views.append(self.view_of("moved", sid, f"select * from {new}"))
                else:
                    views.append(self.moved_view(sid, w["moved"]))
        self.run(*[v for v in views if v])
        return ""

    def moved_view(self, sid: str, periods: list) -> str:
        return self.view_of("moved", sid, f"select * from {self.name('part', sid)} where _period in "
                            f"({', '.join(self.quote(p) for p in periods)})")

    def quote(self, text: str) -> str:
        raise NotImplementedError

    def key_text(self, exprs: list, alias: str = "") -> str:
        raise NotImplementedError

    def look(self, how: str, keys: list | None = None) -> None:
        """What the ready model reads. ``keys``: [{"column", "from": {source: SQL over its columns}}]."""
        views = []
        moving = [s for s in self.work["moving"]]
        if how == "keys":
            each = [f"select distinct {self.key_text([k['from'][s] for k in keys])} as j from {self.name('moved', s)}"
                    for s in moving if all(s in k["from"] for k in keys)]
            self.run(self.table_of("part", "pa_touched", " union distinct ".join(each) if self.eng.dialect == "bigquery"
                                   else " union ".join(each)))
        for sid in self.sources:
            whole = f"select * from {self.name('part', sid)}"
            if how == "append" and sid in moving:
                whole = f"select * from {self.name('moved', sid)}"
            elif how == "keys" and all(sid in k["from"] for k in keys):
                whole += (f" where {self.key_text([k['from'][sid] for k in keys])} in "
                          f"(select j from {self.name('part', 'pa_touched')})")
            views.append(self.view_of("seen", sid, whole))
        self.run(*views)

    def as_it_will_be(self, how: str, keys: list | None, old: str | None) -> None:
        """The ready table whole: what stays of the live one, and what the model gave."""
        cols = self.columns("ready", self.table)
        new = f"select {self.listed(cols)} from {self.name('ready', self.table)}"
        if how == "append":
            new = f"select {self.listed(cols)} from {old} union all {new}"
        elif how == "keys":
            touched = self.key_text([self.ident(k["column"]) for k in keys])
            new = (f"select {self.listed(cols)} from {old} where {touched} not in "
                   f"(select j from {self.name('part', 'pa_touched')}) union all {new}")
        self.run(self.view_of("will", self.table, new))

    def different(self, how: str, keys: list | None, old: str | None, columns: list) -> tuple:
        """The rows that come and the rows that go, as the tables pa_added and pa_gone of the build; how many of each."""
        from . import rule as RL
        from .onlynew import differs_sql
        new = self.name("ready", self.table)
        count = lambda t: int(self.ask(f"select count(*) as n from {self.name('part', t)}")[0][0])   # noqa: E731
        if old is None:
            return int(self.ask(f"select count(*) as n from {self.name('will', self.table)}")[0][0]), 0
        if how == RL.APPEND:
            self.run(self.table_of("part", "pa_added", f"select * from {new}"))
            return count("pa_added"), 0
        come, go = differs_sql(self.old_part(how, keys, old), {"name": new, "columns": columns}, self)
        self.run(self.table_of("part", "pa_added", come))
        self.run(self.table_of("part", "pa_gone", go))
        return count("pa_added"), count("pa_gone")

    def rows_will(self, how: str, old: str | None, added: int, gone: int) -> int:
        """How many rows the table will have."""
        return int(self.ask(f"select count(*) as n from {self.name('will', self.table)}")[0][0])

    def old_part(self, how: str, keys: list | None, old: str) -> str:
        """The rows of the live table this load may change."""
        if how != "keys":
            return old
        touched = self.key_text([self.ident(k["column"]) for k in keys])
        return f"(select * from {old} where {touched} in (select j from {self.name('part', 'pa_touched')}))"

    def places(self, tests: bool) -> dict:
        """Where dbt finds each cleaned table (and, for the tests, the ready table)."""
        kind = "part" if tests else "seen"
        out = {P.cleaned_name(s): self.place(kind) for s in self.sources}
        if tests:
            out[self.table] = self.place("will", ready=True)
        return out

    def place(self, kind: str, ready: bool = False) -> dict:
        raise NotImplementedError


class DuckArea(Area):
    text, number = "varchar", "double"

    @property
    def steps_before(self) -> list:
        return [{"sql": f"attach '{self._path(self.keep)}' as {KEEP} (read_only)"}] if self.keep and self.keep.exists() else []

    @staticmethod
    def _path(p) -> str:
        return str(p).replace("'", "''")

    def do(self, steps: list) -> dict:
        return self.eng._helper({"op": "do", "steps": [*self.steps_before, *steps], "settings": self.settings})

    def parse(self, queries: dict) -> dict:
        return self.eng._helper({"op": "do", "steps": [{"parse": queries}]})["parse"]

    def ident(self, name):
        return '"' + str(name).replace('"', '""') + '"'

    def quote(self, text):
        return "'" + str(text).replace("'", "''") + "'"

    def name(self, kind, table):
        return f"{self.ident(kind)}.{self.ident(table)}"

    def live(self, layer, table):
        return f"{KEEP}.{self.ident(layer)}.{self.ident(table)}"

    def run(self, *statements):
        if statements:
            self.do([{"sql": f"create schema if not exists {k}"} for k in ("part", "will", "moved", "seen", "base", "ready", "cleaned")]
                    + [{"sql": s} for s in statements])

    def ask(self, sql, limit=1000):
        return self.do([{"ask": "a", "sql": sql, "limit": limit}])["a"]["rows"]

    def types(self, kind, table):
        got = self.do([{"ask": "a", "sql": f"select * from {self.name(kind, table)} limit 0"}])["a"]
        return [[c, t] for c, t in zip(got["columns"], got["types"])]

    def columns(self, kind, table):
        return [[c, E.kind_of_duck(t)] for c, t in self.types(kind, table)]

    def file(self, kind, table, path):
        return self.do([{"rows": str(path), "sql": f"select * from {self.name(kind, table)}"}])[str(path)]["rows"]

    def file_of(self, sql, path):
        return self.do([{"rows": str(path), "sql": sql}])[str(path)]["rows"]

    def row_text(self, alias, columns):
        inner = ", ".join(f"{self.ident(f'c{i}')} := {alias}.{self.ident(c)}" for i, (c, *_) in enumerate(columns))
        return f"cast(to_json(struct_pack({inner})) as varchar)"

    def key_text(self, exprs, alias=""):
        return "cast(to_json(struct_pack(" + ", ".join(f"k{i} := {x}" for i, x in enumerate(exprs)) + ")) as varchar)"

    def place(self, kind, ready=False):
        return {"schema": kind, "prefix": ""}

    def base_of(self, sid):
        b = self.work["sources"][sid]["base"]
        return self.live(K.CLEANED, sid) if b == "kept" else self.name("base", sid) if b == "layer" else None

    def base_types(self, sid):
        got = self.do([{"ask": "a", "sql": f"select * from {self.base_of(sid)} limit 0"}])["a"]
        return [[c, t] for c, t in zip(got["columns"], got["types"])]

    def old(self) -> str | None:
        return self.live(K.READY, self.table) if self.work["kept"] else None

    def old_types(self):
        got = self.do([{"ask": "a", "sql": f"select * from {self.old()} limit 0"}])["a"]
        return [[c, t] for c, t in zip(got["columns"], got["types"])]

    def start(self) -> None:
        """The rows this load needs from the kept layers, and no other: the raw rows of the deliveries it
        cleans; the cleaned rows of deliveries another table's load cleaned since; a kept cleaned table
        as a whole only where this engine has no copy of it."""
        eng = self.eng
        eng.scratch.mkdir(parents=True, exist_ok=True)
        for f in (eng.file, Path(str(eng.file) + ".wal")):
            f.unlink(missing_ok=True)
        steps, files = [{"sql": "create schema if not exists base"}, {"sql": "create schema if not exists cleaned"}], []
        for sid, w in self.work["sources"].items():
            if w["build"]:
                path = eng.scratch / f"raw_{sid}.jsonl"
                got = eng.stores[K.RAW].period_file(sid, w["fresh"] if w["build"] != WHOLE else None, path)
                if got is None:                                  # nothing was ever delivered: an empty raw table
                    path.write_text("")
                    got = {"rows": 0, "columns": list(stored(self.sources[sid]).values())
                           + list(S.RAW_META)}
                self._said(sid, w, got["rows"], w["fresh"] if w["build"] != WHOLE else None)
                steps.append({"into": ["raw", sid], "rows": str(path),
                              "columns": [[c, "BIGINT" if c == S.ROW else "VARCHAR"] for c in got["columns"]]})
                files.append(path)
            wanted = None if w["base"] == "layer" else w["fresh"] if not w["build"] and w["fresh"] else []
            if wanted == [] or w["build"] == WHOLE:
                continue
            path = eng.scratch / f"cleaned_{sid}.jsonl"
            got = eng.stores[K.CLEANED].period_file(sid, wanted, path)
            if got is None:
                raise E.DbtFailed(f"the cleaned table {sid} is not in {eng.stores[K.CLEANED].name}")
            self.rows_read += got["rows"]
            info = {c: DUCK(eng.stores[K.CLEANED].kind_of_type(t)) for c, t in eng.stores[K.CLEANED].info(sid)["columns"]}
            steps.append({"into": ["base", f"in_{sid}"], "rows": str(path), "columns": [[c, info[c]] for c in got["columns"]]})
            typed = self.declared_types(sid)
            cast = ", ".join(f"cast({self.ident(c)} as {typed.get(c, info[c])}) as {self.ident(c)}" for c in got["columns"])
            to = self.name("base", sid) if wanted is None else self.name("cleaned", sid)
            steps += [{"sql": f"create or replace table {to} as select {cast} from {self.name('base', f'in_{sid}')}"},
                      {"sql": f"drop table {self.name('base', f'in_{sid}')}"}]
            files.append(path)
        self.do(steps)
        for f in files:
            f.unlink(missing_ok=True)

    def _said(self, sid, w, n, periods):
        said = sum(w["parts"][p][0] for p in (w["parts"] if periods is None else periods))
        if n != said:
            raise Misfit(f"the raw table of {sid} holds {n} row(s) of these deliveries, and {said} were landed")
        self.rows_read += n

    def declared_types(self, sid) -> dict:
        names = stored(self.sources[sid])
        return {names[c]: DUCK("string" if t in ("date", "datetime") else str(t))
                for c, t in (self.sources[sid].get("expected_schema") or {}).items()}

    def profile(self, project: Path) -> None:
        """dbt opens the engine's own copy beside the build (read-only), under the same limits."""
        E.profile(project, self.settings, [{"path": str(self.keep), "alias": KEEP, "read_only": True}]
                  if self.keep and self.keep.exists() else None)

    def remember(self, run_id: str, how: str, identity: str, stamp: str, added: Path | None, gone: bool) -> None:
        """After the load: the engine's own copy holds what the layers hold, in one step. ``added``/``gone``
        are tables part.pa_added / part.pa_gone of the build; ``how`` "whole" copies the table."""
        self.keep.parent.mkdir(parents=True, exist_ok=True)
        t, meta = self.live(K.READY, self.table), {"run": run_id, "identity": identity, "table": self.table, "cleaned": {}}
        steps = [{"sql": f"attach '{self._path(self.keep)}' as {KEEP}"}, {"sql": "begin"},
                  {"sql": f"create schema if not exists {KEEP}.cleaned"}, {"sql": f"create schema if not exists {KEEP}.ready"}]
        for sid, w in self.work["sources"].items():
            to = self.live(K.CLEANED, sid)
            if w["base"] != "kept":
                steps.append({"sql": f"create or replace table {to} as select * from {self.name('part', sid)}"})
            elif w["fresh"]:
                steps.append({"sql": f"insert into {to} by name select * from {self.name('cleaned', sid)}"})
            meta["cleaned"][sid] = {"shape": w["shape"], "parts": w["parts"]}
        when = f", {self.quote(stamp)} as {self.ident(self.ltc)}" if self.ltc else ""
        if how == "whole":
            steps.append({"sql": f"create or replace table {t} as select *{when} from {self.name('will', self.table)}"})
        else:
            if gone:
                cols = [[c] for c, _ in self.old_types()]
                steps.append({"sql": f"delete from {t} as o where {self.row_text('o', cols)} in "
                                     f"(select {self.row_text('g', cols)} from {self.name('part', 'pa_gone')} g)"})
            steps.append({"sql": f"insert into {t} by name select *{when} from {self.name('part', 'pa_added')}"})
        steps += [{"sql": f"create or replace table {KEEP}.main.pa_meta as select {self.quote(json.dumps(meta))} as doc"},
                  {"sql": "commit"}, {"sql": f"detach {KEEP}"}]
        self.eng._helper({"op": "do", "steps": steps, "settings": self.settings})


def DUCK(kind: str) -> str:                                    # noqa: N802
    return E.DUCK_TYPES.get(kind, "VARCHAR")


class Misfit(RuntimeError):
    """What a kept layer holds is not what its record says: the load goes the long way."""


def kept_says(eng, keep: Path | None) -> dict | None:
    """What the local engine's own copy says it is a copy of; None when there is none, or it cannot be read."""
    if keep is None or not keep.exists():
        return None
    try:
        got = eng._helper({"op": "do", "steps": [
            {"sql": f"attach '{DuckArea._path(keep)}' as {KEEP} (read_only)"},
            {"ask": "m", "sql": f"select doc from {KEEP}.main.pa_meta"}]})
        return json.loads(got["m"]["rows"][0][0])
    except (E.DbtFailed, LookupError, ValueError):
        return None


class WarehouseArea(Area):
    """The same, inside a warehouse that runs the SQL itself: every name is a table or view under the prefix
    of the pipeline's build area. The new rows reach it in a load job (nothing is billed for one)."""
    text, number = "string", "float64"

    def __init__(self, *a, **k):
        super().__init__(*a, **k)
        self.api = self.eng.stores[K.READY].api
        self.project = self.eng.stores[K.READY].project

    def _at(self, ready: bool):
        return self.eng.builds[K.READY if ready else K.CLEANED]

    def ident(self, name):
        return "`" + str(name).replace("`", "") + "`"

    def quote(self, text):
        return "'" + str(text).replace("\\", "\\\\").replace("'", "\\'") + "'"

    def _table(self, kind, table) -> tuple:
        ready = kind in ("ready", "will") or table.startswith("pa_")
        st = self._at(ready)
        plain = kind in ("cleaned", "ready")                   # what dbt builds has no word before it
        return st, ("" if plain else f"{kind}__") + table

    def name(self, kind, table):
        st, t = self._table(kind, table)
        return f"`{st.project}.{st.dataset}.{st.prefix}{t}`"

    def live(self, layer, table):
        st = self.eng.stores[layer]
        return f"`{st.project}.{st.dataset}.{st.prefix}{table}`"

    def _count(self, got):
        self.billed["queries"] += 1
        for k in ("bytes_processed", "bytes_billed"):
            self.billed[k] += int(got.get(k) or 0)

    def _do(self, sql):
        """One statement. A view is made through the API, where no job is run for it, and one that is there already as
        it should be is left (brief AC2, stage 6: of the 99 jobs of a delivery 44 made views)."""
        m = re.match(r"create or replace view `([^`.]+)\.([^`.]+)\.([^`]+)` as ", sql)
        if m is None or not hasattr(self.api, "view"):
            self._count(self.api.run(sql))
            return
        made = self.__dict__.setdefault("made", {})
        if made.get(m.group(2, 3)) != sql:
            made.pop(m.group(2, 3), None)
            self.api.view(m.group(2), m.group(3), sql[m.end():])
            made[m.group(2, 3)] = sql

    def run(self, *statements):
        from concurrent.futures import ThreadPoolExecutor
        if len(statements) == 1:
            self._do(statements[0])
        elif statements:                                       # views of different kinds build on each other: in turn
            order: dict = {}
            for s in statements:
                order.setdefault(next((i for i, k in enumerate(("part__", "moved__", "seen__", "will__")) if f"{k}" in s.split(" as ", 1)[0]), 9),
                                 []).append(s)
            with ThreadPoolExecutor(4) as pool:
                for _, group in sorted(order.items()):
                    list(pool.map(self._do, group))

    def ask(self, sql, limit=1000):
        got = self.api.select(sql, [], row_limit=limit, timeout_s=600)
        self._count(got)
        return got["rows"]

    def ask_all(self, queries: dict) -> dict:
        """{name: the rows of its query}, asked as ONE query: the warehouse bills each query for every table it reads.
        Every column of a query has a name of its own."""
        got = self.ask(" union all ".join(f"select {self.quote(k)} as pa_k, to_json_string(array(select as struct * from ({q}))) as pa_rows"
                                          for k, q in queries.items()), limit=len(queries))
        return {k: [list(r.values()) for r in json.loads(rows)] for k, rows in got}

    def different(self, how, keys, old, columns):
        """Both in one statement, into one table that says of each row which way it goes and how many come: how many
        there are is then read from the description of the table and its first row, without a query."""
        from . import rule as RL
        from .onlynew import differs_sql
        st, t = self._table("ready", self.table)
        if old is None or how == RL.APPEND:                    # what was built comes, as it is
            return int(st.info(t)["rows"]), 0
        come, go = differs_sql(self.old_part(how, keys, old), {"name": self.name("ready", self.table), "columns": columns}, self)
        cols, ltc = self.listed(columns), [[c, ty] for c, ty in self.old_types() if c == self.ltc]
        last = "".join(f", cast(null as {ty}) as {self.ident(c)}" for c, ty in ltc)
        self.run(self.table_of("part", "pa_both", f"with pa_b as (select 1 as pa_way, {cols}{last} from ({come}) union all select 0, "
                               f"{self.listed([*columns, *ltc])} from ({go})), pa_c as (select countif(pa_way = 1) as pa_come from pa_b) "
                               "select b.*, c.pa_come from pa_b b cross join pa_c c"))
        both, name = self._table("part", "pa_both")
        rows = int(both.info(name)["rows"])
        come = int(both.api.head(both.prefix + name, 1)[0][-1]) if rows else 0
        there = self.name("part", "pa_both")
        self.run(self.view_of("part", "pa_added", f"select {cols} from {there} where pa_way = 1"),
                 self.view_of("part", "pa_gone", f"select {self.listed([*columns, *ltc])} from {there} where pa_way = 0"))
        return come, rows - come

    def rows_will(self, how, old, added, gone):
        st, t = self._table("ready", self.table)
        if old is None or how == WHOLE or how not in ("append", "keys"):
            return int(st.info(t)["rows"])
        return int(self.eng.stores[K.READY].info(self.table)["rows"]) - gone + added

    def types(self, kind, table):
        st, t = self._table(kind, table)
        info = st.info(t)
        return None if info is None else [list(c) for c in info["columns"]]

    def columns(self, kind, table):
        return [[c, self._at(True).kind_of_type(t)] for c, t in self.types(kind, table)]

    def file(self, kind, table, path):
        if kind == "part" and table in ("pa_added", "pa_gone"):
            return self._one_way(table == "pa_added", path)
        st, t = self._table(kind, table)
        info = st.info(t)
        ks = [st.kind_of_type(x) for _, x in info["columns"]]
        if info.get("view"):                                   # the rows of a view cannot be listed: written out first
            self.run(self.table_of("part", "pa_out", f"select * from {self.name(kind, table)}"))
            st, t = self._table("part", "pa_out")
        n = 0
        with open(path, "w") as fh:
            for rec in self.api_of(st).rows(st.prefix + t):
                fh.write(json.dumps([T.from_warehouse(v, k) for v, k in zip(rec, ks)], ensure_ascii=False) + "\n")
                n += 1
        return n

    def _one_way(self, come: bool, path) -> int:
        """The rows that come, or those that go, listed from the table that holds both."""
        st, t = self._table("part", "pa_both")
        info = st.info(t)
        if info is None:                                       # a load that only adds: the table that was built
            return self.file("ready", self.table, path)
        names = [c for c, _ in info["columns"]]
        keep = [i for i, c in enumerate(names) if c not in ("pa_way", "pa_come") and not (come and c == self.ltc)]
        ks, way, n = [st.kind_of_type(x) for _, x in info["columns"]], names.index("pa_way"), 0
        with open(path, "w") as fh:
            for rec in self.api_of(st).rows(st.prefix + t):
                if bool(rec[way]) is come:
                    fh.write(json.dumps([T.from_warehouse(rec[i], ks[i]) for i in keep], ensure_ascii=False) + "\n")
                    n += 1
        return n

    @staticmethod
    def api_of(st):
        return st.api

    def file_of(self, sql, path):
        self.run(self.table_of("part", "pa_out", sql))
        return self.file("part", "pa_out", path)

    def row_text(self, alias, columns):
        return "to_json_string(struct(" + ", ".join(f"{alias}.{self.ident(c)} as c{i}" for i, (c, *_) in enumerate(columns)) + "))"

    def key_text(self, exprs, alias=""):
        return "to_json_string(struct(" + ", ".join(f"{x} as k{i}" for i, x in enumerate(exprs)) + "))"

    def place(self, kind, ready=False):
        st = self._at(ready)
        return {"schema": st.dataset, "prefix": f"{st.prefix}{kind}__"}

    def base_of(self, sid):
        return self.live(K.CLEANED, sid) if self.work["sources"][sid]["base"] else None

    def base_types(self, sid):
        return [list(c) for c in self.eng.stores[K.CLEANED].info(sid)["columns"]]

    def old(self):
        return self.live(K.READY, self.table) if self.work["live"] else None

    def old_types(self):
        return [list(c) for c in self.eng.stores[K.READY].info(self.table)["columns"]]

    def moved_view(self, sid, periods):
        """Rows another table's load cleaned: sent from the read copy, not found by reading the whole table."""
        if self.work["sources"][sid]["build"]:                 # some of them are not in the kept table yet
            return super().moved_view(sid, periods)
        st, t = self._table("moved", sid)
        self._send(self.eng.stores[K.CLEANED], sid, periods, st, t)
        return None

    def _send(self, src, table, periods, to, name) -> int:
        path = self.eng.scratch / f"send_{name}.jsonl"
        got = src.period_file(table, periods, path)
        if got is None:
            raise E.DbtFailed(f"the table {table} is not in {src.name}")
        cols = [list(c) for c in src.info(table)["columns"]]
        ks = {c: src.kind_of_type(t) for c, t in cols}
        if not got["rows"]:
            # a table without a row is made by a statement: one made anew through the API, under a name that was
            # just removed, is not there yet for the next query
            self.run(f"create or replace table `{to.project}.{to.dataset}.{to.prefix}{name}` "
                     f"({', '.join(f'{self.ident(c)} {t}' for c, t in cols)})")
            path.unlink(missing_ok=True)
            return 0

        def rows():
            with open(path) as fh:
                for line in fh:
                    r = json.loads(line)
                    yield tuple(T.to_bigquery(r.get(c), ks[c]) for c, _ in cols)
        to.api.load(to.prefix + name, cols, rows(), replace=True)
        path.unlink(missing_ok=True)
        self.rows_read += got["rows"]
        return got["rows"]

    def start(self):
        eng = self.eng
        eng.scratch.mkdir(parents=True, exist_ok=True)
        rawst = eng.stores[K.RAW]
        rawst.ensure()
        for st in eng.builds.values():
            st.ensure()
            st.clear()
        for sid, w in self.work["sources"].items():
            if not w["build"]:
                w["base"], w["fresh"] = "layer", []            # the warehouse holds the cleaned table itself
                continue
            st, t = self._table("raw", sid)
            if rawst.info(sid) is None:
                raise E.DbtFailed(f"the raw table {sid} is not in {rawst.name}: nothing was landed")
            if w["build"] == WHOLE:
                self.run(self.view_of("raw", sid, f"select * from {self.live(K.RAW, sid)}"))
                self.rows_read += w["held"]
                continue
            n = self._send(rawst, sid, w["fresh"], st, t)
            said = sum(w["parts"][p][0] for p in w["fresh"])
            if n != said:
                raise Misfit(f"the raw table of {sid} gives {n} row(s) of these deliveries, and {said} were landed")

    def profile(self, project):
        pass

    def raw_place(self) -> dict:
        st = self._at(False)
        return {"pa_raw_schema": st.dataset, "pa_raw_prefix": f"{st.prefix}raw__"}
