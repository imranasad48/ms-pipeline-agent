"""The phases of a dbt pipeline's load when only new rows are read (dbt/onlynew.py says which, dbt/areas.py
where). ``DbtPipeline`` takes these steps in place of its own when a load may go this way; whatever they
meet that does not fit sends the same load the long way, and says so."""
from __future__ import annotations

import json
import shutil
from pathlib import Path

from ..contracts import kinds as K
from ..runtime import incremental as INC
from ..runtime import metadata as M
from ..runtime.storage import CHECK
from ..runtime.storage import changes as CH
from .. import timeline as TL
from . import areas as A
from . import aside as AS
from . import checking as CHK
from . import cleaned as CL
from . import engine as E
from . import flow as FL
from . import onlynew as ON
from . import project as P
from . import rule as RL
from . import unfit as UF
from . import values as V
from . import words as WD

WORK = "work.json"
REBUILD_WORDS = "worked out again as a whole"


class Additions:
    """Mixed into DbtPipeline (it uses its scratch folder, engine and records)."""

    # ------------------------------------------------------------ where things are
    def _loading(self, loc) -> dict:
        from ..detection import config as DC
        from .. import workspace as W
        try:
            ws = W.load(loc.workspace) if loc.workspace else False
        except Exception:                                      # noqa: BLE001  (a bare run: the package's own)
            ws = False
        return DC.load_config(workspace=ws)["loading"]

    def _keep_file(self, loc) -> Path | None:
        """The local engine's own copy of this pipeline's tables, for the storage this run loads."""
        import hashlib
        if not loc.cache:
            return None
        where = hashlib.sha1(str(M.storage(loc.warehouse).record_file.name).encode()).hexdigest()[:8]
        return Path(loc.cache).parent / "_built" / where / f"{self.id}.duckdb"

    def _engine_settings(self, loc, folder: Path) -> dict:
        return {"memory_limit": f"{int(self._loading(loc)['engine_memory_mb'])}MB", "temp_directory": str(folder / "spill"),
                "preserve_insertion_order": "false"}

    def _area(self, loc, raw, run_id, work, eng=None):
        eng = eng or self._engine(loc, run_id, ())
        if isinstance(eng, E.WarehouseEngine):
            return A.WarehouseArea(eng, raw, work, None, {})
        eng.scratch.mkdir(parents=True, exist_ok=True)
        return A.DuckArea(eng, raw, work, self._keep_file(loc), self._engine_settings(loc, eng.scratch))

    def _work(self, loc, run_id) -> dict | None:
        try:
            return json.loads((self._scratch(loc, run_id) / WORK).read_text())
        except (OSError, ValueError):
            return None

    def _keep_work(self, loc, run_id, work) -> None:
        (self._scratch(loc, run_id) / WORK).write_text(json.dumps(work))

    # ------------------------------------------------------------ extract: what this load builds on
    def _decide(self, loc, raw, run_id, stores, project, build, state, plan, log, others: dict | None = None) -> None:
        (self._scratch(loc, run_id) / WORK).unlink(missing_ok=True)
        no = ON.allowed(loc, raw, run_id)
        if no:
            log(f"[extract] every row is read again: {no}")
            return
        eng = self._engine(loc, run_id, ())
        kept = None if isinstance(eng, E.WarehouseEngine) else A.kept_says(eng, self._keep_file(loc))
        work = ON.decide(stores, raw, project, build, state, plan, self._fp, kept, others)
        # read here, where what the project depends on is known: each step of a load is a program of its own
        work["words_sql"] = ON.words_of(M.storage(loc.warehouse), self.id, self._fp) if work["rule_sql"] and kept is None else None
        self._keep_work(loc, run_id, work)
        for sid, w in sorted(work["sources"].items()):
            n = sum(w["parts"][p][0] for p in w["moved"])
            log(f"[extract] {sid}: {n} new row(s) for this table; {w['held']} row(s) in all")
        if work["why"]:
            log(f"[extract] the table is {REBUILD_WORDS}: {work['why']}")

    # ------------------------------------------------------------ transform
    def _dbt(self, loc, run_id, project, eng, *what) -> list:
        out = E.run_dbt(project, ["run", *what], eng.env(), eng.variables(), self._log)
        self._note_cost(loc, run_id, eng, out["results"], "run")
        if out["results"] is None:
            raise self.BuildFailed("dbt did not run: " + _last(out["output"]))
        failed = [r for r in out["results"] if r.get("status") != "success"]
        for r in out["results"]:
            name = str(r.get("unique_id", "")).split(".")[-1]
            a = r.get("adapter_response") or {}
            self._log(f"[transform] {'built' if r.get('status') == 'success' else 'FAILED'} {name}"
                      + (f" ({a['rows_affected']} row(s))" if a.get("rows_affected") is not None else "")
                      + (f", {a['bytes_billed']:,} bytes billed" if a.get("bytes_billed") else ""))
        if failed:
            r = next((x for x in failed if x.get("status") == "error"), failed[0])
            raise self.BuildFailed(f"dbt could not build {str(r.get('unique_id', '')).split('.')[-1]}: "
                                   f"{str(r.get('message') or '').strip()[:1500]}")
        return out["results"]

    def _build_new(self, loc, raw, run_id, work, log, once_more: bool = True) -> dict:
        """The transform phase. Returns {"rows_built"}; ``areas.Misfit`` when a kept layer does not hold what
        its record says (the caller then builds everything). A load starts itself over at most once
        (``once_more``): whatever still does not fit after that goes the long way."""
        self._log = log
        project, made = self._project(loc, raw, run_id)
        eng = self._engine(loc, run_id, ())
        area = self._area(loc, raw, run_id, work, eng)
        table = work["table"]
        with TL.span("new rows: brought in", engine=eng.name):
            area.start()
            area.profile(project)
            self._leave_out(loc, run_id, eng)
        eng.extra = area.raw_place() if isinstance(eng, E.WarehouseEngine) else {}
        build = sorted(s for s, w in work["sources"].items() if w["build"])
        if build:
            log(f"[transform] dbt cleans {', '.join(build)} in {eng.name}: {area.rows_read} row(s) read")
            self._dbt(loc, run_id, project, eng, "--select", *[P.cleaned_name(s) for s in build])
        other = area.cleaned_ready()
        if other:
            if not once_more:
                raise A.Misfit(f"{other}, also after every table was read as a whole")
            # a cleaned table this load makes is made from every delivery; one another table's load made already is
            # read as it is kept now, not added to the engine's own copy, which has the columns of before
            log(f"[transform] {other}: every cleaned table is taken as a whole, once")
            for w in work["sources"].values():
                w.update(build=ON.WHOLE, base="", fresh=[]) if w["build"] else w.update(base="layer", fresh=[])
            work["why"] = work["why"] or other
            return self._build_new(loc, raw, run_id, work, log, once_more=False)
        how, keys, why = self._how(area, raw, work, run_id, loc)
        old = area.old()
        if how != RL.REBUILD and old is None:
            how, keys, why = RL.REBUILD, None, "the engine has no copy of the table to add to"
        eng.extra["pa_places"] = area.places(tests=False)
        area.look(how, keys)
        self._dbt(loc, run_id, project, eng, "--exclude", "path:models/cleaned")
        columns = area.columns("ready", table)
        if old is not None and [list(c) for c in area.types("ready", table)] != self._without_time(area.old_types(), area.ltc):
            old = None
            if how != RL.REBUILD:
                how, keys, why = RL.REBUILD, None, "its columns are not the ones it was made with"
                area.look(how)
                self._dbt(loc, run_id, project, eng, "--exclude", "path:models/cleaned")
                columns = area.columns("ready", table)
        area.as_it_will_be(how, keys, old)
        sql = CHK.compiled(project, [table])[table]
        same, off, asked = None, [], None
        if not work["rule_sql"] and area.eng.dialect == "duckdb":
            work["rule_sql"] = sql
        if area.eng.dialect != "duckdb":                       # a warehouse is asked once, for all that is read now
            self._own_words(loc, raw, run_id, work, log)
            asked = self._asked_once(loc, raw, run_id, area, work, columns, sql if how != RL.REBUILD else None)
        if how != RL.REBUILD:
            off = self._reconcile(loc, area, sql, columns) if asked is None else asked["reconcile"]
            same = not off
            if off:
                log(f"[transform] the table with the new rows added is not what the whole query gives, in {len(off)} "
                    f"period(s) (e.g. {off[0][0] or 'the whole table'}: {off[0][2]} row(s), should be {off[0][1]}); "
                    f"it is {REBUILD_WORDS}")
                how, keys, why = RL.REBUILD, None, "with the new rows added it did not equal the whole query"
                self._dbt(loc, run_id, project, eng, "--exclude", "path:models/cleaned")
                area.as_it_will_be(how, keys, old)
                if asked is not None:
                    asked = self._asked_once(loc, raw, run_id, area, work, columns, None)
        added, gone = area.different(how, keys, old, columns)
        n = area.rows_will(how, old, added, gone)
        self._note_extra(loc, run_id, eng, area)
        self._keep_lineage(loc, run_id, project)
        self._count_new(loc, raw, run_id, area, work, log, asked)
        usual = self._usual(area, raw, work, run_id, loc)
        work["done"] = {"how": how, "why": why, "keys": [k["column"] for k in keys or []], "whole": old is None,
                        "columns": columns, "added": added, "gone": gone, "rows": n, "rows_read": area.rows_read,
                        "same": same, "off": off[:20], "words": usual, "seconds": None}
        self._keep_work(loc, run_id, work)
        stamp = M.utc_now()
        (self._scratch(loc, run_id) / "built.json").write_text(json.dumps(
            {"load_time": stamp, "rows": n, "tables": {**made["tables"][self.id], K.CLEANED: build}}))
        M.update_run(loc.warehouse, self.id, run_id, rows_built=n, load_time=stamp)
        log(f"[transform] {n} row(s) in {table}: {added} come, {gone} go"
            + (f" ({how}{': ' + why if why else ''})"))
        return {"rows_built": n}

    # ------------------------------------------------------------ the books on rows (dbt/flow.py)
    def _keep_flow(self, loc, run_id, table, log, found) -> None:
        """Count where the rows went and keep it. Never a reason for a load to fail: what could not be counted is
        kept as that, with why, and the table's page says it."""
        with TL.span("rows: where they went"):
            try:
                doc = found()
            except Exception as ex:                            # noqa: BLE001
                doc = {"why": f"the counting itself failed ({type(ex).__name__}: {next((x.strip() for x in str(ex).splitlines() if x.strip()), '')[:200]})"}
        M.storage(loc.warehouse).execute([FL.record(self.id, run_id, {**doc, "table": table}, M.utc_now())], ddl=FL.DDL)
        for x in FL.words(doc):
            log(f"[transform] rows of {table}: {x['text']}" + (f" [{x['rule']}]" if x["rule"] else ""))
        if doc.get("why"):
            log(f"[transform] rows of {table}: where they went could not be counted: {doc['why']}")

    @staticmethod
    def _label(schema: str, table: str) -> str:
        return table.partition("__kept__")[2] or table

    def _count_new(self, loc, raw, run_id, area, work, log, asked: dict | None = None) -> None:
        if asked is not None:
            self._keep_asked(loc, run_id, work["table"], asked, log)
            return

        def found():
            area.look(RL.REBUILD)                              # what the query reads is every cleaned row now
            return FL.follow(work["rule_sql"], lambda steps: area.eng._helper({"op": "do", "steps": steps}),
                             lambda qs: self._ask_all(area.do, qs), self._label)
        self._keep_flow(loc, run_id, work["table"], log, found)
        self._keep_figures(loc, raw, run_id, work["rule_sql"], area.columns("ready", work["table"]), area.name("will", work["table"]),
                           lambda s, t: f'"{s}"."{t}"', lambda q: area.do([{"ask": "x", "sql": q}])["x"]["rows"], log)

    # ------------------------------------------------------------ a warehouse is asked once (brief AC2, stage 6)
    def _own_words(self, loc, raw, run_id, work, log) -> None:
        """The model as the local engine reads it, and with the warehouse's words in it: kept by the last load, or put together now."""
        if not work["rule_sql"] or not work.get("words_sql"):
            here, work["words_sql"] = self._read_here(loc, raw, run_id, log)
            work["rule_sql"] = work["rule_sql"] or here

    def _asked_once(self, loc, raw, run_id, area, work, columns, reconcile: str | None) -> dict:
        """What is read of a table once it is built: whether it is what the whole query gives (``reconcile``: that query,
        where only new rows were added), where its rows went, and the figures it works out."""
        area.look(RL.REBUILD)                                  # what the query reads is every cleaned row now
        turns = {}
        if reconcile:
            tol = float(self._loading(loc)["reconcile_tolerance"])
            turns["reconcile"] = self._comparing(ON.reconcile_sql(reconcile, area.name("will", area.table), columns, area, tol))
        turns["rows"] = self._rows_turns(loc, run_id, work["rule_sql"], work["words_sql"], lambda _s, t: area.name("ready" if "__kept__" in t else "seen", t))
        turns["figures"] = self._figure_turns(loc, raw, run_id, work["rule_sql"], columns, area.name("will", work["table"]),
                                              lambda _s, t: area.name("seen", t))
        with TL.span("the built table: asked once"):
            got = together(turns, area.ask_all)
        if isinstance(got.get("reconcile"), BaseException):
            raise got["reconcile"]
        return got

    @staticmethod
    def _comparing(sql: str):
        rows = (yield {"periods": sql})["periods"]
        return sorted(rows, key=lambda r: str(r[0] or ""))

    def _rows_turns(self, loc, run_id, sql, words, place):
        here = self._parser(loc, run_id)[1]
        turns = FL.following_both(sql, words, lambda steps: here._helper({"op": "do", "steps": steps}), self._label, place)
        try:
            queries = next(turns)
            said = yield {k: f"select ({q}) as n" for k, q in queries.items()}
            turns.send({k: rows[0][0] for k, rows in said.items()})
        except StopIteration as end:
            return end.value

    def _figure_turns(self, loc, raw, run_id, sql, columns, table, place):
        from . import derived as DV
        from . import figures as FG
        ltc = raw["destination"].get("load_time_column")
        parse, mine = self._parser(loc, run_id)[0], self._without_time(columns, ltc)
        got = DV.worked_out(sql, raw, mine, parse, self._label)
        kinds = FG.made(sql, raw, mine, parse, self._label)
        found = yield from DV.asking(got, table, mine, place, self._results(loc), True, self._label)
        return {"columns": found, "made": kinds}

    def _keep_asked(self, loc, run_id, table, asked: dict, log) -> None:
        def said(x):
            if isinstance(x, BaseException):
                raise x
            return x
        self._keep_flow(loc, run_id, table, log, lambda: said(asked["rows"]))
        if "figures" in asked:
            self._keep_found(loc, run_id, lambda: said(asked["figures"]), log)

    def _keep_figures(self, loc, raw, run_id, sql, columns, table, place, rows_of, log) -> None:
        from . import derived as DV
        from . import figures as FG
        ltc = raw["destination"].get("load_time_column")

        def looked():
            parse = self._parser(loc, run_id)[0]
            got = DV.worked_out(sql, raw, self._without_time(columns, ltc), parse, self._label)
            kinds = FG.made(sql, raw, self._without_time(columns, ltc), parse, self._label)
            return {"columns": DV.ask(got, table, self._without_time(columns, ltc), rows_of, place, self._results(loc), False, self._label),
                    "made": kinds}
        self._keep_found(loc, run_id, looked, log)

    def _keep_found(self, loc, run_id, looked, log) -> None:
        """The figures the table works out, looked at where they are (dbt/derived.py). Never a reason for a load to
        fail: what could not be looked at is said in the log and the finding of the load before stays."""
        from . import derived as DV
        try:
            with TL.span("figures: looked at"):
                doc = looked()
            found = doc["columns"]
            M.storage(loc.warehouse).execute([DV.record(self.id, run_id, doc, M.utc_now())], ddl=DV.DDL)
            off = [c for c, d in found.items() if d.get("beyond")]
            log(f"[transform] {len(found)} figure(s) the table works out were looked at"
                + (f"; far outside the others: {', '.join(off)}" if off else ""))
        except Exception as ex:                                # noqa: BLE001
            log(f"[transform] the figures the table works out could not be looked at: {type(ex).__name__}: {str(ex)[:300]}")

    def _results(self, loc) -> dict:
        from ..detection import config as DC
        from .. import workspace as W
        try:
            ws = W.load(loc.workspace) if loc.workspace else False
        except Exception:                                      # noqa: BLE001  (a bare run: the package's own)
            ws = False
        return DC.source_config(DC.load_config(workspace=ws), self.id)["results"]

    @staticmethod
    def _ask_all(do, queries: dict) -> dict:
        """Every count in one go."""
        return {k: v["rows"][0][0] for k, v in do([{"ask": k, "sql": q} for k, q in queries.items()]).items()}

    def _count_whole(self, loc, raw, run_id, project, eng, log) -> None:
        """The same for a load that built everything in one step."""
        table = raw["destination"]["table"]
        if eng.dialect != "duckdb":
            self._count_there(loc, raw, run_id, eng, table, log)
            return

        def found():
            def hands(steps):
                return eng._helper({"op": "do", "steps": steps})
            return FL.follow(CHK.compiled(project, [table])[table], hands, lambda qs: self._ask_all(hands, qs), self._label)
        self._keep_flow(loc, run_id, table, log, found)
        info = eng.do([{"ask": "x", "sql": f"select column_name, data_type from information_schema.columns where table_schema = 'ready' and "
                                               f"table_name = '{table}' order by ordinal_position"}])["x"]["rows"]
        self._keep_figures(loc, raw, run_id, CHK.compiled(project, [table])[table], [[c, E.kind_of_duck(t)] for c, t in info],
                           f'"ready"."{table}"', lambda s, t: f'"{s}"."{t}"',
                           lambda q: eng.do([{"ask": "x", "sql": q}])["x"]["rows"], log)

    def _count_there(self, loc, raw, run_id, eng, table, log) -> None:
        """The same where a warehouse built it, asked once."""
        area, var = A.WarehouseArea(eng, raw, {"table": table, "sources": {}, "moving": []}, None, {}), eng.variables()

        def place(_schema, t):
            if "__kept__" in t:
                return f"`{area.project}.{var['pa_ready_schema']}.{var['pa_ready_prefix']}{t}`"
            p = (var.get("pa_places") or {}).get(P.cleaned_name(t)) or {"schema": var["pa_cleaned_schema"], "prefix": var["pa_cleaned_prefix"]}
            return f"`{area.project}.{p['schema']}.{p['prefix']}{t}`"
        try:
            sql, words = self._read_here(loc, raw, run_id, log)
        except Exception as ex:                                # noqa: BLE001  (a book is not worth failing a load)
            self._keep_asked(loc, run_id, table, {"rows": ex}, log)
            return
        turns = {"rows": self._rows_turns(loc, run_id, sql, words, place)}
        if not raw.get("quarantine"):
            turns["figures"] = self._figure_turns(loc, raw, run_id, sql, area.columns("ready", table), area.name("ready", table), place)
        with TL.span("the built table: asked once"):
            got = together(turns, area.ask_all)
        self._keep_asked(loc, run_id, table, got, log)
        self._note_extra(loc, run_id, eng, area)

    @staticmethod
    def _without_time(types: list, ltc) -> list:
        return [list(c) for c in types if c[0] != ltc]

    def _parser(self, loc, run_id):
        """The local engine reads SQL's structure wherever the tables are built."""
        eng = E.DuckEngine({}, self.id, self._scratch(loc, run_id) / "rule")
        return lambda q: eng._helper({"op": "do", "steps": [{"parse": q}]})["parse"], eng

    def _how(self, area, raw, work, run_id, loc) -> tuple:
        """(how, keys with their SQL, why) for this load."""
        if work["why"]:
            return RL.REBUILD, None, work["why"]
        if not work["moving"]:
            return RL.REBUILD, None, "no source brought new rows for it"
        parse, eng = self._parser(loc, run_id)
        got = ON.judge(work["rule_sql"], raw, work["moving"], parse)
        if got.get("idle"):
            return RL.REBUILD, None, got["why"]
        if got["how"] != RL.KEYS:
            return got["how"], None, got["why"] if got["how"] == RL.REBUILD else ""
        keys = []
        one = parse({"one": "select 1"})["queries"]["one"]["statements"][0]["node"]
        for k in got["keys"]:
            out = {}
            for sid, expr in k["from"].items():
                plain = RL.plain_column(expr)
                if plain:
                    out[sid] = area.ident(plain)
                elif area.eng.dialect != "duckdb":
                    return RL.REBUILD, None, "the value its rows meet on is worked out from a column"
                else:
                    node = {**one, "select_list": [RL.ast_of_key(expr)]}
                    text = eng._helper({"op": "do", "steps": [{"write": "x", "node": node}]})["x"].strip().rstrip(";")
                    out[sid] = "(" + text[len("select"):].strip() + ")"
            keys.append({"column": k["column"], "from": out})
        return RL.KEYS, keys, ""

    def _usual(self, area, raw, work, run_id, loc) -> dict:
        """The rule as a person is told it: for a load in which every source delivered by period has new rows."""
        parse, _ = self._parser(loc, run_id)
        got = ON.judge(work["rule_sql"], raw, ON.usual(raw) or {str(s["id"]) for s in raw["sources"]}, parse)
        if got["how"] == RL.KEYS and area.eng.dialect != "duckdb" and any(
                not RL.plain_column(e) for k in got["keys"] for e in k["from"].values()):
            got = {"how": RL.REBUILD, "why": "the value its rows meet on is worked out from a column", "keys": []}
        return {"how": got["how"], "words": RL.words(work["table"], got)}

    def _read_here(self, loc, raw, run_id, log) -> tuple:
        """The ready model as the local engine would be asked it (a warehouse's own words are not ones the
        rule reads), and the same with the warehouse's words closed in it (dbt/words.py): put together, never run."""
        d = self._scratch(loc, run_id) / "dbt_here"
        P.assemble(d, {self.id: raw}, {self.id: self.folder}, self._known(loc, raw))
        eng = E.DuckEngine({}, self.id, self._scratch(loc, run_id) / "rule")
        eng.day = self._today(loc, run_id)
        eng.scratch.mkdir(parents=True, exist_ok=True)
        eng.extra = {"pa_places": {P.cleaned_name(str(s["id"])): {"schema": "seen", "prefix": ""} for s in raw["sources"]}}
        table = raw["destination"]["table"]
        WD.add(d, self.id)
        got = E.run_dbt(d, ["compile", *CHK.QUIET_START, "--select", table, table + WD.END], eng.env(), eng.variables(), log)
        both = CHK.compiled(d, [table, table + WD.END])
        out, words = both.get(table), both.get(table + WD.END)
        shutil.rmtree(d, ignore_errors=True)
        if out is None or words is None:
            raise E.DbtFailed("the model could not be put together: " + _last(got["output"]))
        return out, words

    def _reconcile(self, loc, area, sql, columns) -> list:
        """The periods in which the table as it will be differs from the whole query over every cleaned row."""
        with TL.span("reconcile: counts and sums"):
            area.look(RL.REBUILD)
            tol = float(self._loading(loc)["reconcile_tolerance"])
            return area.ask(ON.reconcile_sql(sql, area.name("will", area.table), columns, area, tol))

    def _note_extra(self, loc, run_id, eng, area) -> None:
        """What the area itself asked of the warehouse, counted with what dbt asked."""
        b = area.billed
        if b["queries"]:
            self._note_cost(loc, run_id, eng, [{"adapter_response": {"bytes_processed": b["bytes_processed"],
                                                                     "bytes_billed": b["bytes_billed"]}}], "area", b["queries"])
            area.billed = {"queries": 0, "bytes_processed": 0, "bytes_billed": 0}

    # ------------------------------------------------------------ load
    def _publish_new(self, loc, raw, run_id, work, plan, files, log) -> int:
        """Every table's new rows into place: cleaned first, the ready table last with the load state."""
        from .pipeline import values_kept
        d, done = self._scratch(loc, run_id), work["done"]
        built = json.loads((d / "built.json").read_text())
        stores, table, stamp = self.stores(loc), work["table"], built["load_time"]
        ltc = raw["destination"].get("load_time_column")
        state = INC.read_state(loc.warehouse, self.id)["meta"] or {}
        now = stores[K.READY].identity(table)
        if state.get("last_run_id") == run_id and state.get("table_check") == now and now != "absent":
            log(f"[load] {table} already holds this load (the step was stopped after it was written)")
            return int((stores[K.READY].info(table) or {}).get("rows") or 0)
        eng = self._engine(loc, run_id, ())
        area = self._area(loc, raw, run_id, work, eng)
        hand = Path(loc.scratch) / CH.SENT
        cl, me = self._cleaned(loc, run_id), CL.owner(self.id, run_id)
        for sid, w in sorted(work["sources"].items()):
            if not w["build"]:
                continue
            stores[K.CLEANED].ensure()
            if not CL.may_publish(stores[K.RAW], stores[K.CLEANED], sid, cl["build"][sid], me, d / "dbt"):
                log(f"[load] cleaned.{sid}: another load has taken it over with newer rows; left to it")
                continue
            path = d / f"new_{sid}.jsonl"
            whole = w["build"] == ON.WHOLE
            tests = self._layer_tests(d, sid)
            if not whole:
                tests = UF.add_up(tests, CL.tests_of(stores[K.CLEANED], sid))
            values = values_kept(d, sid)
            if not whole:
                values = V.add_up(values, V.of(stores[K.CLEANED], sid))
            rec = CL.record_statements(sid, cl["build"][sid], me, tests, w["parts"], w["shape"], values)
            stores[K.CLEANED].execute([], ddl=CL.DDL + ON.PARTS_DDL + V.DDL)
            with TL.span("publish: table loaded", table=f"{K.CLEANED}.{sid}"):
                n = area.file("cleaned", sid, path)
                held = stores[K.CLEANED].change_rows(
                    sid, area.columns("cleaned", sid) if eng.dialect == "duckdb" else
                    [[c, stores[K.CLEANED].kind_of_type(t)] for c, t in area.types("cleaned", sid)],
                    added=path, n_added=n, expect=None if whole else w["identity"], record=rec, hand=hand,
                    made_there=f"select * from {area.name('cleaned', sid)}" if eng.dialect != "duckdb" else None)
            path.unlink(missing_ok=True)
            log(f"[load] cleaned.{sid}: {n} row(s) {'written' if whole else 'added'}, {held} in all")
        stores[K.READY].ensure()
        cols = [list(c) for c in done["columns"]] + ([[ltc, "timestamp"]] if ltc else [])
        st = stores[K.READY]
        record = INC.full_record(self.id, run_id, table, [[c, st.mapping[k]] for c, k in cols], None, {}, plan, files, None, stamp)
        at = M.utc_now()
        record += [["INSERT OR REPLACE INTO _pa_table_rule VALUES (?,?,?,?,?,?,?,?,?,?)",
                    [self.id, table, plan.fingerprint, done["words"]["how"], done["words"]["words"], work["rule_sql"],
                     json.dumps({s: w["parts"] for s, w in work["sources"].items()}, sort_keys=True), CHECK, run_id, at]],
                   *([["INSERT OR REPLACE INTO _pa_table_words VALUES (?,?,?)", [self.id, plan.fingerprint, work["words_sql"]]]]
                     if work.get("words_sql") else []),
                   ["INSERT OR REPLACE INTO _pa_load_work VALUES (?,?,?,?,?,?,?,?,?,?)",
                    [self.id, run_id, "whole" if done["whole"] else done["how"], done["why"], done["rows_read"], done["added"],
                     done["gone"], None if done["same"] is None else int(done["same"]),
                     json.dumps({"off": done["off"], "keys": done["keys"], "rows": done["rows"],
                                 "sources": {s: {"new": sum(w["parts"][p][0] for p in w["moved"]), "held": w["held"],
                                                 "cleaned": w["build"] or "as it is kept"} for s, w in work["sources"].items()}}), at]]]
        record += AS.record(self.id, self._aside_at(loc, run_id))
        st.execute([], ddl=M.DDL + INC.DDL + ON.DDL + AS.DDL)
        added, gone = d / "added.jsonl", d / "gone.jsonl"
        with TL.span("publish: table loaded", table=f"{K.READY}.{table}", rows=done["added"]):
            if done["whole"]:
                area.file("ready", table, added)               # nothing stays of an earlier one: it is what was built
            else:
                area.file("part", "pa_added", added)
                if done["gone"]:
                    area.file("part", "pa_gone", gone)
            n = st.change_rows(table, cols, added=added, n_added=done["added"], gone=gone if done["gone"] else None,
                               n_gone=done["gone"], expect=None if done["whole"] else work["live"],
                               stamp=stamp if ltc else None, record=record, hand=hand,
                               made_there=self._made_there(area, st, done, ltc, stamp))
        log(f"[load] {n} row(s) now in {table}: {done['added']} came, {done['gone']} went")
        for f in (added, gone):
            f.unlink(missing_ok=True)
        if eng.dialect == "duckdb":
            try:
                area.remember(run_id, "whole" if done["whole"] else done["how"], st.identity(table), stamp, None, bool(done["gone"]))
            except Exception as ex:                            # noqa: BLE001  (a copy: the next load makes it again)
                self._keep_file(loc).unlink(missing_ok=True)
                log(f"[load] the engine's own copy of {table} was not brought up to date and is made again by the next load "
                    f"({type(ex).__name__}: {str(ex)[:200]})")
        return n

    def _layer_tests(self, d, sid) -> dict:
        from .pipeline import layer_tests
        return layer_tests(d, sid)

    @staticmethod
    def _made_there(area, st, done, ltc, stamp) -> str | None:
        """The table as it will be, as a query the warehouse can write it from itself."""
        if area.eng.dialect == "duckdb":
            return None
        own = {c: t for c, t in area.types("ready", area.table)}

        new = ", ".join(E.kept_as(area.ident(c), own.get(c), k, st.mapping[k]) for c, k in done["columns"])
        new += f", timestamp({area.quote(stamp)}) as {area.ident(ltc)}" if ltc else ""
        if done["whole"]:
            return f"select {new} from {area.name('will', area.table)}"
        cols = [[c] for c, _ in done["columns"]] + ([[ltc]] if ltc else [])
        return (f"select {area.listed(cols)} from {area.old()} o where {area.row_text('o', cols)} not in "
                f"(select {area.row_text('g', cols)} from {area.name('part', 'pa_gone')} g) "
                f"union all select {new} from {area.name('part', 'pa_added')}")


def together(turns: dict, ask_all) -> dict:
    """Several things that ask in turns (dbt/flow.py ``driven``), asked as one: every turn is ONE question for all of
    them. {name: what it gave, or the error that ended it}. When the one question is refused, each is asked alone, so
    that what is wrong with one leaves the others their answers."""
    out, waiting = {}, {}

    def on(name, go):
        try:
            waiting[name] = go()
        except StopIteration as end:
            out[name] = end.value
        except Exception as ex:                                # noqa: BLE001  (given back as what it is)
            out[name] = ex
    for name, t in turns.items():
        on(name, lambda t=t: next(t))
    while waiting:
        now, answers = dict(waiting), {}
        waiting.clear()
        for name in [n for n, qs in now.items() if not qs]:
            answers[name] = {}
        asked = {n: qs for n, qs in now.items() if qs}
        try:
            got = ask_all({f"{n}.{k}": q for n, qs in asked.items() for k, q in qs.items()}) if asked else {}
            answers.update({n: {k: got[f"{n}.{k}"] for k in qs} for n, qs in asked.items()})
        except Exception as ex:                                # noqa: BLE001
            for n, qs in asked.items():
                try:
                    if len(asked) == 1:
                        raise ex
                    alone = ask_all({f"{n}.{k}": q for k, q in qs.items()})
                    answers[n] = {k: alone[f"{n}.{k}"] for k in qs}
                except Exception as own:                       # noqa: BLE001
                    answers[n] = own
        for name, a in answers.items():
            on(name, (lambda t=turns[name], a=a: t.throw(a)) if isinstance(a, BaseException) else (lambda t=turns[name], a=a: t.send(a)))
    return out


def _last(output: str) -> str:
    from .pipeline import _last_words
    return _last_words(output)
