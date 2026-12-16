"""What the everyday pages say, worked out once from what the workspace already records.

`world(paths)` gathers it (kept for a few seconds, so the pages of one look agree with each other
and a page that refreshes does not read everything again): the sources and their arrival, the
tables of each layer and how they are built from each other, the latest load of each, what is
waiting for a person, what the system handled, and the four health questions.

Nothing here writes, and nothing here asks a warehouse: the readings come from the state store,
the storages' local read copies, the run record, the contracts and the dbt project's own files.

THE STATUS LINE OF HOME (`status_line`)
    "Your data is healthy" when EVERY ready-to-use table is fresh: its last load succeeded,
    nothing holds its loads, and no file one of its sources owed is missing or incomplete right
    now. Otherwise "Your data needs attention", naming the tables that are not fresh and why.
    When the system itself has stopped looking (`not_watching`: no check for new files for three
    of its intervals, or the scheduler cannot be reached), the line says that and is not healthy:
    what the pages show is then only what was true when it last looked.
    Things waiting for a decision do not by themselves make the data unhealthy (the tables keep
    loading as before until the person decides); they are counted in the same line.
"""
from __future__ import annotations

import datetime as dt
import json
from pathlib import Path

from ... import plain as P
from .. import health_data as HD
from ..data import Paths, assemble, load_holds, load_incidents, unresolved
from . import words as W

KEEP_S = 8.0                      # how long one gathering is reused
RECENT_DAYS = 7                   # "this week", "the last 7 days"


def _safe(fn, default):
    try:
        return fn()
    except Exception:                                   # noqa: BLE001 (a page says less; it never fails)
        return default


def world(paths: Paths, now: dt.datetime | None = None) -> "World":
    key = ("ui-world", str(paths.manifests), str(paths.incidents), str(now))
    return HD.cached(key, lambda: World(paths, now), ttl=KEEP_S if now is None else 0.0)


class World:
    def __init__(self, paths: Paths, now: dt.datetime | None = None):
        self.paths = paths
        self.now = now or dt.datetime.now()
        self.root = Path(paths.root) if paths.root else Path(paths.manifests).parent
        self.ws = _safe(self._workspace, None)
        self.d = assemble(paths)
        self.scope = HD.scope_of(paths, {"range": [str(RECENT_DAYS)]}, now)
        self.clock_now = self.scope.clock_now          # the workspace's clock (replay: not the wall clock)
        self.ing = _safe(lambda: HD.ingestion(paths, self.scope), {"sources": [], "loads": [], "totals": {}, "holds": {}})
        self.sto = _safe(lambda: HD.storage(paths, self.scope), {"tables": [], "quarantine_now": [], "bytes": None})
        self.qua = _safe(lambda: HD.quality(paths, self.scope), {"checks": {"runs": [], "checks": []}})
        self.holds = _safe(lambda: load_holds(paths), {})
        df = load_incidents(paths.incidents)
        self.incidents = df.to_dict("records") if len(df) else []
        self.open = unresolved(df).to_dict("records") if len(df) else []
        self.feed = self.d.get("feed") or []
        self.business = self.d.get("business") or {}
        self.ready = self.d.get("ready") or []
        self.pipelines = self.d.get("pipelines") or []
        self.by_pid = {p["pipeline_id"]: p for p in self.pipelines}
        self.runs = {p["pipeline_id"]: _safe(lambda p=p: self._latest_run(p["pipeline_id"]), None) for p in self.pipelines}
        self.layers = {p["pipeline_id"]: _safe(lambda p=p: self._layers(p["pipeline_id"]), None) for p in self.pipelines}
        self.contracts = {c["pipeline_id"]: c for c in _safe(self._contracts, [])}
        self._names()
        self.needs = self._needs()
        self.sources = self._sources()
        self.tables = self._tables()
        self.cleaned = self._cleaned()
        self.health = self._health()
        self.status = self.status_line()

    # ------------------------------------------------------------------ reading
    def _workspace(self):
        from ... import workspace as WS
        return WS.load(self.paths.root) if self.paths.root else None

    def _latest_run(self, pid: str):
        from ...runtime import metadata as M
        return M.latest_run(self.paths.warehouse, pid)

    def _layers(self, pid: str):
        from ..layers import tables_of
        return tables_of(self.ws, pid) if self.ws is not None else None

    def _contracts(self) -> list:
        from ..governance import load_contracts
        return load_contracts(self.paths.manifests)

    def _names(self) -> None:
        """What each source, table and column is called: the workspace's own friendly names
        (pipeline_agent/names.py) where it gives them; otherwise the id shown as words."""
        from ... import names as N
        self.names = _safe(lambda: N.load(self.paths.manifests), N.Names())

    def source_name(self, sid: str) -> str:
        return W.name(sid, self.names.name("source", sid))

    def table_name(self, table: str) -> str:
        return W.name(table, self.names.name("table", table))

    def column_name(self, kind: str, ident: str, column: str) -> str:
        """A column of a source (``kind`` "source") or of a ready-to-use table ("table"). A table's
        column that has no words of its own takes those of the source column it carries, when the
        sources the table is built from agree on them."""
        own = self.names.column(kind, ident, column)
        if not own and kind == "table":
            t = self.table(ident) if hasattr(self, "tables") else None
            own = self.names.column_anywhere(column, sources=(t or {}).get("sources") or ()) if t else ""
        return W.name(column, own)

    def column_meaning(self, kind: str, ident: str, column: str) -> str:
        own = self.names.column_meaning(kind, ident, column)
        if not own and kind == "table":
            t = self.table(ident) if hasattr(self, "tables") else None
            found = {self.names.column_meaning("source", s, column) for s in (t or {}).get("sources") or ()} - {""}
            own = found.pop() if len(found) == 1 else ""
        return own

    def said(self, inc: dict) -> str:
        """What was seen, in this workspace's own words."""
        return P.said(inc, self.where(inc), self.names)

    def pipeline_table(self, pid: str) -> str:
        p = self.by_pid.get(pid)
        return (p or {}).get("destination") or pid

    def where(self, inc: dict) -> str:
        """Where something was found, in the workspace's own names (never an internal id)."""
        sid = str(inc.get("source_id") or "")
        if sid.startswith(("airflow.", "warehouse.")) or not sid:
            return self.table_name(self.pipeline_table(str(inc.get("pipeline_id") or "")))
        return self.source_name(sid)

    # ------------------------------------------------------------------ what waits for a person
    def _needs(self) -> list:
        """Everything that waits for a person's decision, newest first. Each item:
        {key, kind, title, text, at, pipeline_id, source_id, incident (the record), proposal (the
        record), choices: [(action, case)], hold: the held load}."""
        from ..render import incident_choices
        out, taken = [], set()
        for r in self.ready:                                             # a change is ready for approval
            ids = r.get("incident_ids") or [r.get("incident_id")]
            taken.update(ids)
            inc = next((i for i in self.incidents if i["incident_id"] in ids), None) or {
                "check_id": r.get("check_id") or "", "source_id": "", "pipeline_id": r.get("pipeline_id"), "period": r.get("period")}
            contain = str(r.get("decision") or "").upper().startswith("CONTAIN")
            out.append({"key": "proposal:" + r["proposal_id"], "kind": "set_aside_proposal" if contain else "fix",
                        "title": ("A rule to set rows aside is ready for your approval" if contain
                                  else "A fix is ready for your approval"),
                        "text": f"{self.said(inc)} Found in {self.where(inc)}. "
                                + ("I tested the rule in the test area: the good rows load and the others are kept for you."
                                   if contain else "I tested a fix in the test area and it passed every check."),
                        "at": r.get("created_at") or inc.get("detected_at"), "pipeline_id": r.get("pipeline_id"),
                        "source_id": inc.get("source_id") or "", "incident": inc, "proposal": r, "choices": [], "hold": None})
        held = {h.get("incident_id"): (pid, h) for pid, hs in (self.holds or {}).items() for h in hs}
        for inc in self.open:
            iid = inc["incident_id"]
            if iid in taken:
                continue
            choices = incident_choices(inc)
            hold = held.get(iid)
            # something found in data that was already there when the system first looked is on record
            # (the engineers' incident list) and is not acted on: it does not wait for anybody
            decide = [c for c in choices if c[1] != "queue"]
            waits = bool(decide) or hold is not None or int(inc.get("needs_human") or 0) or \
                str(inc.get("status")) in ("escalated", "heal_failed")
            if not waits:
                continue
            col = P.column_word(inc, P.column_of(inc["check_id"]), self.names)
            kind = choices[0][1] if choices else ("hold" if hold else "stuck")
            title = {"column": f"A new column appeared in {self.where(inc)}",
                     "set_aside": f"Rows were set aside in {self.where(inc)}",
                     "table": f"{self.where(inc)} was changed outside a load",
                     "reported": f"A problem was reported in {self.where(inc)}"}.get(kind, f"{P.name(inc['check_id'])}: {self.where(inc)}")
            text = {"column": f"It is called {col}. Your tables keep loading as before until you decide.",
                    "set_aside": self.said(inc) + " The good rows loaded; these are kept until you say whether they are bad or real.",
                    }.get(kind, self.said(inc))
            if hold is not None:
                text += f" {self.table_name(self.pipeline_table(hold[0]))} is on hold: it keeps what it had until you decide."
            elif kind == "stuck":
                text += " The system could not settle this by itself."
            out.append({"key": "incident:" + iid, "kind": kind, "title": title, "text": text,
                        "at": inc.get("detected_at"), "pipeline_id": inc.get("pipeline_id"),
                        "source_id": inc.get("source_id") or "", "incident": inc, "proposal": None,
                        "choices": choices, "hold": hold[1] if hold else None})
        out.sort(key=lambda x: str(x["at"] or ""), reverse=True)
        return out

    def needs_for(self, pid: str = "", sid: str = "") -> list:
        return [n for n in self.needs if (pid and n["pipeline_id"] == pid) or (sid and n["source_id"] == sid)]

    # ------------------------------------------------------------------ coming in
    def _sources(self) -> list:
        """One entry per source: {id, name, cadence, schedule, state, pipelines, counts, latest,
        files, last_arrival, format}. The state is one of the words of words.py."""
        out = []
        for s in self.ing.get("sources") or []:
            sid = s["source_id"]
            latest = s.get("latest") or {}
            st = {"missing": W.MISSING, "incomplete": W.INCOMPLETE, "late": W.LATE, "still arriving": W.ARRIVING,
                  "on time": W.ON_TIME}.get(str(latest.get("state") or ""), None)
            if st is None:                              # no schedule (or nothing due yet): it is there, or it is not
                st = W.AVAILABLE if (s.get("files") or s.get("cadence") == "static") else W.MISSING
            if self.needs_for(sid=sid):
                st = W.NEEDS_YOU
            out.append({"id": sid, "name": self.source_name(sid), "cadence": s.get("cadence"), "schedule": s.get("schedule"),
                        "state": st, "pipelines": list(s.get("pipelines") or []), "counts": dict(s.get("counts") or {}),
                        "latest": latest, "files": s.get("files") or 0, "last_arrival": s.get("last_arrival"),
                        "format": s.get("format"), "slots": s.get("slots") or []})
        return out

    def source(self, sid: str) -> dict | None:
        return next((s for s in self.sources if s["id"] == sid), None)

    # ------------------------------------------------------------------ ready to use
    def _tables(self) -> list:
        """One entry per ready-to-use table: {table, name, pipeline_id, state, why, rows, loaded_at,
        brief, sources, run, checks: (passed, total)}."""
        out = []
        problem = {s["id"]: s["state"] for s in self.sources if s["state"] in (W.MISSING, W.INCOMPLETE)}
        for p in self.pipelines:
            pid, run = p["pipeline_id"], self.runs.get(p["pipeline_id"])
            checks = (run or {}).get("checks") or []
            state, why = W.FRESH, ""
            if p.get("rows") is None and not p.get("last_loaded_at"):
                state, why = W.NOT_LOADED, "it has never been loaded"
            elif self.holds.get(pid):
                state, why = W.ON_HOLD, "its loads are held until you decide"
            elif run and str(run.get("status")) == "failed":
                state, why = W.BEHIND, "its last load failed"
            else:
                owed = [self.source_name(s) for s in p.get("sources") or [] if s in problem]
                if owed:
                    state, why = W.BEHIND, f"a file of {', '.join(owed)} is {problem[next(s for s in p['sources'] if s in problem)]}"
            out.append({"table": p.get("destination") or pid, "name": self.table_name(p.get("destination") or pid),
                        "pipeline_id": pid, "state": state, "why": why, "rows": p.get("rows"),
                        "loaded_at": p.get("last_loaded_at"), "brief": str(p.get("brief") or ""),
                        "sources": list(p.get("sources") or []), "run": run, "load_mode": p.get("load_mode"),
                        "version": p.get("version"),
                        "checks": (sum(1 for c in checks if c.get("passed")), len(checks))})
        return out

    def table(self, table: str) -> dict | None:
        return next((t for t in self.tables if t["table"] == table or t["pipeline_id"] == table), None)

    # ------------------------------------------------------------------ cleaned
    def _cleaned(self) -> list:
        """One entry per cleaned table (the dbt project's cleaned layer): {source_id, name, state,
        set_aside, rows, loaded_at, pipelines}. Empty when the workspace has no cleaned layer."""
        aside = {}
        for q in self.sto.get("quarantine_now") or []:
            aside[q.get("source_id")] = aside.get(q.get("source_id"), 0) + int(q.get("rows") or 0)
        seen = {}
        for pid, lay in self.layers.items():
            for t in (lay or {}).get("tables") or []:
                if t.get("layer") != "cleaned":
                    continue
                sid = t["table"]
                x = seen.setdefault(sid, {"source_id": sid, "name": self.source_name(sid), "rows": t.get("rows"),
                                          "loaded_at": t.get("loaded_at"), "pipelines": [], "failed": 0, "checked": 0})
                x["pipelines"].append(pid)
                if str(t.get("loaded_at") or "") > str(x.get("loaded_at") or ""):
                    x["rows"], x["loaded_at"] = t.get("rows"), t.get("loaded_at")
                for c in (self.runs.get(pid) or {}).get("checks") or []:
                    if str(c.get("check_id") or "").startswith(f"cleaned.{sid}."):
                        x["checked"] += 1
                        x["failed"] += 0 if c.get("passed") else 1
        out = []
        for sid, x in seen.items():
            n = aside.get(sid, 0)
            x["set_aside"] = n
            x["state"] = (W.NOT_LOADED if x["rows"] is None else W.CHECK_FAILED if x["failed"]
                          else f"{W.count(n, 'row')} set aside" if n else W.PASSED)
            out.append(x)
        order = {s["id"]: i for i, s in enumerate(self.sources)}
        out.sort(key=lambda x: order.get(x["source_id"], 999))
        return out

    def business_groups(self) -> list:
        """The open business alerts, one entry per business rule, the rule with the newest alert
        first: [{"name", "open", "newest": [message]}]."""
        from ... import business as B
        groups = {}
        for a in _safe(lambda: B.alerts(self.paths.incidents, status="open", limit=2000), []):
            g = groups.setdefault(a.get("rule_id"), {"name": a.get("rule_name") or "A business alert", "open": 0,
                                                     "newest": [], "at": str(a.get("raised_at") or "")})
            g["open"] += 1
            if len(g["newest"]) < 3:
                g["newest"].append(str(a.get("message") or ""))
        return sorted(groups.values(), key=lambda g: g["at"], reverse=True)

    def set_aside_now(self) -> int:
        return sum(int(q.get("rows") or 0) for q in self.sto.get("quarantine_now") or [])

    # ------------------------------------------------------------------ how a table is built
    def built_from(self, pid: str) -> list:
        """The steps that give a ready table, from the dbt project's own record of what depends on
        what: [{"source_id", "name", "cleaned": bool}] in the order the contract names them. A
        pipeline that is not a dbt one is built straight from its sources."""
        p = self.by_pid.get(pid) or {}
        lay = self.layers.get(pid) or {}
        nodes = {n["name"]: n for n in ((lay.get("lineage") or {}).get("nodes") or [])}
        target = next((n for n in nodes.values() if n.get("layer") == "ready" and n.get("kind") == "model"
                       and n["name"] == (p.get("destination") or pid)), None)
        found = []
        if target:
            stack, seen = list(target.get("depends_on") or []), set()
            while stack:
                n = nodes.get(stack.pop(0))
                if not n or n["name"] in seen:
                    continue
                seen.add(n["name"])
                if n.get("layer") == "cleaned":
                    src = next((d for d in n.get("depends_on") or [] if (nodes.get(d) or {}).get("kind") == "source"), None)
                    found.append({"source_id": src or n.get("table") or n["name"], "cleaned": True})
                elif n.get("kind") == "source":
                    found.append({"source_id": n["name"], "cleaned": False})
                else:
                    stack.extend(n.get("depends_on") or [])
        if not found:
            found = [{"source_id": s, "cleaned": False} for s in p.get("sources") or []]
        order = {s: i for i, s in enumerate(p.get("sources") or [])}
        found.sort(key=lambda f: order.get(f["source_id"], 999))
        for f in found:
            f["name"] = self.source_name(f["source_id"])
        return found

    # ------------------------------------------------------------------ the four health questions
    def _health(self) -> dict:
        now = self.now
        today = self.clock_now.date().isoformat()
        slots = [x for s in self.sources for x in s["slots"]]
        due_today = [x for x in slots if str(x.get("day")) == today and x.get("state") != "not due"]
        on_time = sum(1 for x in due_today if x.get("state") == "on time")
        late = sum(1 for x in due_today if x.get("state") in ("late", "missing", "incomplete"))
        bad_sources = [s for s in self.sources if s["state"] in (W.MISSING, W.INCOMPLETE, W.LATE)]
        ingestion = {"state": W.LOOK if bad_sources else W.GOOD, "expected": len(due_today), "on_time": on_time,
                     "late": late, "why": [f"{s['name']} is {s['state']}" for s in bad_sources],
                     "rows": [self._on_time_row(s) for s in self.sources]}

        loaded = [t for t in self.tables if t["state"] != W.NOT_LOADED]
        held = sum(len(v) for v in (self.holds or {}).values())
        meds = sorted(x["median_after_ready"] for x in self.ing.get("loads") or [] if x.get("median_after_ready") is not None)
        typical = meds[len(meds) // 2] if meds else None
        not_fresh = [t for t in self.tables if t["state"] != W.FRESH]
        storage = {"state": W.LOOK if not_fresh else W.GOOD, "loaded": len(loaded), "tables": len(self.tables),
                   "held": held, "typical_s": typical, "why": [f"{t['name']} is {t['state']}" for t in not_fresh],
                   "rows": [{"name": t["name"], "table": t["table"], "loaded_at": t["loaded_at"], "state": t["state"],
                             "fraction": self._recency(t["loaded_at"], now), "value": W.ago(t["loaded_at"], now)}
                            for t in self.tables]}

        runs = (self.qua.get("checks") or {}).get("runs") or []
        day = now.date()
        passed_today = sum(int(r.get("checks_total") or 0) - int(r.get("checks_failed") or 0) for r in runs
                           if (W.parse_time(r.get("started_at")) or dt.datetime.min).date() == day)
        kinds = {}
        failing = []
        for t in self.tables:
            for c in (t["run"] or {}).get("checks") or []:
                k = check_kind(c.get("check_type"))
                a = kinds.setdefault(k, [0, 0])
                a[1] += 1
                if c.get("passed"):
                    a[0] += 1
                else:
                    failing.append((t["name"], c))
        aside = self.set_aside_now()
        quality = {"state": W.LOOK if failing else W.GOOD, "passed_today": passed_today, "waiting": len(self.needs),
                   "set_aside": aside, "why": [f"a check of {n} failed at its last load" for n, _ in failing[:5]],
                   "rows": [{"name": k, "passed": a[0], "total": a[1]} for k, a in
                            sorted(kinds.items(), key=lambda kv: KIND_ORDER.index(kv[0]) if kv[0] in KIND_ORDER else 99)],
                   "failing": failing}
        querying = self._querying()
        return {"ingestion": ingestion, "storage": storage, "quality": quality, "querying": querying}

    def _on_time_row(self, s: dict) -> dict:
        c = s["counts"]
        due = sum(int(c.get(k) or 0) for k in ("missing", "incomplete", "late", "on time"))
        ok = int(c.get("on time") or 0)
        return {"name": s["name"], "id": s["id"], "due": due, "on_time": ok,
                "fraction": (ok / due) if due else None, "unit": "file",
                "scheduled": bool(due) or s.get("cadence") not in ("static", None, "")}

    @staticmethod
    def _recency(ts, now: dt.datetime) -> float | None:
        t = W.parse_time(ts)
        if t is None:
            return None
        return max(0.02, 1.0 - min(1.0, (now - t).total_seconds() / (RECENT_DAYS * 86400)))

    def _querying(self) -> dict:
        """What the system records about queries: its own use of the warehouse's free monthly query
        allowance (a cloud warehouse) and the questions asked in the engineer view's query box. It
        does not record how fast a table answers a dashboard, or which dashboards read it."""
        out = {"state": W.GOOD, "why": [], "month": None, "used": None, "allowance": None, "queries": None,
               "asked": None, "warn_at": None, "backend": None}
        state = Path(self.paths.incidents).parent
        doc = _safe(lambda: json.loads((state / "storage_queries.json").read_text()), None)
        test = _safe(lambda: json.loads((state / "storage_test.json").read_text()), None) or {}
        out["backend"] = test.get("backend")
        if doc:
            out.update(month=doc.get("month"), used=doc.get("bytes_billed"), queries=doc.get("queries"))
        if self.ws is not None:
            cfg = _safe(lambda: __import__("pipeline_agent.runtime.storage.workspace", fromlist=["config"]).config(self.ws), {})
            out["warn_at"] = cfg.get("query_warn_fraction")
            out["backend"] = cfg.get("backend") or out["backend"]
        if out["backend"] == "bigquery" and out["allowance"] is None:
            out["allowance"] = _safe(self._free_query_bytes, None)
        if out["used"] is not None and out["allowance"] and out["warn_at"] is not None \
                and out["used"] / out["allowance"] >= float(out["warn_at"]):
            out["state"] = W.LOOK
            out["why"].append("more than the warning share of this month's free query allowance is used")
        out["asked"] = _safe(self._asked, None)
        return out

    @staticmethod
    def _free_query_bytes():
        from ...runtime.storage.bigquery import FREE_QUERY_BYTES_PER_MONTH
        return int(FREE_QUERY_BYTES_PER_MONTH)

    def _asked(self):
        """Queries run through the engineer view's query box in the last days (its own log)."""
        from .. import query as Q
        since = (self.now - dt.timedelta(days=RECENT_DAYS)).isoformat(timespec="seconds")
        return int(Q.load_log(self.paths.query_log_db, since, limit=1)["totals"]["queries"] or 0)

    # ------------------------------------------------------------------ the one status line
    def not_watching(self, runtime: dict | None) -> str:
        """Why the system itself is not doing its work right now, in one sentence ("" when it is,
        or when this process is not the running service and cannot know). ``runtime``: what the
        service says about itself (Service.status)."""
        if not runtime:
            return ""
        det = runtime.get("detection") or {}
        last = W.parse_time(det.get("last_pass_at"))
        every = float(det.get("interval_minutes") or 5)
        if last is not None and (self.now - last).total_seconds() > max(3 * every, STALE_MINUTES) * 60:
            return (f"The system has not checked for new files since {W.when(last, self.now).lower()}: its checking "
                    "job is not running.")
        err = str(((runtime.get("parts") or {}).get("airflow_poller") or {}).get("error") or "")
        if err and err != "not polled yet":
            return "The system cannot reach the scheduler that runs its loads right now."
        return ""

    def status_line(self, runtime: dict | None = None) -> dict:
        """{"healthy", "title", "text", "bad"}: see the top of this file for the rule."""
        stopped = self.not_watching(runtime)
        if stopped:
            n = len(self.needs)
            return {"healthy": False, "title": "Your data needs attention", "bad": [],
                    "text": stopped + " What is shown below is what was true when it last looked."
                            + ("" if n == 0 else " One thing is waiting for you." if n == 1 else f" {n} things are waiting for you.")}
        tables = self.tables
        bad = [t for t in tables if t["state"] != W.FRESH]
        n = len(self.needs)
        waiting = ("Nothing is waiting for you." if n == 0 else "One thing is waiting for you." if n == 1
                   else f"{n} things are waiting for you.")
        if not tables:
            return {"healthy": False, "title": "No tables yet",
                    "text": "This workspace has no ready-to-use table yet. " + waiting, "bad": []}
        if not bad:
            all_ = "The one ready-to-use table is" if len(tables) == 1 else f"All {len(tables)} ready-to-use tables are"
            return {"healthy": True, "title": "Your data is healthy", "text": f"{all_} up to date. {waiting}", "bad": []}
        names = ", ".join(f"{t['name']} ({t['state']})" for t in bad[:4]) + (f" and {len(bad) - 4} more" if len(bad) > 4 else "")
        return {"healthy": False, "title": "Your data needs attention",
                "text": f"{len(bad)} of {len(tables)} ready-to-use tables {'is' if len(bad) == 1 else 'are'} not up to date: "
                        f"{names}. {waiting}", "bad": bad}


RULE = ("Healthy means every ready-to-use table is fresh: its last load succeeded, nothing holds its loads, and no "
        "file one of its sources owed is missing or incomplete right now. Anything else is “needs attention”. "
        "Things waiting for a decision are counted in the line but do not change it. Before all of that: when the "
        "system itself has stopped looking (no check for new files for three of its intervals, at least "
        f"{20} minutes, or the scheduler cannot be reached), the line says so and is never “healthy”.")
STALE_MINUTES = 20

KIND_ORDER = ["Structure", "Completeness", "Valid values", "References", "No repeats", "Other rules"]
CHECK_KINDS = {"columns": "Structure", "types_hold": "Structure", "lines_parsed": "Structure", "schema": "Structure",
               "not_null": "Completeness", "row_count": "Completeness", "completeness": "Completeness",
               "accepted_values": "Valid values", "format": "Valid values", "range": "Valid values",
               "value_range": "Valid values", "relationships": "References", "referential": "References",
               "reference": "References", "foreign_key": "References", "unique": "No repeats"}


def check_kind(check_type) -> str:
    """The kind of a check, as a person would group it."""
    return CHECK_KINDS.get(str(check_type or "").lower(), "Other rules")
