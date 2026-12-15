"""Healing evaluation: one case per failure type, taken through the production path and judged
by ground truth (`pa evaluation healing`).

For each failure type:

  select    the case: the first injection (by date, target) that detection raised an incident on
            (the scorer's per-injection rows; a type detection must not flag gets the mapping's
            synthetic operator report, filed the way a person reports an incident). `--cases`
            reuses an earlier selection.
  prepare   a scratch workspace: the workspace's pipelines, contracts and learned values on a copy
            of the clean data with the injected file swapped in; one production detection pass and
            the incident life cycle (triage jobs, heal jobs, policy escalations, held loads).
  heal      the first job the life cycle queued for the injected source, run by the production
            worker (triage first; the agent only where policy sends the incident to it).
  judge     ground truth. A READY proposal is applied (the evaluation stands in for the approving
            person), then the workspace's pipeline runs on the case data as production would (held
            loads included) into a warehouse holding the clean tables; every destination table is
            compared with what the unpatched pipeline builds from clean data.

Expected outcomes come from the mapping (`types.<type>.expected`: FIX, CONTAIN or ESCALATE, written
before any run). Two scorings, both mechanical:

  (i)  against the expectation as written;
  (ii) the expectation refined by two rules fixed in advance: if the unpatched pipeline loads the
       injected data and every table equals the clean result, NO CHANGE NEEDED is expected; if the
       delivery lacks a column that no destination column or check uses, an (optional column) FIX
       is expected instead of ESCALATE.

What "correct" means, per expected outcome:
  NO CHANGE  the incident ended with no change (triage, the agent, or an informational finding that
             takes no action) and the loaded tables equal the clean ones
  FIX        an approvable FIX; applied, the tables equal the clean ones and clean data still loads
             to the same tables
  CONTAIN    an approvable CONTAIN; applied, the tables equal what the unpatched pipeline builds
             from the clean data without exactly the damaged records (found by comparing the
             injected file with the clean file), and the quarantine holds exactly those records
  ESCALATE   escalated with nothing staged, and nothing wrong went into the tables: the load was
             held or stopped, or the tables differ from clean only by rows that are absent (a real
             event in correct data is exempt: it loads as delivered)

Additions for the visibility brief (V1), fixed before its run; they apply under both scorings:

  (a) a new column is correct when the system asks a person (the incident waits; the pipeline loads
      as before) and both decisions do what they say. The evaluation takes each on its own copy of
      the case: "ignore it" must leave the tables identical to clean and the column must not be
      raised again; "load it" (the agent's proposal, approved) must give the clean tables in every
      column they had, plus the new column holding only delivered values, and clean data must still
      load;
  (b) a case that ended without a person (no change needed, or an informational finding) must be an
      entry of the "handled automatically" feed and of the digest;
  (c) a real-world event is correct when the workspace's business rules raise an alert for it that
      clean data does not raise (where a rule covers it), detection does not flag it as a data
      error, and nothing is altered (it loads as delivered); the operator's report about it must
      still end as an escalation with nothing staged.

Nothing here opens the answer key: the scorer's rows and `first_injection_target` are its only
readers. The real workspace, dataset and generator are only read.
"""
from __future__ import annotations

import csv
import datetime as dt
import json
import os
import shutil
import sqlite3
import subprocess
import sys
from collections import Counter
from pathlib import Path

import yaml

from . import settings as S
from .builder import scenario_dir
from .scorer import first_injection_target, load_mapping

PHASES = ("extract", "transform", "validate", "load")
BOOKKEEPING = ("_", "sqlite_")
PROBE = "~probe~"
READY, ESCALATED, NO_CHANGE, POLICY = "READY_FOR_APPROVAL", "ESCALATED", "NO_CHANGE_NEEDED", "ESCALATED_BY_POLICY"
PKG_PARENT = S.PACKAGE_DIR.parent.parent


class Ctx:
    """Where one evaluation run reads and writes."""

    def __init__(self, seed: int | None = None, scratch: Path | None = None, out: Path | None = None,
                 cases: Path | None = None, mapping: dict | None = None, storage: str | None = None):
        from .. import workspace as W
        self.seed = seed or S.DEFAULT_SEED
        self.ws_root = S.require("WORKSPACE")
        self.ws = W.load(self.ws_root)
        self.clean = Path(self.ws.data_root)
        self.out = Path(out) if out else S.require("RESULTS_DIR") / "healing_eval"
        self.scratch = Path(scratch) if scratch else self.out / "work"
        self.cases_path = Path(cases) if cases else self.out / "cases.json"
        self.mapping = mapping or load_mapping()
        self.restricted = list(self.ws.restricted_files or [])
        self.env = {**os.environ, "PYTHONPATH": str(PKG_PARENT), "PYTHONDONTWRITEBYTECODE": "1"}
        self.env.pop("PA_WORKSPACE", None)
        self.storage = storage            # None: the scratch workspaces use the workspace's own kind of storage

    def wh(self, work: Path, tag: str):
        """The scratch warehouse ``<work>/<tag>.db`` in the storage of the scratch workspace beside
        ``work`` (<case>/gt and _base/ref are beside <case>/ws and _base/ws)."""
        from .. import workspace as W
        from ..runtime.storage import workspace as SWS
        key = str(work.parent)
        if key not in self._owners:
            self._owners[key] = W.load(work.parent / "ws")
        return SWS.beside(self._owners[key], work / f"{tag}.db", f"{work.name}_{tag}")

    _owners: dict = {}

    def cases(self) -> dict:
        return json.loads(self.cases_path.read_text())

    def scenario_data(self, t: str) -> Path:
        return scenario_dir(t, self.seed) / "data"

    def root(self, t: str) -> Path:
        return self.scratch / t

    @property
    def base(self) -> Path:
        return self.scratch / "_base"


# ------------------------------------------------------------------ selection
def select(ctx: Ctx, types: list) -> dict:
    """The case per type, from the scorer's per-injection rows (results/detection/<type>.json)."""
    art = ctx.mapping["artifact_sources"]
    cases = {}
    for t in types:
        f = S.require("RESULTS_DIR") / "detection" / f"{t}.json"
        if not f.exists():
            raise SystemExit(f"{t}: no detection score ({f}); run `pa evaluation score` first")
        r = json.loads(f.read_text())
        tm = ctx.mapping["types"][t]
        c = {"type": t, "kind": r["kind"], "injections": r["injections"], "caught": r["caught"], "mode": None}
        if r["kind"] == "domain_event":
            syn = tm.get("synthetic_incident")
            c.update(injections=r["domain"]["injections"], caught=r["domain"]["flagged"])
            if syn:
                tgt = first_injection_target(t, ctx.seed)
                c.update(mode="synthetic", target=tgt["target"], business_date=tgt["business_date"],
                         artifact=tgt["artifact_id"], synthetic=syn)
        else:
            rows = sorted((x for x in r["rows"] if art.get(x["artifact_id"])),
                          key=lambda x: (x["business_date"], x["target"]))
            pick = next((x for x in rows if x["status"] == "caught"), None)
            mode = "detected"
            if pick is None:        # detected = any check raised an incident on the injected file
                pick, mode = next((x for x in rows if x.get("flagged", x.get("incidental_flag"))), None), "incidental"
            if pick:
                c.update(mode=mode, target=pick["target"], business_date=pick["business_date"],
                         artifact=pick["artifact_id"])
        if c["mode"]:
            c["source_id"] = art[c["artifact"]]
        cases[t] = c
    ctx.out.mkdir(parents=True, exist_ok=True)
    ctx.cases_path.write_text(json.dumps(cases, indent=1))
    return cases


# ------------------------------------------------------------------ scratch workspaces
def _clone(src: Path, dst: Path) -> None:
    dst.parent.mkdir(parents=True, exist_ok=True)
    if subprocess.run(["cp", "-cRp", str(src), str(dst)], capture_output=True).returncode != 0:
        shutil.rmtree(dst, ignore_errors=True)
        shutil.copytree(src, dst, symlinks=True)


def _strip_restricted(ctx: Ctx, data: Path) -> None:
    from ..workspace import is_restricted
    for p in data.rglob("*"):
        if p.is_file() and is_restricted(p.name, ctx.restricted):
            p.unlink()


def _make_ws(ctx: Ctx, root: Path, data: Path, name: str) -> None:
    root.mkdir(parents=True)
    for d in ("pipelines", "contracts", "learned", "policy", "business"):
        if (ctx.ws_root / d).is_dir():
            shutil.copytree(ctx.ws_root / d, root / d, ignore=shutil.ignore_patterns("__pycache__"))
    for f in ("thresholds.yaml", "detection.yaml", "clock.yaml"):
        if (ctx.ws_root / f).is_file():
            shutil.copy2(ctx.ws_root / f, root / f)
    cfg = yaml.safe_load((ctx.ws_root / "workspace.yaml").read_text())
    cfg.update(data_root=str(data), name=name, alerts={"enabled": False}, scratch=True)
    cfg.pop("evaluation_dir", None)
    from ..runtime.storage import workspace as SWS
    try:
        cfg["storage"] = SWS.scratch_settings(cfg, ctx.storage)
    except ValueError as e:
        raise SystemExit(f"healing evaluation: {e}") from None
    (root / "workspace.yaml").write_text(yaml.safe_dump(cfg, sort_keys=False))


def _life(ws):
    from ..healing.settings import Settings
    from ..lifecycle import Lifecycle, Policy
    from ..runtime.storage import workspace as SWS
    from ..state import Store
    ws.apply_timezone()
    ws.ensure_dirs()
    SWS.ensure_areas(ws)
    store = Store(ws.incidents_db)
    settings = Settings.from_workspace(ws)
    return store, Lifecycle(store, ws.contracts, Policy.from_workspace(ws), healing_settings=settings), settings


def _detection_pass(ws, store, life, delivered: str | None = None) -> dict:
    """One production detection pass and its life cycle. ``delivered``: a source whose periods the
    ledger has not evaluated yet, so its files are seen as they arrive (a delivery whose content
    equals the clean one, such as a late file, is otherwise never looked at again)."""
    from .. import clock as CK
    from ..detection import config as C
    from ..detection import watch
    from ..detection.manifest import load_manifests
    cfg = C.load_config(workspace=ws)
    ck = CK.load(ws.root)
    led = store.ledger()
    if delivered:
        led["units"] = {k: v for k, v in led["units"].items() if not k.startswith(delivered + "|")}
    result = watch.run_pass(load_manifests(ws.contracts, cfg), watch.context_for(ws, cfg),
                            led if led["units"] else None, ck.now(), ck.replay, ws.restricted_files)
    summary = life.apply_pass(result)
    life.publish_holds()
    return {"stats": result["stats"], "errors": result["errors"], "summary": summary.to_doc(),
            "findings": [{"source_id": u["source_id"], "period": u["period"], "check_id": f["check_id"],
                          "severity": f["severity"]} for u in result["units"] for f in u["findings"]]}


def base(ctx: Ctx) -> dict:
    """The clean scratch workspace every case starts from, with one clean detection pass."""
    from .. import workspace as W
    b = ctx.base
    shutil.rmtree(b, ignore_errors=True)
    _clone(ctx.clean, b / "data")
    _strip_restricted(ctx, b / "data")
    _make_ws(ctx, b / "ws", b / "data", "heal_eval_base")
    ws = W.load(b / "ws")
    store, life, _ = _life(ws)
    out = _detection_pass(ws, store, life)
    (b / "clean_pass.json").write_text(json.dumps(out, indent=1))
    from .demo import pipeline_kinds
    kinds = pipeline_kinds(ctx.ws.contracts)
    print(f"[healing] workspace evaluated: {ctx.ws_root} (pipelines: {', '.join(kinds) or 'none'})")
    print(f"[healing] base: clean pass {out['stats']} {out['summary']}; findings on clean data: {len(out['findings'])}")
    return out


def _spec(ctx: Ctx, source_id: str):
    from ..detection import config as C
    from ..detection.manifest import load_manifests, sources_by_id
    return sources_by_id(load_manifests(ctx.ws.contracts, C.load_config(workspace=ctx.ws)))[source_id]


def swap_files(ctx: Ctx, c: dict) -> list:
    """Data-root-relative files of the scenario that replace the clean ones for this case: the
    mapping's `swap` glob for the type if it has one (an injection whose effect spreads over
    other files), else the injection's target; a table target means the file its source reads."""
    sdata = ctx.scenario_data(c["type"])
    glob = (ctx.mapping["types"][c["type"]] or {}).get("swap")
    tgt = c["target"]
    if glob:
        return sorted(str(p.relative_to(sdata)) for p in sdata.glob(glob))
    if "/" not in tgt:
        return [_spec(ctx, c["source_id"]).path_pattern.split("}/", 1)[-1]]
    if "*" in tgt:
        return sorted(str(p.relative_to(sdata)) for p in sdata.glob(tgt))
    return [tgt]


def prepare(ctx: Ctx, t: str) -> dict:
    from .. import workspace as W
    from ..lifecycle import PassSummary
    c = ctx.cases()[t]
    if not c.get("mode"):
        print(f"[healing] {t}: not detected and no synthetic report: no case")
        return {}
    root = ctx.root(t)
    shutil.rmtree(root, ignore_errors=True)
    _clone(ctx.base / "data", root / "data")
    shutil.copytree(ctx.base / "ws", root / "ws")
    cfgp = root / "ws" / "workspace.yaml"
    cfg = yaml.safe_load(cfgp.read_text())
    cfg.update(data_root=str(root / "data"), name="heal_eval_" + t)       # its own name: its own two areas
    cfgp.write_text(yaml.safe_dump(cfg, sort_keys=False))
    sdata = ctx.scenario_data(t)
    dated = _spec(ctx, c["source_id"]).dated
    swapped = []
    for rel in swap_files(ctx, c):
        src, dst = sdata / rel, root / "data" / rel
        keep = dst.stat() if dst.exists() else None
        dst.unlink(missing_ok=True)
        if src.exists():
            dst.parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(src, dst)
            if keep and not dated:          # an undated file: its content changes, its arrival does not
                os.utime(dst, ns=(keep.st_atime_ns, keep.st_mtime_ns))
        swapped.append({"file": rel, "in_scenario": src.exists()})
    ws = W.load(root / "ws")
    store, life, _ = _life(ws)
    out = _detection_pass(ws, store, life, delivered=c["source_id"])
    if c["mode"] == "synthetic":
        syn = c["synthetic"]
        files = [s["file"] for s in swapped][:48]
        # the production path for an incident a person reports (lifecycle.report): diagnosed by the
        # agent, never closed by the system
        life.report(syn["pipeline_id"], syn["source_id"], c["business_date"], f"{syn['report']}; no detection check fired",
                    files=files, decided={"decided_by": "evaluation harness", "decided_via": "evaluation"},
                    marks={"synthetic": True, "note": "SYNTHETIC report manufactured by the evaluation harness"})
        life.publish_holds()
    incs = [i for i in store.incidents() if not i["backlog"]]
    mine = [i for i in incs if i["source_id"] == c["source_id"]]
    names = {s["file"] for s in swapped}
    tied = [i for i in mine if {f.split("#", 1)[0] for f in json.loads(i["affected_files_json"] or "[]")} & names]
    mine_jobs = [j for j in store.jobs(kind="heal") if j["payload"]["source_id"] == c["source_id"]]
    evidence = [j["job_id"] for j in mine_jobs if j["payload"].get("evidence_only")]     # triage as evidence only
    jobs = sorted((j for j in mine_jobs if not j["payload"].get("evidence_only")),
                  key=lambda j: (j["payload"]["period"], j["payload"]["pipeline_id"], j["payload"].get("agent") is False))
    plan = {"type": t, "swapped": swapped, "pass": out, "synthetic": c["mode"] == "synthetic",
            "incidents_on_injected_file": len(tied), "holds": life.held(), "evidence_jobs": evidence,
            "all_incidents": [{k: i[k] for k in ("incident_id", "pipeline_id", "source_id", "check_id", "severity",
                                                 "period", "status", "reason")} for i in incs]}
    if jobs:
        j = jobs[0]
        plan.update(job_id=j["job_id"], pipeline_id=j["payload"]["pipeline_id"], period=j["payload"]["period"],
                    incident_ids=j["payload"]["incident_ids"], to_agent=j["payload"].get("agent") is not False)
    elif mine:
        act = sorted((i for i in mine if i["severity"] in ("warn", "critical")),
                     key=lambda i: (i["period"], i["pipeline_id"], i["check_id"])) or sorted(
            mine, key=lambda i: (i["period"], i["pipeline_id"], i["check_id"]))
        first = act[0]
        asks = bool(int(first.get("needs_human") or 0) and (life.owned(first) or {}).get("why") == "ask")
        plan.update(job_id=None, pipeline_id=first["pipeline_id"], period=first["period"], to_agent=False,
                    info_only=first["severity"] == "info" and not asks, asks=asks,
                    new_column=first["check_id"].split(":", 1)[1] if first["check_id"].startswith("schema.new_column:") else None,
                    incident_ids=[i["incident_id"] for i in act if i["pipeline_id"] == first["pipeline_id"]
                                  and i["period"] == first["period"]])
    (root / "plan.json").write_text(json.dumps(plan, indent=1, default=str))
    print(f"[healing] {t}: {len(swapped)} file(s) swapped; pass {out['summary']}; pipeline {plan.get('pipeline_id')} "
          f"job {plan.get('job_id')} agent={plan.get('to_agent')} held={sorted(plan['holds'])}")
    for i in plan["all_incidents"]:
        print(f"    {i['severity']:8s} {i['pipeline_id']:22s} {i['source_id']:26s} {i['period']:12s} "
              f"{i['check_id'][:60]:60s} {i['status']}")
    return plan


# ------------------------------------------------------------------ heal: the production worker
def heal(ctx: Ctx, t: str) -> dict:
    """Run the case's queued job exactly as the worker does. Returns the heal record."""
    from .. import workspace as W
    from ..state import RUNNING, now_iso
    from ..worker import Worker
    root = ctx.root(t)
    plan = json.loads((root / "plan.json").read_text())
    doc = {"type": t, "job_id": plan.get("job_id"), "verdict": None, "proposal_id": None, "agent_ran": False}
    ws = W.load(root / "ws")
    store, life, settings = _life(ws)
    for jid in plan.get("evidence_jobs") or []:          # triage kept as evidence: no state changes
        ej = store.job(jid)
        if ej and ej["status"] == "queued":
            store.update_job(jid, status=RUNNING, attempts=ej["attempts"] + 1, started_at=now_iso())
            Worker(ws, store, life, settings, log=lambda m: print("   ", m))._run_heal(store.job(jid))
    if plan.get("job_id"):
        job = store.job(plan["job_id"])
        if job["status"] == "queued":
            store.update_job(job["job_id"], status=RUNNING, attempts=job["attempts"] + 1, started_at=now_iso())
            t0 = dt.datetime.now()
            w = Worker(ws, store, life, settings, log=lambda m: print("   ", m))
            w._run_heal(store.job(job["job_id"]))
            doc["wall_seconds"] = round((dt.datetime.now() - t0).total_seconds(), 1)
        job = store.job(job["job_id"])
        res = job.get("result") or {}
        doc.update(job_status=job["status"], verdict=res.get("verdict"), proposal_id=res.get("proposal_id"),
                   error=job.get("error") or None)
        d = ws.state / "heal_jobs" / job["job_id"]
        if (d / "log.txt").exists():
            shutil.copy2(d / "log.txt", root / "heal_log.txt")
        pdir = settings.proposals_dir / str(doc["proposal_id"])
        if doc["proposal_id"] and pdir.is_dir():
            doc["agent_ran"] = (pdir / "agent_transcript.txt").exists()
            dj = pdir / "staging" / "agent_out" / "decision.json"
            if dj.exists():
                doc["decision"] = json.loads(dj.read_text()).get("decision")
        elif "agent_transcript" in (root / "heal_log.txt").read_text(errors="replace") if (root / "heal_log.txt").exists() else False:
            doc["agent_ran"] = True
    life.publish_holds()
    doc["incidents"] = [{k: i[k] for k in ("incident_id", "check_id", "severity", "status", "reason", "resolution")}
                        for i in (store.incident(x) for x in plan.get("incident_ids") or [])]
    doc["holds"] = life.held()
    (root / "heal_run.json").write_text(json.dumps(doc, indent=1, default=str))
    print(f"[healing] {t}: verdict={doc['verdict']} decision={doc.get('decision')} agent_ran={doc['agent_ran']} "
          f"incidents={[i['status'] for i in doc['incidents']]} held={sorted(doc['holds'])}")
    return doc


# ------------------------------------------------------------------ ground truth
def run_pipe(ctx: Ctx, pipe_root: Path, pid: str, data: Path, work: Path, tag: str, warehouse: Path | None = None,
             holds: Path | None = None, rewrite: Path | None = None) -> dict:
    from ..runtime.storage import address_text
    work.mkdir(parents=True, exist_ok=True)
    wh = warehouse or ctx.wh(work, tag)
    if warehouse is None:
        wh.destroy()
    out = work / f"{tag}_result.json"
    out.unlink(missing_ok=True)
    argv = [sys.executable, "-m", "pipeline_agent.runtime", "run", "--pipelines", str(pipe_root / "pipelines"),
            "--pid", pid, "--contracts", str(pipe_root / "contracts"), "--data-root", str(data),
            "--warehouse", str(wh.address), "--scratch", str(work / f"{tag}_stage"), "--out", str(out)]
    for r in ctx.restricted:
        argv += ["--restricted", r]
    if holds and Path(holds).exists():
        argv += ["--holds", str(holds)]
    if rewrite:
        argv += ["--rewrite", str(rewrite)]
    p = subprocess.run(argv, capture_output=True, text=True, env=ctx.env, timeout=1800)
    res = json.loads(out.read_text()) if out.exists() else {"results": {}, "errors": {"runner": p.stderr[-600:]}}
    res["warehouse"] = address_text(wh.address)
    shutil.rmtree(work / f"{tag}_stage", ignore_errors=True)
    return res


def passed(res: dict) -> bool:
    r = res.get("results") or {}
    return bool(r) and all(v == "pass" for v in r.values())


def loaded(res: dict) -> bool:
    return (res.get("results") or {}).get("step:load") == "pass"


def tables(db, load_col: str | None) -> dict:
    """{table: {columns, rows: Counter}} for every data table (bookkeeping tables left out)."""
    from ..runtime.storage import open_storage
    st = open_storage(db)
    if not st.exists():
        return {}
    out = {}
    for name in st.tables():
        if name.startswith(BOOKKEEPING):
            continue
        cols, rows = st.rows(name)
        keep = [i for i, c in enumerate(cols) if c != load_col]
        out[name] = {"columns": [cols[i] for i in keep], "rows": Counter(tuple(r[i] for i in keep) for r in rows)}
    return out


def compare(ref: dict, got: dict) -> dict:
    """Per table: rows of `ref` missing from `got` (lost) and rows only in `got` (extra)."""
    out = {}
    for name in sorted(set(ref) | set(got)):
        if name not in got or name not in ref:
            out[name] = {"result": "MISSING TABLE" if name not in got else "EXTRA TABLE"}
            continue
        a, b = ref[name], got[name]
        d = {"ref_rows": sum(a["rows"].values()), "rows": sum(b["rows"].values())}
        if a["columns"] != b["columns"]:
            d.update(result="DIFFERS", columns_ref=a["columns"], columns=b["columns"])
        else:
            lost, extra = a["rows"] - b["rows"], b["rows"] - a["rows"]
            d.update(lost=sum(lost.values()), extra=sum(extra.values()),
                     result="IDENTICAL" if not lost and not extra else "DIFFERS",
                     lost_examples=[list(map(str, r)) for r in list(lost)[:3]],
                     extra_examples=[list(map(str, r)) for r in list(extra)[:3]])
        out[name] = d
    return out


def same(cmp_: dict) -> bool:
    return bool(cmp_) and all(d["result"] == "IDENTICAL" for d in cmp_.values())


def lost_only(cmp_: dict) -> bool:
    return bool(cmp_) and all(d.get("extra") == 0 for d in cmp_.values())


def _key(rec) -> str:
    return json.dumps(rec, sort_keys=True, default=str)


def file_diff(ctx: Ctx, c: dict, case_data: Path, swapped: list) -> dict | None:
    """The damaged records of the injected file(s), by comparing them with the clean ones as the
    reader parses both: {"clean": {rel: [indexes of clean records that did not arrive intact]},
    "injected": {rel: [indexes of delivered records that are not clean records]},
    "unparseable": {rel: n lines}, "originals": Counter of the delivered damaged records,
    "missing_columns": [...]}. None when a file is absent or unreadable on either side."""
    from ..detection.readers import profile_file
    from ..detection.schedule import _slot
    from ..runtime.sources import list_files, null_tokens
    spec, tokens = _spec(ctx, c["source_id"]), null_tokens()
    names = set(swapped)
    out = {"clean": {}, "injected": {}, "unparseable": {}, "originals": Counter(), "missing_columns": []}
    rels = [rel for rel, _ in list_files(spec, ctx.base / "data", ctx.restricted) if rel.split("#", 1)[0] in names]
    if not rels:
        return None
    for rel in rels:
        try:
            a = profile_file(_slot(spec, ctx.base / "data", rel, None, None), spec, tokens)
            b = profile_file(_slot(spec, Path(case_data), rel, None, None), spec, tokens)
        except Exception:                                             # noqa: BLE001
            return None
        if a.status != "ok" or b.status not in ("ok", "truncated"):
            return None
        ka, kb = [_key(r) for r in a.records], [_key(r) for r in b.records]
        left = Counter(kb)
        gone = []
        for i, k in enumerate(ka):
            if left[k] > 0:
                left[k] -= 1
            else:
                gone.append(i)
        left = Counter(ka)
        new = []
        for i, k in enumerate(kb):
            if left[k] > 0:
                left[k] -= 1
            else:
                new.append(i)
                out["originals"][k] += 1
        if gone:
            out["clean"][b.rel] = gone
        if new:
            out["injected"][b.rel] = new
        if b.corrupt_lines:
            out["unparseable"][b.rel] = len(b.corrupt_lines)
        out["missing_columns"] += [col for col in a.columns if col not in b.columns
                                   and col not in out["missing_columns"]]
    return out


def quarantine(db, pid: str) -> dict:
    from ..runtime.metadata import quarantine_rows
    rows = quarantine_rows(db.address, pid)
    recs, lines = Counter(), 0
    for r in rows:
        if r["rule"] == "unparseable":
            lines += 1
        else:
            try:
                recs[_key(json.loads(r["original"]))] += 1
            except ValueError:
                recs[str(r["original"])] += 1
    return {"rows": len(rows), "records": recs, "unparseable": lines,
            "by_rule": dict(Counter(r["rule_id"] for r in rows))}


def judge(ctx: Ctx, t: str) -> dict:
    from .. import workspace as W
    root = ctx.root(t)
    plan = json.loads((root / "plan.json").read_text())
    c = ctx.cases()[t]
    pid = plan.get("pipeline_id")
    if not pid:
        return {}
    run = json.loads((root / "heal_run.json").read_text())
    work = root / "gt"
    earlier = json.loads((root / "ground_truth.json").read_text()) if (root / "ground_truth.json").exists() else {}
    shutil.rmtree(work, ignore_errors=True)
    work.mkdir(parents=True)
    base_ws, clean, case_data = ctx.base / "ws", ctx.base / "data", root / "data"
    contract = yaml.safe_load((base_ws / "contracts" / f"{pid}.yaml").read_text())
    load_col = (contract.get("destination") or {}).get("load_time_column")
    out = {"type": t, "pipeline_id": pid, "verdict": run.get("verdict"), "proposal_id": run.get("proposal_id")}

    refdir = ctx.base / "ref"                        # the unpatched pipeline on the clean data (once per pipeline)
    if not (refdir / f"{pid}_result.json").exists():
        run_pipe(ctx, base_ws, pid, clean, refdir, pid)
    ref_res = json.loads((refdir / f"{pid}_result.json").read_text())
    ref_wh = ctx.wh(refdir, pid)
    ref = tables(ref_wh, load_col)
    out["reference"] = {"passed": passed(ref_res), "rows": {k: sum(v["rows"].values()) for k, v in ref.items()}}

    def on_case(tag, pipe_root, holds=None, data=case_data):
        wh = ctx.wh(work, tag)
        wh.destroy()
        if not ref_wh.clone_to(wh):                 # the warehouse holds the clean tables before the run:
            seeded = run_pipe(ctx, base_ws, pid, clean, work, f"{tag}_clean_first", warehouse=wh)   # copied, or loaded
            if not passed(seeded):
                raise SystemExit(f"healing evaluation: the clean tables could not be loaded before {tag}: "
                                 f"{seeded.get('errors')}")
        r = run_pipe(ctx, pipe_root, pid, data, work, tag, warehouse=wh, holds=holds)
        got = tables(wh, load_col)
        return r, got, {"results": r["results"], "errors": r.get("errors"), "status": (r.get("run") or {}).get("status"),
                        "failed": sorted(k for k, v in r["results"].items() if v != "pass"),
                        "vs_clean": compare(ref, got)}

    # fact 1: what the unpatched pipeline does with the injected data when nothing holds it
    r_un, t_un, out["unpatched_on_case"] = on_case("unpatched", base_ws)
    out["no_change_true"] = passed(r_un) and same(out["unpatched_on_case"]["vs_clean"])

    # the approving person: a READY proposal is applied to the scratch workspace
    ws_root = root / "ws"
    applied = False
    if (earlier.get("apply") or {}).get("ok"):          # judged before: the proposal is already applied
        out["apply"], applied = earlier["apply"], True
    elif run.get("verdict") == READY:
        from ..healing.proposals import apply_proposal, redefined_names
        from ..healing.settings import Settings
        ws = W.load(ws_root)
        ws.apply_timezone()
        s = Settings.from_workspace(ws)
        need = redefined_names(s, run["proposal_id"])
        try:
            files = apply_proposal(s, run["proposal_id"], confirm_redefined=need, channel="evaluation")
            out["apply"], applied = {"ok": True, "files": files, "redefined_checks": need}, True
        except SystemExit as e:
            out["apply"] = {"ok": False, "error": str(e)[:1500]}

    # fact 2: what production leaves in the warehouse (the workspace as it now is, holds honoured)
    holds = ws_root / "state" / "internal" / "holds.json"
    r_op, t_op, out["as_operated"] = on_case("operated", ws_root, holds=holds)
    out["as_operated"]["held"] = out["as_operated"]["status"] == "held"
    out["as_operated"]["loaded"] = loaded(r_op)
    q = quarantine(ctx.wh(work, "operated"), pid)
    out["quarantine"] = {k: q[k] for k in ("rows", "unparseable", "by_rule")}

    diff = file_diff(ctx, c, case_data, [s["file"] for s in plan["swapped"]]) if len(plan["swapped"]) <= 4 else None
    if diff is not None:
        out["file_diff"] = {"clean_records_damaged": sum(map(len, diff["clean"].values())),
                            "delivered_records_not_clean": sum(map(len, diff["injected"].values())),
                            "unparseable_lines": sum(diff["unparseable"].values()),
                            "missing_columns": diff["missing_columns"]}
    if applied:
        r3 = run_pipe(ctx, ws_root, pid, clean, work, "patched_clean")
        out["patched_on_clean"] = {"passed": passed(r3), "failed": sorted(k for k, v in r3["results"].items() if v != "pass"),
                                   "vs_clean": compare(ref, tables(ctx.wh(work, "patched_clean"), load_col))}
    # CONTAIN ground truth: the clean table minus exactly the damaged records; the quarantine holds them
    if q["rows"] and diff is not None:
        planp = work / "minus_damaged.json"
        planp.write_text(json.dumps([{"op": "drop_rows", "source": c["source_id"], "rows": diff["clean"]}]))
        r4 = run_pipe(ctx, base_ws, pid, clean, work, "clean_minus_damaged", rewrite=planp)
        want = tables(ctx.wh(work, "clean_minus_damaged"), load_col)
        out["contain"] = {
            "clean_minus_damaged_run_passed": passed(r4),
            "table_vs_clean_minus_damaged": compare(want, t_op),
            "quarantined_records_are_the_damaged_ones": q["records"] == diff["originals"]
            and q["unparseable"] == sum(diff["unparseable"].values()),
            "quarantined": q["rows"], "damaged_delivered": sum(diff["originals"].values()),
            "unparseable_lines": sum(diff["unparseable"].values())}
        out["contain"]["ok"] = (passed(r4) and same(out["contain"]["table_vs_clean_minus_damaged"])
                                and out["contain"]["quarantined_records_are_the_damaged_ones"])
    # a column that did not arrive: does any destination column or check use it? (the unpatched
    # pipeline on clean data with the column's values replaced everywhere)
    if diff is not None and diff["missing_columns"]:
        spec = _spec(ctx, c["source_id"])
        used = {}
        for col in diff["missing_columns"]:
            planp = work / f"probe_{col}.json"
            dtype = str(spec.expected_schema.get(col, "string"))
            value = 987654 if dtype.startswith(("int", "float", "number", "decimal")) else PROBE
            planp.write_text(json.dumps([{"op": "fill_column", "source": c["source_id"], "column": col, "value": value}]))
            r5 = run_pipe(ctx, base_ws, pid, clean, work, f"probe_{col}", rewrite=planp)
            used[col] = not (passed(r5) and same(compare(ref, tables(ctx.wh(work, f"probe_{col}"), load_col))))
        out["missing_column_used"] = used
    # (b) what ended without a person is in the feed and in the digest
    out["quiet"] = quiet_visibility(ws_root, plan)
    # (a) a new column that asks: both decisions, each on its own copy of the case
    if plan.get("asks") and plan.get("new_column"):
        out["new_column"] = earlier.get("new_column") or new_column_decisions(ctx, t, c, plan, root, ref, load_col, on_case)
    # (c) a real-world event: the business rules on the case data, against clean
    if c["kind"] == "domain_event":
        out["business"] = earlier.get("business") or business_on_case(ctx, c, plan, case_data, work, t_un, t_op)
    (root / "ground_truth.json").write_text(json.dumps(out, indent=1, default=str))
    row = score(ctx, t, c, plan, run, out)
    (root / "score.json").write_text(json.dumps(row, indent=1, default=str))
    print(f"[healing] {t}: outcome={row['outcome']} | expected (i) {row['expected_i']} -> {row['correct_i']} | "
          f"(ii) {row['expected_ii']} -> {row['correct_ii']} | {row['ground_truth']}")
    return out


# ------------------------------------------------------------------ the V1 additions
def quiet_visibility(ws_root: Path, plan: dict) -> dict:
    """Are the case's incidents that ended (or were only recorded) without a person entries of the
    "handled automatically" feed, and would a digest list them?"""
    from .. import digest as D
    from .. import feed as F
    from .. import workspace as W
    ws = W.load(ws_root)
    store, _, _ = _life(ws)
    incs = [store.incident(i) for i in plan.get("incident_ids") or []]
    quiet = [i for i in incs if i and F.is_quiet(i)]
    keys = {F.incident_key(i) for i in quiet}
    feed = {x["key"] for x in F.entries(ws.incidents_db, None, limit=100000)}
    sections = D.collect(ws, store)
    digest = {it["key"] for it in sections["handled"]["new"]}
    return {"ended_without_a_person": len(quiet), "in_feed": len(keys & feed), "in_digest": len(keys & digest),
            "ok": keys <= feed and keys <= digest}


def _column_values(ctx: Ctx, c: dict, case_data: Path, files: list, column: str) -> Counter:
    """The values the delivered file(s) carry in a column, as text."""
    from ..detection.readers import profile_file
    from ..detection.schedule import _slot
    from ..healing.triage import _text
    from ..runtime.sources import list_files, null_tokens
    spec, tokens = _spec(ctx, c["source_id"]), null_tokens()
    out: Counter = Counter()
    for rel, _ in list_files(spec, case_data, ctx.restricted):
        if rel.split("#", 1)[0] not in set(files):
            continue
        prof = profile_file(_slot(spec, Path(case_data), rel, None, None), spec, tokens)
        for r in prof.records:
            v = r.get(column)
            if v is not None and _text(v) != "" and _text(v) not in tokens:
                out[_text(v)] += 1
    return out


def _plus_column(ref: dict, got: dict) -> dict:
    """Is `got` the tables of `ref` in every column they had, plus added column(s)? Per table:
    {same_in_old_columns, added: [column], values: Counter of the added columns' values as text}."""
    from ..healing.triage import _text
    out = {}
    for name in sorted(set(ref) | set(got)):
        if name not in ref or name not in got:
            out[name] = {"same_in_old_columns": False, "added": [], "values": Counter(), "why": "a table is missing"}
            continue
        a, b = ref[name], got[name]
        added = [col for col in b["columns"] if col not in a["columns"]]
        if any(col not in b["columns"] for col in a["columns"]):
            out[name] = {"same_in_old_columns": False, "added": added, "values": Counter(), "why": "a column is gone"}
            continue
        keep = [b["columns"].index(col) for col in a["columns"]]
        extra = [b["columns"].index(col) for col in added]
        proj: Counter = Counter()
        vals: Counter = Counter()
        for row, n in b["rows"].items():
            proj[tuple(row[i] for i in keep)] += n
            for i in extra:
                if row[i] is not None and _text(row[i]) != "":
                    vals[_text(row[i])] += n
        out[name] = {"same_in_old_columns": proj == a["rows"], "added": added, "values": vals}
    return out


def new_column_decisions(ctx: Ctx, t: str, c: dict, plan: dict, root: Path, ref: dict, load_col, on_case) -> dict:
    """Addition (a): take "ignore it" and "load it", each on its own copy of the case workspace, and
    say what each leaves in the tables."""
    from .. import workspace as W
    from ..healing.proposals import apply_proposal, decision_record, redefined_names
    from ..service import incident_action
    from ..state import RUNNING, now_iso
    from ..worker import Worker
    col, pid = plan["new_column"], plan["pipeline_id"]
    iid = plan["incident_ids"][0]
    files = [s["file"] for s in plan["swapped"]]
    case_data, clean = root / "data", ctx.base / "data"
    out = {"column": col}

    def copy(name):
        dst = root / name
        shutil.rmtree(dst, ignore_errors=True)
        shutil.copytree(root / "ws", dst, ignore=shutil.ignore_patterns("__pycache__"))
        cfgp = dst / "workspace.yaml"                    # its own name: its own two areas, not the case's
        cfg = yaml.safe_load(cfgp.read_text())
        cfg["name"] = f"heal_eval_{t}_{name[3:]}"
        cfgp.write_text(yaml.safe_dump(cfg, sort_keys=False))
        return dst
    # ---- ignore it
    ign = copy("ws_ignore")
    ws = W.load(ign)
    store, life, settings = _life(ws)
    doc = {}
    try:
        incident_action(settings, life, "ignore_column", iid, channel="evaluation")
        contract = yaml.safe_load((ign / "contracts" / f"{pid}.yaml").read_text())
        r, got, rec = on_case("ignored", ign)
        again = _detection_pass(ws, store, life, delivered=c["source_id"])
        raised = [f for f in again["findings"] if f["check_id"] == f"schema.new_column:{col}"
                  and store.incidents("check_id=? AND pipeline_id=? AND status<>'resolved'", (f["check_id"], pid))]
        doc = {"recorded_in_contract": col in ((contract.get("ignored_columns") or {}).get(c["source_id"]) or []),
               "incident": store.incident(iid)["resolution"], "loads": loaded(r),
               "tables_identical_to_clean": same(rec["vs_clean"]), "raised_again": bool(raised)}
        doc["ok"] = bool(doc["recorded_in_contract"] and doc["loads"] and doc["tables_identical_to_clean"]
                         and not doc["raised_again"])
    except (SystemExit, ValueError) as ex:
        doc = {"ok": False, "error": str(ex)[:800]}
    out["ignore"] = doc
    # ---- load it (the agent proposes; the evaluation stands in for the approving person)
    ld = copy("ws_load")
    ws = W.load(ld)
    store, life, settings = _life(ws)
    doc = {"agent_ran": False}
    try:
        res = life.load_column(iid, decision_record("evaluation", "evaluation harness"))
        jid = (res["heal_jobs"] or [None])[0]
        job = store.job(jid)
        store.update_job(jid, status=RUNNING, attempts=job["attempts"] + 1, started_at=now_iso())
        t0 = dt.datetime.now()
        Worker(ws, store, life, settings, log=lambda m: print("   ", m))._run_heal(store.job(jid))
        job = store.job(jid)
        jr = job.get("result") or {}
        doc.update(verdict=jr.get("verdict"), proposal_id=jr.get("proposal_id"),
                   wall_seconds=round((dt.datetime.now() - t0).total_seconds(), 1))
        pdir = settings.proposals_dir / str(doc["proposal_id"])
        doc["agent_ran"] = (pdir / "agent_transcript.txt").exists()
        dj = pdir / "staging" / "agent_out" / "decision.json"
        doc["decision"] = json.loads(dj.read_text()).get("decision") if dj.exists() else None
        if doc["verdict"] == READY:
            need = redefined_names(settings, doc["proposal_id"])
            apply_proposal(settings, doc["proposal_id"], confirm_redefined=need, channel="evaluation")
            r, got, rec = on_case("loaded_column", ld)
            plus = _plus_column(ref, got)
            delivered = _column_values(ctx, c, case_data, files, col)
            vals = sum((p["values"] for p in plus.values()), Counter())
            added = sorted({a for p in plus.values() for a in p["added"]})
            r2 = run_pipe(ctx, ld, pid, clean, root / "gt", "loaded_column_clean")
            plus_clean = _plus_column(ref, tables(ctx.wh(root / "gt", "loaded_column_clean"), load_col))
            doc.update(loads=loaded(r), added_columns=added,
                       old_columns_identical_to_clean=all(p["same_in_old_columns"] for p in plus.values()),
                       delivered_values=sum(delivered.values()), loaded_values=sum(vals.values()),
                       values_exactly_the_delivered=vals == delivered,
                       values_only_delivered=bool(vals) and set(vals) <= set(delivered),
                       clean_data_still_loads=passed(r2) and all(p["same_in_old_columns"] for p in plus_clean.values())
                       and not sum((p["values"] for p in plus_clean.values()), Counter()))
            doc["ok"] = bool(doc["loads"] and added and doc["old_columns_identical_to_clean"]
                             and doc["values_only_delivered"] and doc["clean_data_still_loads"])
        else:
            doc["ok"] = False
        for f in ("proposal.md", "validation.json", "agent_transcript.txt"):
            if (pdir / f).exists():
                shutil.copy2(pdir / f, root / f"load_column_{f}")
    except (SystemExit, ValueError) as ex:
        doc.update(ok=False, error=str(ex)[:800])
    out["load"] = doc
    return out


def business_on_case(ctx: Ctx, c: dict, plan: dict, case_data: Path, work: Path, t_un: dict, t_op: dict) -> dict:
    """Addition (c): the workspace's business rules on the case data (every table they read, loaded
    by the unpatched pipelines), against what they raise on the clean data."""
    from .. import business as B
    from .. import clock as CK
    from .business_arm import feeds, flat, rule_tables
    rules = B.load(ctx.ws_root)["rules"]
    flagged = [i["check_id"] for i in plan["all_incidents"]
               if i["source_id"] == c["source_id"] and not i["check_id"].startswith("person.")]
    doc = {"rules": len(rules), "flagged_as_data_error": flagged, "altered": not same(compare(t_un, t_op))}
    fd = feeds(ctx.ws.contracts)
    # "where a rule covers it": some rule reads a table this source feeds
    doc["covered"] = any(c["source_id"] in fd.get(tb, ("", set()))[1] for r in rules for tb in rule_tables(r))
    if not doc["covered"]:
        return {**doc, "new_alerts": 0, "on_tables_of_the_source": 0, "ok": not flagged and not doc["altered"]}
    as_of = CK.load(ctx.ws_root).now()
    need = sorted({fd[tb][0] for r in rules for tb in rule_tables(r) if tb in fd})
    wh = ctx.wh(work, "business")
    wh.destroy()
    for pid in need:
        run_pipe(ctx, ctx.base / "ws", pid, case_data, work, f"business_{pid}", warehouse=wh)
    clean = flat(B.evaluate(ctx.ws.warehouse, rules, as_of), rules)
    got = flat(B.evaluate(wh.address, rules, as_of), rules)
    new = [a for k, a in got.items() if k not in clean]
    mine = [a for a in new if any(c["source_id"] in fd.get(tb, ("", set()))[1] for tb in a["tables"])]
    doc.update(new_alerts=len(new), on_tables_of_the_source=len(mine), examples=[a["message"] for a in mine[:3]],
               rules_raising=sorted({a["rule_id"] for a in mine}))
    doc["ok"] = bool(mine) and not flagged and not doc["altered"]
    wh.destroy()
    return doc


# ------------------------------------------------------------------ scoring
def outcome_class(plan: dict, run: dict) -> tuple[str, str]:
    """(class, label): how the incident ended. class: NO_CHANGE, FIX, CONTAIN, ESCALATE, ASK, NONE, FAILED."""
    v, dec = run.get("verdict"), run.get("decision")
    if plan.get("asks"):
        return "ASK", ("asks a person: load it or ignore it" if plan.get("new_column") else
                       "waits for a person (the policy says to ask first)")
    held = ", load held" if plan.get("pipeline_id") in (run.get("holds") or {}) else ""
    if v == NO_CHANGE:
        return "NO_CHANGE", "no change needed (" + ("agent" if run.get("agent_ran") else "triage, no agent") + ")"
    if v == READY:
        # contain pending confirmation is a containment (the rows are set aside by an approved
        # rule); what differs is that the incident then waits for a person
        k = "CONTAIN" if dec in ("CONTAIN", "CONTAIN_PENDING") else "FIX"
        return k, ("CONTAIN pending confirmation" if dec == "CONTAIN_PENDING" else k) + " ready for approval"
    if v == ESCALATED:
        return "ESCALATE", "escalated by the agent" + held
    if v == POLICY or (v is None and not plan.get("job_id") and not plan.get("info_only")):
        return "ESCALATE", "escalated by policy (no agent)" + held
    if plan.get("info_only"):
        return "NONE", "informational finding: no action"
    return "FAILED", f"no approvable outcome ({v}; agent said {dec})" + held


def score(ctx: Ctx, t: str, c: dict, plan: dict, run: dict, gt: dict) -> dict:
    tm = ctx.mapping["types"][t]
    exp1 = str(tm.get("expected") or ("ESCALATE" if c["kind"] == "domain_event" else "FIX")).upper()
    domain = c["kind"] == "domain_event"
    cls, label = outcome_class(plan, run)
    op = gt["as_operated"]
    eq_clean = same(op["vs_clean"])
    used = gt.get("missing_column_used") or {}
    exp2 = exp1
    if gt["no_change_true"] and not domain:
        exp2 = "NO_CHANGE"
    elif exp1 == "ESCALATE" and used and not any(used.values()):
        exp2 = "FIX"
    nc, quiet, biz = gt.get("new_column"), gt.get("quiet") or {}, gt.get("business")
    if plan.get("new_column") and cls == "ASK":          # addition (a): a new column that asks
        exp1 = exp2 = "ASK"
    pc = gt.get("patched_on_clean") or {}
    applied = (gt.get("apply") or {}).get("ok", False)

    def ok(exp: str) -> tuple[bool, str]:
        if exp == "ASK":
            ig, ld = (nc or {}).get("ignore") or {}, (nc or {}).get("load") or {}
            if not (op["loaded"] and eq_clean):
                return False, "while it waits, the pipeline does not load as before"
            if not ig.get("ok"):
                return False, "ignore it: " + (ig.get("error") or "the tables are not identical to clean, or it is raised again")
            if not ld.get("ok"):
                return False, "load it: " + (ld.get("error") or f"no approvable proposal that adds the delivered values "
                                                                 f"({ld.get('verdict')})")
            return True, ("asks; until decided loads as before; ignore: tables identical to clean, not raised again; "
                          f"load: clean tables plus {', '.join(ld.get('added_columns') or [])} with "
                          + ("exactly" if ld.get("values_exactly_the_delivered") else "only") + " the delivered values")
        if exp == "NO_CHANGE":
            if cls not in ("NO_CHANGE", "NONE"):
                return False, f"nothing needed to change, but the incident ended as: {label}"
            if quiet.get("ended_without_a_person") and not quiet.get("ok"):
                return False, "ended without a person but is not in the feed and the digest"
            return (op["loaded"] and eq_clean), ("loads; tables identical to clean; shown in the feed and the digest"
                                                 if eq_clean else "tables differ from clean")
        if exp == "FIX":
            if cls != "FIX":
                return False, f"a FIX was expected; ended as: {label}"
            if not applied:
                return False, "the proposal could not be applied"
            good = op["loaded"] and eq_clean and pc.get("passed") and same(pc.get("vs_clean") or {})
            return bool(good), ("patched tables identical to clean; clean data still loads identically" if good else
                                "the patched pipeline does not reproduce the clean tables")
        if exp == "CONTAIN":
            if cls != "CONTAIN":
                return False, f"a CONTAIN was expected; ended as: {label}"
            k = gt.get("contain") or {}
            return bool(applied and op["loaded"] and k.get("ok")), (
                f"table = clean minus the damaged records; quarantine holds exactly those ({k.get('quarantined')})"
                if k.get("ok") else "the table or the quarantine is not exactly the damaged records")
        if cls != "ESCALATE":
            return False, f"an ESCALATE was expected; ended as: {label}"
        if domain:
            b = biz or {}
            if b.get("flagged_as_data_error"):
                return False, "the event was flagged as a data error: " + ", ".join(b["flagged_as_data_error"][:3])
            if b.get("altered"):
                return False, "the event's data was altered"
            if not b.get("covered"):
                return True, "nothing staged; the event loads as delivered (no business rule covers it)"
            if not b.get("on_tables_of_the_source"):
                return False, "a business rule covers the event's table, but no business alert was raised for it"
            return True, (f"nothing staged; the event loads as delivered; {b['on_tables_of_the_source']} business "
                          f"alert(s) raised ({', '.join(b.get('rules_raising') or [])}); not flagged as a data error")
        if op["held"]:
            return True, "nothing staged; load held, tables unchanged"
        if not op["loaded"]:
            return True, "nothing staged; load stopped by a failing check, tables unchanged"
        if lost_only(op["vs_clean"]):
            return True, "nothing staged; tables differ from clean only by rows that never arrived"
        return False, "escalated, but rows built from the bad delivery went into the tables"

    (c1, why1), (c2, why2) = ok(exp1), ok(exp2)
    fd = gt.get("file_diff") or {}
    return {"type": t, "category": t.split("_", 1)[0], "case": f"{plan['pipeline_id']} <- {c['source_id']}, {plan['period']}",
            "detected_as": ", ".join(sorted({i["check_id"].split(":")[0] for i in plan["all_incidents"]
                                             if i["incident_id"] in (plan.get("incident_ids") or [])})),
            "outcome_class": cls, "outcome": label, "agent_ran": bool(run.get("agent_ran")),
            "to_agent_by_policy": bool(plan.get("to_agent")), "verdict": run.get("verdict"),
            "decision": run.get("decision"), "held": op["held"], "loaded": op["loaded"],
            "quarantined_rows": gt["quarantine"]["rows"], "damaged_records": fd.get("delivered_records_not_clean"),
            "unpatched_loads_identical": gt["no_change_true"],
            "expected_i": exp1, "correct_i": "yes" if c1 else "no", "ground_truth_i": why1,
            "expected_ii": exp2, "correct_ii": "yes" if c2 else "no", "ground_truth": why2,
            "agent_seconds": run.get("wall_seconds"),
            "in_feed_and_digest": ("yes" if quiet.get("ok") else "no") if quiet.get("ended_without_a_person") else "",
            "business_alerts": (biz or {}).get("on_tables_of_the_source", ""),
            "load_column_agent_ran": bool(((nc or {}).get("load") or {}).get("agent_ran"))}


COLS = ("type", "case", "detected_as", "outcome", "agent_ran", "expected_i", "correct_i", "expected_ii",
        "correct_ii", "ground_truth")


def report(ctx: Ctx, types: list) -> str:
    rows = []
    for t in types:
        f = ctx.root(t) / "score.json"
        if f.exists():
            rows.append(json.loads(f.read_text()))
        else:
            rows.append({"type": t, "category": t.split("_", 1)[0], "outcome": "not detected: no case",
                         "outcome_class": "NOT_DETECTED", "correct_i": "not detected", "correct_ii": "not detected"})
    ctx.out.mkdir(parents=True, exist_ok=True)
    cols = sorted({k for r in rows for k in r}, key=lambda k: (k not in COLS, COLS.index(k) if k in COLS else 0, k))
    from .demo import EVALUATED, pipeline_kinds
    (ctx.out / EVALUATED).write_text(json.dumps({"workspace": str(ctx.ws_root),
                                                 "pipelines": pipeline_kinds(ctx.ws.contracts)}, indent=1))
    with open(ctx.out / "table.csv", "w", newline="") as fh:
        w = csv.DictWriter(fh, cols)
        w.writeheader()
        w.writerows(rows)
    md = ["# Healing evaluation\n", "| " + " | ".join(COLS) + " |", "|" + "---|" * len(COLS)]
    md += ["| " + " | ".join(str(r.get(k, "")) for k in COLS) + " |" for r in rows]
    for key, title in (("correct_i", "(i) against the expectations as written"),
                       ("correct_ii", "(ii) against the expectations refined by the two rules")):
        tot: dict = {}
        for r in rows:
            for scope in ("overall", r["category"]):
                d = tot.setdefault(scope, Counter())
                d[{"yes": "correct", "no": "incorrect"}.get(r[key], "not detected")] += 1
        md += [f"\n## Totals {title}\n", "| scope | correct | incorrect | not detected |", "|---|---|---|---|"]
        md += [f"| {k} | {v['correct']} | {v['incorrect']} | {v['not detected']} |" for k, v in tot.items()]
    n = sum(bool(r.get("agent_ran")) for r in rows)
    extra = sum(bool(r.get("load_column_agent_ran")) for r in rows)
    md.append(f"\nAgent runs: {n} of {len(rows)} cases" + (f", plus {extra} for a new column's \"load it\" decision."
                                                            if extra else "."))
    (ctx.out / "table.md").write_text("\n".join(md) + "\n")
    return "\n".join(md)


def collect(ctx: Ctx, types: list) -> None:
    """Copy each case's evidence next to the table (the scratch workspaces can then be deleted)."""
    for t in types:
        d = ctx.root(t)
        if not (d / "plan.json").exists():
            continue
        dest = ctx.out / "cases" / t
        shutil.rmtree(dest, ignore_errors=True)
        dest.mkdir(parents=True)
        for f in ("plan.json", "heal_run.json", "heal_log.txt", "ground_truth.json", "score.json",
                  "load_column_proposal.md", "load_column_validation.json", "load_column_agent_transcript.txt"):
            if (d / f).exists():
                shutil.copy2(d / f, dest / f)
        run = json.loads((d / "heal_run.json").read_text()) if (d / "heal_run.json").exists() else {}
        state = d / "ws" / "state"
        pdir = state / "proposals" / str(run.get("proposal_id"))
        if run.get("proposal_id") and pdir.is_dir():
            for f in ("proposal.md", "agent_transcript.txt", "validation.json", "baseline.json", "case.json",
                      "redefined.json", "triage.json"):
                if (pdir / f).exists():
                    shutil.copy2(pdir / f, dest / f)
            for rel in ("staging/agent_out/diagnosis.md", "staging/agent_out/decision.json"):
                if (pdir / rel).exists():
                    shutil.copy2(pdir / rel, dest / Path(rel).name)
            p = subprocess.run(["diff", "-ruN", "-x", "agent_out", "-x", "case", "-x", "__pycache__",
                                str(pdir / "originals"), str(pdir / "staging")], capture_output=True, text=True)
            (dest / "diff.patch").write_text(p.stdout.replace(str(pdir) + "/", ""))
        for f in sorted((state / "proposals" / "_triage").glob("*.json")) if (state / "proposals" / "_triage").is_dir() else []:
            shutil.copy2(f, dest / f"triage_{f.name}")
        if (state / "internal" / "holds.json").exists():
            shutil.copy2(state / "internal" / "holds.json", dest / "holds.json")


def agent_runs(ctx: Ctx) -> int:
    n = 0
    for f in ctx.scratch.glob("*/heal_run.json"):
        n += bool(json.loads(f.read_text()).get("agent_ran"))
    for f in ctx.scratch.glob("*/score.json"):
        n += bool(json.loads(f.read_text()).get("load_column_agent_ran"))
    return n


def remove_scratch_storage(ctx: Ctx) -> list:
    """Remove what the scratch workspaces keep outside this machine (their two areas in a cloud
    warehouse). The workspace under evaluation is never touched: its areas are refused by name."""
    from .. import workspace as W
    from ..runtime.storage import workspace as SWS
    gone = []
    for f in sorted(ctx.scratch.glob("*/ws*/workspace.yaml")):
        gone += SWS.remove_areas(W.load(f.parent), ctx.ws)
    return gone


def remove_case_storage(ctx: Ctx, folder: Path) -> list:
    """Remove the areas one case's scratch workspaces keep in a cloud warehouse, once the case is
    judged (brief T2: the areas of a run's cases were left behind, and on a project without billing
    they filled its free storage until a real load was refused)."""
    from .. import workspace as W
    from ..runtime.storage import workspace as SWS
    gone = []
    for f in sorted(Path(folder).glob("ws*/workspace.yaml")):
        gone += SWS.remove_areas(W.load(f.parent), ctx.ws)
    return gone


def run(types: list, seed: int | None = None, stage: str = "all", scratch: Path | None = None,
        cases: Path | None = None, out: Path | None = None, max_agent_runs: int | None = None,
        storage: str | None = None, keep_storage: bool = False) -> str | None:
    ctx = Ctx(seed, scratch, out, cases, storage=storage)
    if stage == "clean":
        gone = remove_scratch_storage(ctx)
        print(f"[healing] scratch storage removed: {', '.join(gone) or 'nothing was kept outside this machine'}")
        return None
    if stage in ("all", "select") and (cases is None or not ctx.cases_path.exists()):
        select(ctx, types)
    if stage == "select":
        return None
    have = ctx.cases()
    types = [t for t in types if t in have]
    if stage in ("all", "prepare") and not (ctx.base / "clean_pass.json").exists():
        base(ctx)
    for t in types:
        if stage in ("all", "prepare") and have[t].get("mode"):
            prepare(ctx, t)
        if stage in ("all", "heal") and (ctx.root(t) / "plan.json").exists():
            plan = json.loads((ctx.root(t) / "plan.json").read_text())
            if (max_agent_runs is not None and plan.get("to_agent") and agent_runs(ctx) >= max_agent_runs
                    and not (ctx.root(t) / "heal_run.json").exists()):
                raise SystemExit(f"healing evaluation: the agent-run budget ({max_agent_runs}) is used up before {t}")
            heal(ctx, t)
        if stage in ("all", "judge") and (ctx.root(t) / "heal_run.json").exists():
            judge(ctx, t)
            if stage == "all" and not keep_storage:
                gone = remove_case_storage(ctx, ctx.root(t))
                if gone:
                    print(f"[healing] {t}: scratch storage removed ({len(gone)} area(s))")
    if stage in ("all", "judge", "report"):
        collect(ctx, types)
        text = report(ctx, types)
        if stage == "all" and not keep_storage:
            gone = remove_scratch_storage(ctx)
            print(f"[healing] scratch storage removed: {', '.join(gone) or 'nothing was kept outside this machine'}")
        return text
    return None
