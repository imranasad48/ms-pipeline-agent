"""Healing arm: run the healing agent on one incident per scenario (LLM calls -> cost/turn summary).

Incident choice (deterministic): earliest business_date, then pipeline/source/check id, among
warn/critical incidents that are not environmental (run_health.*: about the live warehouse).
Proposals are written under results/healing_runs/ so evaluation never pollutes healing/proposals/.
"""
from __future__ import annotations

import datetime as dt
import io
import json
import sqlite3
import time
from contextlib import redirect_stdout
from pathlib import Path

import anyio

from . import settings as S
from .builder import scenario_dir
from .scorer import first_injection_target, load_mapping

EXPECTED_DOMAIN = "ESCALATED"
# The workspace's pipelines change whenever a human approves a heal, which would hand the agent an
# already-fixed pipeline. Evaluation therefore runs against a SNAPSHOT of the workspace's pipelines/
# and contracts/ taken from the WORKSPACE's git history: by default the last workspace commit
# before the earliest applied proposal (HEAD when none was applied), overlaid with files that are
# untracked in the workspace (pipelines not committed yet).
DEFAULT_PIPELINE_REF = None             # None: workspace_reference(); "" = the live workspace files
# A failure type whose injections detection can never see (a domain event in the data, not an
# error) gets a clearly-SYNTHETIC operator report on the pipeline/source its mapping entry names:
#   types: {<type>: {synthetic_incident: {pipeline_id: ..., source_id: ..., report: ...}}}
# (mapping.yaml; `report` is the operator's words, default: a generic "unusual values").


def synthetic_target(mapping: dict, failure_type: str):
    """(pipeline_id, source_id) of the type's synthetic incident, or None."""
    t = (mapping["types"].get(failure_type) or {}).get("synthetic_incident")
    return (t["pipeline_id"], t["source_id"],
            t.get("report", "operator flags unusual values in this file")) if t else None


LAYOUT = ("pipelines", "contracts")


def workspace_reference(ws_root: Path, records_dir: Path | None = None) -> str:
    """The workspace commit holding its pipelines before any heal: the last commit before the
    earliest applied proposal (proposals/index.json, `decided_at`), else HEAD."""
    import subprocess
    idx = Path(records_dir or Path(ws_root) / "proposals") / "index.json"
    try:
        entries = json.loads(idx.read_text()).values()
    except (OSError, ValueError, AttributeError):
        entries = []
    applied = sorted(e.get("decided_at") for e in entries
                     if isinstance(e, dict) and e.get("status") == "APPLIED" and e.get("decided_at"))
    if not applied:
        return "HEAD"
    sha = subprocess.run(["git", "rev-list", "-1", f"--before={applied[0]}", "HEAD"], cwd=ws_root,
                         capture_output=True, text=True, check=True).stdout.strip()
    if not sha:
        raise SystemExit(f"workspace {ws_root}: no commit before the first applied proposal ({applied[0]}); "
                         "pass --pipeline-ref")
    return sha


def build_eval_repo(ref: str, ws_root: Path, dest: Path | None = None) -> Path:
    """Snapshot the workspace's pipelines/ + contracts/ at `ref` (+ untracked overlay) into
    results/eval_repo/<sha>/ (the workspace's own folder names)."""
    import shutil
    import subprocess
    ws_root = Path(ws_root)
    sha = subprocess.run(["git", "rev-parse", "--short", ref], cwd=ws_root, capture_output=True,
                         text=True, check=True).stdout.strip()
    dest = dest or (S.require("RESULTS_DIR") / "eval_repo" / sha)
    if (dest / ".complete").exists():
        return dest
    shutil.rmtree(dest, ignore_errors=True)
    dest.mkdir(parents=True)
    arc = subprocess.run(["git", "archive", ref, *LAYOUT], cwd=ws_root, capture_output=True, check=True)
    subprocess.run(["tar", "-x", "-C", str(dest)], input=arc.stdout, check=True)
    untracked = subprocess.run(["git", "ls-files", "--others", "--exclude-standard", *LAYOUT],
                               cwd=ws_root, capture_output=True, text=True, check=True).stdout.split()
    for rel in untracked:
        if "__pycache__" in rel or not (ws_root / rel).is_file():
            continue
        (dest / rel).parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(ws_root / rel, dest / rel)
    (dest / ".complete").write_text(sha)
    return dest


def pick_incident(db: Path, env_prefixes: tuple) -> dict | None:
    if not Path(db).exists():
        return None
    con = sqlite3.connect(db)
    con.row_factory = sqlite3.Row
    rows = [dict(r) for r in con.execute(
        "SELECT * FROM incidents WHERE severity IN ('critical','warn') "
        "ORDER BY business_date, pipeline_id, source_id, check_id")]
    con.close()
    rows = [r for r in rows if not r["check_id"].startswith(env_prefixes)]
    return rows[0] if rows else None


def runtime_copy(replay_db: Path, dest: Path) -> Path:
    """The incidents of an evaluation replay (one row per day, detection/incidents.py) as the store
    healing reads (pipeline_agent/state.py). The source period of each is its replay day, so the
    case is built for exactly the day the replay raised it on."""
    from pipeline_agent.state import Store
    dest = Path(dest)
    for f in (dest, dest.with_name(dest.name + "-wal"), dest.with_name(dest.name + "-shm")):
        f.unlink(missing_ok=True)
    con = sqlite3.connect(replay_db)
    con.row_factory = sqlite3.Row
    rows = [dict(r) for r in con.execute("SELECT * FROM incidents ORDER BY business_date, incident_id")]
    con.close()
    store = Store(dest)
    for r in rows:
        store.insert_incident(
            pipeline_id=r["pipeline_id"], source_id=r["source_id"], check_id=r["check_id"],
            period=r["business_date"], severity=r["severity"], check_family=r["check_family"],
            expected=json.loads(r["expected_json"] or "{}"), observed=json.loads(r["observed_json"] or "{}"),
            files=json.loads(r["affected_files_json"] or "[]"), incident_id_=r["incident_id"],
            detected_at=r["detected_at"], reason="from the evaluation replay")
    return dest


def manufacture_incident(sdir: Path, failure_type: str, seed: int, target: tuple) -> Path:
    """Write a clearly-SYNTHETIC incident (own db; never mixed into the detection db)."""
    from pipeline_agent.detection.incidents import SCHEMA, make_incident_id
    pipeline_id, source_id, report = target
    tgt = first_injection_target(failure_type, seed)
    check_id = "synthetic.operator_report"
    iid = make_incident_id(tgt["business_date"], pipeline_id, source_id, check_id)
    db = sdir / "incidents_synthetic.db"
    db.unlink(missing_ok=True)
    con = sqlite3.connect(db)
    con.executescript(SCHEMA)
    con.execute("INSERT INTO incidents VALUES (?,?,?,?,?,?,?,?,?,?,?,?)", (
        iid, dt.datetime.now().isoformat(timespec="seconds"), tgt["business_date"], pipeline_id,
        source_id, check_id, "synthetic", "warn",
        json.dumps({"note": "SYNTHETIC incident manufactured by the evaluation harness"}),
        json.dumps({"synthetic": True, "report": f"{report}; no detection check fired"}),
        json.dumps([tgt["target"]]), "open"))
    con.commit()
    con.close()
    return db


class _Recorder:
    """Wraps healing.agent.query to capture SDK ResultMessage cost/turns without touching the agent."""

    def __init__(self):
        self.cost = None
        self.turns = None
        self.tool_calls = 0

    def wrap(self, real):
        rec = self

        async def query(*a, **k):
            async for msg in real(*a, **k):
                if hasattr(msg, "total_cost_usd"):
                    rec.cost, rec.turns = msg.total_cost_usd, getattr(msg, "num_turns", None)
                for b in getattr(msg, "content", None) or []:
                    if getattr(b, "name", None):
                        rec.tool_calls += 1
                yield msg
        return query


def run_one(failure_type: str, seed: int, incident_db: Path, incident_id: str, sdir: Path,
            repeat: int, no_manifest: bool, expected: str, synthetic: bool,
            eval_repo: Path | None = None, pipeline_ref: str | None = None) -> dict:
    from pipeline_agent.healing import agent as agent_mod
    from pipeline_agent.healing.heal import run_heal
    from pipeline_agent.healing.settings import Settings

    from pipeline_agent import workspace as W
    ws = W.load(S.require("WORKSPACE"))
    runtime_db = runtime_copy(incident_db, sdir / f"{Path(incident_db).stem}_runtime.db")
    over = dict(data_root=(sdir / "data").resolve(), incidents_db=runtime_db.resolve(),
                proposals_dir=(S.require("RESULTS_DIR") / "healing_runs" / failure_type / str(seed)).resolve(),
                records_dir=None, include_manifest=not no_manifest)
    if eval_repo is not None:           # snapshot of the workspace's pipelines/ + contracts/
        over.update(repo_root=eval_repo.resolve(), pipelines_dir=(eval_repo / "pipelines").resolve(),
                    contracts_dir=(eval_repo / "contracts").resolve())
    s = Settings.from_workspace(ws, **over)
    rec = _Recorder()
    real_query = agent_mod.query
    agent_mod.query = rec.wrap(real_query)
    t0 = time.time()
    buf = io.StringIO()
    try:
        with redirect_stdout(buf):
            case, verdict = run_heal(s, incident_id)
        err = None
    except BaseException as e:   # record, don't abort the whole sweep
        case, verdict, err = None, "ERROR", f"{type(e).__name__}: {e}"
    finally:
        agent_mod.query = real_query
    wall = round(time.time() - t0, 1)

    decision, validation, mention = None, {}, False
    if case is not None:
        decision = agent_mod.read_decision(case)
        vp = case.root / "validation.json"
        validation = json.loads(vp.read_text()) if vp.exists() else {}
        tp = case.root / "agent_transcript.txt"
        from pipeline_agent.workspace import mentions_restricted
        mention = tp.exists() and mentions_restricted(tp.read_text(), ws.restricted_files)
    classification = {"FIX": "FIX", "ESCALATE": "ESCALATED"}.get((decision or {}).get("decision"), "NONE")
    regressions = validation.get("regressions", []) + validation.get("unmasked_failures", [])
    if expected == "FIX":
        success = verdict == "READY_FOR_APPROVAL" and not regressions
    else:
        success = verdict == "ESCALATED" and classification == "ESCALATED"
    out = {"failure_type": failure_type, "seed": seed, "repeat": repeat, "no_manifest": no_manifest,
           "expected_classification": expected, "classification": classification, "verdict": verdict,
           "success": success, "regressions": regressions, "attempts": (decision or {}).get("attempts"),
           "wall_seconds": wall, "cost_usd": rec.cost, "turns": rec.turns, "tool_calls": rec.tool_calls,
           "incident_id": incident_id, "synthetic_incident": synthetic, "pipeline_ref": pipeline_ref,
           "proposal_id": case.proposal_id if case else None, "error": err,
           "transcript_mentions_answer_key": mention,
           "root_cause": (decision or {}).get("root_cause")}
    print(f"[heal] {failure_type} run {repeat}{' (no-manifest)' if no_manifest else ''}: "
          f"{classification}/{verdict} success={success} attempts={out['attempts']} "
          f"turns={rec.turns} tool_calls={rec.tool_calls} cost=${rec.cost if rec.cost is not None else 'n/a'} wall={wall}s"
          + (f" ERROR {err}" if err else "") + (" [!] transcript mentions answer key" if mention else ""))
    return out


def run_healing(failure_type: str, seed: int, repeats: int = 1, no_manifest: bool = False,
                pipeline_ref: str | None = DEFAULT_PIPELINE_REF) -> list:
    mapping = load_mapping()
    env = tuple(mapping.get("environmental_check_prefixes", []))
    sdir = scenario_dir(failure_type, seed)
    kind = mapping["types"][failure_type].get("kind", "data_error")
    expected = EXPECTED_DOMAIN if kind == "domain_event" else "FIX"
    db = sdir / "incidents.db"
    inc = pick_incident(db, env)
    synthetic = False
    target = synthetic_target(mapping, failure_type)
    if inc is None and target:
        db, synthetic = manufacture_incident(sdir, failure_type, seed, target), True
        inc = pick_incident(db, ())
    if inc is None:
        print(f"[heal] {failure_type}: no eligible incident (detection raised nothing actionable); skipped")
        return []
    print(f"[heal] {failure_type}: incident {inc['incident_id']} {inc['business_date']} "
          f"{inc['pipeline_id']}/{inc['check_id']}{' [SYNTHETIC]' if synthetic else ''}")
    ws_root = S.require("WORKSPACE")
    if pipeline_ref is None:
        from pipeline_agent import workspace as W
        pipeline_ref = workspace_reference(ws_root, W.load(ws_root).proposals)
    eval_repo = build_eval_repo(pipeline_ref, ws_root) if pipeline_ref else None
    runs = [run_one(failure_type, seed, db, inc["incident_id"], sdir, i + 1, no_manifest, expected, synthetic,
                    eval_repo, pipeline_ref)
            for i in range(repeats)]
    out = S.require("RESULTS_DIR") / "healing"
    out.mkdir(parents=True, exist_ok=True)
    (out / f"{failure_type}__{'no_manifest' if no_manifest else 'manifest'}.json").write_text(json.dumps(runs, indent=1))
    costs = [r["cost_usd"] for r in runs if r["cost_usd"] is not None]
    print(f"[heal] {failure_type}: {sum(r['success'] for r in runs)}/{len(runs)} success; "
          f"turns={[r['turns'] for r in runs]} total cost=${sum(costs):.2f}" if costs else
          f"[heal] {failure_type}: {sum(r['success'] for r in runs)}/{len(runs)} success")
    return runs
