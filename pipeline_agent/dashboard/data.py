"""Assemble everything the dashboard shows from the workspace's files (read-only).

Each loader takes explicit paths so tests can point them at fixtures; `Paths.from_workspace`
gives the real ones.
"""
from __future__ import annotations

import json
import os
import re
import sqlite3
from dataclasses import dataclass, field
from pathlib import Path

import pandas as pd
import yaml

from ..contracts import shared as SH

PKG = Path(__file__).resolve().parent.parent
SEVERITIES = ("critical", "warn", "info")


@dataclass
class Paths:
    manifests: Path
    warehouse: Path
    incidents: Path
    proposals: Path                      # index.json of the proposal records
    eval_summary: Path | None = None     # optional: no evaluation configured
    site: Path | None = None             # static build output (pa dashboard build)
    history: Path | None = None          # generation_history.jsonl
    pipelines: Path | None = None        # default: <manifests>/../pipelines
    learned: Path | None = None          # default: <manifests>/../learned
    thresholds: Path | None = None       # default: <manifests>/../thresholds.yaml
    root: Path | None = None             # the workspace folder (its clock); None: wall clock
    data_root: Path | None = None        # where the source files lie (read-only); None: no arrival data
    restricted: tuple = ()               # file-name patterns that are never listed or read
    query_log: Path | None = None        # the log of the query box (default: next to the state store)

    @property
    def state_dir(self) -> Path:
        return Path(self.incidents).parent

    @property
    def query_log_db(self) -> Path:
        return Path(self.query_log) if self.query_log else self.state_dir / "query_log.db"

    @property
    def pipelines_dir(self) -> Path:
        return Path(self.pipelines) if self.pipelines else Path(self.manifests).parent / "pipelines"

    @classmethod
    def from_workspace(cls, ws) -> "Paths":
        ev = ws.evaluation_dir
        return cls(manifests=ws.contracts, warehouse=ws.warehouse, incidents=ws.incidents_db,
                   proposals=ws.proposals / "index.json",
                   eval_summary=(ev / "results" / "summary.md") if ev else ws.state / "no_evaluation.md",
                   site=ws.site, history=ws.history,
                   pipelines=ws.pipelines, learned=ws.learned, thresholds=ws.thresholds,
                   root=ws.root, data_root=ws.data_root, restricted=tuple(ws.restricted_files))


# ---------------------------------------------------------------- pipelines
def read_manifest(p: Path) -> dict | None:
    """A manifest as a dict, or None when it is unreadable or incomplete (e.g. being written
    by a generation job right now) -- such files are skipped, never a 500."""
    try:
        m = SH.load(Path(p))
    except (OSError, yaml.YAMLError):
        return None
    return m if isinstance(m, dict) and m.get("pipeline_id") else None


def _table_state(con: sqlite3.Connection, table: str) -> dict:
    cols = [r[1] for r in con.execute(f'PRAGMA table_info("{table}")')]
    if not cols:
        return {"rows": None, "last_loaded_at": None, "note": "table not in warehouse"}
    rows = con.execute(f'SELECT COUNT(*) FROM "{table}"').fetchone()[0]
    if "loaded_at" not in cols:
        return {"rows": rows, "last_loaded_at": None, "note": "table has no loaded_at column"}
    last = con.execute(f'SELECT MAX(loaded_at) FROM "{table}"').fetchone()[0]
    return {"rows": rows, "last_loaded_at": last, "note": "" if last else "no rows"}


def load_pipelines(manifests_dir: Path, warehouse_db: Path) -> list[dict]:
    """One row per manifest: name, version, destination table, row count, last loaded_at."""
    mans = [m for m in (read_manifest(p) for p in sorted(Path(manifests_dir).glob("*.yaml"))) if m]
    tables = [(m.get("destination") or {}).get("table", "") for m in mans]
    states: dict = {}
    from ..runtime import storage as ST
    if ST.exists(warehouse_db):
        try:
            # one consistent read, safe while a pipeline is loading the warehouse
            states = ST.read(warehouse_db, lambda con: {
                t: _table_state(con, t) for t in tables if t}, tables=[t for t in tables if t], timeout_s=10)
        except ST.StorageUnavailable:
            states = {t: {"rows": None, "last_loaded_at": None, "note": "warehouse busy (loading)"}
                      for t in tables}
    out = []
    for m, table in zip(mans, tables):
        state = states.get(table) or {"rows": None, "last_loaded_at": None, "note": "warehouse not found"}
        out.append({"pipeline_id": m["pipeline_id"], "version": m.get("version", 1),
                    "load_mode": (m.get("destination") or {}).get("mode") or "full_refresh",
                    "destination": table, "sources": [s["id"] for s in m.get("sources", [])],
                    "shared": [s["id"] for s in m.get("sources", []) if isinstance(s, SH.SharedDecl)],
                    "landing": m.get("landing") is True, "brief": m.get("brief", ""), **state})
    return out


# ---------------------------------------------------------------- incidents
def load_incidents(db: Path) -> pd.DataFrame:
    """All incidents as a DataFrame (empty frame with the right columns if the DB is absent)."""
    cols = list(INCIDENT_COLUMNS)
    if not Path(db).exists():
        return pd.DataFrame(columns=cols)
    con = sqlite3.connect(f"file:{db}?mode=ro", uri=True)
    try:
        return pd.read_sql_query(f"SELECT {', '.join(cols[:-1])}, {SEEN_AT} AS seen_at FROM incidents", con)
    except (sqlite3.Error, pd.errors.DatabaseError):     # no store yet, or one of an older shape
        try:
            df = pd.read_sql_query(f"SELECT {', '.join(cols[:-1])} FROM incidents", con)
            df["seen_at"] = df["detected_at"]
            return df
        except (sqlite3.Error, pd.errors.DatabaseError):
            return pd.DataFrame(columns=cols)
    finally:
        con.close()


INCIDENT_COLUMNS = ("incident_id", "detected_at", "period", "pipeline_id", "source_id", "check_id", "check_family",
                    "severity", "status", "occurrence", "needs_human", "backlog", "reason", "proposal_id",
                    "resolution", "updated_at", "expected_json", "observed_json", "seen_at")
# expected_json, observed_json: what a check expected and saw, recorded with the finding. The pages read
# them (a failed load's recorded reason, the finding it names: brief X4, 4.2); without them Home said a
# failed load "stopped before it could record why" although its reason was on record (found in X4, 7c)
# brief X3, 1.2: when the finding was seen THIS time: the start of its current occurrence (the first
# event of that occurrence in its trail). ``detected_at`` stays the first time it was ever seen.
SEEN_AT = ("COALESCE((SELECT MIN(e.at) FROM events e WHERE e.incident_id = incidents.incident_id "
           "AND e.occurrence = incidents.occurrence), detected_at)")
RESOLVED = "resolved"


def seen_at(i: dict):
    """When a finding was seen this time (its current occurrence began); the first time for one
    seen once."""
    return i.get("seen_at") or i.get("detected_at")


def first_seen(i: dict):
    """The first time a finding seen again was ever seen (None when this is its first time)."""
    a, b = str(i.get("detected_at") or ""), str(seen_at(i) or "")
    return i.get("detected_at") if a and b and a[:16] != b[:16] else None


def unresolved(df: pd.DataFrame) -> pd.DataFrame:
    """Incidents still in their life cycle (every state but resolved): what the pages call open."""
    return df[df["status"] != RESOLVED] if len(df) else df


def state_label(r: dict) -> str:
    """The life-cycle state as shown: the state, plus who has to act."""
    s = str(r.get("status") or "")
    if s == RESOLVED:
        return {"condition_gone": "resolved (went away by itself)", "fix_verified": "resolved (fix verified)",
                "no_change_needed": "resolved (no change needed)",
                "contained_confirmed": "resolved (rows set aside, confirmed bad)",
                "released": "resolved (rows released: the values are real)",
                "resolved_by_person": "resolved (closed by a person)",
                "recorded": "recorded only (your treatment policy)"}.get(
            r.get("resolution") or "", s)
    if s == "contained_pending":
        return "contained, awaiting confirmation"
    if int(r.get("needs_human") or 0):
        return s + " (needs a human)"
    if int(r.get("backlog") or 0) and s == "open":
        return "open (found at first evaluation)"
    return s


def summarize_incidents(df: pd.DataFrame) -> dict:
    """Open-incident breakdowns: by severity, family, source (+ status totals, newest list)."""
    status_counts = df["status"].value_counts().to_dict() if len(df) else {}
    op = unresolved(df)

    def counts(col):
        return {str(k): int(v) for k, v in op[col].value_counts().items()} if len(op) else {}

    sev = counts("severity")
    by_source = (op.groupby(["source_id", "severity"]).size().unstack(fill_value=0)
                 if len(op) else pd.DataFrame())
    sources = []
    for sid, row in by_source.iterrows():
        sources.append({"source_id": sid, **{s: int(row.get(s, 0)) for s in SEVERITIES},
                        "total": int(row.sum())})
    sources.sort(key=lambda r: (-r["total"], r["source_id"]))
    newest = op.sort_values(["detected_at", "period", "severity"], ascending=[False, False, True]).head(40)
    return {"total": int(len(df)), "open": int(len(op)), "status_counts": status_counts,
            "by_severity": {s: sev.get(s, 0) for s in SEVERITIES},
            "by_family": dict(sorted(counts("check_family").items(), key=lambda kv: -kv[1])),
            "by_source": sources, "by_pipeline": counts("pipeline_id"),
            "needs_human": int((op["needs_human"] == 1).sum()) if len(op) else 0,
            "date_range": (_day_range(df["period"]) if len(df) else None),
            "recent_open": newest.to_dict("records"),
            "recent_closed": (df[df["status"] == RESOLVED].sort_values(
                ["updated_at", "period"], ascending=False).head(10).to_dict("records")
                if len(df) else [])}


def _day_range(periods) -> list | None:
    days = sorted(str(p) for p in periods if re.fullmatch(r"\d{4}-\d{2}-\d{2}", str(p)))
    return [days[0], days[-1]] if days else None


INCIDENT_FILTERS = ("severity", "pipeline", "source", "family", "period", "state")
_FILTER_COLUMN = {"severity": "severity", "pipeline": "pipeline_id", "source": "source_id", "family": "check_family",
                  "period": "period", "state": "status"}


def parse_incident_filters(query: dict) -> dict:
    """{'severity': ['warn'], ...} (parse_qs shape) or plain str values -> {name: value}, known keys only."""
    out = {}
    for k in INCIDENT_FILTERS:
        v = query.get(k)
        v = (v[0] if v else "") if isinstance(v, list) else (v or "")
        if str(v).strip():
            out[k] = str(v).strip()
    return out


def filter_incidents(df: pd.DataFrame, filters: dict) -> pd.DataFrame:
    """Rows of `df` matching every filter exactly (unknown values simply match nothing)."""
    for k, v in filters.items():
        if k in _FILTER_COLUMN and len(df):
            df = df[df[_FILTER_COLUMN[k]].astype(str) == v]
    return df


# ---------------------------------------------------------------- proposals
def load_holds(paths: Paths) -> dict:
    """{pipeline id: [hold, ...]}: the loads held right now (runtime/holds.py)."""
    from ..runtime import holds as H
    return H.read(H.path(Path(paths.incidents).parent))


def load_triage(paths: Paths, limit: int = 20) -> list[dict]:
    """The latest triage records (healing/triage.py), newest first: the evidence behind every
    "no change needed", and why the others went on to the agent or a human."""
    d = Path(paths.proposals).parent / "_triage"
    out = []
    for p in sorted(d.glob("*.json"), key=lambda p: p.stat().st_mtime, reverse=True)[:limit] if d.is_dir() else []:
        rec = _read_json(p)
        if rec:
            out.append(rec)
    return out


def load_proposals(index_path: Path) -> list[dict]:
    """Healing proposals from healing/proposals/index.json, newest first."""
    p = Path(index_path)
    idx = json.loads(p.read_text()) if p.exists() else {}
    rows = [{"proposal_id": k, "status": v.get("status", ""), "decision": v.get("decision") or "",
             "pipeline_id": v.get("pipeline_id", ""), "check_id": v.get("check_id", ""),
             "incident_id": v.get("incident_id", ""), "updated_at": v.get("updated_at", ""),
             "created_at": v.get("created_at") or "",
             "incident_ids": list(v.get("incident_ids") or ([v["incident_id"]] if v.get("incident_id") else [])),
             "period": v.get("period", ""), "occurrence": v.get("occurrence"),
             "redefined_checks": list(v.get("redefined_checks") or []),
             "note": v.get("reject_reason", "")} for k, v in idx.items()]
    return sorted(rows, key=lambda r: r["updated_at"], reverse=True)


def summarize_proposals(rows: list[dict]) -> dict:
    counts: dict = {}
    for r in rows:
        counts[r["status"]] = counts.get(r["status"], 0) + 1
    return counts


_SECTION = re.compile(r"^## (.+)$", re.M)


def load_proposal_detail(index_path: Path, proposal_id: str) -> dict:
    """Diagnosis / diff / validation table of one proposal, cut out of its proposal.md."""
    from ..healing import diagnosis as D
    out = {"diagnosis": "", "diff": "", "validation": "", "header": "", "redefined": {}}
    for base in (Path(index_path).parent, Path(index_path).parent / "_archive"):
        f = base / proposal_id / "proposal.md"
        if f.exists():
            break
    else:
        return out
    text = f.read_text()
    try:
        out["redefined"] = json.loads((f.parent / "redefined.json").read_text())
    except (OSError, ValueError):
        pass
    out["header"] = _SECTION.split(text)[0]
    out["diagnosis"] = D.section(text, "Diagnosis")       # whole: the agent's text has headings of its own
    m = re.search(r"```diff\n(.*?)```", D.section(text, "Proposed change"), re.S)
    out["diff"] = m.group(1).rstrip() if m else ""
    out["validation"] = D.section(text, "Validation")
    return out


# --------------------------------------------------------------- evaluation
def load_eval_summary(path: Path) -> dict | None:
    """The latest evaluation summary (markdown) split into {'generated', 'markdown'}; None if absent."""
    if path is None or not Path(path).exists():
        return None
    text = Path(path).read_text()
    m = re.search(r"generated:\s*(\S+)", text)
    return {"generated": m.group(1) if m else "", "markdown": text}


# ------------------------------------------------------- generation history
def load_history(path: Path) -> list[dict]:
    """<workspace>/history/generation_history.jsonl (append-only, one JSON object per line); bad lines skipped."""
    out = []
    if path is None:
        return out
    try:
        lines = Path(path).read_text().splitlines()
    except OSError:
        return out
    for ln in lines:
        try:
            rec = json.loads(ln)
        except ValueError:
            continue
        if isinstance(rec, dict) and rec.get("pipeline_id"):
            out.append(rec)
    return out


def provenance(history: list[dict]) -> dict:
    """pipeline_id -> the record of the job that created it (latest succeeded line).
    A later "removed" line ends that provenance (the pipeline was deleted); it is never
    provenance itself, so a rebuilt pipeline shows only the job that rebuilt it."""
    out = {}
    for r in history:
        if r.get("outcome") == "succeeded":
            out[r["pipeline_id"]] = r
        elif r.get("outcome") == "removed":
            out.pop(r["pipeline_id"], None)
    return out


# -------------------------------------------------------------- audit trail
NOT_RECORDED = "not recorded"


def _read_json(path: Path) -> dict:
    try:
        return json.loads(Path(path).read_text())
    except (OSError, ValueError):
        return {}


def _verdict_of(root: Path | None) -> str:
    if root is None:
        return NOT_RECORDED
    try:
        m = re.search(r"\*\*Verdict: (\S+)\*\*", (root / "proposal.md").read_text())
    except OSError:
        return NOT_RECORDED
    return m.group(1) if m else NOT_RECORDED


def load_audit(index_path: Path) -> list[dict]:
    """Every proposal ever created, newest first: index.json entries plus any proposal
    directory (live or _archive/) the index does not know about. Missing facts stay
    'not recorded' -- nothing is inferred or backfilled."""
    index_path = Path(index_path)
    base = index_path.parent
    idx = _read_json(index_path)
    dirs: dict[str, Path] = {}
    for sub in (base / "_archive", base):          # live dir wins over archive on a clash
        if sub.is_dir():
            for d in sub.iterdir():
                if d.is_dir() and d.name.startswith("p-"):
                    dirs[d.name] = d
    rows = []
    for pid in sorted(set(idx) | set(dirs)):
        v, root = idx.get(pid, {}), dirs.get(pid)
        case = _read_json(root / "case.json") if root else {}
        inc = _read_json(root / "staging/case/incident.json") if root else {}
        rej = _read_json(root / "rejection.json") if root else {}
        dec = _read_json(root / "staging/agent_out/decision.json") if root else {}
        check_id = v.get("check_id") or inc.get("check_id") or ""
        rows.append({
            "proposal_id": pid,
            "created_at": v.get("created_at") or case.get("created_at") or NOT_RECORDED,
            "pipeline_id": v.get("pipeline_id") or case.get("pipeline_id") or NOT_RECORDED,
            "check_id": check_id, "check_kind": check_id.split(":")[0] or NOT_RECORDED,
            "incident_id": v.get("incident_id") or case.get("incident_id") or NOT_RECORDED,
            "decision": v.get("decision") or dec.get("decision") or NOT_RECORDED,
            "verdict": _verdict_of(root),
            "status": v.get("status") or "not in index",
            "decided_by": v.get("decided_by") or rej.get("decided_by") or NOT_RECORDED,
            "decided_via": v.get("decided_via") or rej.get("decided_via") or "",
            "decided_at": v.get("decided_at") or rej.get("decided_at") or rej.get("rejected_at") or NOT_RECORDED,
            "reason": v.get("reject_reason") or rej.get("reason") or "",
            "human_decision": v.get("status") in ("APPLIED", "REJECTED"),
        })
    return sorted(rows, key=lambda r: (r["created_at"] if r["created_at"] != NOT_RECORDED else "", r["proposal_id"]),
                  reverse=True)


def summarize_audit(rows: list[dict]) -> dict:
    n = lambda *st: sum(r["status"] in st for r in rows)  # noqa: E731
    return {"total": len(rows), "applied": n("APPLIED"), "rejected": n("REJECTED"),
            "failed_validation": n("FAILED_VALIDATION", "FAILED"), "escalated": n("ESCALATED"),
            "awaiting": n("READY_FOR_APPROVAL")}



# ------------------------------------------------------------------ one call
def load_feed(paths: Paths) -> list:
    """The "handled automatically" feed (pipeline_agent/feed.py), newest first."""
    from .. import feed
    from .. import names as N
    return feed.entries(paths.incidents, paths.warehouse, names=N.load(paths.manifests))


def load_business(paths: Paths) -> dict:
    """Business alerts for the Overview: counts and the newest open ones (business.py)."""
    from .. import business as B
    from .business import summary
    try:
        return {**summary(paths), "newest": B.alerts(paths.incidents, status="open", limit=3)}
    except Exception:                                                 # noqa: BLE001  (never takes the Overview down)
        return {"open": 0, "closed": 0, "rules": 0, "newest": []}


def assemble(paths: Paths | None = None) -> dict:
    """Everything the page needs, as plain data."""
    if paths is None:
        from .. import workspace as W
        paths = Paths.from_workspace(W.resolve())
    inc = load_incidents(paths.incidents)
    props = load_proposals(paths.proposals)
    status_of = dict(zip(inc["incident_id"], inc["status"])) if len(inc) else {}
    for r in props:
        r["incident_status"] = status_of.get(r["incident_id"], "")
    ready = [{**r, **load_proposal_detail(paths.proposals, r["proposal_id"])}
             for r in props if r["status"] == "READY_FOR_APPROVAL"]
    tried = [{**r, **load_proposal_detail(paths.proposals, r["proposal_id"])} for r in props if r["status"] == "TRIED_NOT_PROVEN"]
    audit = load_audit(paths.proposals)
    for r in audit:
        r["detail"] = load_proposal_detail(paths.proposals, r["proposal_id"])
    return {"audit": audit, "audit_counts": summarize_audit(audit),
            "provenance": provenance(load_history(paths.history)),
            "ready": ready, "tried": tried,
            "pipelines": load_pipelines(paths.manifests, paths.warehouse),
            "incidents": summarize_incidents(inc),
            "proposals": props, "proposal_counts": summarize_proposals(props),
            "feed": load_feed(paths), "business": load_business(paths),
            "evaluation": load_eval_summary(paths.eval_summary),
            "evaluation_root": (paths.eval_summary.parent.resolve() if paths.eval_summary and paths.eval_summary.parent.name == "results"
                                else None)}


def load_check_status(paths: Paths, pipeline_id: str) -> dict:
    """{source_id: [(family, state, reason)]} for one pipeline's sources, from the same code as
    `pa detect status` (detection/status.py), or {"error": message} when the contracts or the
    thresholds do not load."""
    from ..detection import config as C
    from ..detection.manifest import ContractError, load_manifests
    from ..detection.status import source_status
    base = Path(paths.manifests).parent
    try:
        cfg = C.load_config(learned=paths.learned or base / "learned",
                            thresholds=paths.thresholds or base / "thresholds.yaml", workspace=False)
        manifests = load_manifests(paths.manifests)
    except (ContractError, C.ThresholdsError) as ex:
        return {"error": str(ex)}
    m = next((x for x in manifests if x.pipeline_id == pipeline_id), None)
    if m is None:
        return {}
    return {s.source_id: [(fam, st, why) for fam, (st, why) in source_status(cfg, s, manifests).items()]
            for s in m.sources}
