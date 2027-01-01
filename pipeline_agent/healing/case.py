"""Step 1 -- deterministic case assembly (no LLM).

SAFETY: only files named by the incident / manifest are ever copied. Files matching the
workspace's `restricted_files` (the evaluation answer key) are never read, listed or
copied; `_guard` refuses any such path.
"""
from __future__ import annotations

import datetime as dt
import hashlib
import json
import shutil
from dataclasses import dataclass, field
from pathlib import Path

import yaml

from ..contracts import shared as SH

from pipeline_agent.detection.manifest import load_manifest
from pipeline_agent.detection.schedule import expected_files

from ..workspace import is_restricted
from .settings import Settings


def _guard(path, patterns) -> None:
    if is_restricted(path, patterns):
        raise PermissionError(f"healing must never touch a restricted file: {path}")


def sha256(path: Path) -> str:
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


ABSENT = "absent"                # the fingerprint of a file a change brings that was not there before


def content(path: Path) -> bytes | None:
    """The bytes of a file; None when there is none (a change may bring a file, or take one away)."""
    try:
        return Path(path).read_bytes()
    except FileNotFoundError:
        return None


def fingerprint(path: Path) -> str:
    return sha256(path) if Path(path).is_file() else ABSENT


def adopt_new(case: "Case") -> list:
    """The query files a change brings that the pipelines did not have (a new check's .sql, a new model) are part of
    it: compared, shown, tried and installed like the others. Without this they would be lost in silence."""
    found = []
    for pid in [case.pipeline_id, *case.others]:
        for kind in ("tests", "models"):
            for p in sorted((case.staging / "pipelines" / pid / kind).glob("*.sql")):
                rel = p.relative_to(case.staging).as_posix()
                if rel not in case.live_files:
                    found.append(rel)
    if found:
        case.live_files.extend(found)
        f = case.root / "case.json"
        meta = json.loads(f.read_text())
        meta["live_files"] = [*meta["live_files"], *(r for r in found if r not in meta["live_files"])]
        meta["original_sha256"].update({r: ABSENT for r in found})
        f.write_text(json.dumps(meta, indent=1))
    return found


@dataclass
class Case:
    proposal_id: str
    root: Path                 # proposals/<id>
    incident: dict
    pipeline_id: str
    steps: list                # function names, manifest order (runtime: its phases)
    live_files: list           # repo-relative paths the agent may change
    day: dt.date               # the calendar day of the incident's source period (the case data's scope)
    runtime: bool = False      # a runtime contract: staged as pipelines/ + contracts/, run by the runtime
    targets: list = field(default_factory=list)   # every incident this heal covers (the first is `incident`)
    left_out: dict = field(default_factory=dict)  # {"file", "rows" (the first is 1), "same"}: rows a person named (leave_out.py)
    told: dict = field(default_factory=dict)      # flagged rows of the same file already known as business events

    @property
    def affected_files(self) -> list:
        out: list = []
        for t in self.targets or [self.incident]:
            out += [f for f in json.loads(t["affected_files_json"]) if f not in out]
        return out

    @property
    def detection_keys(self) -> list:
        return [f"detect:{t['source_id']}:{t['check_id']}" for t in self.targets or [self.incident]]

    @property
    def contract_rel(self) -> str:
        return contract_rel(self.pipeline_id, self.runtime)

    @property
    def dbt(self) -> bool:
        """A dbt pipeline (its contract says ``kind: dbt``): its models and tests are staged with it."""
        if not self.runtime:
            return False
        import yaml
        for root in (self.originals, self.staging):
            try:
                return (yaml.safe_load((root / self.contract_rel).read_text()) or {}).get("kind") == "dbt"
            except OSError:
                continue
        return False

    @property
    def others(self) -> list:
        """The other tables that read a source of the findings: their files are staged too, and one change
        answers for all of them (brief X8, C2 and D3)."""
        return sorted({r.split("/")[1].removesuffix(".yaml") for r in self.live_files
                       if r.startswith("contracts/") and r.count("/") == 1} - {self.pipeline_id}) if self.runtime else []

    def of(self, pid: str) -> "Case":
        """The same case, seen as the case of another table that reads the source."""
        import dataclasses
        mine = [r for r in self.live_files if r == f"contracts/{pid}.yaml" or r.startswith((f"pipelines/{pid}/", "contracts/shared/"))]
        return _OneOf(**{**{f.name: getattr(self, f.name) for f in dataclasses.fields(self)}, "pipeline_id": pid,
                         "live_files": mine})

    @property
    def staging(self) -> Path:
        return self.root / "staging"

    @property
    def originals(self) -> Path:
        return self.root / "originals"

    @property
    def scoped_root(self) -> Path:
        return self.staging / "case" / "data_root"

    @property
    def work(self) -> Path:
        return self.root / "work"


class _OneOf(Case):
    """One table of a case that covers several (``Case.of``): its test loads and records have their own folder."""

    @property
    def work(self) -> Path:
        return self.root / "work" / f"table_{self.pipeline_id}"

    @property
    def others(self) -> list:
        return []


def readers(settings: Settings, incident: dict) -> list:
    """The tables that read the finding's source and do not already accept what was found, the finding's own
    first."""
    from ..detection.manifest import load_manifests
    from ..lifecycle import source_pipelines
    mine, sid = incident["pipeline_id"], str(incident["source_id"])
    contracts = settings.live_path(contract_rel(mine, True)).parent
    out = []
    for pid in source_pipelines(contracts).get(sid, []):
        try:
            m = next((m for m in load_manifests(contracts, settings.detection_config()) if m.pipeline_id == pid), None)
        except Exception:                                      # noqa: BLE001  (then it is told by its own load)
            m = None
        if pid != mine and m is not None and not m.accepts(sid, str(incident["check_id"])):
            out.append(pid)
    return [mine, *out]


def contract_rel(pid: str, runtime: bool) -> str:
    """Where the contract sits in a proposal's originals/ and staging/: the workspace's real folder
    names for runtime pipelines; the repo-era layout (dags/, manifests/) for legacy ones."""
    return f"contracts/{pid}.yaml" if runtime else f"manifests/{pid}.yaml"


def is_runtime(settings: Settings, pid: str) -> bool:
    try:
        raw = SH.load(settings.live_path(f"contracts/{pid}.yaml"))
    except (OSError, yaml.YAMLError):
        return False
    return isinstance(raw, dict) and "orchestration" in raw


def load_incident(settings: Settings, incident_id: str) -> dict:
    """The incident as recorded (pipeline_agent/state.py), plus `same_period`: the pipeline's other
    incidents in the same source period."""
    from ..state import read_only
    rows = read_only(settings.incidents_db, "SELECT * FROM incidents WHERE incident_id=?", (incident_id,))
    if not rows:
        raise SystemExit(f"incident {incident_id} not found in {settings.incidents_db}")
    inc = rows[0]
    own = read_only(settings.incidents_db, "SELECT value FROM meta WHERE key=?", ("owned:" + incident_id,))
    try:
        doc = json.loads(own[0]["value"]) if own else {}
    except ValueError:
        doc = {}
    if doc.get("instruction") and doc.get("occurrence") == inc["occurrence"]:
        # a person asked for this to be treated differently (lifecycle.py): what they want is part
        # of what the agent reads, and triage does not end the heal
        obs = json.loads(inc.get("observed_json") or "{}")
        obs["instruction"] = {"text": doc["instruction"], "by": doc.get("by", ""), "at": doc.get("at", "")}
        inc["observed_json"] = json.dumps(obs, sort_keys=True, default=str)
        inc["instruction"] = doc["instruction"]
        inc["instruction_tables"] = list(doc.get("tables") or [])      # the tables the person chose, if they were asked
    inc["same_period"] = read_only(
        settings.incidents_db, "SELECT * FROM incidents WHERE period=? AND pipeline_id=? AND incident_id<>? "
        "AND status<>'resolved'", (inc["period"], inc["pipeline_id"], incident_id))
    return inc


def case_day(settings: Settings, det_manifest, incident: dict) -> dt.date:
    """The calendar day whose files make up the case data: the day of the incident's source period.
    For an undated source: the latest day any dated source of the pipeline has a file for."""
    from pipeline_agent.detection.schedule import due_dates
    from pipeline_agent.detection.watch import period_day
    spec = next((s for s in det_manifest.sources if s.source_id == incident["source_id"]), None)
    day = period_day(spec, incident["period"])
    if day is not None:
        return day
    from . import owner_says as OW
    from .source_change import CHECK
    if spec is not None and (str(incident.get("check_id") or "") == CHECK or OW.of(incident)) and (mine := due_dates(spec, settings.data_root)):
        return max(mine)                              # files without a place: the source's newest delivery that has one
    days = [d for s in det_manifest.sources for d in due_dates(s, settings.data_root)]
    return max(days) if days else dt.date.today()


def _clean_rel(f: str) -> str:
    return f.split("#", 1)[0]


def quarantine_files(incident: dict, mine: set | None = None, targets: set = frozenset()) -> set:
    """Files hit by OTHER warn/critical incidents of the same period (excluding the targets' files).

    They are left out of the case data root so the target failure is isolated:
    a single failing file elsewhere would otherwise mask whether the fix works.
    """
    mine = set(json.loads(incident["affected_files_json"])) if mine is None else set(mine)
    out = set()
    for o in incident["same_period"]:
        if o["severity"] == "info" or o["incident_id"] in targets:
            continue
        out |= set(json.loads(o["affected_files_json"]))
    return {_clean_rel(f) for f in out - mine}


def build_scoped_root(settings: Settings, sources: list, day: dt.date,
                      dest: Path, quarantine: set) -> dict:
    """Copy the day's files of ``sources`` into `dest`: every source of every table of the case. A table that
    reads one more source than the finding's own cannot be built without that source's files."""
    dcfg_ = settings.detection_config()
    copied, quarantined = [], []
    for spec in sources:
        for slot in expected_files(spec, day, settings.data_root, dcfg_):
            rel = _clean_rel(slot.rel)
            _guard(slot.path, settings.restricted_files)
            if not slot.path.exists():
                continue
            if rel in quarantine:
                quarantined.append(rel)
                continue
            if rel not in copied:
                (dest / rel).parent.mkdir(parents=True, exist_ok=True)
                shutil.copy2(slot.path, dest / rel)
                copied.append(rel)
    return {"day": day.isoformat(), "files_copied": len(copied),
            "copied": sorted(copied), "quarantined": sorted(set(quarantined))}


def asked_for(incident: dict) -> bool:
    """Did a person ask for a treatment of this incident (``observed_json.instruction``)?"""
    try:
        return bool((json.loads(incident.get("observed_json") or "{}") or {}).get("instruction"))
    except (TypeError, ValueError):
        return False


SOURCE_CHANGED = ("schema.columns_changed", "schema.renamed", "schema.missing_column", "schema.type_change", "files.unplaced")


def may_change_shared(targets: list) -> bool:
    """May a heal of these findings change the shared declaration of a source? When a person asked for a
    treatment or reported the problem, and when the finding is about the declared columns themselves: they are said once, for every
    table that reads the source, so no other change can answer it (brief X8, C2). The same holds for when and under
    which names its files come (brief AC, stage 5)."""
    from . import owner_says as OW
    return any(asked_for(t) or OW.of(t) or str(t.get("check_id") or "") == "person.report" or str(t.get("check_id") or "").startswith(SOURCE_CHANGED) for t in targets)


def own_files(settings: Settings, pid: str, raw: dict) -> set:
    """The files of one runtime pipeline a proposal may change (its fixed pipeline.py among them)."""
    from ..contracts import kinds as K
    out = {contract_rel(pid, True), f"pipelines/{pid}/pipeline.py"}
    if settings.live_path(f"pipelines/{pid}/__init__.py").exists():
        out.add(f"pipelines/{pid}/__init__.py")
    if K.is_dbt(raw):
        # a dbt pipeline is its models and its custom checks (pipeline.py is one fixed line): the
        # staging copy holds them, and they are what a FIX may change, with the contract
        folder = settings.live_path(f"pipelines/{pid}")
        for sub in ("models", "tests"):
            for f in sorted((folder / sub).glob("*.sql")) if (folder / sub).is_dir() else []:
                out.add(f"pipelines/{pid}/{sub}/{f.name}")
    return out


def assemble_case(settings: Settings, incident_id, now: dt.datetime | None = None, pipeline_id: str | None = None) -> Case:
    """Create proposals/<id>/ with originals, staged copies, scoped data and raw evidence.
    ``incident_id``: one id, or the ids of every incident the heal covers (one pipeline, one source
    period); the first is the case's primary incident."""
    ids = [incident_id] if isinstance(incident_id, str) else list(incident_id)
    incident_id = ids[0]
    targets = [load_incident(settings, i) for i in ids]
    inc = targets[0]
    if any(t["pipeline_id"] != inc["pipeline_id"] or t["period"] != inc["period"] for t in targets):
        raise SystemExit("one heal covers the incidents of one pipeline in one source period")
    pid = pipeline_id or inc["pipeline_id"]             # another table that reads the source, when asked for it
    runtime = is_runtime(settings, pid)
    manifest_rel = contract_rel(pid, runtime)
    mpath = settings.live_path(manifest_rel)
    raw_manifest = SH.load(mpath)
    live = {manifest_rel}
    others: list = []
    if runtime:
        from pipeline_agent.runtime.context import PHASES
        steps = list(PHASES)
        live |= own_files(settings, pid, raw_manifest)
        for t in targets:
            for other in readers(settings, t):
                if other != pid and is_runtime(settings, other):
                    others += [other] if other not in others else []
                    live |= own_files(settings, other, SH.load(settings.live_path(contract_rel(other, True))))
    else:
        steps = []
        for s in raw_manifest["steps"]:
            if s["function"] not in steps:
                steps.append(s["function"])
        for s in raw_manifest["steps"]:
            live.add(s["file"])
            init = Path(s["file"]).parent / "__init__.py"
            if settings.live_path(init).exists():
                live.add(str(init))
    if runtime and may_change_shared(targets):
        # a person asked for this treatment (e.g. "load it"), or the finding is that the source's own columns
        # changed: the shared declaration of a source the pipeline reads may change with it, in this one
        # proposal, proven for every pipeline that reads the source (heal.py) and approved once
        import yaml
        if SH.references(yaml.safe_load(mpath.read_text()) or {}) and SH.path(mpath.parent).is_file():
            live.add(SH.path(Path(manifest_rel).parent).as_posix())
    if not settings.include_manifest:      # ablation: the agent never sees (or edits) the manifest
        live.discard(manifest_rel)
    live_files = sorted(live)

    stamp = (now or dt.datetime.now()).strftime("%Y%m%d%H%M%S")
    prop_id = f"p-{incident_id.replace('inc_', '')[:8]}-{stamp}"
    root = settings.proposals_dir / prop_id
    det_manifest = load_manifest(mpath, settings.detection_config())
    inc["targets"] = [{k: v for k, v in t.items() if k != "same_period"} for t in targets]
    case = Case(prop_id, root, inc, pid, steps, live_files, case_day(settings, det_manifest, inc), runtime,
                targets=targets)
    for rel in live_files:
        src = settings.live_path(rel)
        for base in (case.originals, case.staging):
            (base / rel).parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(src, base / rel)
    if not settings.include_manifest:      # detection/validation still need it, in originals only
        (case.originals / manifest_rel).parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(settings.live_path(manifest_rel), case.originals / manifest_rel)
    for base in (case.originals, case.staging):          # shared declarations resolve the same way there
        if (base / manifest_rel).parent.is_dir():
            SH.copy_into(mpath.parent, (base / manifest_rel).parent)
    case.work.mkdir(parents=True, exist_ok=True)
    (case.staging / "agent_out" / "work").mkdir(parents=True, exist_ok=True)

    sources = {s.source_id: s for o in reversed(others)
               for s in load_manifest(settings.live_path(contract_rel(o, True)), settings.detection_config()).sources}
    sources.update({s.source_id: s for s in det_manifest.sources})          # its own reading of a source comes first
    from . import source_change as SC
    aside = quarantine_files(inc, set(case.affected_files), {t["incident_id"] for t in targets})
    scope = build_scoped_root(settings, list(sources.values()), case.day, case.scoped_root, aside)
    for day in SC.later_days(settings, case, sources.values()):      # what the other sources delivered since then
        more = build_scoped_root(settings, list(sources.values()), day, case.scoped_root, aside)
        scope.update({k: sorted({*scope[k], *more[k]}) for k in ("copied", "quarantined")})
        scope["files_copied"] = len(scope["copied"])
    for f in SC.files_of(case):                       # files without a place: no day's schedule names them
        src = settings.data_root / f
        _guard(src, settings.restricted_files)
        if src.is_file() and f not in scope["copied"]:
            (case.scoped_root / f).parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(src, case.scoped_root / f)
            scope["copied"], scope["files_copied"] = sorted([*scope["copied"], f]), scope["files_copied"] + 1
    SC.write_facts(settings, case)
    raw_dir = case.staging / "case" / "raw_files"      # there, and empty, when no file is named (brief X8, C6)
    raw_dir.mkdir(parents=True, exist_ok=True)
    case.scoped_root.mkdir(parents=True, exist_ok=True)
    for f in case.affected_files:
        src = settings.data_root / _clean_rel(f)
        _guard(src, settings.restricted_files)
        if src.exists() and src.is_file():
            (raw_dir / _clean_rel(f)).parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(src, raw_dir / _clean_rel(f))

    if settings.workspace_root:                       # what its owner is told about the table now (brief AC2, stage 4)
        from ..generation import notes as NT
        tables = sorted({pid, *(r.split("/")[1].removesuffix(".yaml") for r in live_files if r.startswith("contracts/") and r.count("/") == 1)})
        told = {t: NT.of_table(Path(settings.workspace_root) / "state" / "jobs", t, settings.workspace_root) for t in tables}
        (case.staging / "case" / NT.FILE).write_text(json.dumps({t: {k: n.get(k) or [] for k in NT.PARTS} for t, n in told.items()}, indent=1, ensure_ascii=False))
    (case.staging / "case" / "incident.json").write_text(json.dumps(inc, indent=1, default=str))
    (case.staging / "case" / "scope.json").write_text(json.dumps(scope, indent=1))
    (root / "case.json").write_text(json.dumps({
        "proposal_id": prop_id, "incident_id": incident_id, "incident_ids": ids, "pipeline_id": pid,
        "runtime": runtime, "period": inc["period"], "day": case.day.isoformat(),
        "group_id": inc.get("group_id"), "occurrence": inc.get("group_occurrence"),
        "steps": steps, "live_files": live_files,
        "original_sha256": {r: sha256(case.originals / r) for r in live_files},
        "data_root": str(settings.data_root), "scope": scope,
        "created_at": dt.datetime.now().isoformat(timespec="seconds"),
    }, indent=1))
    return case
