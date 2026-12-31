"""Pipeline jobs: generate, replace, remove, enable (dashboard and `pa pipelines ...`).

One job at a time. All paths are the workspace's (pipeline_agent/workspace.py). A generate or replace
job (files: generation/job.py):
  1. prepares <job>/staging: empty contracts/ and pipelines/<id>/, and a read-only context/ with the
     deterministic profile of the selected sources and the workspace's other contracts;
  2. runs the generation agent as a background subprocess in its own process group, in the staging
     folder (an argument list, never a shell; the prompt travels in request.json), contained to
     staging + the read-only data root (generation/containment.py), streaming into log.txt;
  3. validates what the agent staged (generation/validate.py: file set, contract against the schema,
     the other contracts and the data, code rules, a full runtime run into a scratch warehouse with
     every check reported), and only then
  4. installs the pipeline's own three files into the workspace (a replace backs up the old ones)
     and runs it through Airflow (airflow.orchestrate): parse, catchup check, unpause, trigger
     `dashboard__<job_id>`, wait; the run loads the table atomically,
  5. appends one line to history/generation_history.jsonl.
Before install, a failure leaves the workspace untouched (nothing was written there). After it, the
job uninstalls exactly the files it installed and restores the backed-up ones; a replaced table keeps
serving throughout (the runtime only swaps it in after a fully validated run).

A remove job pauses and deletes the DAG in Airflow, moves the pipeline's files into the job folder,
drops its table and records the removal in the history. An orchestrate job ("Enable schedule and
run now") runs only step 4's Airflow part.

Auth: the agent subprocess inherits the environment (the Claude subscription login). No API key is
read, set or required. Restricted files are never listed, and log lines mentioning them are withheld.
"""
from __future__ import annotations

from ..dashboard.ui.words import count as _say_count

import datetime as dt
import getpass
import hashlib
import json
import os
import re
import secrets
import shutil
import signal
import sqlite3
import subprocess
import sys
import threading
import time
from dataclasses import dataclass, field
from pathlib import Path

import yaml

from . import airflow as afl
from .catalog import build_catalog
from .data import read_manifest

from ..generation import job as G
from ..runtime import holds as H
from ..workspace import is_restricted, mentions_restricted

PKG = Path(__file__).resolve().parent.parent

ACTIVE = ("queued", "preparing", "generating", "validating", "installing", "orchestrating", "removing")
KINDS = ("generate", "replace", "remove", "orchestrate")
TERMINAL = ("succeeded", "failed", "cancelled", "interrupted")
ID_RE = re.compile(r"^[a-z][a-z0-9_]{1,47}$")
JOB_ID_RE = re.compile(r"^g-\d{8}-\d{6}-[0-9a-f]{4}$")
TABLE_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
PROMPT_MAX = 4000                    # what a person types into the page's box
WRITTEN_MAX = 60000                  # what the system writes itself (setup): it grows with the table's columns and is never cut
MAX_SOURCES = 10


def _default_limit() -> float:
    try:
        return float(os.environ.get("PIPELINE_GEN_TIME_LIMIT_MIN", "40")) * 60
    except ValueError:
        return 40 * 60


@dataclass
class GenConfig:
    repo_root: Path                              # the workspace: cwd of the agent; it writes ./pipelines, ./contracts
    data_root: Path
    warehouse: Path
    jobs_dir: Path
    history: Path
    generator: list | None = None                # argv prefix; "--job-dir <dir>" appended
    python: str = sys.executable
    time_limit_s: float = field(default_factory=_default_limit)
    kill_grace_s: float = 5.0
    # what Airflow writes, as a host path (the generated compose file mounts the workspace warehouse)
    airflow_warehouse: Path | None = None
    airflow_data_container: str = afl.AirflowCLI.data_dir_container
    airflow_poll_s: float = 5.0
    restricted_files: tuple = ()
    user: str | None = None
    deny_read: tuple = ()                        # workspace paths the agent's shell may not read
    channel: str = "dashboard"

    @classmethod
    def from_workspace(cls, ws, **over) -> "GenConfig":
        from ..generation.containment import workspace_deny_read
        kw = dict(repo_root=ws.root, data_root=ws.data_root, warehouse=ws.warehouse, jobs_dir=ws.jobs,
                  history=ws.history, airflow_warehouse=ws.warehouse, restricted_files=ws.restricted_files,
                  user=ws.user, time_limit_s=float(ws.limits["generation_time_limit_min"]) * 60,
                  deny_read=tuple(workspace_deny_read(ws, keep=ws.jobs)))
        if os.environ.get("PIPELINE_GEN_TIME_LIMIT_MIN"):
            kw["time_limit_s"] = _default_limit()
        kw.update(over)
        return cls(**kw)

    @property
    def airflow_data(self) -> Path:
        """The one data root: the agent inspects it and Airflow reads it (mounted read-only)."""
        return Path(self.data_root)

    @property
    def manifests(self) -> Path:
        return Path(self.repo_root) / "contracts"

    @property
    def dags(self) -> Path:
        return Path(self.repo_root) / "pipelines"

    def generator_argv(self) -> list:
        return list(self.generator or [self.python, "-m", "pipeline_agent.generation", "agent"])

    def job_argv(self, job_dir) -> list:
        """The agent command: it reads the request from the job folder and works in its staging."""
        return self.generator_argv() + ["--job-dir", str(Path(job_dir).resolve())]


def now_iso() -> str:
    return dt.datetime.now().isoformat(timespec="seconds")


def actor(default: str | None = None) -> str:
    try:
        return os.environ.get("PIPELINE_AGENT_USER") or default or getpass.getuser()
    except Exception:
        return "unknown"


def _withhold(line: str, restricted=()) -> str:
    return ("[dashboard] (line withheld: it refers to a restricted file)\n"
            if mentions_restricted(line, restricted) else line)


# ------------------------------------------------------------------ guards
def answer_key_present(data_root: Path, restricted=()) -> bool:
    """True if any file matching a restricted pattern exists beneath data_root. Names only:
    nothing is opened, and the location is never reported."""
    if not restricted:
        return False
    for _dir, _dirs, files in os.walk(Path(data_root)):
        if any(is_restricted(f, restricted) for f in files):
            return True
    return False


ANSWER_KEY_REFUSAL = ("The data root contains a restricted file (an evaluation answer key, see restricted_files "
                      "in workspace.yaml). Generation is refused so the agent can never read it: point the "
                      "workspace's data_root at a folder without it.")
GENERATING_REFUSAL = "A pipeline is being generated; approve after it finishes."


def active_job_on_disk(jobs_dir: Path | None = None) -> dict | None:
    """An active generation job recorded under jobs_dir, from any process. A job whose recorded
    process has died is not counted (the next dashboard start marks it interrupted)."""
    if jobs_dir is None:
        from .. import workspace as W
        ws = W.resolve_or_none()
        if ws is None:
            return None
        jobs_dir = ws.jobs
    for jf in sorted(Path(jobs_dir).glob("g-*/job.json"), reverse=True):
        try:
            job = json.loads(jf.read_text())
        except (OSError, ValueError):
            continue
        if job.get("status") in ACTIVE:
            alive = [p for p in (job.get("owner_pid"), job.get("pid")) if p]
            if alive and not all(_alive(p) for p in alive):
                continue
            return job
    return None


def _alive(pid: int) -> bool:
    try:
        os.kill(pid, 0)
        return True
    except OSError:
        return False


def refuse_if_generating(jobs_dir: Path | None = None) -> None:
    """For `pa heal apply`: refuse while a dashboard generation job is active, because a
    failed job restores pipelines/ and contracts/ and would undo the applied fix."""
    job = active_job_on_disk(jobs_dir)
    if job:
        raise SystemExit(f"{GENERATING_REFUSAL} (job {job['job_id']}, pipeline {job['pipeline_id']}; "
                         "see the dashboard's Jobs page)")


# ------------------------------------------------------------------ validation
def existing_pipeline_ids(cfg: GenConfig) -> set:
    ids = set()
    for p in cfg.manifests.glob("*.y*ml") if cfg.manifests.is_dir() else []:
        ids.add(p.stem)
        m = read_manifest(p)
        if m:
            ids.add(str(m["pipeline_id"]))
    if cfg.dags.is_dir():
        for p in cfg.dags.iterdir():
            ids.add(p.name[:-7] if p.name.endswith("_dag.py") else p.stem if p.suffix == ".py" else p.name)
    return ids - {""}


def id_problem(cfg: GenConfig, pid: str) -> str:
    """Why a pipeline cannot have this id ("" = it can), with one that can (ids.py is the rule)."""
    from .. import ids
    taken = existing_pipeline_ids(cfg)
    if ids.FORM.match(pid) and pid in taken:
        return f"A pipeline “{pid}” already exists in contracts/ or pipelines/; it will not be overwritten."
    why = ids.why_not(pid, source_ids(cfg), taken)
    if not why:
        return ""
    if not ids.FORM.match(pid):
        return f"Pipeline id {why}."
    return f"Pipeline id “{pid}” {why}; choose another, for example “{ids.usable(pid, source_ids(cfg), taken)}”."


def source_ids(cfg: GenConfig) -> set:
    """The ids of the sources the contracts declare."""
    from ..lifecycle import source_pipelines
    try:
        return set(source_pipelines(cfg.manifests))
    except Exception:                                 # noqa: BLE001  (contracts that cannot be read are told elsewhere)
        return set()


def latest_prompt(history: Path, pid: str) -> str:
    """The prompt of the pipeline's latest successful generation (history), else ''."""
    out = ""
    try:
        lines = Path(history).read_text().splitlines()
    except OSError:
        return out
    for ln in lines:
        try:
            r = json.loads(ln)
        except ValueError:
            continue
        if r.get("pipeline_id") == pid and r.get("outcome") == "succeeded" and r.get("prompt"):
            out = r["prompt"]
    return out


def validate_request(cfg: GenConfig, form: dict, kind: str = "generate") -> tuple[dict, list[str]]:
    """form is parse_qs-shaped. Returns (clean request, errors). For a replace, the id must exist;
    sources default to those the pipeline covers now, the prompt to its last recorded prompt."""
    errors = []
    if answer_key_present(cfg.data_root, cfg.restricted_files):
        errors.append(ANSWER_KEY_REFUSAL)
    catalog = {s["key"]: s for s in build_catalog(cfg.data_root, cfg.manifests, cfg.restricted_files)}
    pid = ((form.get("pipeline_id") or [""])[0]).strip()
    prev = {}
    if kind == "replace":
        if not ID_RE.match(pid) or not (cfg.manifests / f"{pid}.yaml").is_file():
            errors.append(f"No pipeline “{pid}” with contracts/{pid}.yaml to replace.")
        else:
            prev = G.previous(cfg.manifests, pid)
    else:
        p = id_problem(cfg, pid)
        if p:
            errors.append(p)
    landing = str((form.get("landing") or [""])[0] or "")         # written by fixed rules (setup/landing.py)
    raw = [s for s in (form.get("source") or []) if s]
    if not raw and kind == "replace" and pid:
        raw = [k for k, s in catalog.items() if pid in s["covered_by"]]
    sources = list(dict.fromkeys(raw))
    if not sources:
        errors.append("Select at least one source.")
    elif len(sources) > MAX_SOURCES and not landing:
        errors.append(f"Select at most {MAX_SOURCES} sources.")
    unknown = [s for s in sources if s not in catalog]
    if unknown:
        errors.append("Unknown source(s); pick from the catalog: " + ", ".join(repr(s[:80]) for s in unknown[:5]))
    prompt = ((form.get("prompt") or [""])[0]).replace("\r\n", "\n").strip()
    most = WRITTEN_MAX if cfg.channel == "setup" else PROMPT_MAX
    if not prompt and kind == "replace" and pid:
        most = WRITTEN_MAX
        from ..setup.build import as_asked
        prompt = as_asked(latest_prompt(cfg.history, pid)) or str(prev.get("brief") or "").strip()
    if not prompt:
        errors.append("Describe what the pipeline should produce.")
    elif len(prompt) > most:
        errors.append(f"The prompt is {len(prompt)} characters; the limit is {most}.")
    elif "\x00" in prompt:
        errors.append("The prompt contains a NUL character.")
    picked = [catalog[s] for s in sources if s in catalog]
    errors += preflight_problems(cfg, picked)
    convert = bool((form.get("convert") or [""])[0])
    back = bool((form.get("back") or [""])[0])
    reuse = str((form.get("reuse") or [""])[0] or "").strip()
    if back:                                          # the way back takes the backup of the switch to dbt
        convert = True
        if reuse:
            errors.append("The way back takes the pipeline the switch to dbt replaced; it reuses nothing else.")
        sw = last_switch(cfg, pid)
        if sw is None:
            errors.append(f"No switch of “{pid}” to dbt kept the pipeline it replaced: there is no way back.")
        else:
            reuse = str(sw)
    if reuse and not convert:
        errors.append("Only a conversion reuses an earlier conversion's files.")
    elif reuse and not (Path(reuse) / "request.json").is_file():
        errors.append(f"{reuse} is not the folder of an earlier conversion.")
    pipeline_kind = ("python" if back else "dbt") if convert else \
        ((form.get("pipeline_kind") or [""])[0] or "").strip() or None
    if kind == "replace" and prev and not errors:
        is_dbt = _is_dbt(cfg.manifests / f"{pid}.yaml")
        if convert and is_dbt and not back:
            errors.append(f"Pipeline “{pid}” is a dbt pipeline already.")
        if back and not is_dbt:
            errors.append(f"Pipeline “{pid}” is a Python pipeline already: there is no way back to take.")
        pipeline_kind = pipeline_kind or ("dbt" if is_dbt else "python")     # a replacement keeps the kind
    if convert and kind != "replace":
        errors.append("Only an existing pipeline is converted.")
    pipeline_kind = pipeline_kind or default_kind(cfg)
    if pipeline_kind not in ("python", "dbt"):
        errors.append(f"Unknown kind of pipeline “{pipeline_kind}” (python or dbt).")
    elif pipeline_kind == "dbt" and not errors:
        errors += dbt_problems(cfg)
    return {"kind": kind, "sources": sources, "pipeline_id": pid, "prompt": prompt,
            "pipeline_kind": pipeline_kind, "convert": convert, "reuse": reuse or None, "back": back, "landing": landing or None,
            "covered": sorted({x for s in picked for x in s["covered_by"]} - {pid}),
            "previous_source_ids": prev.get("source_ids") or [], "previous_table": prev.get("table"),
            "source_info": picked}, errors


def last_switch(cfg, pid: str) -> Path | None:
    """The folder of the latest switch of ``pid`` to dbt that installed it and kept a backup of the
    pipeline it replaced (the way back), or None."""
    best = None
    for d in sorted(Path(cfg.jobs_dir).glob("g-*")) if Path(cfg.jobs_dir).is_dir() else []:
        try:
            j = json.loads((d / "job.json").read_text())
        except (OSError, ValueError):
            continue
        if (j.get("pipeline_id") == pid and j.get("switch_of") and j.get("installed") and j.get("pipeline_kind") == "dbt"
                and (d / "backup" / "contracts" / f"{pid}.yaml").is_file()):
            best = d
    return best


def default_kind(cfg) -> str:
    """The kind a new pipeline is built as when none is asked for (brief X1, F13): the kind the
    workspace's pipelines are (the most of them; dbt on a tie), and dbt for a workspace with none
    yet when dbt can be used here, else python."""
    kinds = [_is_dbt(p) for p in sorted(Path(cfg.manifests).glob("*.yaml"))]
    if kinds:
        return "dbt" if sum(kinds) * 2 >= len(kinds) else "python"
    return "python" if dbt_problems(cfg) else "dbt"


def _is_dbt(contract: Path) -> bool:
    from ..contracts import kinds as K
    raw = read_manifest(contract)
    return isinstance(raw, dict) and K.is_dbt(raw)


def dbt_problems(cfg: GenConfig) -> list[str]:
    """Why a dbt pipeline cannot be made here now ([] = it can): dbt must be on this machine, and
    the workspace's Airflow must run the image that has it."""
    from ..dbt import engine as E
    try:
        E.dbt_home()
    except E.DbtMissing as ex:
        return [str(ex)]
    from .. import workspace as W
    try:
        ws = W.load(cfg.repo_root)
    except W.WorkspaceError:
        return []                                       # not a workspace (tests): nothing to start
    from ..airflow import compose
    if not compose.wants_dbt(ws):
        return ["This workspace's Airflow runs without dbt. Run `pa dbt enable`, then `pa down` and `pa up` "
                "(the first start builds the image with dbt), and ask again."]
    return []


def preflight_problems(cfg: GenConfig, sources: list[dict]) -> list[str]:
    """Reasons the Airflow run could not use the same warehouse as this dashboard. (Data needs no
    check: the agent and Airflow read the workspace's one data root.)"""
    errors = []
    from ..runtime.storage import address_text
    if cfg.airflow_warehouse and address_text(cfg.warehouse) != address_text(cfg.airflow_warehouse):
        errors.append(f"The dashboard's warehouse ({cfg.warehouse}) is not the file Airflow writes "
                      f"({cfg.airflow_warehouse}); regenerate the Airflow files with `pa up`.")
    return errors


# ------------------------------------------------------------------ warehouse helpers
def _storage(db):
    """The storage a job loads into (the one way this module reaches a warehouse)."""
    from ..runtime.storage import open_storage
    return open_storage(db)


def _tables(db) -> set:
    return set(_storage(db).tables())


def _count(db, table: str) -> int | None:
    info = _storage(db).info(table) if table else None
    return int(info["rows"]) if info else None


def _columns(db, table: str) -> set:
    info = _storage(db).info(table) if table else None
    return {c for c, _ in info["columns"]} if info else set()


def _drop(db, table: str) -> None:
    if TABLE_RE.match(table or ""):
        _storage(db).drop_table(table)


def _claimed_tables(manifests: Path, except_pid: str) -> set:
    out = set()
    for p in manifests.glob("*.y*ml"):
        m = read_manifest(p)
        if m and m["pipeline_id"] != except_pid and isinstance(m.get("destination"), dict):
            out.add(str(m["destination"].get("table", "")))
    return out - {""}


def _pid_alive_and_ours(pid: int | None) -> bool:
    if not pid:
        return False
    try:
        os.kill(pid, 0)
    except OSError:
        return False
    try:
        cmd = subprocess.run(["ps", "-o", "command=", "-p", str(pid)], capture_output=True, text=True,
                             timeout=5).stdout
    except Exception:
        return False
    return "--job-dir" in cmd


# ------------------------------------------------------------------ history
def append_history(path: Path, job: dict) -> None:
    outcome = "removed" if job.get("kind") == "remove" and job["status"] == "succeeded" else job["status"]
    rec = {"pipeline_id": job["pipeline_id"], "kind": job.get("kind", "generate"), "sources": job["sources"],
           "pipeline_kind": job.get("pipeline_kind") or "python",
           "step": ("approved" if job.get("switch_of") and not job.get("convert") else "switch" if job.get("switch_of") else "convert" if job.get("convert") else None),
           "prompt": job["prompt"], "actor": job["actor"], "channel": job.get("channel", "dashboard"),
           "started_at": job.get("started_at"),
           "finished_at": job.get("finished_at"), "outcome": outcome,
           "rows_loaded": job.get("rows_loaded"), "job_id": job["job_id"],
           "airflow_run_id": job.get("airflow_run_id"), "airflow_state": job.get("airflow_state")}
    Path(path).parent.mkdir(parents=True, exist_ok=True)
    with open(path, "a") as f:
        f.write(json.dumps(rec, sort_keys=True) + "\n")


# ------------------------------------------------------------------ manager
def column_loss(cmp_: dict | None) -> dict | None:
    """What a new version of a table would take away from the one in use, from their comparison (None: nothing):
    {"removed": [column], "retyped": [{"column", "was", "now"}], "rows": {...}, "text"}."""
    c = cmp_ or {}
    gone, other = list(c.get("columns_removed") or []), list(c.get("columns_retyped") or [])
    if not (gone or other):
        return None
    bits = ([f"it no longer has {', '.join(gone)}"] if gone else []) + [f"{x['column']} becomes {x['now']} (it is {x['was']})" for x in other]
    return {"removed": gone, "retyped": other, "added": list(c.get("columns_added") or []),
            "rows": {"live": c.get("live_rows"), "new": c.get("test_rows")}, "text": "; ".join(bits) + "."}


def can_go_again(job: dict) -> str:
    """Can the same request be started once more from its page? The words of the button, or ""."""
    if job.get("status") not in ("failed", "interrupted", "cancelled") or job.get("switch_of") or job.get("convert"):
        return ""
    return {"generate": "Try the same request again", "replace": "Try the same request again",
            "orchestrate": "Switch it on and run it again"}.get(job.get("kind") or "generate", "")


def waiting_versions(jobs_dir: Path) -> list:
    """The jobs whose new version of a table waits for a person, newest first (read by the pages)."""
    out = []
    for jf in sorted(Path(jobs_dir).glob("g-*/job.json"), reverse=True):
        try:
            job = json.loads(jf.read_text())
        except (OSError, ValueError):
            continue
        if job.get("awaiting_approval") and job.get("difference") and not job.get("convert"):
            out.append(job)
    return out


def staged_fingerprint(job_dir: Path) -> str:
    """What a job staged: its contract and every file of its pipeline folder."""
    import hashlib
    st = G.staging_dir(job_dir)
    h = hashlib.sha256()
    for top in ("contracts", "pipelines"):
        for f in sorted((st / top).rglob("*")):
            if f.is_file() and "__pycache__" not in f.parts:
                h.update(f.relative_to(st).as_posix().encode() + b"\0" + f.read_bytes() + b"\0")
    return h.hexdigest()


def contract_fingerprint(manifests: Path, pid: str) -> str:
    """The pipeline as the workspace has it now: its contract and its folder."""
    import hashlib
    h = hashlib.sha256()
    root = Path(manifests).parent
    for f in [Path(manifests) / f"{pid}.yaml", *sorted((root / "pipelines" / pid).rglob("*"))]:
        if f.is_file() and "__pycache__" not in f.parts:
            h.update(f.relative_to(root).as_posix().encode() + b"\0" + f.read_bytes() + b"\0")
    return h.hexdigest()


class Refused(Exception):
    pass


class JobManager:
    def __init__(self, cfg: GenConfig, airflow=None, queue=None):
        """``queue``: the service's durable job queue (pipeline_agent/state.py: Store). With it a
        submitted job is only recorded and queued; the service's worker runs it (run_queued).
        Without it (tests, tools) the job runs in a thread of this process."""
        self.cfg = cfg
        self.queue = queue
        self.airflow = airflow if airflow is not None else afl.AirflowCLI(
            Path(self.cfg.repo_root) / "airflow", self.cfg.dags, restricted=self.cfg.restricted_files)
        self._lock = threading.RLock()
        self._active: str | None = None
        self._cancel: set = set()
        self._stopping: set = set()                       # stopped because the service stops, not because a person asked
        self._procs: dict = {}
        self._threads: dict = {}
        Path(self.cfg.jobs_dir).mkdir(parents=True, exist_ok=True)
        self.recover()

    # ---------------------------------------------------------- state on disk
    def job_dir(self, job_id: str) -> Path:
        if not JOB_ID_RE.match(job_id or ""):
            raise KeyError(job_id)
        return Path(self.cfg.jobs_dir) / job_id

    def get(self, job_id: str) -> dict | None:
        try:
            return json.loads((self.job_dir(job_id) / "job.json").read_text())
        except (KeyError, OSError, ValueError):
            return None

    def _save(self, job: dict) -> None:
        d = self.job_dir(job["job_id"])
        tmp = d / "job.json.tmp"
        tmp.write_text(json.dumps(job, indent=1, sort_keys=True))
        os.replace(tmp, d / "job.json")

    def _update(self, job_id: str, **kw) -> dict:
        with self._lock:
            job = self.get(job_id)
            job.update(kw)
            self._save(job)
            return job

    def list(self, limit: int = 50) -> list[dict]:
        out = []
        for d in sorted(Path(self.cfg.jobs_dir).glob("g-*"), reverse=True)[:limit]:
            j = self.get(d.name)
            if j:
                out.append(j)
        return out

    def active(self) -> dict | None:
        with self._lock:
            return self.get(self._active) if self._active else None

    def log_path(self, job_id: str) -> Path:
        return self.job_dir(job_id) / "log.txt"

    def read_log(self, job_id: str, offset: int = 0, limit: int = 256_000,
                 whole_lines: bool = True) -> tuple[str, int]:
        """Log text from byte `offset`; with whole_lines (while a job runs) it ends on a newline so
        a line or UTF-8 sequence is never split. Returns (text, next offset)."""
        try:
            with open(self.log_path(job_id), "rb") as f:
                f.seek(max(0, offset))
                chunk = f.read(limit)
        except (KeyError, OSError):
            return "", offset
        if whole_lines and chunk:
            cut = chunk.rfind(b"\n")
            if cut >= 0:
                chunk = chunk[:cut + 1]
            elif len(chunk) < limit:
                chunk = b""
        return chunk.decode("utf-8", errors="replace"), max(0, offset) + len(chunk)

    def _log(self, job_id: str, text: str) -> None:
        with open(self.log_path(job_id), "a") as f:
            f.write(f"[dashboard] {text}\n")

    # ---------------------------------------------------------- submit / cancel
    def submit(self, form: dict, kind: str = "generate") -> str:
        """Validate and start a generate or replace job; returns its id. Raises Refused(messages)."""
        with self._lock:
            other = self._active or (active_job_on_disk(self.cfg.jobs_dir) or {}).get("job_id")
            if other:
                raise Refused([f"A pipeline job is already running ({other}). "
                               "Wait for it to finish or cancel it, then try again."])
            ok, msg = self.airflow.is_available()
            if not ok:
                raise Refused([msg])
            req, errors = validate_request(self.cfg, form, kind)
            if errors:
                raise Refused(errors)
            from ..setup.landing import argv as landing_argv
            job_id = self._new_id()
            d = Path(self.cfg.jobs_dir) / job_id
            d.mkdir(parents=True)
            job = {"job_id": job_id, "kind": kind, "pipeline_id": req["pipeline_id"], "sources": req["sources"],
                   "prompt": req["prompt"], "brief": "", "covered_by": req["covered"],
                   "previous_source_ids": req["previous_source_ids"], "previous_table": req["previous_table"],
                   "pipeline_kind": req["pipeline_kind"], "convert": req["convert"], "switch_of": None,
                   "back": bool(req.get("back")), "landing": req.get("landing"),
                   "conversion": None, "awaiting_approval": False,
                   "actor": actor(self.cfg.user), "channel": self.cfg.channel, "created_at": now_iso(),
                   "started_at": None, "finished_at": None, "status": "queued", "exit_code": None,
                   "error": "", "rows_loaded": None, "destination_table": None, "created_table": None,
                   "installed": False, "restored": [], "checks": [], "pid": None, "warnings": [],
                   "time_limit_s": self.cfg.time_limit_s,
                   "data_root": str(self.cfg.data_root), "warehouse": str(self.cfg.warehouse),
                   "command": (landing_argv(self.cfg.python, req["landing"], d) if req.get("landing") else
                               self.cfg.job_argv(d) if not req.get("reuse") else
                               [self.cfg.python, "-m", "pipeline_agent.generation", "reuse",
                                "--from", str(Path(req["reuse"]).resolve()), "--job-dir", str(d.resolve())]),
                   "reused": req.get("reuse"), "first_try": str((form.get("first_try") or [""])[0])[:2000],
                   **self._airflow_fields(job_id)}
            self._decided(job)
            if kind == "generate":
                from .. import ledger
                ledger.table_says(self.cfg.repo_root, ledger.CONFIRMED, req["pipeline_id"], by=job["actor"], how=job["channel"], job=job_id)
            return self._start(job, self._run)

    def _decided(self, job: dict) -> None:
        """A person asked for this: said in the decision record."""
        from .. import decided as D
        word, what = {"generate": ("Generate", "New pipeline asked for"),
                      "replace": ("Replace", "Pipeline asked to be made again")}.get(job["kind"], ("Asked", "Pipeline job"))
        said = " ".join(str(job.get("prompt") or "").split())
        D.add(self.cfg.repo_root, f"{what}: {job['pipeline_id']}" + (f". “{said[:240]}”" if said else ""),
              word, {"decided_by": job["actor"], "decided_via": job["channel"], "decided_at": job["created_at"]},
              job_id=job["job_id"])

    def submit_switch(self, convert_job_id: str) -> str:
        """A person approves a conversion: the converted pipeline, exactly as it was validated,
        is validated once more against live, installed in place of the Python pipeline and run
        (first in the test area). Raises Refused(messages)."""
        with self._lock:
            other = self._active or (active_job_on_disk(self.cfg.jobs_dir) or {}).get("job_id")
            if other:
                raise Refused([f"A pipeline job is already running ({other}). "
                               "Wait for it to finish or cancel it, then try again."])
            ok, msg = self.airflow.is_available()
            if not ok:
                raise Refused([msg])
            src = self.get(convert_job_id)
            if not src or not src.get("convert") or src.get("switch_of"):
                raise Refused([f"No conversion “{convert_job_id}”."])
            if src["status"] != "succeeded" or not (src.get("conversion") or {}).get("equal"):
                raise Refused([f"Conversion {convert_job_id} did not pass: there is nothing to approve."])
            pid = src["pipeline_id"]
            if src.get("staged_fingerprint") != staged_fingerprint(self.job_dir(convert_job_id)):
                raise Refused([f"The files of conversion {convert_job_id} changed after they were validated."])
            if _is_dbt(self.cfg.manifests / f"{pid}.yaml") != bool(src.get("back")):
                raise Refused([f"Pipeline “{pid}” is a Python pipeline already." if src.get("back") else
                               f"Pipeline “{pid}” is a dbt pipeline already."])
            if contract_fingerprint(self.cfg.manifests, pid) != src.get("converted_from"):
                raise Refused([f"Pipeline “{pid}” changed since conversion {convert_job_id} was made: convert it again."])
            job_id = self._new_id()
            d = Path(self.cfg.jobs_dir) / job_id
            d.mkdir(parents=True)
            shutil.copytree(self.job_dir(convert_job_id) / "staging", d / "staging",
                            ignore=shutil.ignore_patterns("scratch", "__pycache__"))
            shutil.copy2(self.job_dir(convert_job_id) / "request.json", d / "request.json")
            job = {**{k: src[k] for k in ("pipeline_id", "sources", "prompt", "brief", "covered_by",
                                          "previous_source_ids", "previous_table", "pipeline_kind")},
                   "back": bool(src.get("back")),
                   "job_id": job_id, "kind": "replace", "convert": True, "switch_of": convert_job_id,
                   "conversion": None, "awaiting_approval": False,
                   "actor": actor(self.cfg.user), "channel": self.cfg.channel, "created_at": now_iso(),
                   "started_at": None, "finished_at": None, "status": "queued", "exit_code": None,
                   "error": "", "rows_loaded": None, "destination_table": None, "created_table": None,
                   "installed": False, "restored": [], "checks": [], "pid": None, "warnings": [],
                   "time_limit_s": self.cfg.time_limit_s,
                   "data_root": str(self.cfg.data_root), "warehouse": str(self.cfg.warehouse),
                   "command": [], **self._airflow_fields(job_id)}
            return self._start(job, self._run)

    def _waiting(self, job_id: str) -> dict:
        src = self.get(job_id)
        if not src or not src.get("awaiting_approval") or src.get("convert"):
            raise Refused(["There is no new version of a table waiting for a decision here."])
        return src

    def submit_approved(self, job_id_: str) -> str:
        """A person approves a new version that takes columns away or changes what they hold: exactly the files that
        were tried are validated once more and installed. Raises Refused(messages)."""
        with self._lock:
            other = self._active or (active_job_on_disk(self.cfg.jobs_dir) or {}).get("job_id")
            if other:
                raise Refused([f"A pipeline job is already running ({other}). "
                               "Wait for it to finish or cancel it, then try again."])
            ok, msg = self.airflow.is_available()
            if not ok:
                raise Refused([msg])
            src = self._waiting(job_id_)
            pid = src["pipeline_id"]
            if src.get("staged_fingerprint") != staged_fingerprint(self.job_dir(job_id_)):
                raise Refused(["The files of the new version changed after they were tried."])
            if contract_fingerprint(self.cfg.manifests, pid) != src.get("converted_from"):
                raise Refused([f"“{pid}” changed since this version was made: rebuild it again."])
            job_id = self._new_id()
            d = Path(self.cfg.jobs_dir) / job_id
            d.mkdir(parents=True)
            shutil.copytree(self.job_dir(job_id_) / "staging", d / "staging", ignore=shutil.ignore_patterns("scratch", "__pycache__"))
            shutil.copy2(self.job_dir(job_id_) / "request.json", d / "request.json")
            job = {**{k: src.get(k) for k in ("kind", "pipeline_id", "sources", "prompt", "brief", "covered_by", "previous_source_ids",
                                              "previous_table", "pipeline_kind")},
                   "back": False, "job_id": job_id, "convert": False, "switch_of": job_id_, "conversion": None, "awaiting_approval": False,
                   "actor": actor(self.cfg.user), "channel": self.cfg.channel, "created_at": now_iso(), "started_at": None,
                   "finished_at": None, "status": "queued", "exit_code": None, "error": "", "rows_loaded": None,
                   "destination_table": None, "created_table": None, "installed": False, "restored": [], "checks": [], "pid": None,
                   "warnings": [], "time_limit_s": self.cfg.time_limit_s, "data_root": str(self.cfg.data_root),
                   "warehouse": str(self.cfg.warehouse), "command": [], **self._airflow_fields(job_id)}
            self._update(job_id_, awaiting_approval=False, decided=f"approved by {job['actor']}: {job_id}")
            self._told(src, "Approve", "New version approved", job["actor"])
            return self._start(job, self._run)

    def submit_again(self, job_id_: str) -> str:
        """The request of a job that did not succeed, once more, exactly as it was asked."""
        src = self.get(job_id_)
        if not src or not can_go_again(src):
            raise Refused(["This request cannot be started again from here."])
        kind = src.get("kind") or "generate"
        if kind == "orchestrate":
            return self.submit_orchestrate(src["pipeline_id"])
        return self.submit({"pipeline_id": [src["pipeline_id"]], "source": list(src.get("sources") or []), "prompt": [src.get("prompt") or ""],
                            "pipeline_kind": [src.get("pipeline_kind") or ""], "landing": [src.get("landing") or ""]}, kind=kind)

    def decline(self, job_id_: str) -> None:
        """A person keeps the table as it is: the new version is put away and nothing changes."""
        src = self._waiting(job_id_)
        self._update(job_id_, awaiting_approval=False, decided=f"declined by {actor(self.cfg.user)}")
        self._told(src, "Reject", "New version not taken", actor(self.cfg.user))

    def _told(self, job: dict, word: str, what: str, by: str) -> None:
        from .. import decided as D
        D.add(self.cfg.repo_root, f"{what}: {job['pipeline_id']}. {(job.get('difference') or {}).get('text') or ''}".strip(), word,
              {"decided_by": by, "decided_via": self.cfg.channel, "decided_at": now_iso()}, job_id=job["job_id"])

    def submit_remove(self, pid: str) -> str:
        """Remove a pipeline: DAG (paused, deleted in Airflow), files, table, history line."""
        with self._lock:
            if self._active or active_job_on_disk(self.cfg.jobs_dir):
                raise Refused(["A pipeline job is running; try again after it finishes."])
            if pid in afl.system_dag_ids() or not ID_RE.match(pid or ""):
                raise Refused([afl.not_manageable_msg(pid)])
            if not any((Path(self.cfg.repo_root) / rel).exists() for rel in G.own_files(pid)):
                raise Refused([f"No pipeline '{pid}' in contracts/ or pipelines/."])
            prev = G.previous(self.cfg.manifests, pid)
            job_id = self._new_id()
            (Path(self.cfg.jobs_dir) / job_id).mkdir(parents=True)
            job = {"job_id": job_id, "kind": "remove", "pipeline_id": pid, "sources": prev["source_ids"],
                   "prompt": "", "brief": "", "covered_by": [], "actor": actor(self.cfg.user),
                   "channel": self.cfg.channel, "created_at": now_iso(), "started_at": None, "finished_at": None,
                   "status": "queued", "exit_code": None, "error": "", "rows_loaded": None,
                   "destination_table": prev["table"], "created_table": None, "pid": None, "warnings": [],
                   "time_limit_s": self.cfg.time_limit_s, "data_root": str(self.cfg.data_root),
                   "warehouse": str(self.cfg.warehouse), **self._airflow_fields(job_id)}
            return self._start(job, self._run_remove)

    def submit_orchestrate(self, pid: str) -> str:
        """'Enable schedule and run now' for an existing pipeline: a tracked job that runs only the
        Airflow sequence. Raises Refused(list_of_messages)."""
        with self._lock:
            if self._active or active_job_on_disk(self.cfg.jobs_dir):
                raise Refused(["A generation job is running; try again after it finishes."])
            if pid in afl.system_dag_ids():
                raise Refused([afl.not_manageable_msg(pid)])
            man = read_manifest(self.cfg.manifests / f"{pid}.yaml") if ID_RE.match(pid or "") else None
            if not man or not afl.manageable(self.cfg.dags, pid):
                raise Refused([f"No pipeline '{pid}' with contracts/{pid}.yaml and pipelines/{pid}_dag.py."])
            ok, msg = self.airflow.is_available()
            if not ok:
                raise Refused([msg])
            used = [s for s in build_catalog(self.cfg.data_root, self.cfg.manifests, self.cfg.restricted_files)
                    if pid in s["covered_by"]]
            errors = preflight_problems(self.cfg, used)
            if errors:
                raise Refused(errors)
            job_id = self._new_id()
            (Path(self.cfg.jobs_dir) / job_id).mkdir(parents=True)
            table = str((man.get("destination") or {}).get("table", "")) if isinstance(man.get("destination"), dict) else ""
            job = {"job_id": job_id, "kind": "orchestrate", "pipeline_id": pid, "sources": [s["key"] for s in used],
                   "prompt": "", "brief": "", "covered_by": [], "actor": actor(self.cfg.user), "channel": "dashboard",
                   "created_at": now_iso(), "started_at": None, "finished_at": None, "status": "queued",
                   "exit_code": None, "error": "", "rows_loaded": None, "destination_table": table,
                   "created_table": None, "pid": None, "warnings": [], "time_limit_s": self.cfg.time_limit_s,
                   "data_root": str(self.cfg.data_root), "warehouse": str(self.cfg.warehouse),
                   **self._airflow_fields(job_id)}
            return self._start(job, self._run_orchestrate)

    def _new_id(self) -> str:
        return f"g-{dt.datetime.now():%Y%m%d-%H%M%S}-{secrets.token_hex(2)}"

    def _airflow_fields(self, job_id: str) -> dict:
        return {"airflow_run_id": f"dashboard__{job_id}", "airflow_state": None, "dag_enabled": False,
                "airflow_schedule": None, "airflow_catchup": None, "airflow_failed_task": None,
                "airflow_log_tail": "",
                "airflow_data": f"{self.cfg.airflow_data_container} (host: {self.cfg.airflow_data})"}

    def _start(self, job: dict, target) -> str:
        job_id = job["job_id"]
        job["owner_pid"] = os.getpid()
        self._save(job)
        (self.job_dir(job_id) / "log.txt").write_text("")
        self._active = job_id
        if self.queue is not None:
            self.queue.enqueue(job["kind"], {"job_id": job_id, "pipeline_id": job["pipeline_id"]}, job_id=job_id,
                               dedupe_key=f"pipeline-job:{job_id}", timeout_s=self.cfg.time_limit_s)
            return job_id
        t = threading.Thread(target=target, args=(job_id,), name=f"gen-{job_id}", daemon=True)
        self._threads[job_id] = t
        t.start()
        return job_id

    def run_queued(self, job_id: str) -> dict | None:
        """Run a queued job to its end in the calling thread (the service's worker)."""
        job = self.get(job_id)
        if not job or job["status"] != "queued":
            return job
        with self._lock:
            self._active = job_id
        self._update(job_id, owner_pid=os.getpid())
        target = {"remove": self._run_remove, "orchestrate": self._run_orchestrate}.get(job.get("kind"), self._run)
        target(job_id)
        return self.get(job_id)

    def cancel(self, job_id: str, service_stops: bool = False) -> str:
        """Ask the job thread to stop; it kills the whole process group within ~0.2 s. ``service_stops``: nobody
        cancelled it, and its record says so."""
        with self._lock:
            job = self.get(job_id)
            if not job:
                raise KeyError(job_id)
            if job["status"] not in ACTIVE or job_id != self._active:
                return f"Job is {job['status']}; nothing to cancel."
            if service_stops:
                self._stopping.add(job_id)
            self._cancel.add(job_id)
        return "Cancelling: the process group is being stopped."

    def wait(self, job_id: str, timeout: float = 60) -> dict:
        t = self._threads.get(job_id)
        if t:
            t.join(timeout)
        elif self.queue is not None:
            end = time.monotonic() + timeout
            while time.monotonic() < end and (self.get(job_id) or {}).get("status") not in TERMINAL:
                time.sleep(0.1)
        return self.get(job_id)

    # ---------------------------------------------------------- process control
    def _kill(self, proc: subprocess.Popen) -> None:
        try:
            os.killpg(proc.pid, signal.SIGTERM)
        except (ProcessLookupError, PermissionError):
            return
        try:
            proc.wait(self.cfg.kill_grace_s)
        except subprocess.TimeoutExpired:
            try:
                os.killpg(proc.pid, signal.SIGKILL)
            except (ProcessLookupError, PermissionError):
                pass
            proc.wait()

    def _pump(self, stream, log: Path) -> None:
        with open(log, "a", encoding="utf-8") as f:
            for raw in iter(stream.readline, b""):
                f.write(_withhold(raw.decode("utf-8", errors="replace"), self.cfg.restricted_files))
                f.flush()
        stream.close()

    def _spawn(self, job_id: str, argv: list, deadline: float, cwd: Path | None = None) -> tuple[str, int | None]:
        """Run argv in its own process group; ('exit'|'cancelled'|'timeout', returncode)."""
        if job_id in self._cancel:
            return "cancelled", None
        env = {**os.environ, "PYTHONUNBUFFERED": "1", "PYTHONDONTWRITEBYTECODE": "1",
               "PYTHONPATH": str(PKG.parent) + (os.pathsep + os.environ["PYTHONPATH"]
                                                if os.environ.get("PYTHONPATH") else "")}
        env.pop("PA_WORKSPACE", None)
        proc = subprocess.Popen(argv, cwd=str(cwd or self.cfg.repo_root), stdin=subprocess.DEVNULL,
                                stdout=subprocess.PIPE, stderr=subprocess.STDOUT, env=env,
                                start_new_session=True)
        with self._lock:
            self._procs[job_id] = proc
        self._update(job_id, pid=proc.pid)
        reader = threading.Thread(target=self._pump, args=(proc.stdout, self.log_path(job_id)), daemon=True)
        reader.start()
        outcome = "exit"
        while proc.poll() is None:
            if job_id in self._cancel:
                outcome = "cancelled"
            elif time.monotonic() > deadline:
                outcome = "timeout"
            if outcome != "exit":
                self._kill(proc)
                break
            time.sleep(0.2)
        proc.wait()
        reader.join(5)
        with self._lock:
            self._procs.pop(job_id, None)
        self._update(job_id, pid=None)
        if outcome == "exit" and job_id in self._cancel:
            outcome = "cancelled"
        return outcome, proc.returncode

    # ---------------------------------------------------------- the job
    def _run(self, job_id: str) -> None:
        job = self.get(job_id)
        jd = self.job_dir(job_id)
        pid = job["pipeline_id"]
        root = Path(self.cfg.repo_root)
        status, error, warnings = "failed", "", []
        try:
            deadline = time.monotonic() + self.cfg.time_limit_s
            job = self._update(job_id, status="preparing", started_at=now_iso())
            verb = ("installing the approved version of" if job.get("switch_of") and not job.get("convert") else
                    "going back to the Python" if job.get("switch_of") and job.get("back") else
                    "switching to the converted" if job.get("switch_of") else
                    "making the way back to the Python" if job.get("back") else "converting" if job.get("convert")
                    else "replacing" if job["kind"] == "replace" else "generating")
            self._log(job_id, f"{verb} pipeline '{pid}' (time limit {self.cfg.time_limit_s / 60:g} min)"
                      + (f"; approved by {job['actor']}, from {'conversion ' if job.get('convert') else ''}{job['switch_of']}"
                         if job.get("switch_of") else ""))
            if answer_key_present(self.cfg.data_root, self.cfg.restricted_files):   # right before the agent starts
                error = ANSWER_KEY_REFUSAL
                return
            if not job.get("switch_of"):                       # a switch runs no agent: its files were validated
                req = {k: job[k] for k in ("kind", "pipeline_id", "sources", "prompt", "previous_source_ids",
                                           "previous_table", "actor", "channel")}
                req.update(pipeline_kind=job.get("pipeline_kind") or "python", convert=bool(job.get("convert")),
                           back=bool(job.get("back")), first_try=job.get("first_try") or "")
                req["deny_read"] = list(self.cfg.deny_read)
                if job.get("convert"):
                    self._update(job_id, converted_from=contract_fingerprint(self.cfg.manifests, pid))
                st = G.prepare(jd, req, root, self.cfg.data_root, self.cfg.restricted_files, self.cfg.python)
                self._log(job_id, f"staging folder ready: {st} (profile of {len(job['sources'])} source(s) in context/)")
                self._update(job_id, status="generating")
                self._log(job_id, "command: " + " ".join(job["command"]))
                outcome, rc = self._spawn(job_id, list(job.get("command") or self.cfg.job_argv(jd)), deadline, cwd=st)
                self._update(job_id, exit_code=rc)
                if outcome != "exit":
                    status, error = self._stopped(outcome)
                    return
                error = self._check_agent(job_id, rc)
                if error:
                    return
            self._update(job_id, status="validating")
            self._log(job_id, "validating the staged pipeline (the workspace is unchanged so far)")
            rep = G.validate(jd, root, self.cfg.data_root, self.cfg.restricted_files, self.cfg.warehouse,
                             python=self.cfg.python)
            for ln in rep.text().splitlines():
                self._log(job_id, ln)
            self._update(job_id, checks=rep.checks, destination_table=rep.table, validation_run=rep.run,
                         conversion=rep.conversion)
            if not rep.ok:
                error = "The staged pipeline did not pass validation: " + "; ".join(rep.errors[:5])
                return
            if job.get("convert") and not job.get("switch_of"):
                # a conversion ends here: nothing is installed until a person approves the switch
                self._update(job_id, awaiting_approval=True, staged_fingerprint=staged_fingerprint(jd))
                self._log(job_id, f"the conversion passed: {(rep.conversion or {}).get('rows', 0):,} row(s), equal to "
                                  f"{(rep.conversion or {}).get('compared_with')}; every one of the "
                                  f"{(rep.conversion or {}).get('checks')} check(s) of the pipeline it replaces has a "
                                  "counterpart that passed. The workspace is unchanged.")
                self._log(job_id, f"a person approves the switch with: pa pipelines convert {pid} --approve {job_id}")
                status = "succeeded"
                return
            if job_id in self._cancel:
                status, error = self._stopped("cancelled")
                return
            loses = column_loss(rep.compare)
            if loses and not job.get("switch_of"):
                # brief AC, stage 1: a build that takes a column away from a table in use, or changes what it holds,
                # is shown and waits. Nothing is installed; the table in use goes on as it is
                self._update(job_id, awaiting_approval=True, staged_fingerprint=staged_fingerprint(jd),
                             converted_from=contract_fingerprint(self.cfg.manifests, pid), difference=loses)
                self._log(job_id, f"the new version passed, and it would change columns of the table in use: {loses['text']} "
                                  "Nothing is installed until a person approves it.")
                status = "succeeded"
                return
            table = rep.table
            existed = table in _tables(self.cfg.warehouse)
            self._update(job_id, status="installing")
            written = G.install(jd, root, pid)
            self._update(job_id, installed=True, created_table=None if existed else table)
            self._log(job_id, "installed into the workspace: " + ", ".join(written))
            self._update(job_id, status="orchestrating")
            deadline = time.monotonic() + self.cfg.time_limit_s   # the loads have the time the writing had, not what it left
            status, error, warnings = self._airflow_run(job_id, pid, table, deadline, prove_first=True)
            if status == "succeeded":                          # what it is called, for people (no data changes)
                said = G.save_words(jd, root, table, {"decided_by": job.get("actor") or "", "decided_via": job.get("channel") or "",
                                                       "decided_at": now_iso()})
                if said:
                    self._log(job_id, said)
        except Exception as ex:                                    # never leave a job "running"
            error = f"internal error: {type(ex).__name__}: {ex}"
        finally:
            self._finish(job_id, status, error, warnings)

    def _stopped(self, outcome: str) -> tuple[str, str]:
        if outcome == "cancelled":
            return "cancelled", "Cancelled by the user; the process group was stopped."
        return "failed", (f"Time limit reached ({self.cfg.time_limit_s / 60:g} min); "
                          "the process group was stopped.")

    def _check_agent(self, job_id: str, rc: int) -> str:
        text, _ = self.read_log(job_id, 0, 50_000_000, whole_lines=False)
        failed = re.findall(r"FINAL STATUS:\s*FAILED[^\n]*", text)
        if failed:
            return "The generation agent reported: " + failed[-1].strip()
        if rc != 0:
            tail = [ln for ln in text.splitlines() if ln.strip() and not ln.startswith("[dashboard]")][-3:]
            return f"The generation agent exited with code {rc}." + (f" Last output: {' | '.join(tail)}" if tail else "")
        if not re.search(r"FINAL STATUS:\s*SUCCESS", text):
            return "The generation agent finished without reporting 'FINAL STATUS: SUCCESS'."
        self._log(job_id, "the agent finished; its files are in staging/")
        return ""

    def _orchestrate(self, job_id: str, pid: str, run_id: str, deadline: float, warehouse) -> dict:
        """One run of the pipeline through Airflow. When the storage or the way to it stopped it, one more: that
        says nothing about the pipeline, so it is no reason to have it written again."""
        def once(rid):
            return afl.orchestrate(self.airflow, pid, rid, deadline, log=lambda t: self._log(job_id, t),
                                   cancelled=lambda: job_id in self._cancel, poll_s=self.cfg.airflow_poll_s,
                                   on_unpaused=lambda: self._update(job_id, dag_enabled=True))
        res = once(run_id)
        if res["ok"] or res["outcome"] in ("cancelled", "timeout"):
            return res
        from ..runtime import settle as SE
        try:
            why = str((SE.run_of(warehouse, pid, run_id) or {}).get("error") or "")
        except Exception as ex:                             # noqa: BLE001  (its record cannot be read: that is a reason too)
            why = f"{type(ex).__name__}: {ex}"
        def told(r, reason):
            """The run's error with what the load itself recorded: "it failed at a task" names no cause."""
            reason = _withhold(" ".join(reason.split())[:400], self.cfg.restricted_files).strip()
            return {**r, "error": f"{r['error']} What it recorded: {reason}" if reason else r["error"]}
        if res["error"].startswith("StorageUnavailable:"):   # it never started: the files are not seen (it waited for them)
            self._update(job_id, storage_fault=True)
            return res
        if not SE.passing(why):
            if self.get(job_id).get("pipeline_kind") == "dbt" and SE.own_fault(why):
                self._update(job_id, storage_fault=True)    # nor would it here: a program of the system broke
            return told(res, why)
        self._log(job_id, f"the run was stopped by the storage, not by the pipeline ({why[:300]}): it is started once more as it is")
        res = {**once(f"{run_id}__again"), "run_id": f"{run_id}__again"}
        if res["ok"] or res["outcome"] in ("cancelled", "timeout"):
            return res
        try:
            why = str((SE.run_of(warehouse, pid, res["run_id"]) or {}).get("error") or "")
        except Exception as ex:                             # noqa: BLE001
            why = f"{type(ex).__name__}: {ex}"
        if SE.passing(why):
            self._update(job_id, storage_fault=True)        # writing the pipeline again would change nothing
        return told(res, why)

    def _first_run_in_test(self, job_id: str, pid: str, table: str, deadline: float) -> tuple | None:
        """A new pipeline's first run through Airflow loads into the TEST AREA (the run's id says so:
        runtime/context.py). Only when it succeeded there does the job go on to load live. Returns
        (status, error, warnings) when the job stops here, None when the first run held."""
        from ..generation.validate import beside_live
        from ..runtime.context import test_run_id
        job = self.get(job_id)
        trial = G.test_scope(self.cfg.repo_root, self.job_dir(job_id), "first")
        if trial is None:                                   # not a workspace: there is no test area
            return None
        scope = f"job_{self.job_dir(job_id).name}__first"
        run_id = test_run_id(scope, job["airflow_run_id"])
        self._log(job_id, f"first run through Airflow, in the test area (live is not touched): run {run_id}")
        # Airflow runs the DAG on its schedule from the moment it is told to run it at all: until
        # the first run has succeeded in the test area, every other run of this pipeline is held.
        holds = self._holds_file()
        H.set_trial(holds, pid, job_id, max(deadline - time.monotonic(), 1.0) + 60)
        try:
            res = self._orchestrate(job_id, pid, run_id, deadline, trial)
        finally:
            H.clear_trial(holds, pid)
        if not res["ok"]:
            self._update(job_id, airflow_state=res["state"], airflow_failed_task=res["failed_task"],
                         airflow_log_tail=res["log_tail"], dag_enabled=False)
            if res["log_tail"]:
                self._log(job_id, "airflow log tail" + (f" (task {res['failed_task']})" if res["failed_task"] else "")
                          + ":\n" + res["log_tail"])
            if res["outcome"] == "cancelled":
                return "cancelled", "Cancelled by the user; the DAG was paused again.", []
            if res["outcome"] == "timeout":
                return "failed", (f"Time limit reached ({self.cfg.time_limit_s / 60:g} min) while the Airflow run "
                                  "was not finished; the DAG was paused again."), []
            return "failed", "The first run, in the test area, failed: " + str(res["error"]), []
        cmp_ = beside_live(trial, self.cfg.warehouse, read_manifest(self.cfg.manifests / f"{pid}.yaml") or {})
        self._update(job_id, test_area=cmp_)
        if cmp_ is not None and cmp_.get("test_rows") is None and "could not be compared" not in cmp_.get("text", ""):
            # Airflow called the run successful and nothing was loaded: its tasks did not run
            return "failed", ("The first run, in the test area, ended as successful in Airflow but loaded no table "
                              f"{table}: its tasks did not run (Airflow starts no task of a run dated before the "
                              "DAG's start date)."), []
        self._log(job_id, "the first run succeeded in the test area. " + ((cmp_ or {}).get("text") or ""))
        self._log(job_id, "the same pipeline now loads the live area through the normal path")
        return None

    def _holds_file(self) -> Path:
        """Where the workspace's held loads are published (the runtime reads the trials beside it)."""
        from .. import workspace as W
        return H.path(W.load(self.cfg.repo_root).state)

    def _airflow_run(self, job_id: str, pid: str, table: str, deadline: float,
                     prove_first: bool = False) -> tuple[str, str, list]:
        """The Airflow sequence for job_id; (status, error, warnings). ``prove_first``: a pipeline
        that is new or replaced runs once into the test area before it may load live."""
        job = self.get(job_id)
        used = [s for s in build_catalog(self.cfg.data_root, self.cfg.manifests, self.cfg.restricted_files)
                if s["key"] in set(job["sources"])]
        problems = preflight_problems(self.cfg, used)          # re-checked: data may change during generation
        if problems:
            return "failed", " ".join(problems), []
        if prove_first:
            stopped = self._first_run_in_test(job_id, pid, table, deadline)
            if stopped:
                return stopped
        self._log(job_id, f"orchestrating through Airflow: the run reads {job['airflow_data']} and writes "
                          f"table '{table}' in {self.cfg.airflow_warehouse}")
        res = self._orchestrate(job_id, pid, job["airflow_run_id"], deadline, self.cfg.warehouse)
        if res.get("run_id"):                                # the run the page and the messages are about
            job["airflow_run_id"] = res["run_id"]
            self._update(job_id, airflow_run_id=res["run_id"])
        self._update(job_id, airflow_state=res["state"], airflow_schedule=res["schedule"],
                     airflow_catchup=res["catchup"], airflow_failed_task=res["failed_task"],
                     airflow_log_tail=res["log_tail"], dag_enabled=res["ok"])
        if res["log_tail"]:
            self._log(job_id, "airflow log tail" + (f" (task {res['failed_task']})" if res["failed_task"] else "")
                      + ":\n" + res["log_tail"])
        if not res["ok"]:
            if res["outcome"] == "cancelled":
                return "cancelled", "Cancelled by the user; the DAG was paused again.", []
            if res["outcome"] == "timeout":
                return "failed", (f"Time limit reached ({self.cfg.time_limit_s / 60:g} min) while the Airflow run "
                                  "was not finished; the DAG was paused again."), []
            return "failed", res["error"], []
        rows = _count(self.cfg.warehouse, table) if table else None
        if table and rows is None:
            return "failed", (f"The Airflow run succeeded but table '{table}' is not in {self.cfg.warehouse}."), []
        warnings = []
        man = read_manifest(self.cfg.manifests / f"{pid}.yaml") or {}
        ltc = (man.get("destination") or {}).get("load_time_column") if isinstance(man.get("destination"), dict) else None
        if table and ltc and ltc not in _columns(self.cfg.warehouse, table):
            warnings.append(f"Table '{table}' has no {ltc} column, so detection cannot check load freshness.")
        self._update(job_id, rows_loaded=rows)
        self._log(job_id, f"Airflow run {job['airflow_run_id']} succeeded: {_say_count(rows or 0, 'row')} in '{table}'. "
                          f"DAG '{pid}' is enabled and runs on its schedule ({res['schedule']}).")
        return "succeeded", "", warnings

    def _run_orchestrate(self, job_id: str) -> None:
        job = self.get(job_id)
        status, error, warnings = "failed", "", []
        try:
            deadline = time.monotonic() + self.cfg.time_limit_s
            self._update(job_id, status="orchestrating", started_at=now_iso())
            status, error, warnings = self._airflow_run(job_id, job["pipeline_id"], job["destination_table"], deadline)
        except Exception as ex:
            error = f"internal error: {type(ex).__name__}: {ex}"
        finally:
            self._finish(job_id, status, error, warnings)

    def _run_remove(self, job_id: str) -> None:
        job = self.get(job_id)
        pid, table = job["pipeline_id"], job.get("destination_table")
        status, error, warnings = "failed", "", []
        try:
            self._update(job_id, status="removing", started_at=now_iso())
            ok, msg = self.airflow.is_available()
            if ok and self.airflow.manageable(pid):
                for step in ("pause", "delete"):
                    try:
                        getattr(self.airflow, step)(pid)
                        self._log(job_id, f"airflow: DAG '{pid}' {step}d")
                    except Exception as ex:                         # noqa: BLE001
                        warnings.append(f"Airflow could not {step} DAG '{pid}': {ex}")
            elif not ok:
                warnings.append("Airflow is not running: its record of the DAG goes once it re-parses the folder.")
            moved = G.remove_files(self.cfg.repo_root, pid, self.job_dir(job_id) / "removed")
            self._log(job_id, "moved out of the workspace (kept in this job's removed/): " + ", ".join(moved))
            if table and TABLE_RE.match(table) and table not in _claimed_tables(self.cfg.manifests, pid):
                rows = _count(self.cfg.warehouse, table)
                _drop(self.cfg.warehouse, table)
                _drop(self.cfg.warehouse, f"{table}__pa_build")
                self._log(job_id, f"dropped table '{table}' ({_say_count(rows or 0, 'row')})")
            from ..dbt import workspace as DW                       # what only this pipeline's sources filled
            DW.drop_unused(self.cfg.manifests, _storage(self.cfg.warehouse), log=lambda t: self._log(job_id, t))
            status = "succeeded"
        except Exception as ex:
            error = f"internal error: {type(ex).__name__}: {ex}"
        finally:
            self._finish(job_id, status, error, warnings)

    def _finish(self, job_id: str, status: str, error: str, warnings: list) -> None:
        if status == "cancelled" and job_id in self._stopping:
            status, error = "interrupted", "The service was stopped while this was running."
        try:
            if status != "succeeded":
                self._undo(job_id)
        except Exception as ex:
            error = (error + " | " if error else "") + f"cleanup error: {type(ex).__name__}: {ex}"
        try:                                              # however the job ended: nothing stays in the test area
            G.clean_test_scopes(self.cfg.repo_root, self.job_dir(job_id))
        except Exception as ex:                           # noqa: BLE001
            self._log(job_id, f"test area: could not be cleaned ({type(ex).__name__}: {ex})")
        if error:
            self._log(job_id, f"{status.upper()}: {error}")
        job = self._update(job_id, status=status, error=error, warnings=warnings, finished_at=now_iso(), pid=None)
        try:
            if job.get("kind", "generate") in ("generate", "replace", "remove"):
                append_history(self.cfg.history, job)
            self._table_booked(job)
        finally:
            with self._lock:
                self._cancel.discard(job_id)
                self._stopping.discard(job_id)
                if self._active == job_id:
                    self._active = None

    def _table_booked(self, job: dict) -> None:
        """How a job ended, in the books on tables; and the alerts a person accepted for a table that is there now."""
        from .. import business as B
        from .. import ledger
        root, pid, ok = self.cfg.repo_root, job.get("pipeline_id"), job.get("status") == "succeeded"
        kind = job.get("kind", "generate")
        if kind == "remove" and ok:
            ledger.table_says(root, ledger.GONE, pid, by=job.get("actor"))
        if kind != "generate":
            return
        from ..setup.build import explain, reason
        error = str(job.get("error") or "")
        ledger.table_says(root, ledger.BUILT if ok else ledger.FAILED, pid, job=job.get("job_id"),
                          why="" if ok else " ".join(x for x in (explain(error)[0], f"What was recorded: {reason(error)}" if reason(error) else "") if x))
        if ok and job.get("channel") != "setup":             # the setup sets its own decisions when its tables are done
            try:
                for said in B.its_table_came(root, str(job.get("destination_table") or pid), self.cfg.warehouse):
                    self._log(job["job_id"], said["said"])
            except Exception as ex:                          # noqa: BLE001  (the alert keeps waiting, and is listed as that)
                self._log(job["job_id"], f"the alerts that wait for this table could not be looked at: {type(ex).__name__}: {ex}")

    def _undo(self, job_id: str) -> None:
        """After a failed job: the DAG back to how it was, a table this job created dropped, the
        installed files removed and the replaced ones restored. Nothing else is touched."""
        job = self.get(job_id)
        jd = self.job_dir(job_id)
        pid = job["pipeline_id"]
        if job.get("dag_enabled"):                       # e.g. the server stopped mid-run
            try:
                if self.airflow.manageable(pid):
                    self.airflow.pause(pid)
                    self._log(job_id, f"airflow: DAG '{pid}' paused again")
            except Exception as ex:
                self._log(job_id, f"airflow: could not pause DAG '{pid}': {ex}")
            self._update(job_id, dag_enabled=False)
        if job.get("created_table"):
            _drop(self.cfg.warehouse, job["created_table"])
            self._log(job_id, f"dropped table '{job['created_table']}' that this job created")
        if job.get("installed"):
            restored = G.uninstall(jd, self.cfg.repo_root)
            self._update(job_id, installed=False, uninstalled=True, restored=restored)
            self._log(job_id, "installed files removed from the workspace"
                      + (f"; restored the previous {', '.join(restored)}" if restored else ""))
            if job.get("kind") == "replace" and restored:
                try:
                    if self.airflow.is_available()[0] and self.airflow.manageable(pid):
                        self.airflow.unpause(pid)
                        self._log(job_id, f"airflow: DAG '{pid}' (previous version) runs on its schedule again")
                except Exception as ex:
                    self._log(job_id, f"airflow: could not unpause DAG '{pid}': {ex}")
        elif job.get("kind") in ("generate", "replace"):
            self._log(job_id, "nothing was installed: the workspace is unchanged")

    # ---------------------------------------------------------- restart
    def recover(self) -> None:
        """Jobs left active by a previous server process become 'interrupted' and are undone."""
        for d in sorted(Path(self.cfg.jobs_dir).glob("g-*")):
            job = self.get(d.name)
            if not job or job["status"] not in ACTIVE:
                continue
            owner = job.get("owner_pid")
            if owner and owner != os.getpid() and _alive(owner):
                continue                                  # another live process (CLI or server) runs it
            if _pid_alive_and_ours(job.get("pid")):
                try:
                    os.killpg(job["pid"], signal.SIGTERM)
                    time.sleep(1)
                    os.killpg(job["pid"], signal.SIGKILL)
                except (ProcessLookupError, PermissionError):
                    pass
            self._log(job["job_id"], "the dashboard server restarted while this job was running")
            self._finish(job["job_id"], "interrupted",
                         "The dashboard server stopped while this job was running.", [])
